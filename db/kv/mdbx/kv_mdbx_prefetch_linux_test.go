// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

//go:build linux

package mdbx_test

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/c2h5oh/datasize"
	mdbxgo "github.com/erigontech/mdbx-go/mdbx"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
)

// After PrefetchKeys, Puts into a table that was evicted from the page cache take no major fault.
func TestPrefetchKeysColdTable(t *testing.T) {
	prev := mmap.BatchPrefetch
	mmap.BatchPrefetch = true
	t.Cleanup(func() { mmap.BatchPrefetch = prev })

	dir := t.TempDir()
	open := func() kv.RwDB {
		// Readahead would fill the page cache on its own and hide the faults.
		return mdbx.New(dbcfg.ChainDB, log.New()).Path(dir).MapSize(256 * datasize.MB).AddFlags(mdbxgo.NoReadahead).
			WithTableCfg(func(kv.TableCfg) kv.TableCfg {
				return kv.TableCfg{"plain": {}, "dup": {Flags: kv.DupSort}, "other": {}}
			}).MustOpen()
	}
	var plain, dupKeys, dupVals [][]byte
	for i := range 20000 {
		plain = append(plain, binary.BigEndian.AppendUint64(nil, uint64(i)*7919))
	}
	for i := range 200 {
		dupKeys = append(dupKeys, binary.BigEndian.AppendUint32(nil, uint32(i)))
		dupVals = append(dupVals, binary.BigEndian.AppendUint64(nil, 1<<40)) // after every stored value
	}
	db := open()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, k := range plain {
			if err := tx.Put("plain", k, make([]byte, 100)); err != nil {
				return err
			}
		}
		for i, k := range dupKeys {
			n := 3
			if i%10 == 0 {
				n = 2000 // a nested tree
			}
			for j := range n {
				if err := tx.Put("dup", k, binary.BigEndian.AppendUint64(nil, uint64(j))); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	db.Close()

	f, err := os.Open(filepath.Join(dir, "mdbx.dat"))
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Sync()) // only clean pages leave the page cache
	require.NoError(t, unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED))

	db = open()
	defer db.Close()
	tx, err := db.BeginRw(t.Context()) // locks this goroutine to its OS thread until Rollback
	require.NoError(t, err)
	defer tx.Rollback()
	// The first page allocation of a write txn reads the cold GC tree, which is on no path of the tables.
	require.NoError(t, tx.Put("other", []byte{0}, []byte{0}))
	prefetcher, ok := tx.(kv.KeyPrefetcher)
	require.True(t, ok)
	require.NoError(t, prefetcher.PrefetchKeys(t.Context(), "plain", plain, nil))
	require.NoError(t, prefetcher.PrefetchKeys(t.Context(), "dup", dupKeys, dupVals))

	before := majorFaults(t)
	for _, k := range plain {
		require.NoError(t, tx.Put("plain", k, make([]byte, 100)))
	}
	for i, k := range dupKeys {
		require.NoError(t, tx.Put("dup", k, dupVals[i]))
	}
	require.Zero(t, majorFaults(t)-before)
}

func majorFaults(t *testing.T) int64 {
	t.Helper()
	var ru unix.Rusage
	require.NoError(t, unix.Getrusage(unix.RUSAGE_THREAD, &ru))
	return ru.Majflt
}
