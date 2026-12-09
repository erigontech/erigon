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
	"unsafe"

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
	prefetcher, ok := tx.(kv.KeyPrefetcher)
	require.True(t, ok)
	require.NoError(t, prefetcher.PrefetchKeys(t.Context(), "plain", plain, nil))
	require.NoError(t, prefetcher.PrefetchKeys(t.Context(), "dup", dupKeys, dupVals))

	type watched struct {
		name string
		m    []byte
		prev []byte
	}
	snap := func(m []byte) []byte {
		v := make([]byte, (len(m)+4095)/4096)
		_, _, e := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&m[0])), uintptr(len(m)), uintptr(unsafe.Pointer(&v[0])))
		require.Zero(t, e)
		return v
	}
	var ws []*watched
	for _, name := range []string{filepath.Join(dir, "mdbx.dat"), filepath.Join(dir, "mdbx.lck"), "/proc/self/exe"} {
		wf, err := os.Open(name)
		require.NoError(t, err)
		defer wf.Close()
		st, err := wf.Stat()
		require.NoError(t, err)
		m, err := unix.Mmap(int(wf.Fd()), 0, int(st.Size()), unix.PROT_READ, unix.MAP_SHARED)
		require.NoError(t, err)
		defer unix.Munmap(m)
		w := &watched{name: name, m: m}
		w.prev = snap(m)
		cold := 0
		for _, b := range w.prev {
			if b&1 == 0 {
				cold++
			}
		}
		t.Logf("DBG %s pages %d cold %d", name, len(w.prev), cold)
		ws = append(ws, w)
	}
	var uts unix.Utsname
	_ = unix.Uname(&uts)
	var sfs unix.Statfs_t
	_ = unix.Statfs(dir, &sfs)
	t.Logf("DBG kernel %s fstype %#x dir %s", unix.ByteSliceToString(uts.Release[:]), sfs.Type, dir)
	diag := func(what string, i int, f0 int64) {
		d := majorFaults(t) - f0
		if d == 0 {
			return
		}
		found := 0
		for _, w := range ws {
			now := snap(w.m)
			for p := range now {
				if now[p]&1 == 1 && w.prev[p]&1 == 0 {
					found++
					pg := w.m[p*4096 : p*4096+32]
					t.Logf("DBG fault %d at %s put %d: %s page %d hdr %x", d, what, i, w.name, p, pg)
				}
			}
			w.prev = now
		}
		t.Logf("DBG fault %d at %s put %d: %d newly resident pages in watched files", d, what, i, found)
	}
	{
		f0 := majorFaults(t)
		require.NoError(t, tx.Put("other", []byte{0}, []byte{0}))
		t.Logf("DBG warm-up put faults %d", majorFaults(t)-f0)
		diag("other", 0, f0)
	}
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
