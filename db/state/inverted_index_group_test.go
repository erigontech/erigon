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

package state

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// iiStreamOp is one record of an inverted index writer stream: an Add, or a Flush of the named writer.
type iiStreamOp struct {
	flush bool
	name  string
	txNum uint64
	key   []byte
}

var iiStreamTables = map[string][2]string{ // name -> keys table, values table
	"logaddrs":   {kv.TblLogAddressKeys, kv.TblLogAddressIdx},
	"logtopics":  {kv.TblLogTopicsKeys, kv.TblLogTopicsIdx},
	"tracesfrom": {kv.TblTracesFromKeys, kv.TblTracesFromIdx},
	"tracesto":   {kv.TblTracesToKeys, kv.TblTracesToIdx},
}

// syntheticIIStream mimics block execution: per tx a few keys per index from a skewed pool, with
// repeats inside a tx, and a flush of every writer every flushEvery txs.
func syntheticIIStream(txs, flushEvery int) []iiStreamOp {
	rng := rand.New(rand.NewPCG(1, 2))
	keyLens := map[string]int{"logaddrs": 20, "logtopics": 32, "tracesfrom": 20, "tracesto": 20}
	names := []string{"logaddrs", "logtopics", "tracesfrom", "tracesto"}
	pickKey := func(name string) []byte {
		id := uint64(rng.ExpFloat64() * 300) // a few hot keys, a long tail
		if rng.IntN(4) == 0 {
			id = rng.Uint64N(1 << 20)
		}
		key := make([]byte, keyLens[name])
		binary.BigEndian.PutUint64(key, id)
		key[len(key)-1] = name[0]
		return key
	}
	var ops []iiStreamOp
	for tx := range txs {
		txNum := 1000 + uint64(tx)
		for _, name := range names {
			for range rng.IntN(6) {
				key := pickKey(name)
				ops = append(ops, iiStreamOp{name: name, txNum: txNum, key: key})
				if rng.IntN(3) == 0 {
					ops = append(ops, iiStreamOp{name: name, txNum: txNum, key: key})
				}
			}
		}
		if (tx+1)%flushEvery == 0 {
			for _, name := range names {
				ops = append(ops, iiStreamOp{flush: true, name: name})
			}
		}
	}
	for _, name := range names {
		ops = append(ops, iiStreamOp{flush: true, name: name})
	}
	return ops
}

type countingRwTx struct {
	kv.RwTx
	puts map[string]int
}

func (t countingRwTx) RwCursorDupSort(table string) (kv.RwCursorDupSort, error) {
	c, err := t.RwTx.RwCursorDupSort(table)
	return countingCursor{c, t.puts, table}, err
}

func (t countingRwTx) RwCursor(table string) (kv.RwCursor, error) { return t.RwCursorDupSort(table) }

type countingCursor struct {
	kv.RwCursorDupSort
	puts  map[string]int
	table string
}

func (c countingCursor) Put(k, v []byte) error {
	c.puts[c.table]++
	return c.RwCursorDupSort.Put(k, v)
}

func (c countingCursor) PutCurrent(k, v []byte) error {
	c.puts[c.table]++
	return c.RwCursorDupSort.PutCurrent(k, v)
}

func (c countingCursor) Append(k, v []byte) error {
	c.puts[c.table]++
	return c.RwCursorDupSort.Append(k, v)
}

func (c countingCursor) AppendDup(k, v []byte) error {
	c.puts[c.table]++
	return c.RwCursorDupSort.AppendDup(k, v)
}

func newIIStreamWriter(db kv.RoDB, name string, groupRAM datasize.ByteSize, tmpdir string) *InvertedIndexBufferedWriter {
	tables := iiStreamTables[name]
	return &InvertedIndexBufferedWriter{
		prefetcher:        newInvertedIndexPrefetcher(db, tables[1], uint64(runtime.GOMAXPROCS(0))),
		prefetchBatchSize: 65536,
		filenameBase:      name,
		tmpdir:            tmpdir,
		logger:            log.New(),
		indexKeysTable:    tables[0],
		indexTable:        tables[1],
		groupRAM:          groupRAM,
	}
}

// flushIIWriter flushes w in its own RwTx and leaves w ready for the next batch.
func flushIIWriter(ctx context.Context, db kv.RwDB, w *InvertedIndexBufferedWriter, puts map[string]int) error {
	tx, err := db.BeginRw(ctx) //nolint:gocritic // committed below
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var rw kv.RwTx = tx
	if puts != nil {
		rw = countingRwTx{tx, puts}
	}
	if err := w.Flush(ctx, rw); err != nil {
		return err
	}
	return tx.Commit()
}

// replayIIStream feeds ops to one writer per name and commits one RwTx per flush.
func replayIIStream(ctx context.Context, db kv.RwDB, ops []iiStreamOp, groupRAM datasize.ByteSize, tmpdir string) error {
	writers := map[string]*InvertedIndexBufferedWriter{}
	defer func() {
		for _, w := range writers {
			w.close()
		}
	}()
	for _, op := range ops {
		w := writers[op.name]
		if w == nil {
			if _, ok := iiStreamTables[op.name]; !ok {
				return fmt.Errorf("unknown writer %q", op.name)
			}
			w = newIIStreamWriter(db, op.name, groupRAM, tmpdir)
			writers[op.name] = w
		}
		if !op.flush {
			if err := w.Add(op.key, op.txNum); err != nil {
				return err
			}
			continue
		}
		if err := flushIIWriter(ctx, db, w, nil); err != nil {
			return err
		}
	}
	return nil
}

func dumpIITables(t *testing.T, db kv.RoDB) []string {
	var rows []string
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for _, name := range []string{"logaddrs", "logtopics", "tracesfrom", "tracesto"} {
			for _, table := range iiStreamTables[name] {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					rows = append(rows, fmt.Sprintf("%s %x %x", table, k, v))
					return nil
				}); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	return rows
}

func TestIIWriterGroupMatchesEtl(t *testing.T) {
	ops := syntheticIIStream(3000, 700)
	last := ops[len(ops)-5]
	ops = append(ops[:len(ops)-4],
		iiStreamOp{name: last.name, txNum: last.txNum - 3, key: last.key},
		iiStreamOp{name: last.name, txNum: last.txNum - 3, key: last.key},
		iiStreamOp{name: last.name, txNum: last.txNum + 2, key: last.key},
		iiStreamOp{name: last.name, txNum: last.txNum - 3, key: last.key},
		iiStreamOp{name: "logaddrs", flush: true}, iiStreamOp{name: "logtopics", flush: true},
		iiStreamOp{name: "tracesfrom", flush: true}, iiStreamOp{name: "tracesto", flush: true},
	)
	run := func(groupRAM datasize.ByteSize) []string {
		db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
		t.Cleanup(db.Close)
		require.NoError(t, replayIIStream(t.Context(), db, ops, groupRAM, t.TempDir()))
		return dumpIITables(t, db)
	}
	etl := run(0) // every Add spills
	require.NotEmpty(t, etl)
	require.Equal(t, etl, run(iiGroupRAM), "grouped")
	require.Equal(t, etl, run(4*datasize.KB), "spilled mid-batch")
}

func TestIIWriterGroupWritesDuplicateOnce(t *testing.T) {
	db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
	t.Cleanup(db.Close)
	w := newIIStreamWriter(db, "logaddrs", iiGroupRAM, t.TempDir())
	defer w.close()
	k1, k2 := []byte("key1"), []byte("key2")
	for _, a := range []struct {
		key   []byte
		txNum uint64
	}{{k1, 5}, {k1, 5}, {k2, 5}, {k1, 5}, {k1, 6}} {
		require.NoError(t, w.Add(a.key, a.txNum))
	}
	puts := map[string]int{}
	require.NoError(t, flushIIWriter(t.Context(), db, w, puts))
	require.Equal(t, 3, puts[kv.TblLogAddressKeys])
}

func TestIIWriterGroupSpillSendsLaterAddsToEtl(t *testing.T) {
	run := func(groupRAM datasize.ByteSize) []string {
		db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
		t.Cleanup(db.Close)
		w := newIIStreamWriter(db, "logaddrs", groupRAM, t.TempDir())
		defer w.close()
		addRange := func(from, to uint64) {
			for txNum := from; txNum < to; txNum++ {
				require.NoError(t, w.Add(binary.BigEndian.AppendUint64(nil, txNum%50), txNum))
			}
		}
		addRange(0, 1000)
		require.Nil(t, w.group, "spilled")
		addRange(1000, 2000)
		require.Nil(t, w.group, "later adds go to etl")
		require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
		return dumpIITables(t, db)
	}
	etl := run(0)
	require.NotEmpty(t, etl)
	require.Equal(t, etl, run(4*datasize.KB))
}

func TestIIWriterFlushCanceledWithoutPrefetch(t *testing.T) {
	for _, arm := range []struct {
		name     string
		groupRAM datasize.ByteSize
	}{{"etl", 0}, {"group", iiGroupRAM}} {
		t.Run(arm.name, func(t *testing.T) {
			db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
			t.Cleanup(db.Close)
			w := newIIStreamWriter(db, "logaddrs", arm.groupRAM, t.TempDir())
			w.prefetcher = nil
			defer w.close()
			for i := range uint64(2048) {
				require.NoError(t, w.Add([]byte("test"), i))
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.Error(t, w.Flush(ctx, tx))
		})
	}
}

func TestIIWriterCloseReleasesGroup(t *testing.T) {
	db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
	t.Cleanup(db.Close)
	w := newIIStreamWriter(db, "logaddrs", iiGroupRAM, t.TempDir())
	require.NoError(t, w.Add([]byte("test"), 5))
	w.close()
	require.Nil(t, w.group)
}

type failCursorTx struct {
	kv.RwTx
}

func (tx failCursorTx) RwCursorDupSort(string) (kv.RwCursorDupSort, error) {
	return nil, errors.New("injected cursor failure")
}

func TestIIWriterFlushRetryAfterCursorError(t *testing.T) {
	for _, arm := range []struct {
		name     string
		groupRAM datasize.ByteSize
	}{{"etl", 0}, {"group", iiGroupRAM}} {
		t.Run(arm.name, func(t *testing.T) {
			db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
			t.Cleanup(db.Close)
			w := newIIStreamWriter(db, "logaddrs", arm.groupRAM, t.TempDir())
			defer w.close()
			require.NoError(t, w.Add([]byte("test"), 5))
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.ErrorContains(t, w.Flush(t.Context(), failCursorTx{tx}), "injected cursor failure")
			tx.Rollback()
			require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
			require.Len(t, dumpIITables(t, db), 2)
		})
	}
}

func TestIIWriterEmptyKeySpillMatchesEtl(t *testing.T) {
	run := func(groupRAM datasize.ByteSize, spill bool) []string {
		db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
		t.Cleanup(db.Close)
		w := newIIStreamWriter(db, "logaddrs", groupRAM, t.TempDir())
		defer w.close()
		require.NoError(t, w.Add([]byte{}, 5))
		require.NoError(t, w.Add([]byte("a"), 5))
		require.NoError(t, w.Add([]byte{}, 6))
		if spill {
			require.NoError(t, w.spillGroup())
		}
		require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
		return dumpIITables(t, db)
	}
	grouped := run(iiGroupRAM, false)
	require.Len(t, grouped, 5) // keys table: (5, ""), (5, "a"), (6, ""); index: "" and "a"
	require.Equal(t, grouped, run(0, false), "etl")
	require.Equal(t, grouped, run(iiGroupRAM, true), "spilled")
}

func TestIIWriterSpillErrorKeepsGroup(t *testing.T) {
	db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
	t.Cleanup(db.Close)
	w := newIIStreamWriter(db, "logaddrs", iiGroupRAM, t.TempDir())
	defer w.close()
	require.NoError(t, w.Add([]byte("a"), 5))
	require.NoError(t, w.Add([]byte("b"), 6))
	tooLong := make([]byte, etl.MaxKeyLen+1)
	w.group.add(tooLong, 7) // a key Add rejects, so the spill fails after collecting "a" and "b"
	require.Error(t, w.spillGroup())
	require.NotNil(t, w.group)
	require.Nil(t, w.index)
	require.Nil(t, w.indexKeys)

	w.group.keys[2] = w.group.keys[2][:1] // the failure goes away: the retry must write every row
	require.NoError(t, w.spillGroup())
	require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
	require.Len(t, dumpIITables(t, db), 6)
}

func TestIIWriterRejectsLongKeyAtAdd(t *testing.T) {
	db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
	t.Cleanup(db.Close)
	tooLong := make([]byte, etl.MaxKeyLen+1)
	grouped := newIIStreamWriter(db, "logaddrs", iiGroupRAM, t.TempDir())
	defer grouped.close()
	spilled := newIIStreamWriter(db, "logaddrs", 0, t.TempDir())
	defer spilled.close()
	require.NoError(t, spilled.Add([]byte("a"), 5)) // spills, so later adds go to etl
	require.NotNil(t, spilled.index)
	etlErr := spilled.Add(tooLong, 6)
	require.Error(t, etlErr)
	require.EqualError(t, grouped.Add(tooLong, 6), etlErr.Error())
}

func TestIIWriterGroupsAgainAfterSpilledFlush(t *testing.T) {
	run := func(groupRAM datasize.ByteSize) []string {
		db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
		t.Cleanup(db.Close)
		w := newIIStreamWriter(db, "logaddrs", groupRAM, t.TempDir())
		defer w.close()
		for i := range uint64(100) {
			require.NoError(t, w.Add(binary.BigEndian.AppendUint64(nil, i), i))
		}
		require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
		require.NoError(t, w.Add([]byte("a"), 200))
		require.NoError(t, w.Add([]byte("b"), 201))
		if groupRAM > 0 {
			require.NotNil(t, w.group)
			require.Nil(t, w.index)
		}
		require.NoError(t, flushIIWriter(t.Context(), db, w, nil))
		return dumpIITables(t, db)
	}
	require.Equal(t, run(0), run(datasize.KB))
}
