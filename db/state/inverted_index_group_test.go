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
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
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

func parseIIStream(data []byte) ([]iiStreamOp, error) {
	var ops []iiStreamOp
	for len(data) > 0 {
		if len(data) < 2 || len(data) < 2+int(data[1]) {
			return nil, fmt.Errorf("truncated stream record")
		}
		op := iiStreamOp{flush: data[0] == 'F', name: string(data[2 : 2+data[1]])}
		if data[0] != 'A' && data[0] != 'F' {
			return nil, fmt.Errorf("bad stream op %q", data[0])
		}
		data = data[2+data[1]:]
		if !op.flush {
			if len(data) < 10 || len(data) < 10+int(binary.BigEndian.Uint16(data[8:])) {
				return nil, fmt.Errorf("truncated stream add")
			}
			op.txNum = binary.BigEndian.Uint64(data)
			keyLen := int(binary.BigEndian.Uint16(data[8:]))
			op.key, data = data[10:10+keyLen], data[10+keyLen:]
		}
		ops = append(ops, op)
	}
	return ops, nil
}

func encodeIIStream(ops []iiStreamOp) []byte {
	var out []byte
	for _, op := range ops {
		if op.flush {
			out = append(append(append(out, 'F'), byte(len(op.name))), op.name...)
			continue
		}
		out = append(append(append(out, 'A'), byte(len(op.name))), op.name...)
		out = binary.BigEndian.AppendUint64(out, op.txNum)
		out = binary.BigEndian.AppendUint16(out, uint16(len(op.key)))
		out = append(out, op.key...)
	}
	return out
}

// syntheticIIStream mimics block execution: per tx a few keys per index from a skewed pool, with
// repeats inside a tx (as log topics have), and a flush of every writer every flushEvery txs.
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
			var keys [][]byte
			for range rng.IntN(6) {
				key := pickKey(name)
				keys = append(keys, key)
				if rng.IntN(3) == 0 {
					keys = append(keys, key)
				}
			}
			for _, key := range keys {
				ops = append(ops, iiStreamOp{name: name, txNum: txNum, key: key})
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

// dedupIIStream drops repeated keys of one (name, txNum), as the block producers do.
func dedupIIStream(ops []iiStreamOp) []iiStreamOp {
	out := make([]iiStreamOp, 0, len(ops))
	type tk struct {
		name  string
		txNum uint64
		key   string
	}
	seen := map[tk]struct{}{}
	for _, op := range ops {
		if !op.flush {
			k := tk{op.name, op.txNum, string(op.key)}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
		}
		out = append(out, op)
	}
	return out
}

type countingRwTx struct {
	kv.RwTx
	puts *uint64
}

func (t countingRwTx) RwCursorDupSort(table string) (kv.RwCursorDupSort, error) {
	c, err := t.RwTx.RwCursorDupSort(table)
	return countingCursor{c, t.puts}, err
}

func (t countingRwTx) RwCursor(table string) (kv.RwCursor, error) { return t.RwCursorDupSort(table) }

type countingCursor struct {
	kv.RwCursorDupSort
	puts *uint64
}

func (c countingCursor) Put(k, v []byte) error {
	*c.puts++
	return c.RwCursorDupSort.Put(k, v)
}

func (c countingCursor) PutCurrent(k, v []byte) error {
	*c.puts++
	return c.RwCursorDupSort.PutCurrent(k, v)
}

func (c countingCursor) Append(k, v []byte) error {
	*c.puts++
	return c.RwCursorDupSort.Append(k, v)
}

func (c countingCursor) AppendDup(k, v []byte) error {
	*c.puts++
	return c.RwCursorDupSort.AppendDup(k, v)
}

func newIIStreamWriter(db kv.RoDB, name string, arm iiArm, groupRAM uint64, tmpdir string) *InvertedIndexBufferedWriter {
	tables := iiStreamTables[name]
	return &InvertedIndexBufferedWriter{
		prefetcher:        newInvertedIndexPrefetcher(db, tables[1], uint64(runtime.GOMAXPROCS(0))),
		prefetchBatchSize: 65536,
		filenameBase:      name,
		tmpdir:            tmpdir,
		logger:            log.New(),
		indexKeysTable:    tables[0],
		indexTable:        tables[1],
		arm:               arm,
		groupRAM:          groupRAM,
	}
}

// replayIIStream feeds ops to one writer per name and commits one RwTx per flush.
func replayIIStream(ctx context.Context, db kv.RwDB, ops []iiStreamOp, arm iiArm, groupRAM uint64, tmpdir string) (collects, puts uint64, err error) {
	writers := map[string]*InvertedIndexBufferedWriter{}
	defer func() {
		for _, w := range writers {
			collects += w.collects
			w.close()
		}
	}()
	for _, op := range ops {
		w := writers[op.name]
		if w == nil {
			if _, ok := iiStreamTables[op.name]; !ok {
				return 0, 0, fmt.Errorf("unknown writer %q", op.name)
			}
			w = newIIStreamWriter(db, op.name, arm, groupRAM, tmpdir)
			writers[op.name] = w
		}
		if !op.flush {
			if err := w.Add(op.key, op.txNum); err != nil {
				return 0, 0, err
			}
			continue
		}
		tx, err := db.BeginRw(ctx) //nolint:gocritic // committed below
		if err != nil {
			return 0, 0, err
		}
		err = w.Flush(ctx, countingRwTx{tx, &puts})
		w.index, w.indexKeys = nil, nil // Flush closed them; the next batch starts new ones
		if err == nil {
			err = tx.Commit()
		}
		tx.Rollback()
		if err != nil {
			return 0, 0, err
		}
	}
	return collects, puts, nil
}

func dumpIITables(t *testing.T, db kv.RoDB) []string {
	var rows []string
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for _, name := range []string{"logaddrs", "logtopics", "tracesfrom", "tracesto"} {
			for _, table := range iiStreamTables[name] {
				c, err := tx.CursorDupSort(table)
				if err != nil {
					return err
				}
				for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
					if err != nil {
						return err
					}
					rows = append(rows, fmt.Sprintf("%s %x %x", table, k, v))
				}
				c.Close()
			}
		}
		return nil
	}))
	return rows
}

func TestIIWriterArmsWriteSameTables(t *testing.T) {
	ops := syntheticIIStream(3000, 700)
	last := ops[len(ops)-5]
	// a txNum below the previous one, and a jump past the 32-bit range of a roaring32 batch
	ops = append(ops[:len(ops)-4],
		iiStreamOp{name: last.name, txNum: last.txNum - 3, key: last.key},
		iiStreamOp{name: last.name, txNum: last.txNum - 3, key: last.key},
		iiStreamOp{name: last.name, txNum: last.txNum + 5_000_000_000, key: last.key},
		iiStreamOp{name: "logaddrs", flush: true}, iiStreamOp{name: "logtopics", flush: true},
		iiStreamOp{name: "tracesfrom", flush: true}, iiStreamOp{name: "tracesto", flush: true},
	)
	decoded, err := parseIIStream(encodeIIStream(ops))
	require.NoError(t, err)
	require.Equal(t, ops, decoded)

	run := func(ops []iiStreamOp, arm iiArm, groupRAM uint64) []string {
		db := mdbxtest.New(t, t.TempDir(), dbcfg.ChainDB)
		defer db.Close()
		_, _, err := replayIIStream(t.Context(), db, ops, arm, groupRAM, t.TempDir())
		require.NoError(t, err)
		return dumpIITables(t, db)
	}
	want := run(ops, iiArmMain, 0)
	require.NotEmpty(t, want)
	require.Equal(t, want, run(dedupIIStream(ops), iiArmMain, 0), "main, deduplicated stream")
	for _, arm := range []iiArm{iiArmGroup, iiArmRoaring, iiArmRoaring32} {
		for _, ram := range []uint64{iiGroupRAM, 4 << 10} {
			require.Equal(t, want, run(ops, arm, ram), "arm %d, ram %d", arm, ram)
		}
	}
}
