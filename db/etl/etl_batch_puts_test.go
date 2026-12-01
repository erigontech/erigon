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

package etl

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

const batchPutsPairs = 3000 // more than two batches

func batchPutsKey(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) }

// passOn is a load function that is not the identity one, so Load takes Put and not Append.
func passOn(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error { return next(k, k, v) }

// collectBatchPutsPairs collects a value for each key, and nil for every third key: a delete.
func collectBatchPutsPairs(t *testing.T) *Collector {
	t.Helper()
	c := NewCollector(t.Name(), t.TempDir(), NewSortableBuffer(BufferOptimalSize), log.New())
	t.Cleanup(c.Close)
	for i := range batchPutsPairs {
		var v []byte
		if i%3 != 0 {
			v = batchPutsKey(i * 7)
		}
		require.NoError(t, c.Collect(batchPutsKey(i), v))
	}
	return c
}

func dumpBatchPutsTable(t *testing.T, tx kv.Tx, table string) (rows [][2]string) {
	t.Helper()
	require.NoError(t, tx.ForEach(table, nil, func(k, v []byte) error {
		rows = append(rows, [2]string{string(k), string(v)})
		return nil
	}))
	return rows
}

// spyTx counts how the pairs of a Load reach the table.
type spyTx struct {
	kv.RwTx
	direct, batched int
}

type spyCursor struct {
	kv.RwCursor
	tx *spyTx
}

type spyBatcher struct {
	kv.PutBatcher
	tx *spyTx
}

func (tx *spyTx) RwCursor(table string) (kv.RwCursor, error) {
	c, err := tx.RwTx.RwCursor(table)
	return &spyCursor{RwCursor: c, tx: tx}, err
}

func (c *spyCursor) Put(k, v []byte) error {
	c.tx.direct++
	return c.RwCursor.Put(k, v)
}

func (c *spyCursor) PutBatcher() kv.PutBatcher {
	inner := c.RwCursor.(interface{ PutBatcher() kv.PutBatcher }).PutBatcher()
	return &spyBatcher{PutBatcher: inner, tx: c.tx}
}

func (b *spyBatcher) Put(k, v []byte) error {
	b.tx.batched++
	return b.PutBatcher.Put(k, v)
}

func TestLoadBatchPuts_SameTableAsDirectPuts(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	directTable, batchedTable := kv.ChaindataTables[0], kv.ChaindataTables[1]
	for _, table := range []string{directTable, batchedTable} {
		// Rows that the nil values of the load delete, and one row past the loaded keys.
		for i := 0; i <= batchPutsPairs; i += 3 {
			require.NoError(t, tx.Put(table, batchPutsKey(i), []byte("old")))
		}
	}
	spy := &spyTx{RwTx: tx}

	require.NoError(t, collectBatchPutsPairs(t).Load(spy, directTable, passOn, TransformArgs{}))
	puts := batchPutsPairs - batchPutsPairs/3
	require.Equal(t, puts, spy.direct)
	require.Zero(t, spy.batched)

	spy.direct = 0
	require.NoError(t, collectBatchPutsPairs(t).Load(spy, batchedTable, passOn, TransformArgs{BatchPuts: true}))
	require.Equal(t, puts, spy.batched)
	require.Zero(t, spy.direct)

	want := dumpBatchPutsTable(t, tx, directTable)
	require.Len(t, want, puts+1)
	require.Equal(t, want, dumpBatchPutsTable(t, tx, batchedTable))
}

func TestLoadBatchPuts_TableReaderSeesEarlierPuts(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	table := kv.ChaindataTables[0]
	c := NewCollector(t.Name(), t.TempDir(), NewSortableBuffer(BufferOptimalSize), log.New())
	defer c.Close()
	for i := range 10 {
		require.NoError(t, c.Collect(batchPutsKey(i), batchPutsKey(i*7)))
	}

	var prev []byte
	require.NoError(t, c.Load(tx, table, func(k, v []byte, current CurrentTableReader, next LoadNextFunc) error {
		if prev != nil {
			got, err := current.Get(prev)
			require.NoError(t, err)
			require.NotNil(t, got, "the pair that the previous call put must be in the table")
		}
		prev = append(prev[:0], k...)
		return next(k, k, v)
	}, TransformArgs{BatchPuts: true}))
	require.NotNil(t, prev)
}
