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

package mdbx_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

const batcherTestTable = "Table" // DupSort, see BaseCaseDB

func dumpBatcherTable(t *testing.T, tx kv.Tx, table string) (rows [][2]string) {
	t.Helper()
	c, err := tx.Cursor(table)
	require.NoError(t, err)
	defer c.Close()
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
		require.NoError(t, err)
		rows = append(rows, [2]string{string(k), string(v)})
	}
	return rows
}

func openBatcherCursor(t *testing.T, table string) (kv.RwTx, kv.RwCursor) {
	t.Helper()
	tx, err := BaseCaseDB(t).BeginRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	c, err := tx.RwCursor(table)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return tx, c
}

func newPutBatcher(t *testing.T, c kv.RwCursor) kv.PutBatcher {
	t.Helper()
	batched, ok := c.(interface{ PutBatcher() kv.PutBatcher })
	require.True(t, ok)
	return batched.PutBatcher()
}

func TestPutBatcher_SameAsPut(t *testing.T) {
	const pairs = 2500 // more than two batches

	directTx, direct := openBatcherCursor(t, batcherTestTable)
	batchedTx, batched := openBatcherCursor(t, batcherTestTable)
	batcher := newPutBatcher(t, batched)
	// One buffer for every key and one for every value: the batcher must copy the pairs that it holds.
	k, v := make([]byte, 8), make([]byte, 8)
	for i := range pairs {
		binary.BigEndian.PutUint64(k, uint64(i%700))
		binary.BigEndian.PutUint64(v, uint64(i*31%pairs))
		require.NoError(t, direct.Put(k, v))
		require.NoError(t, batcher.Put(k, v))
	}

	want := dumpBatcherTable(t, directTx, batcherTestTable)
	held := len(want) - len(dumpBatcherTable(t, batchedTx, batcherTestTable))
	require.Positive(t, held, "the batcher holds the last pairs back until Flush")
	require.Less(t, held, pairs/2, "full batches reach the table without Flush")

	require.NoError(t, batcher.Flush())
	require.Equal(t, want, dumpBatcherTable(t, batchedTx, batcherTestTable))
	require.NoError(t, batcher.Flush(), "a second Flush has nothing to write")
}

func TestPutBatcher_BigValuesFlushEarly(t *testing.T) {
	tx, c := openBatcherCursor(t, kv.Sequence)
	batcher := newPutBatcher(t, c)
	big := bytes.Repeat([]byte{1}, 100<<10)
	for i := range 4 {
		require.NoError(t, batcher.Put([]byte{byte(i)}, big))
	}
	require.NotEmpty(t, dumpBatcherTable(t, tx, kv.Sequence), "a batch is bounded by bytes too, not only by pairs")
}

func TestPutBatcher_ReusableAfterFailedFlush(t *testing.T) {
	tx, c := openBatcherCursor(t, kv.Sequence)
	batcher := newPutBatcher(t, c)
	tooLongKey := make([]byte, 100<<10)
	require.NoError(t, batcher.Put([]byte("a"), []byte("1")))
	require.NoError(t, batcher.Put(tooLongKey, []byte("2")))
	require.NoError(t, batcher.Put([]byte("c"), []byte("3")))
	require.Error(t, batcher.Flush())

	require.NoError(t, batcher.Put([]byte("d"), []byte("4")))
	require.NoError(t, batcher.Flush())
	require.Equal(t, [][2]string{{"a", "1"}, {"d", "4"}}, dumpBatcherTable(t, tx, kv.Sequence))
}

func stepValue(step uint64, payload string) []byte {
	return append(binary.BigEndian.AppendUint64(nil, ^step), payload...)
}

func newDupUpsertBatcher(t *testing.T, c kv.RwCursor) kv.PutBatcher {
	t.Helper()
	batched, ok := c.(interface {
		DupUpsertBatcher(prefixLen uint) kv.PutBatcher
	})
	require.True(t, ok)
	return batched.DupUpsertBatcher(8)
}

func TestDupUpsertBatcher(t *testing.T) {
	tx, c := openBatcherCursor(t, batcherTestTable)
	require.NoError(t, c.Put([]byte("k"), stepValue(2, "old2")))
	require.NoError(t, c.Put([]byte("k"), stepValue(5, "old5")))

	batcher := newDupUpsertBatcher(t, c)
	require.NoError(t, batcher.Put([]byte("k"), stepValue(5, "new5, longer")))
	require.NoError(t, batcher.Put([]byte("k"), stepValue(3, "new3")))
	require.NoError(t, batcher.Put([]byte("m"), stepValue(5, "new key")))
	require.NoError(t, batcher.Flush())

	require.Equal(t, [][2]string{
		{"k", string(stepValue(5, "new5, longer"))},
		{"k", string(stepValue(3, "new3"))},
		{"k", string(stepValue(2, "old2"))},
		{"m", string(stepValue(5, "new key"))},
	}, dumpBatcherTable(t, tx, batcherTestTable))
}

// TestDupUpsertBatcher_SameAsSeekAndPut compares the batcher with the loop it replaces.
func TestDupUpsertBatcher_SameAsSeekAndPut(t *testing.T) {
	const pairs = 2500
	pair := func(i int) (k, v []byte) {
		payload := bytes.Repeat([]byte{byte(i)}, 1+i*7%300)
		return binary.BigEndian.AppendUint64(nil, uint64(i%500)), stepValue(uint64(i%3+i/1000), string(payload))
	}

	loopTx, loopCursor := openBatcherCursor(t, batcherTestTable)
	loop := loopCursor.(kv.RwCursorDupSort)
	batchedTx, batched := openBatcherCursor(t, batcherTestTable)
	batcher := newDupUpsertBatcher(t, batched)
	for i := range pairs {
		k, v := pair(i)
		found, err := loop.SeekBothRange(k, v[:8])
		require.NoError(t, err)
		if len(found) == 0 || !bytes.Equal(found[:8], v[:8]) {
			require.NoError(t, loop.Put(k, v))
		} else {
			require.NoError(t, loop.PutCurrent(k, v))
		}
		require.NoError(t, batcher.Put(k, v))
	}
	require.NoError(t, batcher.Flush())
	require.Equal(t, dumpBatcherTable(t, loopTx, batcherTestTable), dumpBatcherTable(t, batchedTx, batcherTestTable))
}
