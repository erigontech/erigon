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
