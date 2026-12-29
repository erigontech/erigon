// Copyright 2022 The Erigon Authors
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

package membatchwithdb_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
)

func initializeDbNonDupSort(tb testing.TB, rwTx kv.RwTx) {
	tb.Helper()
	require.NoError(tb, rwTx.Put(kv.HeaderNumber, []byte("AAAA"), []byte("value")))
	require.NoError(tb, rwTx.Put(kv.HeaderNumber, []byte("CAAA"), []byte("value1")))
	require.NoError(tb, rwTx.Put(kv.HeaderNumber, []byte("CBAA"), []byte("value2")))
	require.NoError(tb, rwTx.Put(kv.HeaderNumber, []byte("CCAA"), []byte("value3")))
}

func TestTxNumsTruncateMemoryBatch(t *testing.T) {
	_, tx := newTestTx(t)
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()

	for block := uint64(0); block <= 3; block++ {
		require.NoError(t, rawdbv3.TxNums.Append(batch, block, block*2+1))
	}
	require.NoError(t, rawdbv3.TxNums.Truncate(batch, 2))
	require.NoError(t, rawdbv3.TxNums.Append(batch, 2, 5))
}

func TestPutAppendHas(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Append(kv.HeaderNumber, []byte("AAAA"), []byte("value1.5")))
	// MDBX's APPEND checking only keys, not values
	require.NoError(t, batch.Append(kv.HeaderNumber, []byte("AAAA"), []byte("value1.3")))

	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("AAAA"), []byte("value1.3")))
	require.NoError(t, batch.Append(kv.HeaderNumber, []byte("CBAA"), []byte("value3.5")))
	// MDBX's APPEND checking only keys, not values
	require.NoError(t, batch.Append(kv.HeaderNumber, []byte("CBAA"), []byte("value3.1")))
	require.NoError(t, batch.AppendDup(kv.HeaderNumber, []byte("CBAA"), []byte("value3.1")))
	// Pure Go backend allows out-of-order Append (no MDBX ordering check).
	require.NoError(t, batch.Append(kv.HeaderNumber, []byte("AAAA"), []byte("value1.3")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	exist, err := batch.Has(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.True(t, exist)

	val, err := batch.GetOne(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.Equal(t, val, []byte("value1.3"))

	exist, err = batch.Has(kv.HeaderNumber, []byte("KKKK"))
	require.NoError(t, err)
	require.False(t, exist)
}

func TestLastMiningDB(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BAAA"), []byte("value4")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BCAA"), []byte("value5")))

	cursor, err := batch.Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	key, value, err := cursor.Last()
	require.NoError(t, err)

	require.Equal(t, key, []byte("CCAA"))
	require.Equal(t, value, []byte("value3"))

	key, value, err = cursor.Next()
	require.NoError(t, err)
	require.Equal(t, key, []byte(nil))
	require.Equal(t, value, []byte(nil))
}

func TestLastMiningMem(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BAAA"), []byte("value4")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("DCAA"), []byte("value5")))

	cursor, err := batch.Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	key, value, err := cursor.Last()
	require.NoError(t, err)

	require.Equal(t, key, []byte("DCAA"))
	require.Equal(t, value, []byte("value5"))

	key, value, err = cursor.Next()
	require.NoError(t, err)
	require.Equal(t, key, []byte(nil))
	require.Equal(t, value, []byte(nil))
}

func TestDeleteMining(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BAAA"), []byte("value4")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("DCAA"), []byte("value5")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("FCAA"), []byte("value5")))

	require.NoError(t, batch.Delete(kv.HeaderNumber, []byte("BAAA")))
	require.NoError(t, batch.Delete(kv.HeaderNumber, []byte("CBAA")))

	cursor, err := batch.Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	key, value, err := cursor.SeekExact([]byte("BAAA"))
	require.NoError(t, err)
	require.Equal(t, key, []byte(nil))
	require.Equal(t, value, []byte(nil))

	key, value, err = cursor.SeekExact([]byte("CBAA"))
	require.NoError(t, err)
	require.Equal(t, key, []byte(nil))
	require.Equal(t, value, []byte(nil))
}

func TestFlush(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BAAA"), []byte("value4")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("AAAA"), []byte("value5")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("FCAA"), []byte("value5")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	value, err := rwTx.GetOne(kv.HeaderNumber, []byte("BAAA"))
	require.NoError(t, err)
	require.Equal(t, value, []byte("value4"))

	value, err = rwTx.GetOne(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.Equal(t, value, []byte("value5"))
}

func TestFlushDeletionMarkers(t *testing.T) {
	for _, useDiff := range []bool{false, true} {
		t.Run(fmt.Sprintf("diff=%t", useDiff), func(t *testing.T) {
			_, tx := newTestTx(t)
			require.NoError(t, tx.Put(kv.HeaderNumber, []byte("deleted"), []byte("old")))
			require.NoError(t, tx.Put(kv.HeaderNumber, []byte("kept"), []byte("old")))
			require.NoError(t, tx.Put(kv.Headers, []byte("cleared"), []byte("old")))
			batch, err := membatchwithdb.NewMemoryBatch(tx)
			require.NoError(t, err)
			defer batch.Close()
			require.NoError(t, batch.Delete(kv.HeaderNumber, []byte("deleted")))
			require.NoError(t, batch.ClearTable(kv.Headers))
			require.NoError(t, batch.Put(kv.Headers, []byte("written"), []byte("new")))
			if useDiff {
				diff, err := batch.Diff()
				require.NoError(t, err)
				require.NoError(t, diff.Flush(tx))
			} else {
				require.NoError(t, batch.Flush(t.Context(), tx))
			}
			for _, row := range []struct {
				table, key string
				value      []byte
			}{
				{kv.HeaderNumber, "deleted", nil},
				{kv.HeaderNumber, "kept", []byte("old")},
				{kv.Headers, "cleared", nil},
				{kv.Headers, "written", []byte("new")},
			} {
				got, err := tx.GetOne(row.table, []byte(row.key))
				require.NoError(t, err)
				require.Equal(t, row.value, got, "%s/%s", row.table, row.key)
			}
		})
	}
}

type deleteErrorTx struct {
	kv.RwTx
	err error
}

func (tx deleteErrorTx) Delete(string, []byte) error { return tx.err }

func TestFlushPropagatesDeleteError(t *testing.T) {
	_, tx := newTestTx(t)
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Delete(kv.HeaderNumber, []byte("deleted")))
	want := errors.New("delete failed")
	require.ErrorIs(t, batch.Flush(t.Context(), deleteErrorTx{RwTx: tx, err: want}), want)
}

func TestFlushCancelledBeforeDeletion(t *testing.T) {
	_, tx := newTestTx(t)
	key, value := []byte("deleted"), []byte("value")
	require.NoError(t, tx.Put(kv.HeaderNumber, key, value))
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Delete(kv.HeaderNumber, key))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, batch.Flush(ctx, tx), context.Canceled)
	got, err := tx.GetOne(kv.HeaderNumber, key)
	require.NoError(t, err)
	require.Equal(t, value, got)
}

// TestFlushAppendPath exercises the Append fast-path used when all in-memory
// keys are strictly greater than the destination's existing max. This is the
// common shape for canonical FCU advance.
func TestFlushAppendPath(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx) // seeds AAAA..CCAA
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	// All keys strictly greater than CCAA → Append path.
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("DAAA"), []byte("v-d")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("EAAA"), []byte("v-e")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("FAAA"), []byte("v-f")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	for k, want := range map[string]string{"DAAA": "v-d", "EAAA": "v-e", "FAAA": "v-f"} {
		v, err := rwTx.GetOne(kv.HeaderNumber, []byte(k))
		require.NoError(t, err)
		require.Equal(t, want, string(v))
	}
	// Pre-existing rows must be intact.
	v, err := rwTx.GetOne(kv.HeaderNumber, []byte("CCAA"))
	require.NoError(t, err)
	require.Equal(t, "value3", string(v))
}

// TestFlushEmptyDestinationPlain exercises the Append fast-path for a plain
// table when the destination has no existing keys.
func TestFlushEmptyDestinationPlain(t *testing.T) {
	_, rwTx := newTestTx(t)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("AAAA"), []byte("v1")))
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("BBBB"), []byte("v2")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	v, err := rwTx.GetOne(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.Equal(t, "v1", string(v))
	v, err = rwTx.GetOne(kv.HeaderNumber, []byte("BBBB"))
	require.NoError(t, err)
	require.Equal(t, "v2", string(v))
}

// TestFlushDupsortNonEmptyDestination exercises the Put fallback for a pure
// DupSort table when the destination already has entries. flushDupsortBucket
// conservatively uses Put for every dup in this case rather than reasoning
// about AppendDup's per-key value-ordering precondition.
func TestFlushDupsortNonEmptyDestination(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbDupSort(t, rwTx) // seeds key1=(1.1, 1.3), key3=(3.1, 3.3)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("key2"), []byte("value2.1")))
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("key2"), []byte("value2.2")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	c, err := rwTx.CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer c.Close()
	var pairs []string
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
		require.NoError(t, err)
		pairs = append(pairs, string(k)+"="+string(v))
	}
	require.Equal(t, []string{
		"key1=value1.1", "key1=value1.3",
		"key2=value2.1", "key2=value2.2",
		"key3=value3.1", "key3=value3.3",
	}, pairs)
}

// TestFlushEmptyDestinationDupsort exercises the AppendDup fast-path for a
// pure DupSort table when the destination has no existing keys. The batch
// writes multiple values per key so the dup handling is actually exercised.
func TestFlushEmptyDestinationDupsort(t *testing.T) {
	_, rwTx := newTestTx(t)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("k1"), []byte("v1a")))
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("k1"), []byte("v1b")))
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("k2"), []byte("v2a")))

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	c, err := rwTx.CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer c.Close()
	var pairs []string
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
		require.NoError(t, err)
		pairs = append(pairs, string(k)+"="+string(v))
	}
	require.Equal(t, []string{"k1=v1a", "k1=v1b", "k2=v2a"}, pairs)
}

func TestForEach(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("FCAA"), []byte("value5")))
	require.NoError(t, batch.Flush(t.Context(), rwTx))

	var keys []string
	var values []string
	err = batch.ForEach(kv.HeaderNumber, []byte("XYAZ"), func(k, v []byte) error {
		keys = append(keys, string(k))
		values = append(values, string(v))
		return nil
	})
	require.NoError(t, err)
	require.Nil(t, keys)
	require.Nil(t, values)

	err = batch.ForEach(kv.HeaderNumber, []byte("CC"), func(k, v []byte) error {
		keys = append(keys, string(k))
		values = append(values, string(v))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"CCAA", "FCAA"}, keys)
	require.Equal(t, []string{"value3", "value5"}, values)

	var keys1 []string
	var values1 []string

	err = batch.ForEach(kv.HeaderNumber, []byte("A"), func(k, v []byte) error {
		keys1 = append(keys1, string(k))
		values1 = append(values1, string(v))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"AAAA", "CAAA", "CBAA", "CCAA", "FCAA"}, keys1)
	require.Equal(t, []string{"value", "value1", "value2", "value3", "value5"}, values1)
}

func newTestTx(tb testing.TB) (kv.TemporalRwDB, kv.TemporalRwTx) {
	tb.Helper()
	dirs := datadir.New(tb.TempDir())
	stepSize := uint64(16)
	db := temporaltest.NewTestDB(tb, dirs, temporaltest.WithStepSize(stepSize))
	tx, err := db.BeginTemporalRw(tb.Context()) //nolint:gocritic
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(tx.Rollback)
	return db, tx
}

func TestPrefix(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	kvs1, err := rwTx.Prefix(kv.HeaderNumber, []byte("AB"))
	require.NoError(t, err)
	defer kvs1.Close()
	require.False(t, kvs1.HasNext())

	var keys1 []string
	var values1 []string
	kvs2, err := rwTx.Prefix(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	defer kvs2.Close()
	for kvs2.HasNext() {
		k1, v1, err := kvs2.Next()
		require.NoError(t, err)
		keys1 = append(keys1, string(k1))
		values1 = append(values1, string(v1))
	}
	require.Equal(t, []string{"AAAA"}, keys1)
	require.Equal(t, []string{"value"}, values1)

	var keys []string
	var values []string
	kvs3, err := rwTx.Prefix(kv.HeaderNumber, []byte("C"))
	require.NoError(t, err)
	defer kvs3.Close()
	for kvs3.HasNext() {
		k1, v1, err := kvs3.Next()
		require.NoError(t, err)
		keys = append(keys, string(k1))
		values = append(values, string(v1))
	}
	require.Equal(t, []string{"CAAA", "CBAA", "CCAA"}, keys)
	require.Equal(t, []string{"value1", "value2", "value3"}, values)
}

func TestForAmount(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	var keys []string
	var values []string
	err = batch.ForAmount(kv.HeaderNumber, []byte("C"), uint32(3), func(k, v []byte) error {
		keys = append(keys, string(k))
		values = append(values, string(v))
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []string{"CAAA", "CBAA", "CCAA"}, keys)
	require.Equal(t, []string{"value1", "value2", "value3"}, values)

	var keys1 []string
	var values1 []string
	err = batch.ForAmount(kv.HeaderNumber, []byte("C"), uint32(10), func(k, v []byte) error {
		keys1 = append(keys1, string(k))
		values1 = append(values1, string(v))
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []string{"CAAA", "CBAA", "CCAA"}, keys1)
	require.Equal(t, []string{"value1", "value2", "value3"}, values1)
}

func TestGetOneAfterClearBucket(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	err = batch.ClearTable(kv.HeaderNumber)
	require.NoError(t, err)

	val, err := batch.GetOne(kv.HeaderNumber, []byte("A"))
	require.NoError(t, err)
	require.Nil(t, val)

	val, err = batch.GetOne(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.Nil(t, val)
}

func TestSeekExactAfterClearBucket(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	err = batch.ClearTable(kv.HeaderNumber)
	require.NoError(t, err)

	cursor, err := batch.RwCursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	key, val, err := cursor.SeekExact([]byte("AAAA"))
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, val)

	err = cursor.Put([]byte("AAAA"), []byte("valueX"))
	require.NoError(t, err)

	key, val, err = cursor.SeekExact([]byte("AAAA"))
	require.NoError(t, err)
	assert.Equal(t, []byte("AAAA"), key)
	assert.Equal(t, []byte("valueX"), val)

	key, val, err = cursor.SeekExact([]byte("BBBB"))
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, val)
}

func TestDeleteCurrentAfterClearTable(t *testing.T) {
	for _, tc := range []struct{ table, nextKey string }{
		{kv.HeaderNumber, "C"},
		{kv.TblAccountHistoryVals, "B"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			_, tx := newTestTx(t)
			require.NoError(t, tx.Put(tc.table, []byte("A"), []byte("1")))
			batch, err := membatchwithdb.NewMemoryBatch(tx)
			require.NoError(t, err)
			defer batch.Close()
			c, err := batch.RwCursor(tc.table)
			require.NoError(t, err)
			defer c.Close()
			k, _, err := c.SeekExact([]byte("A"))
			require.NoError(t, err)
			require.Equal(t, "A", string(k))

			require.NoError(t, batch.ClearTable(tc.table))
			require.NoError(t, batch.Put(tc.table, []byte("A"), []byte("1")))
			require.NoError(t, batch.Put(tc.table, []byte("B"), []byte("2")))
			require.NoError(t, batch.Put(tc.table, []byte(tc.nextKey), []byte("3")))
			k, v, err := c.SeekExact([]byte("B"))
			require.NoError(t, err)
			require.Equal(t, "B", string(k))
			require.Equal(t, "2", string(v))
			require.NoError(t, c.DeleteCurrent())

			want := []string{"A=1", tc.nextKey + "=3"}
			require.Equal(t, want, tableRows(t, batch, tc.table))
			require.NoError(t, batch.Flush(t.Context(), tx))
			require.Equal(t, want, tableRows(t, tx, tc.table))
		})
	}
}

func TestDeleteCurrentOnCursorStaleByClearTable(t *testing.T) {
	for _, table := range []string{kv.HeaderNumber, kv.TblAccountHistoryVals} {
		for _, origin := range []string{"db", "batch"} {
			t.Run(table+"/"+origin, func(t *testing.T) {
				_, tx := newTestTx(t)
				if origin == "db" {
					require.NoError(t, tx.Put(table, []byte("A"), []byte("1")))
				}
				batch, err := membatchwithdb.NewMemoryBatch(tx)
				require.NoError(t, err)
				defer batch.Close()
				if origin == "batch" {
					require.NoError(t, batch.Put(table, []byte("A"), []byte("1")))
				}
				c, err := batch.RwCursor(table)
				require.NoError(t, err)
				defer c.Close()
				k, _, err := c.SeekExact([]byte("A"))
				require.NoError(t, err)
				require.Equal(t, "A", string(k))

				require.NoError(t, batch.ClearTable(table))
				require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
				require.NoError(t, c.DeleteCurrent())

				require.Equal(t, []string{"B=2"}, tableRows(t, batch, table))
			})
		}
	}
}

func TestDeleteCurrentOnCursorStaleBySecondClearTable(t *testing.T) {
	for _, table := range []string{kv.HeaderNumber, kv.TblAccountHistoryVals} {
		t.Run(table, func(t *testing.T) {
			_, tx := newTestTx(t)
			batch, err := membatchwithdb.NewMemoryBatch(tx)
			require.NoError(t, err)
			defer batch.Close()
			c, err := batch.RwCursor(table)
			require.NoError(t, err)
			defer c.Close()

			require.NoError(t, batch.ClearTable(table))
			require.NoError(t, batch.Put(table, []byte("A"), []byte("1")))
			k, _, err := c.SeekExact([]byte("A"))
			require.NoError(t, err)
			require.Equal(t, "A", string(k))

			require.NoError(t, batch.ClearTable(table))
			require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
			require.NoError(t, c.DeleteCurrent())

			require.Equal(t, []string{"B=2"}, tableRows(t, batch, table))
		})
	}
}

func TestClearedTableInvalidatesDupSortPosition(t *testing.T) {
	const table = kv.TblAccountHistoryVals
	for _, op := range []string{"next_dup", "delete_duplicates", "current", "reinsert"} {
		t.Run(op, func(t *testing.T) {
			_, tx := newTestTx(t)
			batch, err := membatchwithdb.NewMemoryBatch(tx)
			require.NoError(t, err)
			defer batch.Close()
			require.NoError(t, batch.Put(table, []byte("A"), []byte("1")))
			c, err := batch.RwCursorDupSort(table)
			require.NoError(t, err)
			defer c.Close()
			k, _, err := c.SeekExact([]byte("A"))
			require.NoError(t, err)
			require.Equal(t, "A", string(k))

			require.NoError(t, batch.ClearTable(table))
			require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
			switch op {
			case "next_dup":
				k, _, err := c.NextDup()
				require.NoError(t, err)
				require.Nil(t, k)
				require.NoError(t, c.DeleteCurrent())
			case "delete_duplicates":
				require.NoError(t, c.DeleteCurrentDuplicates())
			case "current":
				k, _, err := c.Current()
				require.NoError(t, err)
				require.Nil(t, k)
			case "reinsert":
				require.NoError(t, batch.Put(table, []byte("A"), []byte("1")))
				require.NoError(t, c.DeleteCurrentDuplicates())
				require.Equal(t, []string{"A=1", "B=2"}, tableRows(t, batch, table))
				return
			}
			require.Equal(t, []string{"B=2"}, tableRows(t, batch, table))
		})
	}
}

func TestFirstAfterClearBucket(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	err = batch.ClearTable(kv.HeaderNumber)
	require.NoError(t, err)

	err = batch.Put(kv.HeaderNumber, []byte("BBBB"), []byte("value5"))
	require.NoError(t, err)

	cursor, err := batch.Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	key, val, err := cursor.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("BBBB"), key)
	assert.Equal(t, []byte("value5"), val)

	key, val, err = cursor.Next()
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, val)
}

func TestIncReadSequence(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbNonDupSort(t, rwTx)
	require.NoError(t, rwTx.ResetSequence(kv.HeaderNumber, 7))

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	previous, err := batch.IncrementSequence(kv.HeaderNumber, uint64(12))
	require.NoError(t, err)
	require.Equal(t, uint64(7), previous)

	val, err := batch.ReadSequence(kv.HeaderNumber)
	require.NoError(t, err)
	require.Equal(t, uint64(19), val)

	require.NoError(t, batch.Flush(t.Context(), rwTx))
	val, err = rwTx.ReadSequence(kv.HeaderNumber)
	require.NoError(t, err)
	require.Equal(t, uint64(19), val, "an explicitly changed sequence must be flushed")
}

func TestMemoryMutationUntouchedSequenceFollowsUpdatedTransaction(t *testing.T) {
	db, seedTx := newTestTx(t)
	ctx := t.Context()

	_, err := rawdb.IncrementStateVersion(seedTx)
	require.NoError(t, err)
	require.NoError(t, seedTx.Commit())

	initialTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer initialTx.Rollback()
	batch, err := membatchwithdb.NewMemoryBatch(initialTx)
	require.NoError(t, err)
	defer batch.Close()

	advanceTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer advanceTx.Rollback()
	_, err = rawdb.IncrementStateVersion(advanceTx)
	require.NoError(t, err)
	wantVersion, err := rawdb.GetStateVersion(advanceTx)
	require.NoError(t, err)
	require.NoError(t, advanceTx.Commit())

	latestTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer latestTx.Rollback()
	batch.UpdateTxn(latestTx)

	gotVersion, err := rawdb.GetStateVersion(batch)
	require.NoError(t, err)
	require.Equal(t, wantVersion, gotVersion)
}

type nonTemporalTx struct{ kv.Tx }

func TestMemoryMutationReadViewUsesPlainTx(t *testing.T) {
	_, rwTx := newTestTx(t)
	require.NoError(t, rwTx.ResetSequence(kv.HeaderNumber, 7))
	require.NoError(t, rwTx.Put(kv.HeaderNumber, []byte("key"), []byte("value")))

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	view := batch.NewReadView(nonTemporalTx{Tx: rwTx})
	gotSequence, err := view.ReadSequence(kv.HeaderNumber)
	require.NoError(t, err)
	require.Equal(t, uint64(7), gotSequence)
	gotValue, err := view.GetOne(kv.HeaderNumber, []byte("key"))
	require.NoError(t, err)
	require.Equal(t, []byte("value"), gotValue)
}

func TestMemoryMutationReadViewRollbackDoesNotCloseOverlay(t *testing.T) {
	_, rwTx := newTestTx(t)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("key"), []byte("value")))

	for name, view := range map[string]kv.Tx{
		"read view":          batch.NewReadView(nonTemporalTx{Tx: rwTx}),
		"temporal read view": batch.NewTemporalReadView(rwTx),
	} {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, view.Rollback)
			got, err := batch.GetOne(kv.HeaderNumber, []byte("key"))
			require.NoError(t, err)
			require.Equal(t, []byte("value"), got)
		})
	}
}

func TestMemoryMutationDetachedReadViewUsesPlainTx(t *testing.T) {
	_, rwTx := newTestTx(t)
	require.NoError(t, rwTx.ResetSequence(kv.HeaderNumber, 7))
	require.NoError(t, rwTx.Put(kv.HeaderNumber, []byte("key"), []byte("value")))

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NotNil(t, batch.DetachDB())

	view := batch.NewReadView(nonTemporalTx{Tx: rwTx})
	gotSequence, err := view.ReadSequence(kv.HeaderNumber)
	require.NoError(t, err)
	require.Equal(t, uint64(7), gotSequence)
	gotValue, err := view.GetOne(kv.HeaderNumber, []byte("key"))
	require.NoError(t, err)
	require.Equal(t, []byte("value"), gotValue)
}

func TestMemoryMutationDetachedSequenceAccessRequiresReadView(t *testing.T) {
	_, rwTx := newTestTx(t)
	require.NoError(t, rwTx.ResetSequence(kv.HeaderNumber, 7))

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.ResetSequence(kv.EthTx, 9))
	require.NotNil(t, batch.DetachDB())

	_, err = batch.ReadSequence(kv.HeaderNumber)
	require.ErrorContains(t, err, "no backing transaction")
	_, err = batch.IncrementSequence(kv.HeaderNumber, 1)
	require.ErrorContains(t, err, "no backing transaction")
	previous, err := batch.IncrementSequence(kv.EthTx, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(9), previous, "an explicitly written sequence needs no backing transaction")

	view := batch.NewReadView(nonTemporalTx{Tx: rwTx})
	got, err := view.ReadSequence(kv.HeaderNumber)
	require.NoError(t, err)
	require.Equal(t, uint64(7), got, "a failed increment must not create a zero-based sequence")
}

func TestMemoryMutationFlushDoesNotOverwriteUnchangedStateVersion(t *testing.T) {
	db, seedTx := newTestTx(t)
	ctx := t.Context()

	_, err := rawdb.IncrementStateVersion(seedTx)
	require.NoError(t, err)
	require.NoError(t, seedTx.Commit())

	snapshotTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer snapshotTx.Rollback()
	batch, err := membatchwithdb.NewMemoryBatch(snapshotTx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("overlay-key"), []byte("overlay-value")))

	advanceTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer advanceTx.Rollback()
	_, err = rawdb.IncrementStateVersion(advanceTx)
	require.NoError(t, err)
	wantVersion, err := rawdb.GetStateVersion(advanceTx)
	require.NoError(t, err)
	require.NoError(t, advanceTx.Commit())

	flushTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer flushTx.Rollback()
	require.NoError(t, batch.Flush(ctx, flushTx))
	require.NoError(t, flushTx.Commit())

	checkTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer checkTx.Rollback()
	gotVersion, err := rawdb.GetStateVersion(checkTx)
	require.NoError(t, err)
	require.Equal(t, wantVersion, gotVersion,
		"flushing an overlay must not replay the state-version value copied from its older snapshot")
	overlayValue, err := checkTx.GetOne(kv.HeaderNumber, []byte("overlay-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("overlay-value"), overlayValue,
		"the overlay's explicit table writes must still be flushed")
}

func initializeDbDupSort(tb testing.TB, rwTx kv.RwTx) {
	tb.Helper()
	require.NoError(tb, rwTx.Put(kv.TblAccountVals, []byte("key1"), []byte("value1.1")))
	require.NoError(tb, rwTx.Put(kv.TblAccountVals, []byte("key3"), []byte("value3.1")))
	require.NoError(tb, rwTx.Put(kv.TblAccountVals, []byte("key1"), []byte("value1.3")))
	require.NoError(tb, rwTx.Put(kv.TblAccountVals, []byte("key3"), []byte("value3.3")))
}

func TestNext(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("key1"), []byte("value1.2")))

	cursor, err := batch.CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer cursor.Close()

	k, v, err := cursor.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("value1.1"), v)

	k, v, err = cursor.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("value1.2"), v)

	k, v, err = cursor.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("value1.3"), v)

	k, v, err = cursor.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("key3"), k)
	assert.Equal(t, []byte("value3.1"), v)

	k, v, err = cursor.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("key3"), k)
	assert.Equal(t, []byte("value3.3"), v)

	k, v, err = cursor.Next()
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)
}

func TestNextNoDup(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("key2"), []byte("value2.1")))
	require.NoError(t, batch.Put(kv.TblAccountVals, []byte("key2"), []byte("value2.2")))

	cursor, err := batch.CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer cursor.Close()

	k, _, err := cursor.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)

	k, _, err = cursor.NextNoDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("key2"), k)

	k, _, err = cursor.NextNoDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("key3"), k)
}

func TestDeleteCurrentDuplicates(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbDupSort(t, rwTx)

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	cursor, err := batch.RwCursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer cursor.Close()

	require.NoError(t, cursor.Put([]byte("key3"), []byte("value3.2")))

	key, _, err := cursor.SeekExact([]byte("key3"))
	require.NoError(t, err)
	require.Equal(t, []byte("key3"), key)

	require.NoError(t, cursor.DeleteCurrentDuplicates())

	require.NoError(t, batch.Flush(t.Context(), rwTx))

	var keys []string
	var values []string
	err = rwTx.ForEach(kv.TblAccountVals, nil, func(k, v []byte) error {
		keys = append(keys, string(k))
		values = append(values, string(v))
		return nil
	})
	require.NoError(t, err)

	require.Equal(t, []string{"key1", "key1"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3"}, values)
}

func TestDeleteRange(t *testing.T) {
	for _, table := range []string{kv.HeaderNumber, kv.TblAccountVals} { // plain and DupSort
		for _, r := range []struct{ from, to []byte }{
			{[]byte("b"), []byte("d")}, {nil, []byte("c")}, {[]byte("c"), nil}, {nil, nil}, {[]byte("d"), []byte("b")}, {[]byte("x"), nil},
		} {
			t.Run(fmt.Sprintf("%s/%s-%s", table, r.from, r.to), func(t *testing.T) {
				_, rwTx := newTestTx(t)
				put := func(tx kv.RwTx, keys, val string) {
					for _, k := range keys {
						require.NoError(t, tx.Put(table, []byte(string(k)), []byte(val)))
					}
				}
				rows := func(tx kv.Tx) (res []string) {
					require.NoError(t, tx.ForEach(table, nil, func(k, v []byte) error {
						res = append(res, string(k)+"="+string(v))
						return nil
					}))
					return res
				}
				put(rwTx, "abde", "value1.1")
				batch, err := membatchwithdb.NewMemoryBatch(rwTx)
				require.NoError(t, err)
				defer batch.Close()
				put(batch, "bc", "value2.2")

				_, mdbxTx := newTestTx(t)
				put(mdbxTx, "abde", "value1.1")
				put(mdbxTx, "bc", "value2.2")
				want, err := mdbxTx.DeleteRange(table, r.from, r.to)
				require.NoError(t, err)

				deleted, err := batch.DeleteRange(table, r.from, r.to)
				require.NoError(t, err)
				require.Equal(t, want, deleted)
				require.Equal(t, rows(mdbxTx), rows(batch))
				require.NoError(t, batch.Flush(t.Context(), rwTx))
				require.Equal(t, rows(mdbxTx), rows(rwTx))
			})
		}
	}
}

// nextErrorTx has cursors that fail on Next.
type nextErrorTx struct {
	kv.TemporalTx
	err error
}

type nextErrorCursor struct {
	kv.CursorDupSort
	err error
}

func (tx nextErrorTx) CursorDupSort(table string) (kv.CursorDupSort, error) {
	c, err := tx.TemporalTx.CursorDupSort(table) //nolint:gocritic
	return nextErrorCursor{c, tx.err}, err
}

func (c nextErrorCursor) Next() ([]byte, []byte, error) { return nil, nil, c.err }

func TestDeleteRangeCursorError(t *testing.T) {
	_, tx := newTestTx(t)
	initializeDbNonDupSort(t, tx)
	want := errors.New("next failed")
	batch, err := membatchwithdb.NewMemoryBatch(nextErrorTx{tx, want})
	require.NoError(t, err)
	defer batch.Close()

	_, err = batch.DeleteRange(kv.HeaderNumber, nil, nil)
	require.ErrorIs(t, err, want)
	v, err := batch.GetOne(kv.HeaderNumber, []byte("AAAA"))
	require.NoError(t, err)
	require.Equal(t, "value", string(v))
}

func TestSeekBothRange(t *testing.T) {
	_, rwTx := newTestTx(t)

	require.NoError(t, rwTx.Put(kv.TblAccountVals, []byte("key1"), []byte("value1.1")))
	require.NoError(t, rwTx.Put(kv.TblAccountVals, []byte("key3"), []byte("value3.3")))

	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	cursor, err := batch.RwCursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer cursor.Close()

	require.NoError(t, cursor.Put([]byte("key3"), []byte("value3.1")))
	require.NoError(t, cursor.Put([]byte("key1"), []byte("value1.3")))

	v, err := cursor.SeekBothRange([]byte("key2"), []byte("value1.2"))
	require.NoError(t, err)
	// SeekBothRange does exact match of the key, but range match of the value, so we get nil here
	require.Nil(t, v)

	v, err = cursor.SeekBothRange([]byte("key3"), []byte("value3.2"))
	require.NoError(t, err)
	require.Equal(t, "value3.3", string(v))
}

func initializeDbHeaders(tb testing.TB, rwTx kv.RwTx) {
	tb.Helper()
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("A"), []byte("0")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("A..........................._______________________________A"), []byte("1")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("A..........................._______________________________C"), []byte("2")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("B"), []byte("8")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("C"), []byte("9")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("D..........................._______________________________A"), []byte("3")))
	require.NoError(tb, rwTx.Put(kv.Headers, []byte("D..........................._______________________________C"), []byte("4")))
}

func TestGetOne(t *testing.T) {
	_, rwTx := newTestTx(t)

	initializeDbHeaders(t, rwTx)

	require.NoError(t, rwTx.Put(kv.Headers, []byte("A..........................."), []byte("?")))

	require.NoError(t, rwTx.Delete(kv.Headers, []byte("A..........................._______________________________A")))
	require.NoError(t, rwTx.Put(kv.Headers, []byte("B"), []byte("7")))
	require.NoError(t, rwTx.Delete(kv.Headers, []byte("C")))
	require.NoError(t, rwTx.Put(kv.Headers, []byte("D..........................._______________________________C"), []byte("6")))
	require.NoError(t, rwTx.Put(kv.Headers, []byte("D..........................._______________________________E"), []byte("5")))

	v, err := rwTx.GetOne(kv.Headers, []byte("A"))
	require.NoError(t, err)
	assert.Equal(t, []byte("0"), v)

	v, err = rwTx.GetOne(kv.Headers, []byte("A..........................._______________________________C"))
	require.NoError(t, err)
	assert.Equal(t, []byte("2"), v)

	v, err = rwTx.GetOne(kv.Headers, []byte("B"))
	require.NoError(t, err)
	assert.Equal(t, []byte("7"), v)

	v, err = rwTx.GetOne(kv.Headers, []byte("D..........................._______________________________A"))
	require.NoError(t, err)
	assert.Equal(t, []byte("3"), v)

	v, err = rwTx.GetOne(kv.Headers, []byte("D..........................._______________________________C"))
	require.NoError(t, err)
	assert.Equal(t, []byte("6"), v)

	v, err = rwTx.GetOne(kv.Headers, []byte("D..........................._______________________________E"))
	require.NoError(t, err)
	assert.Equal(t, []byte("5"), v)
}

// TestMemoryMutationConcurrentReadWrite verifies that concurrent OverlayReadView
// reads and Put writes on a MemoryMutation don't race. This simulates the Engine
// API pattern where getters (getQuickPayloadStatusIfPossible) read via ReadViews
// concurrently while InsertBlocks writes to the overlay.
func TestMemoryMutationConcurrentReadWrite(t *testing.T) {
	db, rwTx := newTestTx(t)

	// Pre-populate DB with some data.
	require.NoError(t, rwTx.Put(kv.HeaderNumber, []byte("existing-key"), []byte("db-value")))
	require.NoError(t, rwTx.Commit())

	// Open a fresh RO tx as the overlay's backing tx (simulates InsertBlocks).
	roTx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()

	batch, err := membatchwithdb.NewMemoryBatch(roTx.(kv.TemporalTx))
	require.NoError(t, err)
	defer batch.Close()

	// Put some initial values into the overlay.
	require.NoError(t, batch.Put(kv.HeaderNumber, []byte("overlay-key"), []byte("overlay-value")))

	var wg sync.WaitGroup
	const readers = 4
	const iterations = 500

	// Concurrent readers — simulate engine server getters using OverlayReadView.
	// Each reader opens its own RO tx (just like the real getters do).
	for readerID := range readers {
		wg.Go(func() {
			readerTx, err := db.BeginRo(t.Context())
			if err != nil {
				t.Errorf("reader %d: BeginRo: %v", readerID, err)
				return
			}
			defer readerTx.Rollback()

			view := batch.NewReadView(readerTx)

			for i := range iterations {
				_ = i
				// Read from overlay mem layer.
				v, err := view.GetOne(kv.HeaderNumber, []byte("overlay-key"))
				if err != nil {
					t.Errorf("reader %d: GetOne overlay-key: %v", readerID, err)
					return
				}
				if v != nil && string(v) != "overlay-value" {
					_ = v
				}

				// Read from DB fallback (via reader's own tx).
				v, err = view.GetOne(kv.HeaderNumber, []byte("existing-key"))
				if err != nil {
					t.Errorf("reader %d: GetOne existing-key: %v", readerID, err)
					return
				}
				if v != nil && string(v) != "db-value" {
					_ = v
				}

				// Has check.
				_, err = view.Has(kv.HeaderNumber, []byte("overlay-key"))
				if err != nil {
					t.Errorf("reader %d: Has: %v", readerID, err)
					return
				}
			}
		})
	}

	// Concurrent writer — simulate InsertBlocks writing to the overlay.
	wg.Go(func() {
		for i := range iterations {
			key := fmt.Appendf(nil, "write-key-%04d", i)
			val := fmt.Appendf(nil, "write-val-%04d", i)
			if err := batch.Put(kv.HeaderNumber, key, val); err != nil {
				t.Errorf("writer: Put: %v", err)
				return
			}
		}
	})

	wg.Wait()

	// Verify writes landed (using single-threaded GetOne on the batch directly).
	v, err := batch.GetOne(kv.HeaderNumber, []byte("write-key-0499"))
	require.NoError(t, err)
	assert.Equal(t, []byte("write-val-0499"), v)
}

func TestMemoryMutationReadViewCursorObservesNewMarkers(t *testing.T) {
	for _, operation := range []string{"delete", "clear", "delete duplicate"} {
		t.Run(operation, func(t *testing.T) {
			_, rwTx := newTestTx(t)
			table := kv.HeaderNumber
			if operation == "delete duplicate" {
				table = kv.TblAccountVals
			}
			key, value := []byte("key"), []byte("value")
			require.NoError(t, rwTx.Put(table, key, value))
			batch, err := membatchwithdb.NewMemoryBatch(rwTx)
			require.NoError(t, err)
			defer batch.Close()
			require.NoError(t, batch.Delete(kv.MaxTxNum, []byte("absent")))
			reader, err := batch.NewReadView(rwTx).Cursor(table)
			require.NoError(t, err)
			defer reader.Close()
			_, got, err := reader.SeekExact(key)
			require.NoError(t, err)
			require.Equal(t, value, got)

			switch operation {
			case "delete":
				require.NoError(t, batch.Delete(table, key))
			case "clear":
				require.NoError(t, batch.ClearTable(table))
			case "delete duplicate":
				writer, err := batch.RwCursorDupSort(table)
				require.NoError(t, err)
				defer writer.Close()
				require.NoError(t, writer.DeleteExact(key, value))
			}
			_, got, err = reader.SeekExact(key)
			require.NoError(t, err)
			require.Nil(t, got)
		})
	}
}

// TestMemoryMutationConcurrentDeleteAndRead verifies that concurrent Delete
// and OverlayReadView reads don't race.
func TestMemoryMutationConcurrentDeleteAndRead(t *testing.T) {
	db, rwTx := newTestTx(t)

	// Pre-populate DB.
	for i := range 100 {
		key := fmt.Appendf(nil, "key-%03d", i)
		require.NoError(t, rwTx.Put(kv.HeaderNumber, key, []byte("db-val")))
	}
	require.NoError(t, rwTx.Commit())

	roTx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()

	batch, err := membatchwithdb.NewMemoryBatch(roTx.(kv.TemporalTx))
	require.NoError(t, err)
	defer batch.Close()

	var wg sync.WaitGroup

	// Reader goroutine using OverlayReadView with its own tx.
	wg.Go(func() {
		readerTx, err := db.BeginRo(t.Context())
		if err != nil {
			t.Errorf("reader: BeginRo: %v", err)
			return
		}
		defer readerTx.Rollback()
		view := batch.NewReadView(readerTx)
		for i := range 100 {
			key := fmt.Appendf(nil, "key-%03d", i)
			_, _ = view.GetOne(kv.HeaderNumber, key)
			_, _ = view.Has(kv.HeaderNumber, key)
			if err := view.ForAmount(kv.HeaderNumber, nil, 100, func(k, v []byte) error { return nil }); err != nil {
				t.Errorf("reader: ForAmount: %v", err)
				return
			}
		}
	})

	// Deleter goroutine.
	wg.Go(func() {
		for i := range 100 {
			key := fmt.Appendf(nil, "key-%03d", i)
			_ = batch.Delete(kv.HeaderNumber, key)
		}
	})

	wg.Wait()
}

func TestMemoryMutationConcurrentClearAndCursorRead(t *testing.T) {
	_, rwTx := newTestTx(t)
	initializeDbNonDupSort(t, rwTx)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	cursor, err := batch.NewReadView(rwTx).Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer cursor.Close()

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		for range 500 {
			if err := batch.ClearTable(kv.HeaderNumber); err != nil {
				t.Errorf("writer: ClearTable: %v", err)
				return
			}
		}
	})
	for range 500 {
		_, _, err := cursor.Seek(nil)
		require.NoError(t, err)
	}
}

func TestMemoryMutationConcurrentMarkersInOtherTables(t *testing.T) {
	_, tx := newTestTx(t)
	key, value := []byte("key"), []byte("value")
	require.NoError(t, tx.Put(kv.HeaderNumber, key, value))
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	reader, err := batch.NewReadView(tx).Cursor(kv.HeaderNumber)
	require.NoError(t, err)
	defer reader.Close()

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		for _, table := range kv.ChaindataTables {
			if table == kv.HeaderNumber {
				continue
			}
			if err := batch.Delete(table, key); err != nil {
				t.Errorf("writer: Delete: %v", err)
				return
			}
		}
	})
	for range 1000 {
		_, got, err := reader.SeekExact(key)
		require.NoError(t, err)
		require.Equal(t, value, got)
	}
}

func TestMemoryMutationConcurrentDeleteDupAndCursorRead(t *testing.T) {
	_, rwTx := newTestTx(t)
	initializeDbDupSort(t, rwTx)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()
	writer, err := batch.RwCursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer writer.Close()
	reader, err := batch.NewReadView(rwTx).CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer reader.Close()

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		for range 500 {
			if err := writer.DeleteExact([]byte("key1"), []byte("value1.1")); err != nil {
				t.Errorf("writer: DeleteExact: %v", err)
				return
			}
		}
	})
	for range 500 {
		_, value, err := reader.SeekBothExact([]byte("key1"), []byte("value1.3"))
		require.NoError(t, err)
		require.Equal(t, []byte("value1.3"), value)
	}
	wg.Wait()
	_, value, err := reader.SeekBothExact([]byte("key1"), []byte("value1.1"))
	require.NoError(t, err)
	require.Nil(t, value)
}

func TestMemoryMutationSeekBothExactCustomDupSort(t *testing.T) {
	for _, operation := range []string{"DeleteExact", "Delete"} {
		t.Run(operation, func(t *testing.T) {
			const table = "CustomDupSort"
			require.NotContains(t, kv.ChaindataTablesCfg, table)
			db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
				return kv.TableCfg{table: {Flags: kv.DupSort}}
			}).MustOpen()
			t.Cleanup(db.Close)
			tx := mdbxtest.BeginRw(t, db)
			key, deleted, kept := []byte("key"), []byte("deleted"), []byte("kept")
			require.NoError(t, tx.Put(table, key, deleted))
			batch, err := membatchwithdb.NewMemoryBatch(nil)
			require.NoError(t, err)
			defer batch.Close()
			require.NoError(t, batch.Put(table, key, kept))
			if operation == "Delete" {
				require.NoError(t, batch.Delete(table, key))
			} else {
				writer, err := batch.RwCursorDupSort(table)
				require.NoError(t, err)
				defer writer.Close()
				require.NoError(t, writer.DeleteExact(key, deleted))
			}
			reader, err := batch.NewReadView(tx).CursorDupSort(table)
			require.NoError(t, err)
			defer reader.Close()
			_, got, err := reader.SeekBothExact(key, deleted)
			require.NoError(t, err)
			require.Nil(t, got)
			_, got, err = reader.SeekBothExact(key, kept)
			require.NoError(t, err)
			if operation == "Delete" {
				require.Nil(t, got)
			} else {
				require.Equal(t, kept, got)
			}
		})
	}
}

func TestMemoryMutationDeleteExactKeepsEarlierMarkers(t *testing.T) {
	_, tx := newTestTx(t)
	key := bytes.Repeat([]byte{1}, 40)
	values := [][]byte{bytes.Repeat([]byte{2}, 40), bytes.Repeat([]byte{3}, 40), bytes.Repeat([]byte{4}, 40)}
	for _, value := range values {
		require.NoError(t, tx.Put(kv.TblAccountVals, key, value))
	}
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	writer, err := batch.RwCursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer writer.Close()
	deleteKey, deleteValue := bytes.Clone(key), make([]byte, 40)
	for _, value := range values[:2] {
		copy(deleteValue, value)
		require.NoError(t, writer.DeleteExact(deleteKey, deleteValue))
	}
	clear(deleteKey)
	clear(deleteValue)
	reader, err := batch.NewReadView(tx).CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer reader.Close()
	for _, value := range values[:2] {
		_, got, err := reader.SeekBothExact(key, value)
		require.NoError(t, err)
		require.Nil(t, got)
	}
	_, got, err := reader.SeekBothExact(key, values[2])
	require.NoError(t, err)
	require.Equal(t, values[2], got)
}

func TestMemoryMutationDeleteOwnsKey(t *testing.T) {
	_, tx := newTestTx(t)
	key := bytes.Repeat([]byte{1}, 40)
	require.NoError(t, tx.Put(kv.Headers, key, []byte("value")))
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	deleteKey := bytes.Clone(key)
	require.NoError(t, batch.Delete(kv.Headers, deleteKey))
	clear(deleteKey)
	got, err := batch.NewReadView(tx).GetOne(kv.Headers, key)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestMemoryMutationReadViewLongKeyLookupAllocations(t *testing.T) {
	_, tx := newTestTx(t)
	key, value := bytes.Repeat([]byte{1}, 40), []byte("value")
	require.NoError(t, tx.Put(kv.Headers, key, value))
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	require.NoError(t, batch.Delete(kv.Headers, bytes.Repeat([]byte{2}, 40)))
	view := batch.NewReadView(tx)
	var got []byte
	allocs := testing.AllocsPerRun(1000, func() {
		got, err = view.GetOne(kv.Headers, key)
	})
	require.NoError(t, err)
	require.Equal(t, value, got)
	require.Zero(t, allocs)
}

// erroringDomainReader fails every domain read, so a caller that swallows the
// error is indistinguishable from a caller that saw no value at all.
type erroringDomainReader struct{ err error }

func (r erroringDomainReader) GetAsOf(kv.Domain, []byte, uint64) ([]byte, bool, error) {
	return nil, false, r.err
}

func (r erroringDomainReader) HistorySeek(kv.Domain, []byte, uint64) ([]byte, bool, error) {
	return nil, false, r.err
}

// TestDomainReadErrorsPropagate covers both overlay read views: a DomainReader
// error must reach the caller rather than fall through to the committed tx,
// which would silently answer with stale data.
func TestDomainReadErrorsPropagate(t *testing.T) {
	t.Parallel()

	_, rwTx := newTestTx(t)
	batch, err := membatchwithdb.NewMemoryBatch(rwTx)
	require.NoError(t, err)
	defer batch.Close()

	wantErr := errors.New("domain reader unavailable")
	batch.DomainReader = erroringDomainReader{err: wantErr}

	key := []byte{0x2}
	for name, tx := range map[string]kv.TemporalTx{
		"MemoryMutation":          batch,
		"OverlayTemporalReadView": batch.NewTemporalReadView(rwTx),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := tx.GetAsOf(kv.ReceiptDomain, key, 1)
			require.ErrorIs(t, err, wantErr, "GetAsOf must propagate the DomainReader error")

			_, _, err = tx.HistorySeek(kv.ReceiptDomain, key, 1)
			require.ErrorIs(t, err, wantErr, "HistorySeek must propagate the DomainReader error")
		})
	}
}

// historyDisabledDomainReader stands in for an in-memory batch that keeps only the latest value per
// key: it has no historical answer to give, and says so with kv.ErrInMemHistoryDisabled. Receipts
// are still served from memory, matching the carve-out in TemporalMemBatch.GetAsOf.
type historyDisabledDomainReader struct{ receipt []byte }

func (r historyDisabledDomainReader) GetAsOf(name kv.Domain, _ []byte, _ uint64) ([]byte, bool, error) {
	if name == kv.ReceiptDomain {
		return r.receipt, true, nil
	}
	return nil, false, kv.ErrInMemHistoryDisabled
}

func (r historyDisabledDomainReader) HistorySeek(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	return r.GetAsOf(name, k, ts)
}

// committedTemporalTx answers every history read with a fixed value, standing in for the backing
// transaction that holds the committed history.
type committedTemporalTx struct {
	kv.TemporalTx
	val []byte
}

func (t *committedTemporalTx) GetAsOf(kv.Domain, []byte, uint64) ([]byte, bool, error) {
	return t.val, true, nil
}

func (t *committedTemporalTx) HistorySeek(kv.Domain, []byte, uint64) ([]byte, bool, error) {
	return t.val, true, nil
}

// TestHistoryDisabledFallsThrough covers both overlay read views: when the DomainReader reports that
// it holds no history, the read must reach the backing tx instead of failing, while receipt reads
// keep being answered from memory.
func TestHistoryDisabledFallsThrough(t *testing.T) {
	t.Parallel()

	_, rwTx := newTestTx(t)
	committed := []byte("committed")
	backingTx := &committedTemporalTx{TemporalTx: rwTx, val: committed}

	batch, err := membatchwithdb.NewMemoryBatch(backingTx)
	require.NoError(t, err)
	defer batch.Close()

	inMemReceipt := []byte("in-memory receipt")
	batch.DomainReader = historyDisabledDomainReader{receipt: inMemReceipt}

	key := []byte{0x3}
	for name, tx := range map[string]kv.TemporalTx{
		"MemoryMutation":          batch,
		"OverlayTemporalReadView": batch.NewTemporalReadView(backingTx),
	} {
		t.Run(name, func(t *testing.T) {
			for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
				t.Run(domain.String(), func(t *testing.T) {
					val, ok, err := tx.GetAsOf(domain, key, 1)
					require.NoError(t, err, "GetAsOf must fall through to the backing tx")
					require.True(t, ok)
					require.Equal(t, committed, val)

					val, ok, err = tx.HistorySeek(domain, key, 1)
					require.NoError(t, err, "HistorySeek must fall through to the backing tx")
					require.True(t, ok)
					require.Equal(t, committed, val)
				})
			}

			t.Run("ReceiptDomain", func(t *testing.T) {
				val, ok, err := tx.GetAsOf(kv.ReceiptDomain, key, 1)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, inMemReceipt, val, "receipts must still come from the overlay")
			})
		})
	}
}

func TestFlushDeletesDupPair(t *testing.T) {
	for _, useDiff := range []bool{false, true} {
		t.Run(fmt.Sprintf("diff=%t", useDiff), func(t *testing.T) {
			_, tx := newTestTx(t)
			initializeDbDupSort(t, tx)
			batch, err := membatchwithdb.NewMemoryBatch(tx)
			require.NoError(t, err)
			defer batch.Close()
			c, err := batch.RwCursorDupSort(kv.TblAccountVals)
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.1")))
			if useDiff {
				diff, err := batch.Diff()
				require.NoError(t, err)
				require.NoError(t, diff.Flush(tx))
			} else {
				require.NoError(t, batch.Flush(t.Context(), tx))
			}
			require.Equal(t, []string{"key1=value1.3", "key3=value3.1", "key3=value3.3"}, tableRows(t, tx, kv.TblAccountVals))
		})
	}
}

func TestDupSortCursorHidesDeletedKey(t *testing.T) {
	batch := newBatchOverDbDupSort(t)
	require.NoError(t, batch.Delete(kv.TblAccountVals, []byte("key1")))
	c, err := batch.CursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer c.Close()
	k, v, err := c.SeekExact([]byte("key1"))
	require.NoError(t, err)
	require.Nil(t, k)
	require.Nil(t, v)
	require.Equal(t, []string{"key3=value3.1", "key3=value3.3"}, tableRows(t, batch, kv.TblAccountVals))
}

func TestDeleteExactRemovesPairWrittenInOverlay(t *testing.T) {
	for _, inDb := range []bool{false, true} {
		for _, useDiff := range []bool{false, true} {
			t.Run(fmt.Sprintf("inDb=%t/diff=%t", inDb, useDiff), func(t *testing.T) {
				_, tx := newTestTx(t)
				key, value := []byte("key2"), []byte("value2.1")
				if inDb {
					require.NoError(t, tx.Put(kv.TblAccountVals, key, value))
				}
				batch, err := membatchwithdb.NewMemoryBatch(tx)
				require.NoError(t, err)
				defer batch.Close()
				require.NoError(t, batch.Put(kv.TblAccountVals, key, value))
				c, err := batch.RwCursorDupSort(kv.TblAccountVals)
				require.NoError(t, err)
				defer c.Close()
				require.NoError(t, c.DeleteExact(key, value))
				k, v, err := c.SeekBothExact(key, value)
				require.NoError(t, err)
				require.Nil(t, k)
				require.Nil(t, v)
				if useDiff {
					diff, err := batch.Diff()
					require.NoError(t, err)
					require.NoError(t, diff.Flush(tx))
				} else {
					require.NoError(t, batch.Flush(t.Context(), tx))
				}
				require.Empty(t, tableRows(t, tx, kv.TblAccountVals))
			})
		}
	}
}

func TestDeleteExactHidesOverlayOnlyPairFromForEach(t *testing.T) {
	_, tx := newTestTx(t)
	batch, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer batch.Close()
	key, value := []byte("key2"), []byte("value2.1")
	require.NoError(t, batch.Put(kv.TblAccountVals, key, value))
	c, err := batch.RwCursorDupSort(kv.TblAccountVals)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.DeleteExact(key, value))
	var rows []string
	require.NoError(t, batch.ForEach(kv.TblAccountVals, nil, func(k, v []byte) error {
		rows = append(rows, fmt.Sprintf("%s=%s", k, v))
		return nil
	}))
	require.Empty(t, rows)
}

func tableRows(tb testing.TB, tx kv.Tx, table string) []string {
	tb.Helper()
	c, err := tx.Cursor(table)
	require.NoError(tb, err)
	defer c.Close()
	var rows []string
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
		require.NoError(tb, err)
		rows = append(rows, string(k)+"="+string(v))
	}
	it, err := tx.Range(table, nil, nil, order.Asc, kv.Unlim)
	require.NoError(tb, err)
	defer it.Close()
	var rangeRows []string
	for it.HasNext() {
		k, v, err := it.Next()
		require.NoError(tb, err)
		rangeRows = append(rangeRows, string(k)+"="+string(v))
	}
	require.Equal(tb, rows, rangeRows, "cursor and Range disagree")
	return rows
}

func newCursorBatch(t *testing.T, backend string) *membatchwithdb.MemoryMutation {
	t.Helper()
	_, tx := newTestTx(t)
	var batch *membatchwithdb.MemoryMutation
	var err error
	if backend == "memory" {
		batch, err = membatchwithdb.NewMemoryBatch(tx)
	} else {
		batch, err = membatchwithdb.NewMemoryBatchMDBX(tx, t.TempDir(), log.New())
	}
	require.NoError(t, err)
	t.Cleanup(batch.Close)
	return batch
}

func TestDeleteCurrentAfterEmptyFirst(t *testing.T) {
	const table = kv.HeaderNumber
	for _, backend := range []string{"memory", "mdbx"} {
		t.Run(backend, func(t *testing.T) {
			batch := newCursorBatch(t, backend)
			key := []byte("B")
			require.NoError(t, batch.Put(table, key, []byte("2")))
			c, err := batch.RwCursor(table)
			require.NoError(t, err)
			defer c.Close()
			k, _, err := c.SeekExact([]byte("A"))
			require.NoError(t, err)
			require.Nil(t, k)
			require.NoError(t, batch.Delete(table, key))
			k, _, err = c.First()
			require.NoError(t, err)
			require.Nil(t, k)
			require.NoError(t, batch.Put(table, key, []byte("3")))
			k, _, err = c.Current()
			require.NoError(t, err)
			assert.Nil(t, k)
			require.NoError(t, c.DeleteCurrent())
			require.Equal(t, []string{"B=3"}, tableRows(t, batch, table))
		})
	}
}

func TestDeleteCurrentAfterLast(t *testing.T) {
	const table = kv.HeaderNumber
	for _, backend := range []string{"memory", "mdbx"} {
		for _, cleared := range []bool{true, false} {
			for _, miss := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/clear=%t/miss=%t", backend, cleared, miss), func(t *testing.T) {
					batch := newCursorBatch(t, backend)
					if cleared {
						require.NoError(t, batch.ClearTable(table))
					}
					require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
					require.NoError(t, batch.Put(table, []byte("C"), []byte("3")))
					c, err := batch.RwCursor(table)
					require.NoError(t, err)
					defer c.Close()
					k, _, err := c.First()
					require.NoError(t, err)
					require.Equal(t, "B", string(k))
					if miss {
						k, _, err = c.SeekExact([]byte("A"))
						require.NoError(t, err)
						require.Nil(t, k)
					}
					k, v, err := c.Last()
					require.NoError(t, err)
					require.Equal(t, "C", string(k))
					require.Equal(t, "3", string(v))
					k, v, err = c.Current()
					require.NoError(t, err)
					assert.Equal(t, "C", string(k))
					assert.Equal(t, "3", string(v))
					require.NoError(t, c.DeleteCurrent())
					require.Equal(t, []string{"B=2"}, tableRows(t, batch, table))
				})
			}
		}
	}
}

func TestDeleteAfterFailedSeek(t *testing.T) {
	for _, backend := range []string{"memory", "mdbx"} {
		for _, cleared := range []bool{true, false} {
			for _, op := range []string{"seek_exact", "seek_both_exact", "seek_both_range", "seek_past_end"} {
				t.Run(fmt.Sprintf("%s/clear=%t/%s", backend, cleared, op), func(t *testing.T) {
					batch := newCursorBatch(t, backend)
					table := kv.TblAccountHistoryVals
					if op == "seek_exact" || op == "seek_past_end" {
						table = kv.HeaderNumber
					}
					if cleared {
						require.NoError(t, batch.ClearTable(table))
					}
					require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
					c, err := batch.RwCursorDupSort(table)
					require.NoError(t, err)
					defer c.Close()
					k, _, err := c.First()
					require.NoError(t, err)
					require.Equal(t, "B", string(k))
					var v []byte
					switch op {
					case "seek_past_end":
						k, v, err = c.Seek([]byte("Z"))
					case "seek_exact":
						k, v, err = c.SeekExact([]byte("A"))
					case "seek_both_exact":
						k, v, err = c.SeekBothExact([]byte("B"), []byte("1"))
					case "seek_both_range":
						k = nil
						v, err = c.SeekBothRange([]byte("A"), []byte("1"))
					}
					require.NoError(t, err)
					require.Nil(t, k)
					require.Nil(t, v)
					k, _, err = c.Current()
					require.NoError(t, err)
					require.Nil(t, k)
					k, _, err = c.Next()
					require.NoError(t, err)
					require.Nil(t, k)
					require.NoError(t, c.DeleteCurrent())
					require.Equal(t, []string{"B=2"}, tableRows(t, batch, table))
					k, _, err = c.SeekExact([]byte("B"))
					require.NoError(t, err)
					require.Equal(t, "B", string(k))
					require.NoError(t, c.DeleteCurrent())
					require.Empty(t, tableRows(t, batch, table))
				})
			}
		}
	}
}
