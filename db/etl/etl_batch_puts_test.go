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
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

const batchPutsPairs = 3000 // more than two batches

func batchPutsKey(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) }

// passOn is a load function that is not the identity one, so Load takes Put and not Append.
func passOn(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error { return next(k, k, v) }

// loadBatchPutsPairs loads batchPutsPairs sorted pairs into the table and returns the rows of the
// table after the load. Every third value is nil.
func loadBatchPutsPairs(t *testing.T, tx kv.RwTx, table string, load LoadFunc, args TransformArgs) ([][2]string, error) {
	t.Helper()
	c := NewCollector(t.Name(), t.TempDir(), NewSortableBuffer(BufferOptimalSize), log.New())
	defer c.Close()
	for i := range batchPutsPairs {
		var v []byte
		if i%3 != 0 {
			v = batchPutsKey(i * 7)
		}
		require.NoError(t, c.Collect(batchPutsKey(i), v))
	}
	loadErr := c.Load(tx, table, load, args)

	rows := [][2]string{}
	require.NoError(t, tx.ForEach(table, nil, func(k, v []byte) error {
		rows = append(rows, [2]string{string(k), string(v)})
		return nil
	}))
	return rows, loadErr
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
	errStop := errors.New("stop")
	quit := make(chan struct{})
	close(quit)
	scenarios := []struct {
		name       string
		dupSort    bool
		emptyTable bool
		load       LoadFunc
		args       TransformArgs
		appends    bool // Load appends every pair, so it has no put to batch
		wantErr    error
	}{
		{name: "puts and deletes", load: passOn},
		{name: "empty values", load: passOn, args: TransformArgs{EmptyVals: true}},
		{
			name: "put, delete and put in one call, or nothing",
			load: func(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error {
				if k[7]%4 == 0 {
					return nil
				}
				if err := next(k, k, v); err != nil {
					return err
				}
				if err := next(k, k, nil); err != nil { // must delete the pair of the line above
					return err
				}
				return next(k, slices.Concat(k, []byte("twin")), v)
			},
		},
		{
			name:    "DupSort table",
			dupSort: true,
			load: func(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error {
				return next(k, k[:7], v) // many values for a key: a delete must remove every earlier one
			},
		},
		{name: "append to an empty table", emptyTable: true, load: IdentityLoadFunc, appends: true},
		{
			name:       "the load function fails",
			emptyTable: true,
			load: func(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error {
				if bytes.Equal(k, batchPutsKey(batchPutsPairs/2)) {
					return errStop
				}
				return next(k, k, v)
			},
			args:    TransformArgs{EmptyVals: true},
			wantErr: errStop,
		},
		{
			name:       "the load is cancelled",
			emptyTable: true,
			load:       passOn,
			args:       TransformArgs{EmptyVals: true, Quit: quit},
			wantErr:    common.ErrStopped,
		},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			_, tx := mdbxtest.NewTestTx(t)
			directTable, batchedTable := kv.HeaderNumber, kv.BadHeaderNumber
			if sc.dupSort {
				directTable, batchedTable = kv.TblAccountHistoryKeys, kv.TblStorageHistoryKeys
			}
			if !sc.emptyTable {
				for _, table := range []string{directTable, batchedTable} {
					// Rows under the keys with a nil value, and one row past the loaded keys.
					for i := 0; i <= batchPutsPairs; i += 3 {
						require.NoError(t, tx.Put(table, batchPutsKey(i), []byte("old")))
					}
				}
			}
			spy := &spyTx{RwTx: tx}

			direct, directErr := loadBatchPutsPairs(t, spy, directTable, sc.load, sc.args)
			puts := spy.direct
			require.Equal(t, sc.appends, puts == 0)
			require.Zero(t, spy.batched)

			spy.direct = 0
			sc.args.BatchPuts = true
			batched, batchedErr := loadBatchPutsPairs(t, spy, batchedTable, sc.load, sc.args)
			require.Equal(t, puts, spy.batched)
			require.Zero(t, spy.direct)

			require.NotEmpty(t, direct)
			require.ErrorIs(t, directErr, sc.wantErr)
			require.ErrorIs(t, batchedErr, sc.wantErr)
			if sc.wantErr != nil {
				// The pairs of the last batch may be missing, but no pair is out of order or wrong.
				require.LessOrEqual(t, len(batched), len(direct))
				direct = direct[:len(batched)]
			}
			require.Equal(t, direct, batched)
		})
	}
}

func TestLoadBatchPuts_TableReaderSeesEarlierPuts(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	c := NewCollector(t.Name(), t.TempDir(), NewSortableBuffer(BufferOptimalSize), log.New())
	defer c.Close()
	for i := range 10 {
		require.NoError(t, c.Collect(batchPutsKey(i), batchPutsKey(i*7)))
	}

	var prev []byte
	require.NoError(t, c.Load(tx, kv.HeaderNumber, func(k, v []byte, current CurrentTableReader, next LoadNextFunc) error {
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

func TestLoadBatchPuts_WithoutTable(t *testing.T) {
	c := NewCollector(t.Name(), t.TempDir(), NewSortableBuffer(BufferOptimalSize), log.New())
	defer c.Close()
	require.NoError(t, c.Collect([]byte("k"), []byte("v")))

	calls := 0
	require.NoError(t, c.Load(nil, "", func(k, v []byte, _ CurrentTableReader, next LoadNextFunc) error {
		calls++
		return next(k, k, v)
	}, TransformArgs{BatchPuts: true}))
	require.Equal(t, 1, calls)
}
