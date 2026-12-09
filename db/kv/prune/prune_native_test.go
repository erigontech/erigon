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

package prune_test

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/erigontech/mdbx-go/mdbx"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	mdbx2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/prune"
)

// nativeTestKeys is more than one native batch, so every test crosses a batch boundary.
const nativeTestKeys = 5000

// goLoopOnly hides the native prune method of a cursor, so the prune takes its Go loop.
type goLoopOnly struct{ kv.RwCursorDupSort }

// nativeSpy counts the native prune calls and runs afterCall after each of them.
type nativeSpy struct {
	*mdbx2.MdbxDupSortCursor
	calls     int
	afterCall func()
}

func newNativeSpy(c kv.RwCursorDupSort, afterCall func()) *nativeSpy {
	return &nativeSpy{MdbxDupSortCursor: c.(*mdbx2.MdbxDupSortCursor), afterCall: afterCall}
}

func (c *nativeSpy) PruneDups(from, to []byte, maxKeys uint64) (mdbx.PruneDupsResult, error) {
	defer func() {
		c.calls++
		if c.afterCall != nil {
			c.afterCall()
		}
	}()
	return c.MdbxDupSortCursor.PruneDups(from, to, maxKeys)
}

// openFilledTable returns a write tx on a new DB, where fill wrote the test
// table, and a cursor on that table.
func openFilledTable(t *testing.T, fill func(t *testing.T, tx kv.RwTx)) (kv.RwTx, kv.RwCursorDupSort) {
	t.Helper()
	db := openTestDupSortDB(t)
	t.Cleanup(db.Close)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	fill(t, tx)
	c, err := tx.RwCursorDupSort(testDupSortTable)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return tx, c
}

func dumpDupSortTable(tb testing.TB, tx kv.Tx) (rows [][2]string) {
	tb.Helper()
	c, err := tx.CursorDupSort(testDupSortTable)
	require.NoError(tb, err)
	defer c.Close()
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
		require.NoError(tb, err)
		rows = append(rows, [2]string{string(k), string(v)})
	}
	return rows
}

// The prune range of the tests selects the txNums 1..4.
const nativeTxFrom, nativeTxTo = 1, 5

// fillTxNumValues writes keys of four kinds: all values in the prune range,
// some in it, none in it, and values on both sides of it. The txNums 0, 1, 4
// and 5 sit on the two bounds of the range.
func fillTxNumValues(t *testing.T, tx kv.RwTx) {
	t.Helper()
	kinds := [][]uint64{{1, 4}, {4, 5}, {5, 9}, {0, 1, 5}}
	for i := range uint64(nativeTestKeys) {
		for _, txNum := range kinds[i%4] {
			v := append(binary.BigEndian.AppendUint64(nil, txNum), "payload"...)
			require.NoError(t, tx.Put(testDupSortTable, userKey(i), v))
		}
	}
}

func pruneValues(ctx context.Context, t *testing.T, cursor kv.PseudoDupSortRwCursor, prev *prune.Stat, mode prune.StorageMode) *prune.Stat {
	t.Helper()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()
	stat, err := prune.TableScanningPrune(
		ctx, "test", "dup",
		nativeTxFrom, nativeTxTo, logEvery, log.New(),
		nil, cursor, prev, mode,
	)
	require.NoError(t, err)
	return stat
}

// valuesModes are the modes that keep the txNum at the start of the value.
var valuesModes = map[string]prune.StorageMode{
	"PrefixVal": prune.PrefixValStorageMode,
	"Default":   prune.DefaultStorageMode,
}

func TestDupSortPrune_NativeLoopMatchesGoLoop(t *testing.T) {
	for name, mode := range valuesModes {
		t.Run(name, func(t *testing.T) {
			nativeTx, nativeCursor := openFilledTable(t, fillTxNumValues)
			spy := newNativeSpy(nativeCursor, nil)
			nativeStat := pruneValues(t.Context(), t, spy, &prune.Stat{}, mode)

			goTx, goCursor := openFilledTable(t, fillTxNumValues)
			goStat := pruneValues(t.Context(), t, &goLoopOnly{goCursor}, &prune.Stat{}, mode)

			require.GreaterOrEqual(t, spy.calls, 2, "the native loop must run, in more than one batch")
			require.Equal(t, prune.Done, nativeStat.ValueProgress)
			require.EqualValues(t, nativeTestKeys, nativeStat.ScanCountKeys)
			require.EqualValues(t, nativeTestKeys, nativeStat.PruneCountValues)
			require.Equal(t, goStat, nativeStat)
			require.Equal(t, dumpDupSortTable(t, goTx), dumpDupSortTable(t, nativeTx))
		})
	}
}

func TestDupSortPrune_NativeLoopResumesAfterCancel(t *testing.T) {
	_, cursor := openFilledTable(t, fillTxNumValues)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	stat := pruneValues(ctx, t, newNativeSpy(cursor, cancel), &prune.Stat{}, prune.DefaultStorageMode)
	require.Equal(t, prune.InProgress, stat.ValueProgress)
	require.Less(t, stat.ScanCountKeys, uint64(nativeTestKeys))
	require.Equal(t, userKey(stat.ScanCountKeys), stat.LastPrunedValue, "resume at the first key that was not scanned")

	stat.TxFrom, stat.TxTo = nativeTxFrom, nativeTxTo
	resumed := pruneValues(t.Context(), t, cursor, stat, prune.DefaultStorageMode)
	require.Equal(t, prune.Done, resumed.ValueProgress)
	require.EqualValues(t, nativeTestKeys, stat.ScanCountKeys+resumed.ScanCountKeys)
	require.EqualValues(t, nativeTestKeys, stat.PruneCountValues+resumed.PruneCountValues)
}

// The native loop reads the txNum at the start of the value. A mode that keeps
// it in the key takes the Go loop.
func TestDupSortPrune_KeyStorageModeTakesTheGoLoop(t *testing.T) {
	const keys = 10
	tx, cursor := openFilledTable(t, func(t *testing.T, tx kv.RwTx) {
		t.Helper()
		for txNum := range uint64(keys) {
			require.NoError(t, tx.Put(testDupSortTable, userKey(txNum), []byte("v")))
		}
	})
	spy := newNativeSpy(cursor, nil)
	stat := pruneValues(t.Context(), t, spy, &prune.Stat{}, prune.KeyStorageMode)

	require.Zero(t, spy.calls)
	require.Equal(t, prune.Done, stat.ValueProgress)
	require.EqualValues(t, nativeTxTo-nativeTxFrom, stat.PruneCountValues)
	require.Len(t, dumpDupSortTable(t, tx), keys-(nativeTxTo-nativeTxFrom))
}
