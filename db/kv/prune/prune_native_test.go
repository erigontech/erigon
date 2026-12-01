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

// goLoopOnly hides the native prune methods of a cursor, so the prune takes its Go loop.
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

func (c *nativeSpy) called() {
	c.calls++
	if c.afterCall != nil {
		c.afterCall()
	}
}

func (c *nativeSpy) PruneDups(invert bool, lo, hi, maxKeys uint64) (mdbx.PruneDupsResult, error) {
	defer c.called()
	return c.MdbxDupSortCursor.PruneDups(invert, lo, hi, maxKeys)
}

func (c *nativeSpy) PruneKeysBelow(hi, maxKeys uint64) (uint64, bool, error) {
	defer c.called()
	return c.MdbxDupSortCursor.PruneKeysBelow(hi, maxKeys)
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

// valuesMode is a storage mode that keeps the pruning number inside the value.
type valuesMode struct {
	name         string
	mode         prune.StorageMode
	stepSize     uint64
	txFrom, txTo uint64 // selects the numbers 1..4
	encode       func(num uint64) []byte
}

// valuesModes are the modes that the native loop serves.
var valuesModes = []valuesMode{
	{"PrefixVal", prune.PrefixValStorageMode, 1, 1, 5, func(num uint64) []byte {
		return append(binary.BigEndian.AppendUint64(nil, num), "payload"...)
	}},
	{"StepValue", prune.StepValueStorageMode, 16, 10, 70, func(num uint64) []byte {
		return encodeStepVal(num, []byte("payload"))
	}},
}

// fill writes keys of four kinds: all values in the prune range, some in it,
// none in it, and values on both sides of it. The numbers 0, 1, 4 and 5 sit on
// the two bounds of the range.
func (m valuesMode) fill(t *testing.T, tx kv.RwTx) {
	t.Helper()
	kinds := [][]uint64{{1, 4}, {4, 5}, {5, 9}, {0, 1, 5}}
	for i := range uint64(nativeTestKeys) {
		for _, num := range kinds[i%4] {
			require.NoError(t, tx.Put(testDupSortTable, userKey(i), m.encode(num)))
		}
	}
}

func (m valuesMode) prune(ctx context.Context, t *testing.T, cursor kv.PseudoDupSortRwCursor, prev *prune.Stat) *prune.Stat {
	t.Helper()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()
	stat, err := prune.TableScanningPrune(
		ctx, "test", "dup",
		m.txFrom, m.txTo, m.stepSize, logEvery, log.New(),
		nil, cursor, prev, m.mode,
	)
	require.NoError(t, err)
	return stat
}

func TestDupSortPrune_NativeLoopMatchesGoLoop(t *testing.T) {
	for _, tc := range valuesModes {
		t.Run(tc.name, func(t *testing.T) {
			nativeTx, nativeCursor := openFilledTable(t, tc.fill)
			spy := newNativeSpy(nativeCursor, nil)
			nativeStat := tc.prune(t.Context(), t, spy, &prune.Stat{})

			goTx, goCursor := openFilledTable(t, tc.fill)
			goStat := tc.prune(t.Context(), t, &goLoopOnly{goCursor}, &prune.Stat{})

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
	for _, tc := range valuesModes {
		t.Run(tc.name, func(t *testing.T) {
			_, cursor := openFilledTable(t, tc.fill)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			stat := tc.prune(ctx, t, newNativeSpy(cursor, cancel), &prune.Stat{})
			require.Equal(t, prune.InProgress, stat.ValueProgress)
			require.Less(t, stat.ScanCountKeys, uint64(nativeTestKeys))
			require.Equal(t, userKey(stat.ScanCountKeys), stat.LastPrunedValue, "resume at the first key that was not scanned")

			stat.TxFrom, stat.TxTo = tc.txFrom, tc.txTo
			resumed := tc.prune(t.Context(), t, cursor, stat)
			require.Equal(t, prune.Done, resumed.ValueProgress)
			require.EqualValues(t, nativeTestKeys, stat.ScanCountKeys+resumed.ScanCountKeys)
			require.EqualValues(t, nativeTestKeys, stat.PruneCountValues+resumed.PruneCountValues)
		})
	}
}

// The native loop reads the number at the start of the value. A mode that keeps
// it at another place takes the Go loop.
func TestDupSortPrune_ValueOffset8TakesTheGoLoop(t *testing.T) {
	mode := valuesMode{"ValueOffset8", prune.ValueOffset8StorageMode, 1, 1, 5, func(num uint64) []byte {
		return append(binary.BigEndian.AppendUint64([]byte("8 bytes "), num), "payload"...)
	}}
	tx, cursor := openFilledTable(t, mode.fill)
	spy := newNativeSpy(cursor, nil)
	stat := mode.prune(t.Context(), t, spy, &prune.Stat{})

	require.Zero(t, spy.calls)
	require.Equal(t, prune.Done, stat.ValueProgress)
	// Every four keys hold nine values, and four of these are in the range.
	require.EqualValues(t, nativeTestKeys, stat.PruneCountValues)
	require.Len(t, dumpDupSortTable(t, tx), nativeTestKeys/4*5)
}

func TestKeysPrune_NativeLoopMatchesGoLoop(t *testing.T) {
	const txFrom, txTo = 100, 4800
	fill := func(t *testing.T, tx kv.RwTx) {
		t.Helper()
		for txNum := range uint64(nativeTestKeys) {
			for _, v := range []string{"v1", "v2"} {
				require.NoError(t, tx.Put(testDupSortTable, binary.BigEndian.AppendUint64(nil, txNum), []byte(v)))
			}
		}
	}
	pruneKeys := func(ctx context.Context, t *testing.T, cursor kv.RwCursorDupSort, prev *prune.Stat) *prune.Stat {
		t.Helper()
		logEvery := time.NewTicker(time.Hour)
		defer logEvery.Stop()
		stat, err := prune.TableScanningPrune(
			ctx, "test", "keys",
			txFrom, txTo, 1, logEvery, log.New(),
			cursor, nil, prev, prune.DefaultStorageMode,
		)
		require.NoError(t, err)
		return stat
	}

	goTx, goCursor := openFilledTable(t, fill)
	goStat := pruneKeys(t.Context(), t, &goLoopOnly{goCursor}, &prune.Stat{})
	require.EqualValues(t, txTo-txFrom, goStat.PruneCountTx)
	goRows := dumpDupSortTable(t, goTx)

	t.Run("whole range", func(t *testing.T) {
		tx, cursor := openFilledTable(t, fill)
		spy := newNativeSpy(cursor, nil)
		stat := pruneKeys(t.Context(), t, spy, &prune.Stat{})
		require.GreaterOrEqual(t, spy.calls, 2, "the native loop must run, in more than one batch")
		require.Equal(t, goStat, stat)
		require.Equal(t, goRows, dumpDupSortTable(t, tx))
	})

	t.Run("cancel and resume", func(t *testing.T) {
		tx, cursor := openFilledTable(t, fill)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		stat := pruneKeys(ctx, t, newNativeSpy(cursor, cancel), &prune.Stat{})
		require.Equal(t, prune.InProgress, stat.KeyProgress)
		require.Less(t, stat.PruneCountTx, uint64(txTo-txFrom))
		require.Equal(t, binary.BigEndian.AppendUint64(nil, txFrom+stat.PruneCountTx), stat.LastPrunedKey, "resume at the first key that was not deleted")

		stat.TxFrom, stat.TxTo = txFrom, txTo
		resumed := pruneKeys(t.Context(), t, cursor, stat)
		require.Equal(t, prune.Done, resumed.KeyProgress)
		require.EqualValues(t, txTo-txFrom, stat.PruneCountTx+resumed.PruneCountTx)
		require.Equal(t, goRows, dumpDupSortTable(t, tx))
	})
}
