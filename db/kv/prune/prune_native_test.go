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
	"github.com/erigontech/erigon/db/kv/prune"
)

// nativeTestKeys is more than one native batch, so every test crosses a batch boundary.
const nativeTestKeys = 5000

type dupsPruner interface {
	PruneDups(numOffset uint, invert bool, lo, hi, maxKeys uint64) (mdbx.PruneDupsResult, error)
}

type keysPruner interface {
	PruneKeysBelow(hi, maxKeys uint64) (deleted uint64, done bool, err error)
}

// goLoopOnly hides the native prune methods of a cursor, so the prune takes its Go loop.
type goLoopOnly struct{ kv.RwCursorDupSort }

// nativeSpy counts the native prune calls and runs afterCall after each of them.
type nativeSpy struct {
	kv.RwCursorDupSort
	calls     int
	afterCall func()
}

func (c *nativeSpy) called() {
	c.calls++
	if c.afterCall != nil {
		c.afterCall()
	}
}

func (c *nativeSpy) PruneDups(numOffset uint, invert bool, lo, hi, maxKeys uint64) (mdbx.PruneDupsResult, error) {
	defer c.called()
	return c.RwCursorDupSort.(dupsPruner).PruneDups(numOffset, invert, lo, hi, maxKeys)
}

func (c *nativeSpy) PruneKeysBelow(hi, maxKeys uint64) (uint64, bool, error) {
	defer c.called()
	return c.RwCursorDupSort.(keysPruner).PruneKeysBelow(hi, maxKeys)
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

// valuesModes are the storage modes that keep the pruning number inside the value.
var valuesModes = []struct {
	name         string
	mode         prune.StorageMode
	stepSize     uint64
	txFrom, txTo uint64 // both select the numbers 1..4
	encode       func(num uint64) []byte
}{
	{"PrefixVal", prune.PrefixValStorageMode, 1, 1, 5, func(num uint64) []byte {
		return append(binary.BigEndian.AppendUint64(nil, num), "payload"...)
	}},
	{"ValueOffset8", prune.ValueOffset8StorageMode, 1, 1, 5, func(num uint64) []byte {
		return append(binary.BigEndian.AppendUint64([]byte("8 bytes "), num), "payload"...)
	}},
	{"StepValue", prune.StepValueStorageMode, 16, 10, 70, func(num uint64) []byte {
		return encodeStepVal(num, []byte("payload"))
	}},
}

// fillValuesTable writes keys of four kinds: all values in the prune range,
// some in it, none in it, and values on both sides of it.
func fillValuesTable(tb testing.TB, tx kv.RwTx, encode func(num uint64) []byte) {
	tb.Helper()
	kinds := [][]uint64{{1, 2}, {2, 9}, {8, 9}, {0, 3, 9}}
	for i := range uint64(nativeTestKeys) {
		for _, num := range kinds[i%4] {
			require.NoError(tb, tx.Put(testDupSortTable, userKey(i), encode(num)))
		}
	}
}

func TestDupSortPrune_NativeLoopMatchesGoLoop(t *testing.T) {
	for _, tc := range valuesModes {
		t.Run(tc.name, func(t *testing.T) {
			logEvery := time.NewTicker(time.Hour)
			defer logEvery.Stop()

			pruneWith := func(wrap func(kv.RwCursorDupSort) kv.PseudoDupSortRwCursor) (*prune.Stat, [][2]string) {
				db := openTestDupSortDB(t)
				defer db.Close()
				tx, err := db.BeginRw(t.Context())
				require.NoError(t, err)
				defer tx.Rollback()
				fillValuesTable(t, tx, tc.encode)

				raw, err := tx.RwCursorDupSort(testDupSortTable)
				require.NoError(t, err)
				defer raw.Close()
				stat, err := prune.TableScanningPrune(
					t.Context(), "test", "dup",
					tc.txFrom, tc.txTo, tc.stepSize, logEvery, log.New(),
					nil, wrap(raw), &prune.Stat{}, tc.mode,
				)
				require.NoError(t, err)
				return stat, dumpDupSortTable(t, tx)
			}

			var spy *nativeSpy
			nativeStat, nativeRows := pruneWith(func(c kv.RwCursorDupSort) kv.PseudoDupSortRwCursor {
				spy = &nativeSpy{RwCursorDupSort: c}
				return spy
			})
			goStat, goRows := pruneWith(func(c kv.RwCursorDupSort) kv.PseudoDupSortRwCursor {
				return &goLoopOnly{c}
			})

			require.GreaterOrEqual(t, spy.calls, 2, "the native loop must run, in more than one batch")
			require.Equal(t, prune.Done, nativeStat.ValueProgress)
			require.EqualValues(t, nativeTestKeys, nativeStat.ScanCountKeys)
			require.EqualValues(t, nativeTestKeys, nativeStat.PruneCountValues)
			require.Equal(t, goStat, nativeStat)
			require.Equal(t, goRows, nativeRows)
		})
	}
}

func TestDupSortPrune_NativeLoopResumesAfterCancel(t *testing.T) {
	tc := valuesModes[2]
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	db := openTestDupSortDB(t)
	defer db.Close()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	fillValuesTable(t, tx, tc.encode)

	raw, err := tx.RwCursorDupSort(testDupSortTable)
	require.NoError(t, err)
	defer raw.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stat, err := prune.TableScanningPrune(
		ctx, "test", "dup",
		tc.txFrom, tc.txTo, tc.stepSize, logEvery, log.New(),
		nil, &nativeSpy{RwCursorDupSort: raw, afterCall: cancel}, &prune.Stat{}, tc.mode,
	)
	require.NoError(t, err)
	require.Equal(t, prune.InProgress, stat.ValueProgress)
	require.Less(t, stat.ScanCountKeys, uint64(nativeTestKeys))
	require.Equal(t, userKey(stat.ScanCountKeys), stat.LastPrunedValue, "resume at the first key that was not scanned")

	stat.TxFrom, stat.TxTo = tc.txFrom, tc.txTo
	resumed, err := prune.TableScanningPrune(
		t.Context(), "test", "dup",
		tc.txFrom, tc.txTo, tc.stepSize, logEvery, log.New(),
		nil, raw, stat, tc.mode,
	)
	require.NoError(t, err)
	require.Equal(t, prune.Done, resumed.ValueProgress)
	require.EqualValues(t, nativeTestKeys, stat.ScanCountKeys+resumed.ScanCountKeys)
	require.EqualValues(t, nativeTestKeys, stat.PruneCountValues+resumed.PruneCountValues)
}

func TestKeysPrune_NativeLoopMatchesGoLoop(t *testing.T) {
	const txFrom, txTo = 100, 4800
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	pruneWith := func(ctx context.Context, tx kv.RwTx, prev *prune.Stat, wrap func(kv.RwCursorDupSort) kv.RwCursorDupSort) *prune.Stat {
		raw, err := tx.RwCursorDupSort(testDupSortTable)
		require.NoError(t, err)
		defer raw.Close()
		stat, err := prune.TableScanningPrune(
			ctx, "test", "keys",
			txFrom, txTo, 1, logEvery, log.New(),
			wrap(raw), nil, prev, prune.DefaultStorageMode,
		)
		require.NoError(t, err)
		return stat
	}
	newFilledTx := func() kv.RwTx {
		db := openTestDupSortDB(t)
		t.Cleanup(db.Close)
		tx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		t.Cleanup(tx.Rollback)
		for txNum := range uint64(nativeTestKeys) {
			for _, v := range []string{"v1", "v2"} {
				require.NoError(t, tx.Put(testDupSortTable, binary.BigEndian.AppendUint64(nil, txNum), []byte(v)))
			}
		}
		return tx
	}

	goTx := newFilledTx()
	goStat := pruneWith(t.Context(), goTx, &prune.Stat{}, func(c kv.RwCursorDupSort) kv.RwCursorDupSort {
		return &goLoopOnly{c}
	})
	require.EqualValues(t, txTo-txFrom, goStat.PruneCountTx)

	t.Run("whole range", func(t *testing.T) {
		tx := newFilledTx()
		var spy *nativeSpy
		stat := pruneWith(t.Context(), tx, &prune.Stat{}, func(c kv.RwCursorDupSort) kv.RwCursorDupSort {
			spy = &nativeSpy{RwCursorDupSort: c}
			return spy
		})
		require.GreaterOrEqual(t, spy.calls, 2, "the native loop must run, in more than one batch")
		require.Equal(t, goStat, stat)
		require.Equal(t, dumpDupSortTable(t, goTx), dumpDupSortTable(t, tx))
	})

	t.Run("cancel and resume", func(t *testing.T) {
		tx := newFilledTx()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stat := pruneWith(ctx, tx, &prune.Stat{}, func(c kv.RwCursorDupSort) kv.RwCursorDupSort {
			return &nativeSpy{RwCursorDupSort: c, afterCall: cancel}
		})
		require.Equal(t, prune.InProgress, stat.KeyProgress)
		require.Less(t, stat.PruneCountTx, uint64(txTo-txFrom))
		require.Equal(t, binary.BigEndian.AppendUint64(nil, txFrom+stat.PruneCountTx), stat.LastPrunedKey, "resume at the first key that was not deleted")

		stat.TxFrom, stat.TxTo = txFrom, txTo
		resumed := pruneWith(t.Context(), tx, stat, func(c kv.RwCursorDupSort) kv.RwCursorDupSort { return c })
		require.Equal(t, prune.Done, resumed.KeyProgress)
		require.EqualValues(t, txTo-txFrom, stat.PruneCountTx+resumed.PruneCountTx)
		require.Equal(t, dumpDupSortTable(t, goTx), dumpDupSortTable(t, tx))
	})
}
