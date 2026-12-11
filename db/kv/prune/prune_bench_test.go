// Copyright 2024 The Erigon Authors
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
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
)

func BenchmarkTableScanningPrune(b *testing.B) {
	db := openTestDB(b)
	defer db.Close()

	const N = 10_000
	tx, err := db.BeginRw(b.Context())
	require.NoError(b, err)
	defer tx.Rollback()
	insertEntries(b, tx, N, 0) // txNums 0..N-1; prune [0, N/2)

	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()
	logger := log.New()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cur := openPseudoCursor(b, tx)
		prune.TableScanningPrune( //nolint:errcheck
			b.Context(), "bench", "txlookup",
			0, N/2, logEvery, logger,
			nil, cur, &prune.Stat{}, prune.KeyStorageMode,
		)
		cur.Close()
	}
}

// BenchmarkTableScanningPrune_DupSortValues prunes a DupSort table that keeps
// the txNum at the start of the value. One key in three goes whole, one loses
// its older value and one stays. Each run rolls its txn back, so every run sees
// the same table.
func BenchmarkTableScanningPrune_DupSortValues(b *testing.B) {
	const keys, txTo = 300_000, 5
	db := openTestDupSortDB(b)
	defer db.Close()
	require.NoError(b, db.Update(b.Context(), func(tx kv.RwTx) error {
		kinds := [][]uint64{{1, 3}, {2, 8}, {7, 9}}
		for i := range uint64(keys) {
			for _, txNum := range kinds[i%3] {
				if err := tx.Put(testDupSortTable, userKey(i), binary.BigEndian.AppendUint64(nil, txNum)); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()
	logger := log.New()

	pruneOnce := func(b *testing.B, wrap func(kv.RwCursorDupSort) kv.PseudoDupSortRwCursor) {
		b.Helper()
		tx, err := db.BeginRw(b.Context())
		require.NoError(b, err)
		defer tx.Rollback()
		c, err := tx.RwCursorDupSort(testDupSortTable)
		require.NoError(b, err)
		defer c.Close()
		stat, err := prune.TableScanningPrune(
			b.Context(), "bench", "dup",
			0, txTo, logEvery, logger,
			nil, wrap(c), &prune.Stat{}, prune.DefaultStorageMode,
		)
		require.NoError(b, err)
		require.EqualValues(b, keys, stat.PruneCountValues)
	}

	b.Run("go_loop", func(b *testing.B) {
		for b.Loop() {
			pruneOnce(b, func(c kv.RwCursorDupSort) kv.PseudoDupSortRwCursor { return &goLoopOnly{c} })
		}
	})
	b.Run("native", func(b *testing.B) {
		for b.Loop() {
			pruneOnce(b, func(c kv.RwCursorDupSort) kv.PseudoDupSortRwCursor { return c })
		}
	})
}
