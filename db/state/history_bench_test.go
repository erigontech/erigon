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

package state

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
)

// BenchmarkHistoryRange benchmarks the hot path: iterating all changed keys
// across a wide txNum range from segment files (exercises HistoryChangesIterFiles.advance).
func BenchmarkHistoryRange(b *testing.B) {
	ctx := b.Context()

	db, h, txs := filledHistory(b, true)
	collateAndMergeHistory(b, db, h, txs, true)

	tx, err := db.BeginRo(ctx)
	require.NoError(b, err)
	defer tx.Rollback()

	ic := h.beginForTests()
	defer ic.Close()

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		it, err := ic.HistoryRange(0, int(txs), order.Asc, -1, tx)
		require.NoError(b, err)
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(b, err)
		}
		it.Close()
	}
}

// BenchmarkRangeAsOf benchmarks iterating the full key-space at a given txNum
// from segment files (exercises HistoryRangeAsOfFiles.advanceInFiles).
func BenchmarkRangeAsOf(b *testing.B) {
	ctx := b.Context()

	db, h, txs := filledHistory(b, true)
	collateAndMergeHistory(b, db, h, txs, true)

	tx, err := db.BeginRo(ctx)
	require.NoError(b, err)
	defer tx.Rollback()

	ic := h.beginForTests()
	defer ic.Close()

	checkTxNum := txs / 2

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		it, err := ic.RangeAsOf(ctx, checkTxNum, nil, nil, order.Asc, -1, tx)
		require.NoError(b, err)
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(b, err)
		}
		it.Close()
	}
}

// BenchmarkHistoryRange_MultiFile is like BenchmarkHistoryRange but keeps all
// step-files unmerged so the heap has ~60 elements, actually exercising heap ops.
func BenchmarkHistoryRange_MultiFile(b *testing.B) {
	ctx := b.Context()

	db, h, txs := filledHistory(b, true)
	collateHistory(b, db, h, txs)

	tx, err := db.BeginRo(ctx)
	require.NoError(b, err)
	defer tx.Rollback()

	ic := h.beginForTests()
	defer ic.Close()

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		it, err := ic.HistoryRange(0, int(txs), order.Asc, -1, tx)
		require.NoError(b, err)
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(b, err)
		}
		it.Close()
	}
}

// BenchmarkRangeAsOf_MultiFile is like BenchmarkRangeAsOf but keeps all
// step-files unmerged so the heap has ~60 elements, actually exercising heap ops.
func BenchmarkRangeAsOf_MultiFile(b *testing.B) {
	ctx := b.Context()

	db, h, txs := filledHistory(b, true)
	collateHistory(b, db, h, txs)

	tx, err := db.BeginRo(ctx)
	require.NoError(b, err)
	defer tx.Rollback()

	ic := h.beginForTests()
	defer ic.Close()

	checkTxNum := txs / 2

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		it, err := ic.RangeAsOf(ctx, checkTxNum, nil, nil, order.Asc, -1, tx)
		require.NoError(b, err)
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(b, err)
		}
		it.Close()
	}
}

// BenchmarkHistorySeekInFiles measures a point lookup against merged (page-compressed)
// history files. The `warm` arm reuses one HistoryRoTx, so its paged readers keep the page
// they decoded; `coldReaders` drops those readers before every seek; `coldTx` opens a fresh
// HistoryRoTx per seek, which is what an rpcdaemon request does.
func BenchmarkHistorySeekInFiles(b *testing.B) {
	db, h, txs := filledHistory(b, true)
	collateAndMergeHistory(b, db, h, txs, true)

	ht := h.beginForTests()
	defer ht.Close()

	requirePagedHistoryFiles(b, ht)

	keys := make([][]byte, 0, 31)
	for keyNum := uint64(1); keyNum <= 31; keyNum++ {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, keyNum)
		k[0] = 1
		keys = append(keys, k)
	}

	seek := func(b *testing.B, ht *HistoryRoTx, i int) {
		_, _, err := ht.historySeekInFiles(keys[i%len(keys)], uint64(i)%txs+1)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Run("warm", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			seek(b, ht, i)
			i++
		}
	})

	b.Run("coldReaders", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			ht.pagedGetters = nil
			seek(b, ht, i)
			i++
		}
	})

	b.Run("coldTx", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			fresh := h.beginForTests()
			seek(b, fresh, i)
			fresh.Close()
			i++
		}
	})
}

// BenchmarkHistoryRangePaged walks merged (page-compressed) history files, which is
// where PagedReader decodes a page per Reset. BenchmarkHistoryRange_MultiFile keeps
// its files un-merged, so it never reaches that path.
func BenchmarkHistoryRangePaged(b *testing.B) {
	ctx := b.Context()

	db, h, txs := filledHistory(b, true)
	collateAndMergeHistory(b, db, h, txs, true)

	tx, err := db.BeginRo(ctx)
	require.NoError(b, err)
	defer tx.Rollback()

	ic := h.beginForTests()
	defer ic.Close()
	requirePagedHistoryFiles(b, ic)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		it, err := ic.HistoryRange(0, int(txs), order.Asc, -1, tx)
		require.NoError(b, err)
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(b, err)
		}
		it.Close()
	}
}

func BenchmarkRangeAsOf_FileUpperBound(b *testing.B) {
	ctx := b.Context()
	db, h, txs := filledHistory(b, true)
	collateHistory(b, db, h, txs)
	tx := beginRo(b, db)
	hc := h.beginForTests()
	defer hc.Close()
	require.Greater(b, len(hc.files), 1)

	key := func(n byte) []byte { return []byte{1, 0, 0, 0, 0, 0, 0, n} }
	for _, tc := range []struct {
		name     string
		from, to []byte
		want     int
	}{
		{"empty", key(0), key(1), 0},
		{"sparse", key(30), key(31), 1},
		{"dense", key(1), key(31), 30},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				it, err := hc.RangeAsOf(ctx, txs/2, tc.from, tc.to, order.Asc, kv.Unlim, tx)
				if err != nil {
					b.Fatal(err)
				}
				n, err := stream.CountKV(it)
				it.Close()
				if err != nil {
					b.Fatal(err)
				}
				if n != tc.want {
					b.Fatalf("got %d keys, want %d", n, tc.want)
				}
			}
		})
	}
}

// collateHistory collates all steps into separate per-step files without merging them.
// This leaves many small files in the heap, exercising heap operations during iteration.
func collateHistory(b *testing.B, db kv.RwDB, h *History, txs uint64) {
	b.Helper()
	ctx := b.Context()
	tx, err := db.BeginRwNosync(ctx)
	require.NoError(b, err)
	defer tx.Rollback()
	for step := kv.Step(0); step < kv.Step(txs/h.stepSize)-1; step++ {
		require.NoError(b, h.collateBuildIntegrate(ctx, step, tx, background.NewProgressSet()))
	}
	require.NoError(b, tx.Commit())
}

func BenchmarkHistoryDump(b *testing.B) {
	db, h, txs := filledHistory(b, true)
	collateAndMergeHistory(b, db, h, txs, true)
	ht := h.beginForTests()
	defer ht.Close()
	requirePagedHistoryFiles(b, ht)
	key := []byte{1, 0, 0, 0, 0, 0, 0, 1}
	last := []byte{1, 0, 0, 0, 0, 0, 0, 31}
	absent := []byte{1, 0, 0, 0, 0, 0, 0, 32}
	for _, tc := range []struct {
		name string
		key  *[]byte
	}{{"all", nil}, {"key", &key}, {"last", &last}, {"absent", &absent}} {
		b.Run(tc.name, func(b *testing.B) {
			count := 0
			visit := func([]byte, uint64, []byte) error {
				count++
				return nil
			}
			for b.Loop() {
				if err := ht.HistoryDump(-1, -1, tc.key, visit); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(count)/float64(b.N), "values/op")
		})
	}
}
