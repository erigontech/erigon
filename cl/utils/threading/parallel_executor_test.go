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

package threading

import (
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParallelChunksVisitsEachItemOnce(t *testing.T) {
	for _, n := range []int{0, 1, 1023, 2048, 5001, 100_003} {
		visits := make([]int, n)
		ParallelChunks(n, func(from, to int) {
			for i := from; i < to; i++ {
				visits[i]++
			}
		})
		for i := range visits {
			require.Equal(t, 1, visits[i], "n=%d i=%d", n, i)
		}
	}
}

func TestParallelChunksSplitsWork(t *testing.T) {
	previous := runtime.GOMAXPROCS(8)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	for _, tc := range []struct {
		n    int
		want [][2]int
	}{
		{n: 2047, want: [][2]int{{0, 2047}}},
		{n: 2048, want: [][2]int{{0, 1024}, {1024, 2048}}},
		{n: 3073, want: [][2]int{{0, 1024}, {1024, 2048}, {2048, 3073}}},
		{n: 8 * 2000, want: [][2]int{{0, 2000}, {2000, 4000}, {4000, 6000}, {6000, 8000}, {8000, 10000}, {10000, 12000}, {12000, 14000}, {14000, 16000}}},
	} {
		var mu sync.Mutex
		var got [][2]int
		ParallelChunks(tc.n, func(from, to int) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, [2]int{from, to})
		})
		slices.SortFunc(got, func(a, b [2]int) int { return a[0] - b[0] })
		require.Equal(t, tc.want, got, "n=%d", tc.n)
	}
}
