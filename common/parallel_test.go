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

package common

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParallelChunksCoversEachIndexOnce(t *testing.T) {
	for _, n := range []int{0, 1, 31, 32, 33, 1000} {
		seen := make([]atomic.Int32, n)
		ParallelChunks(n, 32, func(lo, hi int) {
			assert.LessOrEqual(t, hi-lo, max(32, n))
			for i := lo; i < hi; i++ {
				seen[i].Add(1)
			}
		})
		for i := range seen {
			require.Equal(t, int32(1), seen[i].Load(), "n=%d i=%d", n, i)
		}
	}
}

func TestParallelChunksKeepsSmallWorkOnOneChunk(t *testing.T) {
	var calls atomic.Int32
	ParallelChunks(32, 32, func(lo, hi int) {
		calls.Add(1)
		assert.Equal(t, 0, lo)
		assert.Equal(t, 32, hi)
	})
	require.Equal(t, int32(1), calls.Load())
}
