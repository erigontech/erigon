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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParallelChunksVisitsEachItemOnce(t *testing.T) {
	for _, n := range []int{0, 1, 1023, 2048, 5001, 100_003} {
		visits := make([]int, n)
		require.NoError(t, ParallelChunks(n, func(from, to int) error {
			for i := from; i < to; i++ {
				visits[i]++
			}
			return nil
		}))
		for i := range visits {
			require.Equal(t, 1, visits[i], "n=%d i=%d", n, i)
		}
	}
}

func TestParallelChunksReturnsError(t *testing.T) {
	want := errors.New("boom")
	for _, n := range []int{10, 100_000} {
		require.ErrorIs(t, ParallelChunks(n, func(_, to int) error {
			if to == n {
				return want
			}
			return nil
		}), want)
	}
}
