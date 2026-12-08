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

package rpccfg

import (
	"math"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/estimate"
)

// The default follows reth's max(cores-2, 2), but gives one slot per four times the trace limit of memory at most, so
// one per 2 GiB at the default limit.
func TestDefaultTraceConcurrency(t *testing.T) {
	const gib = 1 << 30
	for _, c := range []struct {
		procs  int
		memory uint64
		limit  int
		want   int
	}{
		{procs: 1, memory: 16 * gib, limit: DefaultTraceLimit, want: 2},
		{procs: 8, memory: 16 * gib, limit: DefaultTraceLimit, want: 6},
		{procs: 64, memory: 16 * gib, limit: DefaultTraceLimit, want: 8},
		{procs: 64, memory: 64 * gib, limit: DefaultTraceLimit, want: 32},
		{procs: 8, memory: 1 * gib, limit: DefaultTraceLimit, want: 1},
		{procs: 64, memory: 0, limit: DefaultTraceLimit, want: 62},
		{procs: 64, memory: 64 * gib, limit: 2 * gib, want: 8},
		{procs: 64, memory: 64 * gib, limit: 128 << 20, want: 62},
		{procs: 64, memory: 16 * gib, limit: 0, want: 8},
		{procs: 64, memory: 64 * gib, limit: 1<<62 + 1, want: 1},
		{procs: 64, memory: 64 * gib, limit: math.MaxInt64, want: 1},
	} {
		require.Equal(t, c.want, traceConcurrency(c.procs, c.memory, c.limit), "%d procs, %d bytes, limit %d", c.procs, c.memory, c.limit)
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(64))
	require.Equal(t, traceConcurrency(64, estimate.TotalMemory(), 2*gib), DefaultTraceConcurrency(2*gib))
}
