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

package rpctest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLatencyPercentiles(t *testing.T) {
	for _, tc := range []struct {
		n             int
		p50, p90, p99 float64
	}{
		{0, 0, 0, 0},
		{1, 1, 1, 1},
		{9, 5, 9, 9},
		{50, 26, 46, 50},
		{99, 50, 90, 99},
		{100, 51, 91, 100},
		{199, 100, 180, 198},
		{1000, 501, 901, 991},
	} {
		samples := make([]int, tc.n)
		for i := range samples {
			samples[i] = (tc.n - i) * 1000
		}

		p50, p90, p99 := latencyPercentiles(samples)
		require.Equal(t, []float64{tc.p50, tc.p90, tc.p99}, []float64{p50, p90, p99}, "%d samples", tc.n)
	}
}

func TestLatencyPercentilesPreserveWindow(t *testing.T) {
	samples := make([]int, 1000)
	for i := range samples {
		samples[i] = 1000
		if i < 10 {
			samples[i] = 1_000_000
		}
	}

	_, _, p99 := latencyPercentiles(samples)
	require.Equal(t, 1000.0, p99)
	for range 10 {
		samples = append(samples[1:], 1000)
	}
	_, _, p99 = latencyPercentiles(samples)
	require.Equal(t, 1.0, p99)
}
