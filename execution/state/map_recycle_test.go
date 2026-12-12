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

package state

import (
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/stretchr/testify/require"
)

// The tracker must settle near p75 of a steady stream (up:down = 3:1), and an outlier must not
// drag the estimate up to the spike — the property that keeps the reclaim limit anchored to
// typical load.
func TestPercentileTrackerSettlesNearP75(t *testing.T) {
	var tr percentileTracker
	// Stream uniformly from [0,100): p75 ≈ 75.
	for i := range 20000 {
		tr.observe((i * 37) % 100)
	}
	est := tr.est.Load()
	require.InDelta(t, 75, est, 8, "tracker should settle near p75 of the stream")

	// A single 100000 outlier moves the estimate by at most one up-step.
	before := tr.est.Load()
	tr.observe(100000)
	require.LessOrEqual(t, tr.est.Load()-before, int64(sizePercentileUp), "an outlier moves the estimate by at most one step")
}

// clearMap must empty the map (no stragglers left by deleting during RangeRelaxed) and keep
// the grown table so the next block refills it without re-growing — the per-block recycle that
// replaces xsync Clear's fresh-min-table allocation.
func TestClearMapEmptiesAndReusesBuffer(t *testing.T) {
	m := xsync.NewMap[int, int](xsync.WithGrowOnly())
	for i := range 5000 {
		m.Store(i, i)
	}
	require.Equal(t, 5000, m.Size())

	clearMap(m)
	require.Equal(t, 0, m.Size(), "clearMap must remove every entry")

	grewBefore := m.Stats().TotalGrowths
	for i := range 5000 {
		m.Store(i, i)
	}
	require.Equal(t, 5000, m.Size())
	require.Equal(t, grewBefore, m.Stats().TotalGrowths, "refill after clearMap must reuse the table, not re-grow it")
}
