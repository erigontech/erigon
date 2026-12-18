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

package fileset

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The accounts history set a mid-step unwind left behind: one wide span from a
// regeneration and one step-named span written over its end. Neither contains
// the other, so both cull predicates keep them.
var (
	wideRegen = Range{From: 150_000_000, To: 156_147_589}
	stepTail  = Range{From: 155_859_375, To: 156_250_000}
	frontier  = uint64(156_250_000)
)

func TestAPartialOverlapIsRefusedByTiling(t *testing.T) {
	t.Parallel()

	spans := []Range{wideRegen, stepTail}

	require.Empty(t, CullPlan(taggedOf(spans), frontier),
		"neither span is past tip nor a proper subset, so culling keeps both")

	end, holed := CoverageEnd(spans)
	require.True(t, holed, "a span beginning below the previous end must be refused")
	require.Equal(t, wideRegen.To, end, "coverage stops where the overlap begins")
	require.False(t, Tiles(spans, frontier))
}

func TestAnAnchoredTailTiles(t *testing.T) {
	t.Parallel()

	anchored := []Range{wideRegen, {From: wideRegen.To, To: frontier}}

	end, holed := CoverageEnd(anchored)
	require.False(t, holed)
	require.Equal(t, frontier, end)
	require.True(t, Tiles(anchored, frontier))
}

func taggedOf(rs []Range) []Tagged {
	out := make([]Tagged, 0, len(rs))
	for _, r := range rs {
		out = append(out, Tagged{Range: r})
	}
	return out
}

// After a rewind the catalogue still offers the wider, merged spans while the
// node holds only the cut pieces. Local is then a proper subset of available,
// which is the overlap period and not a defect.
var (
	heldAfterRewind = []Range{{From: 0, To: 150_000_000}, wideRegen}
	heldFrontier    = wideRegen.To
	offeredMerged   = Range{From: 0, To: frontier}
)

func TestALaggingLocalSetIsCompleteAgainstItsOwnFrontier(t *testing.T) {
	t.Parallel()

	require.True(t, Tiles(heldAfterRewind, heldFrontier),
		"the held pieces tile up to where the node has got to")
	require.False(t, Tiles(heldAfterRewind, frontier),
		"measured against the advertised frontier the same sound set looks holed")
	require.True(t, LagsBehind(heldAfterRewind, []Range{offeredMerged}, heldFrontier),
		"every held span sits inside an offered one and the held set tiles: a transient, not a gap")
}

func TestAnUnheldSpanMayNotSupersedeAHeldOne(t *testing.T) {
	t.Parallel()

	items := append(taggedOf(heldAfterRewind), Tagged{Range: offeredMerged, OfferOnly: true})

	require.Len(t, StaleNonMaximal(items), 2,
		"containment alone culls both held pieces in favour of a span nobody holds")
	require.Empty(t, StaleNonMaximalHeld(items),
		"an offer-only span supersedes nothing: the node would lose coverage it has")
}

func TestAnIncompleteSpanIsDroppedAndTheSetStopsTiling(t *testing.T) {
	t.Parallel()

	items := []Tagged{
		{Range: Range{From: 0, To: 150_000_000}},
		{Range: wideRegen, Missing: ConstituentBTree},
	}

	require.True(t, Tiles(rangesOf(items), heldFrontier),
		"as written down the set tiles")
	require.False(t, Tiles(VisibleSpans(items), heldFrontier),
		"the reader drops what it cannot use, and the remainder no longer tiles")

	incomplete := IncompleteSpans(items)
	require.Len(t, incomplete, 1)
	require.Equal(t, ConstituentBTree, incomplete[0].Missing,
		"the cause stays nameable: a missing b-tree, not a coverage gap")
}

func TestADerivedClaimIsBoundedByEverySource(t *testing.T) {
	t.Parallel()

	const claim = uint64(156_250_000)

	require.True(t, BoundedBySources(claim, []uint64{claim, claim + 1}))
	require.False(t, BoundedBySources(claim, []uint64{claim + 1, claim - 1}),
		"one source reaching the claim says nothing about the other")
	require.False(t, BoundedBySources(claim, []uint64{1}),
		"a source held but reaching short of the claim does not bound it")
}

func rangesOf(items []Tagged) []Range {
	out := make([]Range, 0, len(items))
	for _, it := range items {
		out = append(out, it.Range)
	}
	return out
}

// A producer publishing a span staggered against one already held writes the one
// shape no reader rule removes, so the set is refused later for a gap that names
// neither file.
func TestStaggeredAgainst_NamesThePairNoReaderRuleRemoves(t *testing.T) {
	held := []Range{{From: 0, To: 100}, {From: 100, To: 200}}

	for _, tc := range []struct {
		name     string
		incoming Range
		want     int
	}{
		{"disjoint above", Range{From: 200, To: 300}, -1},
		{"exactly tiling a held span", Range{From: 100, To: 200}, -1},
		{"nested inside a held span", Range{From: 120, To: 160}, -1},
		{"nesting two held spans", Range{From: 0, To: 200}, -1},
		{"beginning inside a held span", Range{From: 50, To: 150}, 0},
		{"ending inside a held span", Range{From: 150, To: 250}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, StaggeredAgainst(tc.incoming, len(held), func(i int) Range { return held[i] }))
		})
	}
}
