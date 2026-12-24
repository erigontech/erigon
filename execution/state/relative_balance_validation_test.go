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

package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

// R9 validation-soundness contract, mirroring spec/cellstore/CellStore.lean (namespace
// Relative): the balance apply-resolve the next pass implements must satisfy these properties.
// They are the Go image of the Lean theorems relative_read_sound (reorder-invariance /
// no false conflict), absolute_is_barrier, and foldl_step_allRelative (baseline + sum).
//
// The resolution is modelled here as the apply primitive will compute it: a relative write adds a
// signed delta (magnitude + increase sign, the shape StripBalanceWrite already returns); an
// absolute write sets the value and cuts off everything beneath it. Balance resolves from
// (baseline, cells) alone — never an in-block materialized record. When the apply path gains
// the real resolver, these assertions retarget onto it unchanged.

type balKind int

const (
	balRelative balKind = iota
	balAbsolute
)

// balCell is the Go image of the Lean Relative.Cell: a tx-indexed balance write with a kind.
// For a relative write, amt is the delta magnitude and increase its sign.
type balCell struct {
	txi      int
	amt      uint256.Int
	increase bool
	kind     balKind
}

// resolveBalanceCells is the Go image of Lean Relative.resolveBalance: resolve the cells ≤ t over
// the baseline in tx order — an absolute cell sets (barrier), a relative cell adds its signed delta.
func resolveBalanceCells(baseline uint256.Int, cells []balCell, t int) uint256.Int {
	acc := baseline
	for _, c := range cells {
		if c.txi > t {
			continue
		}
		switch c.kind {
		case balAbsolute:
			acc = c.amt
		case balRelative:
			if c.increase {
				acc.Add(&acc, &c.amt)
			} else {
				acc.Sub(&acc, &c.amt)
			}
		}
	}
	return acc
}

func rel(txi int, amt uint64, increase bool) balCell {
	return balCell{txi: txi, amt: *uint256.NewInt(amt), increase: increase, kind: balRelative}
}

func abs(txi int, amt uint64) balCell {
	return balCell{txi: txi, amt: *uint256.NewInt(amt), kind: balAbsolute}
}

// TestR9_RelativeDeltasCommute mirrors Lean rel_commute / credit_comm / relative_read_sound:
// reordering relative deltas (what a re-run or concurrent credits do) yields the same balance,
// so a relative-balance read is never invalidated by reordering — no false conflict.
func TestR9_RelativeDeltasCommute(t *testing.T) {
	t.Parallel()
	base := *uint256.NewInt(100)
	order1 := []balCell{rel(1, 5, true), rel(2, 3, true), rel(3, 10, false)}
	order2 := []balCell{rel(3, 10, false), rel(1, 5, true), rel(2, 3, true)}
	order3 := []balCell{rel(2, 3, true), rel(3, 10, false), rel(1, 5, true)}

	got1 := resolveBalanceCells(base, order1, 9)
	got2 := resolveBalanceCells(base, order2, 9)
	got3 := resolveBalanceCells(base, order3, 9)

	require.Equal(t, got1, got2, "reordering relative deltas must not change the resolved balance")
	require.Equal(t, got1, got3, "reordering relative deltas must not change the resolved balance")
	require.Equal(t, *uint256.NewInt(98), got1, "100 + 5 + 3 - 10 = 98") // 100+5+3-10
}

// TestR9_BaselinePlusSum mirrors Lean foldl_step_allRelative: an all-relative window resolves
// to baseline + the net signed delta sum — the running total is never read.
func TestR9_BaselinePlusSum(t *testing.T) {
	t.Parallel()
	base := *uint256.NewInt(7)
	cells := []balCell{rel(1, 2, true), rel(2, 3, true), rel(3, 4, true)}
	require.Equal(t, *uint256.NewInt(16), resolveBalanceCells(base, cells, 3), "7 + 2 + 3 + 4 = 16")
}

// TestR9_AbsoluteIsBarrier mirrors Lean absolute_is_barrier / withAbsoluteBarrier: an absolute
// write resets the running balance and cuts off every relative cell beneath it, so only writes
// at or above the barrier count. A read below an absolute barrier is therefore legitimately
// invalidated (the value genuinely changes), unlike reordering relative deltas.
func TestR9_AbsoluteIsBarrier(t *testing.T) {
	t.Parallel()
	base := *uint256.NewInt(0)
	// rel +100 at tx1, absolute =7 at tx2 (barrier), rel +5 at tx3 -> 7 + 5 = 12.
	cells := []balCell{rel(1, 100, true), abs(2, 7), rel(3, 5, true)}
	require.Equal(t, *uint256.NewInt(12), resolveBalanceCells(base, cells, 3),
		"an absolute barrier discards the earlier +100; only 7 + 5 counts")

	// Inserting a relative delta BELOW the barrier does not change the post-barrier result.
	withInsert := []balCell{rel(0, 999, true), rel(1, 100, true), abs(2, 7), rel(3, 5, true)}
	require.Equal(t, *uint256.NewInt(12), resolveBalanceCells(base, withInsert, 3),
		"a relative delta below an absolute barrier is cut off by the barrier")
}

// TestR9_CoinbaseHotspot mirrors Lean coinbaseHotspot: a zero base with two fee credits and a
// base-fee burn (all relative) resolves to their sum, order-independent — the hot coinbase takes
// concurrent relative credits with no conflict and no materialized record.
func TestR9_CoinbaseHotspot(t *testing.T) {
	t.Parallel()
	hotspot := []balCell{rel(1, 2, true), rel(2, 3, true), rel(3, 4, true)}
	require.Equal(t, *uint256.NewInt(9), resolveBalanceCells(*uint256.NewInt(0), hotspot, 3), "0 + 2 + 3 + 4 = 9")
}
