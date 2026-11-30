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

package commands

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func kvFiles(ranges ...[2]uint64) []commitmentKV {
	out := make([]commitmentKV, 0, len(ranges))
	for _, r := range ranges {
		out = append(out, commitmentKV{fromStep: r[0], toStep: r[1]})
	}
	return out
}

// The layout that broke the soak: every commitment file arrived merged,
// so regime 3 had no per-step file and the node could not build one
// within the wait — it was less than a step short of the next boundary.
func TestRebuildTargetStep_PicksShallowestMergedBoundary(t *testing.T) {
	files := kvFiles([2]uint64{0, 256}, [2]uint64{256, 384}, [2]uint64{384, 392}, [2]uint64{392, 396})

	step, ok := rebuildTargetStep(files)
	require.True(t, ok)
	require.Equal(t, uint64(392), step,
		"unwinding to the newest merged file's start rebuilds 393..396 one step at a time")
}

func TestRebuildTargetStep_RefusesWhenRebuildWouldBeTooDeep(t *testing.T) {
	_, ok := rebuildTargetStep(kvFiles([2]uint64{0, 256}))
	require.False(t, ok, "a 256-step rebuild costs more than the iteration it prepares")
}

func TestRebuildTargetStep_RefusesWithNoMergedFile(t *testing.T) {
	_, ok := rebuildTargetStep(kvFiles([2]uint64{394, 395}, [2]uint64{395, 396}))
	require.False(t, ok, "nothing to trim: these are already per-step")
}

// The budget is distance from the frontier, not the file's own width —
// unwinding into any merged file trims everything above it too.
func TestRebuildTargetStep_BudgetIsDistanceFromFrontier(t *testing.T) {
	_, ok := rebuildTargetStep(kvFiles([2]uint64{384, 386}, [2]uint64{386, 396}))
	require.False(t, ok, "shallowest merged boundary is 386, twelve steps below the frontier")

	step, ok := rebuildTargetStep(kvFiles([2]uint64{384, 386}, [2]uint64{386, 390}))
	require.True(t, ok)
	require.Equal(t, uint64(386), step)
}

func TestRebuildTargetStep_EmptyInput(t *testing.T) {
	_, ok := rebuildTargetStep(nil)
	require.False(t, ok)
}
