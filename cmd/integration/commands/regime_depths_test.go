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
	"os"
	"path/filepath"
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

func domainDirWith(t *testing.T, names ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
	}
	require.NoError(t, os.Mkdir(filepath.Join(dir, "v1.2-commitment.0-64.kv.d"), 0o755))
	return dir
}

// Coordinates.stepOf: the scan reads a step range from a name that may spell
// its bounds either way. Up to the naming pivot the name carries steps; from
// it the name carries txNums and the step range has to be derived.
func TestScanCommitmentKVFilesReadsBothNamings(t *testing.T) {
	t.Parallel()

	const stepSize = 1000
	dir := domainDirWith(t,
		"v1.2-commitment.256-384.kv",
		"v4.0-commitment.384000-392000.kv",
	)

	files, err := scanCommitmentKVFiles(dir, stepSize)
	require.NoError(t, err)
	require.Equal(t, []commitmentKV{
		{name: "v1.2-commitment.256-384.kv", fromStep: 256, toStep: 384},
		{name: "v4.0-commitment.384000-392000.kv", fromStep: 384, toStep: 392},
	}, files)
}

// Only this domain's whole .kv files answer. Another domain's file, an index
// beside it, a directory and an empty range are each something the regime
// thresholds must not be computed from.
func TestScanCommitmentKVFilesIgnoresWhatIsNotACommitmentValueFile(t *testing.T) {
	t.Parallel()

	dir := domainDirWith(t,
		"v1.2-accounts.256-384.kv",
		"v1.2-commitment.256-384.kvei",
		"v1.2-commitment.384-384.kv",
		"not-a-snapshot-name.kv",
	)

	files, err := scanCommitmentKVFiles(dir, 1000)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestScanCommitmentKVFilesOrdersByStep(t *testing.T) {
	t.Parallel()

	dir := domainDirWith(t,
		"v1.2-commitment.384-392.kv",
		"v1.2-commitment.0-256.kv",
		"v1.2-commitment.256-384.kv",
	)

	files, err := scanCommitmentKVFiles(dir, 1000)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 256, 384}, []uint64{files[0].fromStep, files[1].fromStep, files[2].fromStep})
}

func TestScanCommitmentKVFilesReportsAnUnreadableDir(t *testing.T) {
	t.Parallel()

	_, err := scanCommitmentKVFiles(filepath.Join(t.TempDir(), "absent"), 1000)
	require.Error(t, err)
}

// The four regimes choose a target by how the target step is stored, so none
// of them deliberately lands in the step the node is still building. Every
// campaign-ending defect in the week to 2026-12-28 sat on that boundary: the
// walk range (410, 411], commitment step [410, 411) absent, and the file
// partition's gap at 410→411. A regime that names it is what makes those
// reproducible instead of waiting for a leg to roll into one.
func TestVolatileTargetStep_LandsInTheStepBelowTheNewestBoundary(t *testing.T) {
	step, ok := volatileTargetStep(kvFiles([2]uint64{0, 256}, [2]uint64{256, 400}, [2]uint64{400, 410}, [2]uint64{410, 411}))
	require.True(t, ok)
	require.Equal(t, uint64(410), step,
		"the frontier is 411, so crossing it means unwinding into 410")
}

// The newest file being merged does not move the boundary: the step below the
// frontier is still the one forward recovery has to rebuild across.
func TestVolatileTargetStep_AMergedFrontierStillNamesTheStepBelowIt(t *testing.T) {
	step, ok := volatileTargetStep(kvFiles([2]uint64{0, 256}, [2]uint64{256, 400}, [2]uint64{400, 408}))
	require.True(t, ok)
	require.Equal(t, uint64(407), step)
}

// Order is not guaranteed by the scan's caller, and the frontier is a maximum.
func TestVolatileTargetStep_TakesTheMaximumWhateverTheOrder(t *testing.T) {
	step, ok := volatileTargetStep(kvFiles([2]uint64{410, 411}, [2]uint64{0, 256}, [2]uint64{256, 410}))
	require.True(t, ok)
	require.Equal(t, uint64(410), step)
}

func TestVolatileTargetStep_RefusesWithNoStepBelowTheFrontier(t *testing.T) {
	_, ok := volatileTargetStep(kvFiles([2]uint64{0, 1}))
	require.False(t, ok, "frontier 1 leaves no step to unwind into")

	_, ok = volatileTargetStep(nil)
	require.False(t, ok)
}

// The regimes read as a progression — db, db, volatile snapshots, settled
// snapshots, merged snapshots — so the emitted CSVs must follow that order
// whatever order they were computed in. Execution order is randomised later;
// this is about the list being comprehensible.
func TestDepthsAndRegimes_OrderedByRegimeProgression(t *testing.T) {
	depths, regimes := depthsAndRegimes([]regimeDepth{
		{regime: 4, depth: 47164},
		{regime: 1, depth: 33},
		{regime: 5, depth: 165470},
		{regime: 3, depth: 15161},
		{regime: 2, depth: 4903},
	})
	require.Equal(t, "33,4903,15161,47164,165470", depths)
	require.Equal(t, "1,2,3,4,5", regimes)
}

// The volatile regime is the one that can be unavailable. Dropping it must not
// renumber the regimes that remain, or a consumer mapping regime to mode would
// silently relabel settled snapshots as volatile ones.
func TestDepthsAndRegimes_AMissingRegimeDoesNotRenumberTheRest(t *testing.T) {
	depths, regimes := depthsAndRegimes([]regimeDepth{
		{regime: 1, depth: 33},
		{regime: 2, depth: 4903},
		{regime: 4, depth: 47164},
		{regime: 5, depth: 165470},
	})
	require.Equal(t, "33,4903,47164,165470", depths)
	require.Equal(t, "1,2,4,5", regimes,
		"regime 4 stays 4 so mode_c still means a settled per-step file")
}
