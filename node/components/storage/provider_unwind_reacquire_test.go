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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A derived file covers a range, and a cut lands inside one of them. The range
// is what decides where the file comes back from: one reaching past the cut
// holds content the replay produces, and a supplier's copy of it carries the
// content the cut had just removed.
func TestARangeContainingTheCutIsRebuilt(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)
	require.Equal(t, ReacquireRebuild, reacquisitionFor(true, 384*stepSize, 379*stepSize),
		"the range reaches past the cut, so it is this node's to rebuild")
}

// A range ending at or before the cut holds nothing the replay produces, so
// re-execution never reaches it and the network is the only source left.
func TestOnlyARangeWhollyBelowTheCutIsRefetched(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)
	require.Equal(t, ReacquireRefetch, reacquisitionFor(true, 379*stepSize, 379*stepSize))
}

// A removed file that starts at or above the boundary is inside the replayed
// span, so asking the network for it would fetch what this node is about to
// produce.
func TestARemovedFileAboveTheBoundaryIsRebuilt(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)
	require.Equal(t, ReacquireRebuild, reacquisitionFor(true, 400*stepSize, 379*stepSize))
}

// A range the node no longer wants is withdrawn rather than left missing, so a
// gap never has to stand in for a decision nobody recorded. The exit reaches
// below the boundary only: withdrawing releases a read, and the span a replay
// is restoring is not the read side's to shrink.
func TestAnUnwantedRangeIsWithdrawn(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)
	require.Equal(t, ReacquireWithdrawn, reacquisitionFor(false, 379*stepSize, 379*stepSize))
}

// Execution recovers a set and cannot replay a span while skipping one range
// inside it, so retention has no say there. Asking what the node wants before
// asking whether the range reaches past the cut lets the floor take a range out
// of the set the replay is restoring, leaving the recovery unable to finish.
func TestTheReplaySpanIsRebuiltWhateverRetentionWants(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)
	require.Equal(t, ReacquireRebuild, reacquisitionFor(false, 400*stepSize, 379*stepSize))
}

// A cut inside a step leaves the step's own file holding content above the
// target. Reading the disposition off the step the file starts on calls it
// below the boundary and sends the node to a supplier, whose copy is the whole
// step — the state the cut had just removed.
func TestAStepTheCutLandsInsideIsRebuilt(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)

	inside := planStateFileUnwind(&snapshot.FileEntry{FromStep: 414, ToStep: 415}, stepSize, 414*stepSize+870, 0, false)
	require.Equal(t, ReacquireRebuild, recoveryOfCutFile(inside),
		"the cut sits inside the step, so the file holds state above it")

	wide := planStateFileUnwind(&snapshot.FileEntry{FromStep: 384, ToStep: 400}, stepSize, 396*stepSize, 0, false)
	require.Equal(t, ReacquireRebuild, recoveryOfCutFile(wide),
		"a multi-step range reaching past the cut is rebuilt too")
}

// Every name a cut retracts is one it will not rebuild, which is not the same
// as one a peer may supply: the cut removed most of them because their range
// lies past the target, and re-execution produces that range. Releasing the
// whole retraction asks the network for what the node is about to make.
func TestOnlyTheRangeARebuildCannotReachIsOwedToAPeer(t *testing.T) {
	t.Parallel()
	retracted := []string{
		"v2.0-accounts.414-415.kv",
		"v1.1-004310-004311-headers.seg",
		"v3.1-rcache.256-384.kv",
	}
	require.Equal(t, []string{"v3.1-rcache.256-384.kv"},
		namesAPeerMaySupply(retracted, []string{"v3.1-rcache.256-384.kv"}),
		"only the range the rebuild cannot reach comes from the network")
}

// A cut that owes nothing to a peer releases nothing to one. Stated against
// its mistake: the empty refetch set is exactly the common case, and reading it
// as "no narrowing" releases the whole cut.
func TestACutThatOwesNoRefetchReleasesNothing(t *testing.T) {
	t.Parallel()
	require.Empty(t, namesAPeerMaySupply([]string{"v2.0-accounts.414-415.kv"}, nil))
}
