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

// The shape the soak hit: a deep unwind to step 379 removed the rcache file
// covering 256-384, because the history it would be regenerated from had been
// pruned past the target. Re-execution resumes at the boundary, so the removed
// range below it comes back from the network or not at all.
func TestARemovedStraddlerBelowTheBoundaryIsRefetched(t *testing.T) {
	t.Parallel()
	require.Equal(t, ReacquireRefetch, reacquisitionFor(true, 256, 379),
		"re-execution starts at 379 and never reaches step 256")
}

// A removed file that starts at or above the boundary is inside the replayed
// span, so asking the network for it would fetch what this node is about to
// produce.
func TestARemovedFileAboveTheBoundaryIsRebuilt(t *testing.T) {
	t.Parallel()
	require.Equal(t, ReacquireRebuild, reacquisitionFor(true, 384, 379))
	require.Equal(t, ReacquireRebuild, reacquisitionFor(true, 379, 379),
		"the boundary step itself is replayed")
}

// A range the node no longer wants is withdrawn rather than left missing, so a
// gap never has to stand in for a decision nobody recorded. The exit reaches
// below the boundary only: withdrawing releases a read, and the span a replay
// is restoring is not the read side's to shrink.
func TestAnUnwantedRangeIsWithdrawn(t *testing.T) {
	t.Parallel()
	require.Equal(t, ReacquireWithdrawn, reacquisitionFor(false, 256, 379))
}

// Execution recovers a set and cannot replay a span while skipping one range
// inside it, so retention has no say there. Asking what the node wants before
// asking which side of the boundary the range falls lets the floor take a range
// out of the set the replay is restoring, leaving the recovery unable to finish.
func TestTheReplaySpanIsRebuiltWhateverRetentionWants(t *testing.T) {
	t.Parallel()
	require.Equal(t, ReacquireRebuild, reacquisitionFor(false, 384, 379))
	require.Equal(t, ReacquireRebuild, reacquisitionFor(false, 379, 379),
		"the boundary step itself is inside the span")
}

// Routing a cut file to the wrong side of the boundary is how a range goes
// missing: a rebuild starts at the boundary and runs forward, so a file whose
// range starts below it is one nothing returns. The boundary read here is the
// classifier's own, so the two sides cannot drift apart.
func TestAFileCutFromBelowTheBoundaryComesBackFromAPeer(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1_000)

	below := planStateFileUnwind(&snapshot.FileEntry{FromStep: 384, ToStep: 400}, stepSize, 396*stepSize, 0, false)
	require.Equal(t, ReacquireRefetch, recoveryOfCutFile(below, 384),
		"a range starting below the boundary is refetched")

	above := planStateFileUnwind(&snapshot.FileEntry{FromStep: 397, ToStep: 400}, stepSize, 396*stepSize, 0, false)
	require.Equal(t, ReacquireRebuild, recoveryOfCutFile(above, 397),
		"a range inside the replayed span is rebuilt")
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
