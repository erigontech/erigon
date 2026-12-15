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
// gap never has to stand in for a decision nobody recorded.
func TestAnUnwantedRangeIsWithdrawn(t *testing.T) {
	t.Parallel()
	require.Equal(t, ReacquireWithdrawn, reacquisitionFor(false, 256, 379))
	require.Equal(t, ReacquireWithdrawn, reacquisitionFor(false, 384, 379))
}
