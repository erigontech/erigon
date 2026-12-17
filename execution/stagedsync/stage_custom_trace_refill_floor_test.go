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

package stagedsync_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/stagedsync"
)

// A refill's floor is a file coordinate: a txNum on a step boundary, which
// usually falls inside a block rather than on its first txNum. Replay is
// whole-block, so starting at the block that holds the floor reads history
// below it - the history a pruned node does not keep, which is what makes the
// range unreplayable.
func TestARefillStartsAtOrAboveTheFloorThatAsksForIt(t *testing.T) {
	t.Parallel()

	require.Equal(t, uint64(4030830),
		stagedsync.RefillFromBlock(4030829, 149999590, 150000000),
		"a floor inside a block starts the replay at the next block")

	require.Equal(t, uint64(4030829),
		stagedsync.RefillFromBlock(4030829, 149999590, 149999590),
		"a floor on a block's own first txNum starts the replay at that block")
}
