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

package stages

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

// The store anchors its clock at the anchor state's slot, so after a restart it sits behind
// the wall clock the downloader samples for what to request. Every block above the store's
// slot is then refused as too early, and the stage cannot progress until it ticks.
func TestForwardSync_TickCarriesTheStoreToTheWallClock(t *testing.T) {
	const slotsBehind = 20
	f := newLockOrderFixtureBehind(t, 64, slotsBehind, nil, common.Hash{}, false, nil)

	wallSlot := f.cfg.ethClock.GetCurrentSlot()
	require.EqualValues(t, slotsBehind, wallSlot-f.cfg.forkChoice.Slot(),
		"fixture must put the store behind the wall clock")

	tickForkChoiceToWallClock(f.cfg)

	require.EqualValues(t, wallSlot, f.cfg.forkChoice.Slot())
}

// The stale-progress detector reads currentSlot, so a batch that fails after importing part
// of its range must still record what it imported.
func TestForwardSync_FailedBatchKeepsTheProgressItMade(t *testing.T) {
	var currentSlot atomic.Uint64
	currentSlot.Store(100)

	require.True(t, storeForwardSyncProgress(&currentSlot, 100, 140))
	require.EqualValues(t, 140, currentSlot.Load())

	require.False(t, storeForwardSyncProgress(&currentSlot, 140, 140))
	require.EqualValues(t, 140, currentSlot.Load())
}
