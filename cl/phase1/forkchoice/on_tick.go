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

package forkchoice

import (
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

// OnTick executes on_tick for a Unix time in milliseconds.
func (f *ForkChoiceStore) OnTick(timeMs uint64) {
	if timeMs <= f.timeMs.Load() {
		return
	}
	startSlot := f.Slot()
	justified, _ := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	f.advanceTime(timeMs)
	next, _ := f.unrealizedJustifiedCheckpoint.Load().(solid.Checkpoint)
	if slot := f.Slot(); slot > startSlot && next.Epoch > justified.Epoch && f.nearChainTip(slot) {
		go func() { _, _ = f.getCheckpointState(next) }()
	}
}

// advanceTime implements the spec's on_tick_per_slot for each slot start up to timeMs. It sets the final time before
// the slot-start work, and runs that work in its own goroutine when f.mu is held. The ticker must not wait for f.mu:
// the store time would stay at the slot start while an import holds it, and a late block would count as timely.
func (f *ForkChoiceStore) advanceTime(timeMs uint64) {
	previousTimeMs := f.timeMs.Load()
	for {
		if timeMs <= previousTimeMs {
			return
		}
		if f.timeMs.CompareAndSwap(previousTimeMs, timeMs) {
			break
		}
		previousTimeMs = f.timeMs.Load()
	}
	for slot := f.slotAtTimeMs(previousTimeMs) + 1; slot <= f.slotAtTimeMs(timeMs); slot++ {
		if f.mu.TryLock() {
			f.runSlotStartLocked(slot)
		} else {
			go f.runSlotStart(slot)
		}
	}
}

// runSlotStart runs the work of on_tick_per_slot for the start of currentSlot. The tick advances the
// time before it takes f.mu for this work.
func (f *ForkChoiceStore) runSlotStart(currentSlot uint64) {
	f.mu.Lock()
	f.runSlotStartLocked(currentSlot)
}

// runSlotStartLocked runs the slot-start work with f.mu held, and releases it.
func (f *ForkChoiceStore) runSlotStartLocked(currentSlot uint64) {
	defer f.drainQueuedWork()
	defer f.mu.Unlock()
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.resetProposerBoost(currentSlot)
	if f.computeSlotsSinceEpochStart(currentSlot) == 0 {
		f.promoteUnrealizedCheckpoints(f.computeEpochAtSlot(currentSlot))
	}
}

// promoteUnrealizedCheckpoints runs the epoch-start promotion of the unrealized checkpoints at most
// once per epoch.
func (f *ForkChoiceStore) promoteUnrealizedCheckpoints(epoch uint64) {
	if epoch <= f.checkpointPromotionEpoch {
		return
	}
	f.checkpointPromotionEpoch = epoch
	// Only promote unrealized checkpoints when the node is synced (processing
	// blocks at the chain tip).  During forward sync, the highest-seen slot lags
	// far behind the wall clock.  Promoting unrealized finalization at that point
	// can jump the realized finalized checkpoint ahead of the blocks the fork
	// graph actually contains, causing Ancestor() to fail with
	// ErrNotFinalizedDescendant for subsequent blocks.
	if f.nearChainTip(f.computeStartSlotAtEpoch(epoch)) {
		f.updateCheckpoints(f.unrealizedJustifiedCheckpoint.Load().(solid.Checkpoint), f.unrealizedFinalizedCheckpoint.Load().(solid.Checkpoint))
		f.invalidateCachedHead()
	}
}

// resetProposerBoost runs the proposer boost reset of a slot start once. A tick advances the time
// before it takes f.mu, so its reset can come after the reset of a later slot, or after a block
// import admitted at the new time, which resets the boost for the store slot first.
func (f *ForkChoiceStore) resetProposerBoost(slot uint64) {
	if slot <= f.proposerBoostResetSlot {
		return
	}
	f.proposerBoostRoot.Store(common.Hash{})
	f.proposerBoostResetSlot = slot
}

func (f *ForkChoiceStore) nearChainTip(slot uint64) bool {
	return f.highestSeen.Load()+2*f.beaconCfg.SlotsPerEpoch >= slot
}

// SetTimeForSpecTest sets the store time without the monotonic guard of OnTick, because spec test
// fixtures may move time backwards. Production code must use OnTick.
func (f *ForkChoiceStore) SetTimeForSpecTest(timeMs uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timeMs.Store(timeMs)
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.proposerBoostRoot.Store(common.Hash{})
	f.proposerBoostResetSlot = f.slotAtTimeMs(timeMs)
	f.checkpointPromotionEpoch = f.computeEpochAtSlot(f.slotAtTimeMs(timeMs))
}
