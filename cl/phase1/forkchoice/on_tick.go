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
	"sync"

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
// the slot-start work, and defers that work to one worker when f.mu is held. The ticker must not wait for f.mu: the
// store time would stay at the slot start while an import holds it, and a late block would count as timely.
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
	first, last := f.slotAtTimeMs(previousTimeMs)+1, f.slotAtTimeMs(timeMs)
	if first > last {
		return
	}
	// Deferred slots run first, so the slot-start work keeps its order.
	if f.deferredSlotStarts.active() || !f.mu.TryLock() {
		f.deferSlotStarts(last)
		return
	}
	f.runSlotStartsLocked(last)
}

// deferredSlotStarts holds the last slot whose start work waits for f.mu, and whether a worker runs it.
type deferredSlotStarts struct {
	mu      sync.Mutex
	pending bool
	through uint64
	running bool
}

func (d *deferredSlotStarts) active() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.running
}

func (d *deferredSlotStarts) hasPending() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pending
}

// take returns the deferred slot starts and marks them taken. With stopWorker and nothing pending, the worker stops.
func (d *deferredSlotStarts) take(stopWorker bool) (through uint64, ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.pending {
		if stopWorker {
			d.running = false
		}
		return 0, false
	}
	d.pending = false
	return d.through, true
}

// drop discards the deferred slot starts that no holder of f.mu has taken yet.
func (d *deferredSlotStarts) drop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pending = false
}

// deferSlotStarts adds the slots up to through to the deferred work and starts the worker if none runs.
func (f *ForkChoiceStore) deferSlotStarts(through uint64) {
	d := &f.deferredSlotStarts
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pending {
		through = max(through, d.through)
	}
	d.pending, d.through = true, through
	if !d.running {
		d.running = true
		go f.runDeferredSlotStarts()
	}
}

// runDeferredSlotStarts runs the deferred slot starts in slot order until none is left. It sends the queued events
// only after it has stopped: an event can wait on a stalled subscriber, and later ticks must then run their own work.
func (f *ForkChoiceStore) runDeferredSlotStarts() {
	for {
		f.mu.Lock()
		ran := f.runDeferredSlotStartsLocked(true)
		f.mu.Unlock()
		if !ran {
			break
		}
	}
	f.drainQueuedWork()
}

// runDeferredSlotStartsLocked runs the deferred slot starts with f.mu held. They are taken only under f.mu, so a
// holder of f.mu sees each of them either pending or done. The worker sends the queued events.
func (f *ForkChoiceStore) runDeferredSlotStartsLocked(stopWorker bool) bool {
	through, ok := f.deferredSlotStarts.take(stopWorker)
	if ok {
		f.runSlotStartsThroughLocked(through)
	}
	return ok
}

// runSlotStartsLocked runs the slot-start work up to through with f.mu held, and releases it. It sends the queued
// work once, after all slots: a send can wait on a stalled subscriber. It takes that work before it releases f.mu, so
// the ticker does not wait for f.mu again to send it.
func (f *ForkChoiceStore) runSlotStartsLocked(through uint64) {
	f.runSlotStartsThroughLocked(through)
	work := f.takeQueuedWorkLocked()
	f.mu.Unlock()
	f.runQueuedWork(work)
}

// runSlotStartsThroughLocked runs the slot-start work of every slot after slotStartsRunThrough up to through, in slot
// order. Each slot start runs once: ticks can hand over their slots in any order, and head selection runs them too.
func (f *ForkChoiceStore) runSlotStartsThroughLocked(through uint64) {
	for ; f.slotStartsRunThrough < through; f.slotStartsRunThrough++ {
		f.slotStartWorkLocked(f.slotStartsRunThrough + 1)
	}
}

func (f *ForkChoiceStore) slotStartWorkLocked(currentSlot uint64) {
	if f.fastConfirmation != nil {
		f.applyPendingVotes(currentSlot)
	}
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.resetProposerBoost(currentSlot)
	epochStart := f.computeSlotsSinceEpochStart(currentSlot) == 0
	if epochStart {
		f.promoteUnrealizedCheckpoints(f.computeEpochAtSlot(currentSlot))
	}
	if tracker := f.fastConfirmation; tracker != nil {
		if result := tracker.result.Load(); result != nil && (epochStart || currentSlot == result.reconfirmBySlot+1) {
			tracker.notifyChanged()
		}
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
	f.deferredSlotStarts.drop()
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.proposerBoostRoot.Store(common.Hash{})
	f.proposerBoostResetSlot = f.slotAtTimeMs(timeMs)
	f.slotStartsRunThrough = f.slotAtTimeMs(timeMs)
	f.checkpointPromotionEpoch = f.computeEpochAtSlot(f.slotAtTimeMs(timeMs))
}
