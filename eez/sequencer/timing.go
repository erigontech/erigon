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

// Package sequencer produces an EEZ chain ahead of settlement: one block per
// L2 interval from the transaction pool, laid out in Sync slots anchored to
// the L1 heads.
package sequencer

import (
	"errors"
	"fmt"
	"time"
)

// ErrTiming reports a timing that cannot lay out a Sync slot.
var ErrTiming = errors.New("invalid sequencer timing")

// MaxCatchup bounds the blocks one Catchup trigger produces. The range
// settles over several batches, each ending at a Sync position of its grid.
const MaxCatchup = 300

// Timing is the wall-clock layout of a rollup's blocks. Every L1 block spans
// K L2 blocks: Live blocks produced on the L2 cadence, Future blocks produced
// ahead of their timestamps while the proof runs, and the Sync block, which
// the next L1 block settles.
type Timing struct {
	// L1 and L2 are the block times.
	L1, L2 time.Duration
	// Proof is the prover's worst-case budget.
	Proof time.Duration
	// Slack is how early the proven batch must reach L1 before the next L1
	// block.
	Slack time.Duration
	// ComposeTime is the least time from the Sync trigger to the proof start,
	// for the blocks the trigger makes and the Sync block's composition.
	ComposeTime time.Duration
}

// Validate reports a timing without a layout: L2 not whole seconds, K not an
// integer from 2 to MaxCatchup, or no room for the proof, the slack and the
// compose time before the next L1 block and within the K-1 blocks before the
// Sync block.
func (t Timing) Validate() error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrTiming, fmt.Sprintf(format, args...))
	}
	switch {
	case t.L1 <= 0 || t.L2 <= 0 || t.Proof <= 0:
		return invalid("L1 block time %s, L2 block time %s and proof time %s must be positive", t.L1, t.L2, t.Proof)
	case t.Slack < 0 || t.ComposeTime < 0:
		return invalid("negative submission slack %s or compose time %s", t.Slack, t.ComposeTime)
	case t.L2%time.Second != 0:
		// Block heights are whole-second timestamps divided by L2.
		return invalid("L2 block time %s is not a whole number of seconds", t.L2)
	case t.L1%t.L2 != 0:
		return invalid("L1 block time %s is not a multiple of L2 block time %s", t.L1, t.L2)
	case t.K() < 2:
		return invalid("K = %d; the Sync block needs Live blocks before it", t.K())
	case t.K() > MaxCatchup:
		// A catch-up steps back from its target by whole slots; with more than
		// MaxCatchup blocks in one it cannot reach a Sync block.
		return invalid("K = %d; a catch-up of at most %d blocks cannot reach a Sync block", t.K(), MaxCatchup)
	case t.budget() >= t.L1:
		return invalid("proof time %s, slack %s and compose time %s must sum below L1 block time %s", t.Proof, t.Slack, t.ComposeTime, t.L1)
	case t.budget() > time.Duration(t.K()-1)*t.L2:
		return invalid("proof time %s, slack %s and compose time %s exceed the %d L2 blocks before the Sync block", t.Proof, t.Slack, t.ComposeTime, t.K()-1)
	}
	return nil
}

// CheckGenesis reports an L2 genesis timestamp off the slot grid of L1, which
// the timestamp l1 of an L1 block lies on: every K-th block from genesis is a
// Sync position, and each must fall on an L1 slot.
func (t Timing) CheckGenesis(genesis, l1 uint64) error {
	d := max(genesis, l1) - min(genesis, l1)
	if slot := uint64(t.L1 / time.Second); d%slot != 0 {
		return fmt.Errorf("%w: L2 genesis timestamp %d is off the L1 slot grid of L1 block timestamp %d", ErrTiming, genesis, l1)
	}
	return nil
}

// K is the number of L2 blocks per L1 block.
func (t Timing) K() uint64 { return uint64(t.L1 / t.L2) }

// budget is the time a slot keeps after its trigger.
func (t Timing) budget() time.Duration { return t.Proof + t.Slack + t.ComposeTime }

// Future is the number of blocks per slot produced ahead of their timestamps:
// ceil((Proof+Slack+ComposeTime)/L2) - 1, so the trigger leaves at least
// ComposeTime before the proof start and the proven batch reaches L1 Slack
// before the next L1 block.
func (t Timing) Future() uint64 {
	blocks := uint64((t.budget() + t.L2 - 1) / t.L2)
	return blocks - min(blocks, 1)
}

// Live is the number of blocks per slot produced on the L2 cadence.
func (t Timing) Live() uint64 { return t.K() - t.Future() - 1 }

// ProofWindowOpen is the delay after an L1 block's timestamp at which the
// slot's trigger fires: L1 - (Future+1)·L2, the end of the Live blocks.
func (t Timing) ProofWindowOpen() time.Duration {
	return t.L1 - time.Duration(t.Future()+1)*t.L2
}

// SubmissionDeadline is the delay after an L1 block's timestamp by which the
// slot's batch must reach L1.
func (t Timing) SubmissionDeadline() time.Duration { return t.L1 - t.Slack }

// SyncPrepareMargin is the time kept between a Sync block's compose deadline
// and its proof start, to import and re-execute the block.
const SyncPrepareMargin = 200 * time.Millisecond

// MinTicket is the least time a ticket gets: a composer yet to adopt the
// parent could answer a shorter one only that it is not ready.
const MinTicket = 100 * time.Millisecond

// syncBlockShares is how many blocks the Sync block counts for in Share:
// composing it takes longer than building a block.
const syncBlockShares = 2

// Share is the time one block may wait for composers' answers at now when
// blocks, this one included, are still to make before the Sync block at ts:
// the time left to its compose deadline, SyncPrepareMargin before its proof
// start, divided by blocks plus the Sync block's shares, in whole
// milliseconds. Zero from the compose deadline to the proof start; false
// past it, when the slot posts nothing this block could delay.
func (t Timing) Share(now time.Time, ts, blocks uint64) (time.Duration, bool) {
	start := time.Unix(int64(ts), 0).Add(-t.Slack - t.Proof)
	if now.After(start) {
		return 0, false
	}
	left := max(start.Add(-SyncPrepareMargin).Sub(now), 0).Milliseconds()
	return time.Duration(left/int64(blocks+syncBlockShares)) * time.Millisecond, true
}

// ComposeWindow is the time from a slot's trigger to its proof start,
// (Future+1)·L2 - Proof - Slack: at least ComposeTime, and less than one L2
// block more.
func (t Timing) ComposeWindow() time.Duration {
	return time.Duration(t.Future()+1)*t.L2 - t.Proof - t.Slack
}

// SyncComposeTime is the time from a slot's trigger to its Sync block's
// compose deadline, SyncPrepareMargin before the proof start: the most a
// rich Sync ticket gets. Zero when the margin takes all of it.
func (t Timing) SyncComposeTime() time.Duration {
	return max(t.ComposeWindow()-SyncPrepareMargin, 0)
}

// CheckSyncComposeTime reports a timing whose trigger leaves a rich Sync
// ticket under MinTicket: no composer could compose a cross-chain block.
// The error names the compose time that clears it, when one fits.
func (t Timing) CheckSyncComposeTime() error {
	left := t.SyncComposeTime()
	if left >= MinTicket {
		return nil
	}
	return fmt.Errorf("%w: proof time %s, submission slack %s and compose time %s on %s L2 blocks fire the Sync trigger %s before the proof start, which leaves %s to the Sync block's compose deadline, %s before the proof start, under the %s a rich Sync ticket needs; %s",
		ErrTiming, t.Proof, t.Slack, t.ComposeTime, t.L2, t.ComposeWindow(), left, SyncPrepareMargin, MinTicket, t.composeTimeFix(SyncPrepareMargin+MinTicket, ""))
}

// CheckTicketTimeout reports a ticket timeout over the Sync block's compose
// time less MinTicket: a block ticket that takes its whole timeout just
// before the trigger leaves no time for a rich Sync ticket.
func (t Timing) CheckTicketTimeout(timeout time.Duration) error {
	left := t.SyncComposeTime()
	if left >= timeout+MinTicket {
		return nil
	}
	return fmt.Errorf("%w: the Sync trigger leaves %s to the Sync block's compose deadline, under the ticket timeout %s plus the %s a rich Sync ticket needs, so a block ticket that takes its whole timeout just before the trigger leaves no time for a rich Sync ticket; %s",
		ErrTiming, left, timeout, MinTicket, t.composeTimeFix(SyncPrepareMargin+MinTicket+timeout, "the ticket timeout"))
}

// composeTimeFix tells how to give the trigger need before the proof start:
// lower first, when named, else a compose time of need where the timing
// takes one, else less proof time or slack.
func (t Timing) composeTimeFix(need time.Duration, first string) string {
	with := t
	with.ComposeTime = need
	switch fits := with.Validate() == nil; {
	case !fits && first != "":
		return "no compose time fits: lower " + first + ", the proof time or the slack"
	case !fits:
		return "no compose time fits: lower the proof time or the slack"
	case first != "":
		return fmt.Sprintf("lower %s, or set the compose time to at least %s, or change the proof time or the slack", first, need)
	}
	return fmt.Sprintf("set the compose time to at least %s, or change the proof time or the slack", need)
}

// Shape is the kind of a trigger's Composition.
type Shape uint8

const (
	// Idle produces nothing: the head is at or past the Sync height, or no
	// height on its grid is in reach.
	Idle Shape = iota
	// Slot produces Live, then Future blocks, then the Sync block.
	Slot
	// Catchup produces Live blocks, then a Sync block on the grid of the
	// target Sync height.
	Catchup
)

func (s Shape) String() string {
	switch s {
	case Slot:
		return "slot"
	case Catchup:
		return "catchup"
	}
	return "idle"
}

// Composition is the blocks one Sync-slot trigger produces.
type Composition struct {
	Shape        Shape
	Live, Future uint64
}

// Blocks is the number of blocks c produces, its Sync block included.
func (c Composition) Blocks() uint64 {
	if c.Shape == Idle {
		return 0
	}
	return c.Live + c.Future + 1
}

// Compose returns what a trigger produces on head toward the Sync block at
// height sync: the rest of the slot when one slot closes the gap, else a
// Catchup of at most maxCatchup blocks whose Sync block keeps sync's grid,
// stepping back whole slots from it.
func (t Timing) Compose(head, sync, maxCatchup uint64) Composition {
	if head >= sync {
		return Composition{}
	}
	future, k := t.Future(), t.K()
	liveEnd := sync - min(sync, future+1)
	if head >= liveEnd {
		// Live ticks built up to the clock before a late trigger.
		return Composition{Shape: Slot, Future: future - min(future, head-liveEnd)}
	}
	if live := liveEnd - head; live <= k-min(k, future+1) {
		return Composition{Shape: Slot, Live: live, Future: future}
	}
	gap := sync - head
	snap := (gap - min(gap, maxCatchup) + k - 1) / k * k
	if snap >= sync || sync-snap <= head {
		return Composition{}
	}
	return Composition{Shape: Catchup, Live: sync - snap - head - 1}
}

// OnSyncGrid reports whether height lies on the grid of the Sync heights, K
// blocks apart, that sync is one of.
func (t Timing) OnSyncGrid(height, sync uint64) bool {
	return (max(height, sync)-min(height, sync))%t.K() == 0
}

// ChunkBoundary returns the Sync block of a settlement chunk bounded by cap:
// the highest block at most cursor+cap on sync's grid, if one lies strictly
// between cursor and sync.
func (t Timing) ChunkBoundary(cursor, sync, cap uint64) (uint64, bool) {
	k := t.K()
	over := sync - min(sync, cursor+cap)
	back := (over + k - 1) / k * k
	if back > sync {
		return 0, false
	}
	boundary := sync - back
	return boundary, boundary > cursor && boundary < sync
}
