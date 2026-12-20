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

package sequencer

import (
	"context"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
)

// Event is a trigger of the schedule.
type Event interface{ isEvent() }

// SyncSlot asks for the rest of the slot whose Sync block is at Height with
// timestamp Time, anchored to L1 block L1Head; the slot's batch is built on
// it and targets the L1 block after it.
type SyncSlot struct {
	Height, Time uint64
	L1Head       L1Ref
}

// L1Ref names an L1 block by number, hash and timestamp.
type L1Ref struct {
	Number uint64
	Hash   common.Hash
	Time   uint64
}

// LiveTick is an instant of the L2 block grid: it asks for every block whose
// timestamp has arrived.
type LiveTick struct{}

func (SyncSlot) isEvent() {}
func (LiveTick) isEvent() {}

// Schedule turns L1 heads into Sync-slot triggers. Each head anchors the
// slot whose Sync block has the timestamp of the next L1 block, and arms its
// trigger at the head's timestamp plus ProofWindowOpen; a newer head
// supersedes an armed trigger. From the first trigger on, a Live tick falls on
// each L2 block timestamp but a trigger's own instant, whose Live block the
// trigger makes.
type Schedule struct {
	timing Timing
	// genesis is the timestamp of the L2 genesis block.
	genesis uint64
	pending *SyncSlot
	at      time.Time
	// caughtUp: L1 has shown a current head, derivation at its parent.
	caughtUp bool
	// fired reports that a trigger has fired.
	fired bool
	// tick is the next Live tick's instant; zero before the first Tick or Fire.
	tick time.Time
	now  func() time.Time
}

// NewSchedule returns the schedule of a chain whose genesis has timestamp
// genesis.
func NewSchedule(t Timing, genesis uint64) *Schedule {
	return &Schedule{timing: t, genesis: genesis, now: time.Now}
}

// l1Head is an L1 head; derived reports that the chain holds what the L1
// blocks below it settled.
type l1Head struct {
	l1.Header
	derived bool
}

// current reports whether h is the head of an L1 node that has caught up: the
// block after it is less than a slot overdue.
func (s *Schedule) current(h l1.Header) bool {
	return s.now().Sub(time.Unix(int64(h.Time), 0)) < 2*s.timing.L1
}

// Head anchors a slot to h and returns the trigger it supersedes, if any.
func (s *Schedule) Head(h l1.Header) (superseded *SyncSlot) {
	ts := h.Time + uint64(s.timing.L1/time.Second)
	slot := &SyncSlot{Height: (ts - min(ts, s.genesis)) / uint64(s.timing.L2/time.Second), Time: ts, L1Head: L1Ref{Number: h.Number, Hash: h.Hash, Time: h.Time}}
	superseded, s.pending = s.pending, slot
	s.at = time.Unix(int64(h.Time), 0).Add(s.timing.ProofWindowOpen())
	return superseded
}

// Next returns the instant the armed trigger fires at.
func (s *Schedule) Next() (time.Time, bool) { return s.at, s.pending != nil }

// Fire disarms the trigger and returns it.
func (s *Schedule) Fire() SyncSlot {
	slot := *s.pending
	s.pending, s.fired = nil, true
	if next := s.gridAfter(s.at); next.After(s.tick) {
		s.tick = next
	}
	return slot
}

// NextTick returns the instant Tick next has an answer at.
func (s *Schedule) NextTick() time.Time { return s.tick }

// Tick reports whether a Live tick is due at now. One answer covers every
// grid instant up to now, the latest standing for them: none is due before
// the first trigger fires, nor when the armed one is due by that instant.
func (s *Schedule) Tick(now time.Time) bool {
	if now.Before(s.tick) {
		return false
	}
	s.tick = s.gridAfter(now)
	latest := s.tick.Add(-s.timing.L2)
	return s.fired && (s.pending == nil || s.at.After(latest))
}

// gridAfter returns the first L2 block timestamp after t.
func (s *Schedule) gridAfter(t time.Time) time.Time {
	genesis := time.Unix(int64(s.genesis), 0)
	if t.Before(genesis) {
		return genesis
	}
	return genesis.Add(t.Sub(genesis).Truncate(s.timing.L2) + s.timing.L2)
}

// Run feeds the L1 heads of heads to s and sends its triggers to out until
// ctx ends or heads closes: each Sync slot when its instant passes, and the
// Live ticks. The first slot is anchored to a current head with derivation at
// its parent: before it, L1 may have settled the blocks the sequencer would
// build. A Live tick is dropped while out is full; the next one builds its
// block. A head off the slot grid of the genesis stops it with ErrTiming.
func (s *Schedule) Run(ctx context.Context, heads <-chan l1Head, out chan<- Event, logger log.Logger) error {
	trigger, tick := time.NewTimer(0), time.NewTimer(0)
	defer trigger.Stop()
	defer tick.Stop()
	behind := false
	for {
		trigger.Stop()
		var fire <-chan time.Time
		if at, ok := s.Next(); ok {
			trigger.Reset(at.Sub(s.now()))
			fire = trigger.C
		}
		tick.Reset(s.NextTick().Sub(s.now()))
		select {
		case <-ctx.Done():
			return nil
		case h, ok := <-heads:
			if !ok {
				logger.Error("[eez] L1 head source closed, sequencer schedule stops", "event", "eez.slot.l1_anchored.source_closed")
				return nil
			}
			if err := s.timing.CheckGenesis(s.genesis, h.Time); err != nil {
				return err
			}
			if s.caughtUp = s.caughtUp || h.derived && s.current(h.Header); !s.caughtUp {
				if !behind {
					logger.Warn("[eez] L1 or its derivation has yet to catch up, no block is built before", "event", "eez.slot.l1_anchored.l1_behind",
						"l1Head", h.Number, "l1Time", h.Time, "derived", h.derived)
				}
				behind = true
				continue
			}
			if behind {
				logger.Info("[eez] L1 caught up, building", "event", "eez.slot.l1_anchored.l1_caught_up", "l1Head", h.Number)
				behind = false
			}
			if stale := s.Head(h.Header); stale != nil {
				logger.Warn("[eez] L1 head before the armed Sync slot fired, superseding it", "event", "eez.slot.l1_anchored.trigger_superseded",
					"staleHeight", stale.Height, "height", s.pending.Height, "l1Head", h.Number)
			}
		case <-fire:
			slot := s.Fire()
			logger.Debug("[eez] Sync slot trigger", "event", "eez.slot.l1_anchored.trigger", "l1Head", slot.L1Head.Number, "height", slot.Height, "time", slot.Time)
			select {
			case out <- slot:
			case <-ctx.Done():
				return nil
			}
		case <-tick.C:
			if !s.Tick(s.now()) {
				continue
			}
			select {
			case out <- LiveTick{}:
			default:
				logger.Debug("[eez] sequencer busy, Live tick skipped", "event", "eez.slot.l1_anchored.live_tick_skipped")
			}
		}
	}
}
