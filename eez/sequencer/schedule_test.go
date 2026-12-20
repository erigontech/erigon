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

package sequencer_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/sequencer"
)

// TestSchedule is T-SEQ-1 for the schedule: each L1 head anchors the slot
// whose Sync block has the next L1 block's timestamp, its trigger at the end
// of the Live blocks; a newer head supersedes an armed trigger.
func TestSchedule(t *testing.T) {
	const genesis = 1_000
	s := sequencer.NewSchedule(mainnet(), genesis)
	_, ok := s.Next()
	require.False(t, ok)

	// Sync timestamp 1000+120+12 = 1132, height 66, trigger at 1126.
	require.Nil(t, s.Head(l1.Header{Number: 7, Hash: common.Hash{7}, Time: genesis + 120}))
	at, ok := s.Next()
	require.True(t, ok)
	require.Equal(t, time.Unix(genesis+126, 0), at)

	stale := s.Head(l1.Header{Number: 8, Time: genesis + 132})
	require.Equal(t, &sequencer.SyncSlot{Height: 66, Time: genesis + 132, L1Head: sequencer.L1Ref{Number: 7, Hash: common.Hash{7}, Time: genesis + 120}}, stale)
	require.Equal(t, sequencer.SyncSlot{Height: 72, Time: genesis + 144, L1Head: sequencer.L1Ref{Number: 8, Time: genesis + 132}}, s.Fire())
	_, ok = s.Next()
	require.False(t, ok, "fired")

	// A genesis off the L1 slot boundary puts the Sync heights off K's
	// multiples.
	s = sequencer.NewSchedule(mainnet(), genesis+2)
	s.Head(l1.Header{Number: 7, Time: genesis + 120})
	require.Equal(t, sequencer.SyncSlot{Height: 65, Time: genesis + 132, L1Head: sequencer.L1Ref{Number: 7, Time: genesis + 120}}, s.Fire())
}

// TestLiveTicks is the schedule's tick tests of eez-rollup0's
// crates/eez-timing/src/scheduler.rs at 4c29db4986: ticks start with the
// first trigger and fall on L2 block timestamps, but a trigger's own instant,
// whichever of the two is handled first there; a late one covers every
// instant it missed.
func TestLiveTicks(t *testing.T) {
	const genesis = 1_000
	// at is ms after the L1 head at genesis+120, whose trigger is at 6 s.
	at := func(ms int) time.Time {
		return time.Unix(genesis+120, 0).Add(time.Duration(ms) * time.Millisecond)
	}
	head := func(s *sequencer.Schedule, after uint64) {
		s.Head(l1.Header{Number: 8, Time: genesis + after})
	}

	s := sequencer.NewSchedule(mainnet(), genesis)
	require.False(t, s.Tick(at(300)), "no tick before the first trigger")
	require.Equal(t, at(2_000), s.NextTick())
	head(s, 120)
	require.False(t, s.Tick(at(4_000)), "nor with one armed")
	s.Fire()
	require.Equal(t, at(8_000), s.NextTick())
	require.True(t, s.Tick(at(8_000)))

	for _, tickFirst := range []bool{true, false} {
		s = sequencer.NewSchedule(mainnet(), genesis)
		head(s, 108)
		s.Fire()
		head(s, 120)
		require.True(t, s.Tick(at(300)), "the instant the last trigger is followed by")
		require.False(t, s.Tick(at(1_999)), "not due yet")
		require.True(t, s.Tick(at(2_000)))
		require.False(t, s.Tick(at(2_000)), "one tick per instant")
		require.True(t, s.Tick(at(4_000)))
		if tickFirst {
			require.False(t, s.Tick(at(6_000)), "the trigger makes this block")
			s.Fire()
		} else {
			s.Fire()
			require.False(t, s.Tick(at(6_000)), "the trigger made this block")
		}
		require.Equal(t, at(8_000), s.NextTick())
		require.True(t, s.Tick(at(8_000)))
	}

	s = sequencer.NewSchedule(mainnet(), genesis)
	head(s, 108)
	s.Fire()
	head(s, 120)
	require.True(t, s.Tick(at(5_500)))
	require.False(t, s.Tick(at(5_500)), "one tick for the instants missed")
	require.Equal(t, at(6_000), s.NextTick())
	require.False(t, s.Tick(at(7_000)), "the armed trigger's")
	require.Equal(t, at(8_000), s.NextTick())
	require.False(t, s.Tick(at(8_500)), "the late trigger makes this block too")
	s.Fire()
	require.Equal(t, at(10_000), s.NextTick(), "no tick for an instant answered")

	s = sequencer.NewSchedule(mainnet(), genesis)
	require.False(t, s.Tick(time.Unix(genesis-5, 0)))
	require.Equal(t, time.Unix(genesis, 0), s.NextTick(), "no block before genesis")
}

// TestScheduleRun: the trigger and the Live ticks after it are sent on time.
// A tick the sequencer is too busy for is dropped, the trigger is not.
// Nothing is sent for the heads before L1 and derivation caught up.
func TestScheduleRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const genesis = 1_000
		start := time.Unix(time.Now().Unix()/12*12+genesis%12, 0).Add(12 * time.Second)
		time.Sleep(time.Until(start.Add(500 * time.Millisecond)))
		ts := uint64(start.Unix())
		heads := make(chan sequencer.L1Head, 2)
		out := make(chan sequencer.Event)
		done := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		go func() { done <- sequencer.NewSchedule(mainnet(), genesis).Run(ctx, heads, out, log.New()) }()

		type sent struct {
			after time.Duration
			event sequencer.Event
		}
		next := func() sent {
			e := <-out
			return sent{time.Since(start), e}
		}
		trigger := func(number, time uint64) sequencer.SyncSlot {
			return sequencer.SyncSlot{Height: (time + 12 - genesis) / 2, Time: time + 12, L1Head: sequencer.L1Ref{Number: number, Time: time}}
		}
		// Neither of these is the head of an L1 that has caught up, derived.
		heads <- sequencer.DerivedHead(l1.Header{Number: 7, Time: ts - 24})
		heads <- sequencer.L1Head{Header: l1.Header{Number: 8, Time: ts - 12}}
		synctest.Wait()
		heads <- sequencer.DerivedHead(l1.Header{Number: 9, Time: ts})
		require.Equal(t, sent{6 * time.Second, trigger(9, ts)}, next())
		require.Equal(t, sent{8 * time.Second, sequencer.LiveTick{}}, next())
		require.Equal(t, sent{10 * time.Second, sequencer.LiveTick{}}, next())

		heads <- sequencer.DerivedHead(l1.Header{Number: 10, Time: ts + 12})
		// Busy from 10 s to 19 s: the ticks at 12, 14 and 16 s are dropped, the
		// trigger at 18 s waits.
		time.Sleep(9 * time.Second)
		require.Equal(t, sent{19 * time.Second, trigger(10, ts+12)}, next())
		require.Equal(t, sent{20 * time.Second, sequencer.LiveTick{}}, next())
		cancel()
		require.NoError(t, <-done)
	})
}

// TestScheduleRefusesGenesisOffTheL1Grid: an L1 head off the slot grid of the
// genesis stops the schedule, whose Sync blocks would miss the L1 slots; one
// on it arms a trigger.
func TestScheduleRefusesGenesisOffTheL1Grid(t *testing.T) {
	const genesis = 1_000
	for _, c := range []struct {
		time uint64
		ok   bool
	}{{genesis + 120, true}, {genesis + 122, false}} {
		ctx, cancel := context.WithCancel(t.Context())
		heads := make(chan sequencer.L1Head, 1)
		heads <- sequencer.DerivedHead(l1.Header{Number: 7, Time: c.time})
		out := make(chan sequencer.Event, 4)
		done := make(chan error, 1)
		s := sequencer.NewSchedule(mainnet(), genesis)
		s.SetClock(func() time.Time { return time.Unix(genesis+130, 0) })
		go func() { done <- s.Run(ctx, heads, out, log.New()) }()
		if c.ok {
			select {
			case e := <-out:
				require.IsType(t, sequencer.SyncSlot{}, e)
			case <-time.After(5 * time.Second):
				t.Fatal("no trigger")
			}
			cancel()
			require.NoError(t, <-done)
		} else {
			require.ErrorIs(t, <-done, sequencer.ErrTiming)
			cancel()
		}
	}
}
