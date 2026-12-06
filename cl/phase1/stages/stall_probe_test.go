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
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type stallProbeFixture struct {
	*forwardSyncTipFixture
	peer *stallRangePeer
}

type stallRangePeer struct {
	chainTipAncestorSentinel
	pids []string
}

func (s *stallRangePeer) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	resp, err := s.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{Pid: ancestorPeer, Topic: req.Topic, Data: req.Data})
	if err != nil {
		return nil, err
	}
	resp.Peer.Pid = s.pids[(len(s.requests)-1)%len(s.pids)]
	return resp, nil
}

func newStallProbeFixture(t *testing.T, head, clockSlot, secondsPerSlot uint64) *stallProbeFixture {
	t.Helper()
	f := newSyncingStallProbeFixture(t, head, clockSlot, secondsPerSlot)
	require.NoError(t, f.cfg.syncedData.OnHeadState(f.graph.parentState))
	return f
}

func newSyncingStallProbeFixture(t *testing.T, head, clockSlot, secondsPerSlot uint64) *stallProbeFixture {
	t.Helper()
	base := newForwardSyncTipFixture(t, 0, true)
	cfg := base.cfg
	probeCfg := *cfg.beaconCfg
	probeCfg.SecondsPerSlot = secondsPerSlot
	cfg.beaconCfg = &probeCfg
	genesis := uint64(time.Now().Unix()) - clockSlot*secondsPerSlot
	cfg.ethClock = eth_clock.NewEthereumClock(genesis, base.clock.GenesisValidatorsRoot(), cfg.beaconCfg)
	peer := &stallRangePeer{chainTipAncestorSentinel{t: t, cfg: cfg.beaconCfg, clock: cfg.ethClock}, []string{"peer-a", "peer-b"}}
	cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, cfg.beaconCfg, cfg.ethClock)
	f := &stallProbeFixture{base, peer}
	if head > f.tip.Block.Slot {
		f.importAt(t, head)
	}
	require.Equal(t, head, cfg.forkChoice.HighestSeen())
	peer.serve = servingChain(0, f.tip)
	return f
}

func (f *stallProbeFixture) importAt(t *testing.T, slot uint64) {
	t.Helper()
	child, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, slot)
	store := f.cfg.forkChoice
	store.OnTick(uint64(f.clock.GetSlotTime(slot).UnixMilli()))
	require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
	require.Equal(t, slot, store.HighestSeen())
	f.tip = child
}

func (f *stallProbeFixture) through(t *testing.T, slot uint64) {
	t.Helper()
	end := f.cfg.ethClock.GetSlotTime(slot + 1).Add(-time.Nanosecond)
	<-time.After(time.Until(end))
	synctest.Wait()
	require.Equal(t, slot, f.cfg.ethClock.GetCurrentSlot())
}

func (f *stallProbeFixture) start(t *testing.T) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunStallProbe(ctx, f.cfg)
	}()
	synctest.Wait()
	return cancel, done
}

func TestStallProbeSkipsRequestsThroughEightSlotsBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head = uint64(64)
		f := newStallProbeFixture(t, head, head-2, 6)
		f.start(t)
		f.through(t, head+8)
		require.Empty(t, f.peer.requests, "requests through the tolerance boundary at slot %d", head+8)
		f.through(t, head+9)
		require.NotEmpty(t, f.peer.requests, "no request at head %d + 9", head)
	})
}

func TestStallProbeRequestsTheUnseenRangeUpToTheLimit(t *testing.T) {
	for i, tc := range []struct{ gap, count uint64 }{
		{9, 9},
		{17, 17},
		{maxChainTipRequestCount - 1, maxChainTipRequestCount - 1},
		{maxChainTipRequestCount, maxChainTipRequestCount},
		{maxChainTipRequestCount + 1, maxChainTipRequestCount},
		{3*maxChainTipRequestCount + 5, maxChainTipRequestCount},
	} {
		t.Run(fmt.Sprint(tc.gap), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				head := uint64(65 + 3*i)
				slot := head + tc.gap
				f := newStallProbeFixture(t, head, slot-3, 6)
				f.start(t)
				require.Empty(t, f.peer.requests, "requested before there was a previous sample")
				f.through(t, slot-1)
				before := len(f.peer.requests)
				f.through(t, slot)
				requests := f.peer.requests[before:]
				require.Len(t, requests, 1, "requests for head %d at slot %d", head, slot)
				require.Equal(t, slot-tc.count+1, requests[0].start, "request %+v at slot %d", requests[0], slot)
				require.Equal(t, tc.count, requests[0].count, "request %+v at slot %d", requests[0], slot)
			})
		})
	}
}

func TestStallProbeDoesNotMarkWhilePeersServeABlockAfterASkip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head = uint64(64)
		newerSlot := head + maxChainTipRequestCount + 3
		clock := newerSlot + 4
		f := newStallProbeFixture(t, head, clock-2, 6)
		newer, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, newerSlot)
		f.peer.serve = servingChain(0, newer)
		f.start(t)
		f.through(t, clock)
		require.Len(t, f.peer.requests, 2)
		require.False(t, f.cfg.forkChoice.StallObserved(clock), "stall marked although peers serve block %d past head %d", newerSlot, head)
	})
}

func TestStallProbeRecordsRangeOutcomesForTheSampledHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head = uint64(64)
		f := newStallProbeFixture(t, head, head+6, 6)
		block, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, head+3)
		store := f.cfg.forkChoice
		f.start(t)
		f.through(t, head+8)
		for i, tc := range []struct {
			reply string
			want  bool
		}{
			{"error", false},
			{"empty", false},
			{"empty", true},
			{"error", true},
			{"block", false},
			{"empty", false},
			{"empty", true},
		} {
			slot := head + 9 + uint64(i)
			f.peer.serve = servingChain(0)
			f.peer.onRequest = nil
			switch tc.reply {
			case "error":
				f.peer.onRequest = func(context.Context) { f.peer.serve = nil }
			case "block":
				f.peer.serve = servingChain(0, block)
			}
			before := len(f.peer.requests)
			f.through(t, slot)
			require.Greater(t, len(f.peer.requests), before, "no %s reply at slot %d", tc.reply, slot)
			require.Equal(t, tc.want, store.StallObserved(slot), "%s reply at slot %d", tc.reply, slot)
			if tc.reply == "error" && tc.want {
				require.False(t, store.StallObserved(slot+f.cfg.beaconCfg.SlotsPerEpoch-1), "failed request renewed the mark at slot %d", slot)
			}
		}

		f.importAt(t, head+1)
		require.False(t, store.StallObserved(head+15), "the mark survived an advance past sampled head %d", head)
		f.through(t, head+17)
		require.False(t, store.StallObserved(head+17), "an empty reply for head %d combined with one for head %d", head, head+1)
		f.peer.onRequest = func(context.Context) { f.importAt(t, head+2) }
		before := len(f.peer.requests)
		f.through(t, head+18)
		require.Greater(t, len(f.peer.requests), before, "no request held across the import")
		require.Equal(t, head+2, store.HighestSeen())
		require.False(t, store.StallObserved(head+18), "an empty reply for head %d marked head %d", head+1, head+2)
	})
}

func TestStallProbeSkipsTheSlotWhereHighestSeenMoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newStallProbeFixture(t, 64, 101, 6)
		f.start(t)
		f.through(t, 103)
		require.NotEmpty(t, f.peer.requests, "stalled head at slot 103 sent no request")
		for i, head := range []uint64{75, 80, 84} {
			slot := uint64(104 + 2*i)
			before := len(f.peer.requests)
			f.importAt(t, head)
			f.through(t, slot)
			require.Empty(t, f.peer.requests[before:], "highest seen moved to %d for slot %d", head, slot)
			f.through(t, slot+1)
			require.NotEmpty(t, f.peer.requests[before:], "highest seen stayed at %d for slot %d", head, slot+1)
			require.Equal(t, head+1, f.peer.requests[before].start)
		}
	})
}

func TestStallProbeMarksBeforeForwardSyncRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head, clock = uint64(64), uint64(120)
		f := newStallProbeFixture(t, head, clock-2, 6)
		require.False(t, f.cfg.forkChoice.StallObserved(clock))
		f.start(t)
		f.through(t, clock)
		require.NotEmpty(t, f.peer.requests, "peer at tip %d received no range request", head)
		require.True(t, f.cfg.forkChoice.StallObserved(clock), "StallObserved(%d) = false with highest seen %d", clock, head)
	})
}

func TestStallProbeMarksOnlyAfterEmptyRepliesFromTwoPeers(t *testing.T) {
	for _, tc := range []struct {
		pids []string
		want bool
	}{
		{[]string{"peer-a"}, false},
		{[]string{"peer-a", "peer-b"}, true},
	} {
		t.Run(fmt.Sprint(len(tc.pids)), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const head, clock = uint64(64), uint64(80)
				f := newStallProbeFixture(t, head, clock-1, 6)
				f.peer.pids = tc.pids
				f.start(t)
				f.through(t, clock)
				require.Len(t, f.peer.requests, 1)
				require.False(t, f.cfg.forkChoice.StallObserved(clock), "one empty reply from %s marked the stall", tc.pids[0])
				for slot := clock + 1; slot <= clock+3; slot++ {
					f.through(t, slot)
					require.Equal(t, tc.want, f.cfg.forkChoice.StallObserved(slot), "empty replies from %v through slot %d", tc.pids, slot)
				}
			})
		})
	}
}

func TestStallProbeMarksOnlyAfterTwoEmptyRepliesInARow(t *testing.T) {
	for _, between := range []string{"error", "invalid", "syncing"} {
		t.Run(between, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const head, clock = uint64(64), uint64(80)
				f := newStallProbeFixture(t, head, clock-1, 6)
				f.peer.pids = []string{"peer-a", "peer-b", "peer-c"}
				empty := f.peer.serve
				store := f.cfg.forkChoice
				f.start(t)
				f.through(t, clock)
				switch between {
				case "error":
					f.peer.onRequest = func(context.Context) { f.peer.serve = nil }
				case "invalid":
					block := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, f.tip.Version())
					block.Block.Slot = head
					f.peer.serve = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock { return []*cltypes.SignedBeaconBlock{block} }
				case "syncing":
					f.cfg.syncedData.UnsetHeadState()
				}
				f.through(t, clock+1)
				f.peer.serve, f.peer.onRequest = empty, nil
				if between == "syncing" {
					require.NoError(t, f.cfg.syncedData.OnHeadState(f.graph.parentState))
				}
				f.through(t, clock+2)
				require.False(t, store.StallObserved(clock+2), "empty replies with %s between them marked the stall", between)
				f.through(t, clock+3)
				require.True(t, store.StallObserved(clock+3), "two empty replies in a row after %s did not mark the stall", between)
			})
		})
	}
}

func TestStallProbeDropsEvidenceAcrossAMissedSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head, clock = uint64(64), uint64(80)
		f := newStallProbeFixture(t, head, clock-1, 6)
		f.peer.pids = []string{"peer-a", "peer-b", "peer-c"}
		slot := time.Duration(f.cfg.beaconCfg.SecondsPerSlot) * time.Second
		f.peer.onRequest = func(context.Context) {
			f.peer.onRequest = nil
			time.Sleep(2*slot + slot/2)
		}
		store := f.cfg.forkChoice
		f.start(t)
		f.through(t, clock+2)
		require.Len(t, f.peer.requests, 2)
		require.False(t, store.StallObserved(clock+2), "empty replies from slots %d and %d marked the stall", clock, clock+2)
		f.through(t, clock+3)
		require.True(t, store.StallObserved(clock+3), "empty replies from slots %d and %d did not mark the stall", clock+2, clock+3)
	})
}

func TestStallProbeReturnsOnCancellation(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		t.Run(fmt.Sprintf("in_flight_%t", inFlight), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				slot := uint64(65)
				if inFlight {
					slot = 90
				}
				f := newStallProbeFixture(t, 64, slot, 6)
				entered := make(chan struct{}, 1)
				exited := make(chan error, 1)
				f.peer.onRequest = func(ctx context.Context) {
					entered <- struct{}{}
					<-ctx.Done()
					exited <- ctx.Err()
				}
				cancel, done := f.start(t)
				if inFlight {
					select {
					case <-entered:
					case <-time.After(4 * time.Duration(f.cfg.beaconCfg.SecondsPerSlot) * time.Second):
						t.Fatal("no range request entered the sentinel before cancellation")
					}
				} else {
					f.through(t, slot+2)
					require.Empty(t, f.peer.requests)
				}
				select {
				case <-done:
					t.Fatal("RunStallProbe returned before cancellation")
				default:
				}
				cancel()
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("RunStallProbe still running after cancellation")
				}
				if inFlight {
					select {
					case err := <-exited:
						require.ErrorIs(t, err, context.Canceled)
					default:
						t.Fatal("sentinel request still in flight after cancellation")
					}
				}
			})
		})
	}
}

func TestStallProbeSendsAtMostOneRequestPerSlot(t *testing.T) {
	for _, tc := range []struct{ slots, seconds uint64 }{{5, 3}, {11, 12}} {
		t.Run(fmt.Sprintf("%d_slots_of_%ds", tc.slots, tc.seconds), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newStallProbeFixture(t, 64, 100, tc.seconds)
				var arrivals []uint64
				f.peer.onRequest = func(context.Context) { arrivals = append(arrivals, f.cfg.ethClock.GetCurrentSlot()) }
				<-time.After(time.Duration(tc.seconds) * time.Second / 3)
				f.start(t)
				f.through(t, 102)
				before := len(arrivals)
				f.through(t, 102+tc.slots)
				window := arrivals[before:]
				require.NotEmpty(t, window, "no requests in %d stalled slots", tc.slots)
				require.LessOrEqual(t, len(window), int(tc.slots), "request slots %v", window)
				for i := 1; i < len(window); i++ {
					require.Greater(t, window[i], window[i-1], "request slots %v", window)
				}
			})
		})
	}
}

func TestStallProbeDelayedEmptyDoesNotExtendObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const sample = uint64(74)
		f := newStallProbeFixture(t, 64, sample-1, 3)
		f.peer.serve = servingChain(0)
		f.peer.onRequest = func(ctx context.Context) {
			select {
			case <-time.After(9 * time.Second):
			case <-ctx.Done():
				f.peer.serve = nil
			}
		}
		f.start(t)
		expiry := sample + f.cfg.beaconCfg.SlotsPerEpoch
		f.through(t, expiry)
		require.NotEmpty(t, f.peer.requests)
		first := f.peer.requests[0]
		require.Equal(t, sample, first.start+first.count-1)
		observed := f.cfg.forkChoice.StallObserved(expiry)
		require.Falsef(t, observed, "StallObserved(%d)=%t, only successful range ended at slot %d", expiry, observed, sample)
	})
}

func TestStallProbeRetriesWhilePeerIsSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newStallProbeFixture(t, 64, 73, 3)
		f.peer.onRequest = func(ctx context.Context) {
			if len(f.peer.requests) == 1 {
				<-ctx.Done()
			}
		}
		f.start(t)
		f.through(t, 74)
		require.Len(t, f.peer.requests, 1)
		f.through(t, 75)
		require.Lenf(t, f.peer.requests, 2, "requests through slots 74 and 75=%d", len(f.peer.requests))
	})
}

var stallProbeRangeReplies = []struct {
	name           string
	head, slot     uint64
	valid, invalid []uint64
}{
	{"at_head", 64, 73, []uint64{65}, []uint64{64}},
	{"below_head", 71, 88, []uint64{74, 80}, []uint64{69, 80}},
	{"above_last", 75, 89, []uint64{89}, []uint64{90}},
	{
		"below_capped_start", 80, 80 + maxChainTipRequestCount + 8,
		[]uint64{89, 80 + maxChainTipRequestCount + 8},
		[]uint64{88, 80 + maxChainTipRequestCount + 8},
	},
	{"descending_interior", 69, 84, []uint64{70, 74, 80, 83}, []uint64{70, 80, 74, 83}},
	{"duplicate_interior", 77, 97, []uint64{78, 85, 86, 97}, []uint64{78, 85, 85, 97}},
}

func checkStallProbeReply(t *testing.T, head, slot uint64, slots []uint64, marked, want bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		f := newStallProbeFixture(t, head, slot-1, 6)
		store := f.cfg.forkChoice
		if marked {
			store.MarkStallObserved(slot-1, head)
		}
		require.Equal(t, marked, store.StallObserved(slot))
		var blocks []*cltypes.SignedBeaconBlock
		for _, replySlot := range slots {
			block := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, f.tip.Version())
			block.Block.Slot = replySlot
			blocks = append(blocks, block)
		}
		f.peer.serve = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock { return blocks }
		f.start(t)
		f.through(t, slot)
		require.Len(t, f.peer.requests, 1)
		observed := store.StallObserved(slot)
		require.Equal(t, want, observed, "reply %v, mark before=%t after=%t", slots, marked, observed)
		require.False(t, store.StallObserved(slot-1+f.cfg.beaconCfg.SlotsPerEpoch), "reply %v renewed the mark", slots)
	})
}

func TestStallProbeClearsMarkForIncreasingBlocksInRequestedRange(t *testing.T) {
	for _, tc := range stallProbeRangeReplies {
		t.Run(tc.name, func(t *testing.T) {
			checkStallProbeReply(t, tc.head, tc.slot, tc.valid, true, false)
		})
	}
}

func TestStallProbePreservesMarkStateForInvalidRangeReplies(t *testing.T) {
	for _, tc := range stallProbeRangeReplies {
		for _, marked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/marked_%t", tc.name, marked), func(t *testing.T) {
				checkStallProbeReply(t, tc.head, tc.slot, tc.invalid, marked, marked)
			})
		}
	}
}

func TestStallProbeSendsRequestsOnlyWhileHeadStateIsPublished(t *testing.T) {
	for _, tc := range []struct{ head, slot, secondsPerSlot, syncingSlots uint64 }{
		{64, 73, 3, 2},
		{76, 119, 12, 5},
	} {
		t.Run(fmt.Sprintf("head_%d", tc.head), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newSyncingStallProbeFixture(t, tc.head, tc.slot, tc.secondsPerSlot)
				synced := f.cfg.syncedData
				require.True(t, synced.Syncing())
				f.start(t)
				lastSyncingSlot := tc.slot + tc.syncingSlots
				f.through(t, lastSyncingSlot)
				before := len(f.peer.requests)

				require.NoError(t, synced.OnHeadState(f.graph.parentState))
				require.False(t, synced.Syncing())
				f.through(t, lastSyncingSlot+1)
				after := len(f.peer.requests)
				require.Len(t, f.peer.requests[before:], 1, "next stalled slot after head publication")
				request := f.peer.requests[before]
				require.Equal(t, lastSyncingSlot+1, request.start+request.count-1, "request %+v", request)

				synced.UnsetHeadState()
				require.True(t, synced.Syncing())
				f.through(t, lastSyncingSlot+2)
				counts := []int{before, after - before, len(f.peer.requests) - after}
				require.Equal(t, []int{0, 1, 0}, counts, "requests before publication, after publication, after removal: %v", counts)
			})
		})
	}
}
