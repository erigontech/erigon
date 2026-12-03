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
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type stallRangePeer struct {
	chainTipAncestorSentinel
}

func (s *stallRangePeer) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return s.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{Pid: ancestorPeer, Topic: req.Topic, Data: req.Data})
}

func TestStallSignalIgnoresBlockImportedDuringRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newForwardSyncTipFixture(t, 200, true)
		store := f.cfg.forkChoice
		store.OnTick(f.currentSlot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
		imported, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, f.tip.Block.Slot+150)
		var importOnce sync.Once
		peer := &stallRangePeer{chainTipAncestorSentinel{t: t, clock: f.clock, cfg: f.cfg.beaconCfg, serve: servingChain(0)}}
		peer.onRequest = func(context.Context) {
			importOnce.Do(func() { require.NoError(t, store.OnBlock(t.Context(), imported, false, false, false)) })
		}
		f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, f.cfg.beaconCfg, f.clock)
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, forwardSync(ctx, log.Root(), f.cfg, Args{}), context.DeadlineExceeded)
		require.Equal(t, imported.Block.Slot, store.HighestSeen())
		require.False(t, store.StallObserved(f.currentSlot))
	})
}

func TestStallSignalFromChainTipSync(t *testing.T) {
	for _, tc := range []struct {
		name         string
		slotsPastTip uint64
		stalled      bool
	}{
		{"before forward sync", 56, true},
		{"within head tolerance", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newLockOrderFixture(t, 64)
				cfg := f.cfg
				cfg.hasDownloaded = true
				cfg.syncedData = f.syncedData
				cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), &forwardSyncTipSentinel{}, cfg.beaconCfg, cfg.ethClock)
				time.Sleep(time.Duration(tc.slotsPastTip*cfg.beaconCfg.SecondsPerSlot) * time.Second)
				graph := ConsensusClStages()
				args := graph.ArgsFunc(t.Context(), cfg)
				require.Equal(t, ChainTipSync, MetaCatchingUp(args))
				require.ErrorIs(t, graph.Stages[ChainTipSync].ActionFunc(t.Context(), log.Root(), cfg, args), context.DeadlineExceeded)
				require.Equal(t, tc.stalled, cfg.forkChoice.StallObserved(cfg.ethClock.GetCurrentSlot()+8))
			})
		})
	}
}

func TestStallSignalClearedByNewerChainTipBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newForwardSyncTipFixture(t, 20, true)
		newer, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, f.tip.Block.Slot+5)
		peer := &stallRangePeer{chainTipAncestorSentinel{t: t, clock: f.clock, cfg: f.cfg.beaconCfg, serve: servingChain(0, newer)}}
		f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, f.cfg.beaconCfg, f.clock)
		f.cfg.forkChoice.MarkStallObserved(f.currentSlot, f.cfg.forkChoice.HighestSeen())
		ctx, cancel := context.WithCancel(t.Context())
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1)
		done := make(chan struct{})
		go func() {
			startFetchingBlocksMissedByGossipAfterSomeTime(ctx, f.cfg, Args{targetSlot: math.MaxUint64}, respCh, make(chan error, 1))
			close(done)
		}()
		<-respCh
		cancel()
		<-done
		require.False(t, f.cfg.forkChoice.StallObserved(f.currentSlot))
	})
}

func TestStallSignalAcrossStaleHandoffs(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		head, slotsPerEpoch, secondsPerSlot uint64
	}{
		{"mainnet", 64, 32, 12},
		{"short_epoch", 0, 8, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newLockOrderFixtureWithTiming(t, tc.head, nil, common.Hash{}, false, nil, tc.slotsPerEpoch, tc.secondsPerSlot)
				cfg := f.cfg
				cfg.hasDownloaded = true
				cfg.syncedData = f.syncedData
				peer := &forwardSyncTipSentinel{}
				cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, cfg.beaconCfg, cfg.ethClock)
				time.Sleep(time.Duration(3*tc.slotsPerEpoch*tc.secondsPerSlot) * time.Second)
				graph := ConsensusClStages()
				args := graph.ArgsFunc(t.Context(), cfg)
				stage := MetaCatchingUp(args)
				start := time.Now()
				cfg.forkChoice.MarkStallObserved(args.targetSlot, cfg.forkChoice.HighestSeen())
				for range 2 {
					for _, want := range []StageName{ForwardSync, ChainTipSync} {
						require.Equal(t, want, stage)
						err := graph.Stages[stage].ActionFunc(t.Context(), log.Root(), cfg, args)
						if stage == ForwardSync {
							require.ErrorIs(t, err, ErrForwardSyncStale)
							if tc.head == 0 {
								require.True(t, cfg.forkChoice.StallObserved(cfg.ethClock.GetCurrentSlot()), "mark must be fresh at handoff")
							}
						} else {
							require.ErrorIs(t, err, context.DeadlineExceeded)
						}
						args = graph.ArgsFunc(t.Context(), cfg)
						stage = graph.Stages[stage].TransitionFunc(cfg, args, err)
					}
				}
				require.Greater(t, time.Since(start), 10*time.Minute)
				require.Positive(t, peer.blockCalls.Load())
				if !cfg.forkChoice.StallObserved(args.targetSlot) {
					t.Errorf("after %s and two stale handoffs: StallObserved=false, want true", time.Since(start))
				}
			})
		})
	}
}

func TestStallSignalOnNewGloasTip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newForwardSyncTipFixture(t, 2, false)
		cfg := f.cfg
		d := network.NewForwardBeaconDownloader(t.Context(), cfg.rpc, cfg.beaconCfg)
		d.SetHighestProcessedSlot(cfg.forkChoice.HighestSeen())
		d.SetMinSlot(cfg.forkChoice.AnchorSlot())
		d.SetCurrentSlotSampler(f.clock.GetCurrentSlot)
		d.SetEmptyRangeObserver(cfg.forkChoice.HighestSeen, cfg.recordStall)
		d.SetProcessFunction(func(slot uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			return processDownloadedBlockBatches(t.Context(), log.Root(), cfg, slot, false, blocks, envelopes)
		})
		cfg.forkChoice.MarkStallObserved(f.currentSlot, cfg.forkChoice.HighestSeen())
		d.RequestMore(t.Context())
		require.False(t, cfg.forkChoice.StallObserved(f.currentSlot))
		require.Less(t, cfg.forkChoice.HighestSeen(), f.tip.Block.Slot)
	})
}

func installChainTipRangePeer(t *testing.T, f *forwardSyncTipFixture, blocks ...*cltypes.SignedBeaconBlock) *stallRangePeer {
	t.Helper()
	peer := &stallRangePeer{chainTipAncestorSentinel{t: t, clock: f.clock, cfg: f.cfg.beaconCfg, serve: servingChain(0, blocks...)}}
	f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, f.cfg.beaconCfg, f.clock)
	return peer
}

type stallWriteClock struct {
	*steppedClock
	beforeSlotRead func()
}

func (c stallWriteClock) GetCurrentSlot() uint64 {
	c.beforeSlotRead()
	return c.steppedClock.GetCurrentSlot()
}

func TestChainTipSyncPreservesNextStageStallObservation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		delay       time.Duration
		newer       bool
		duringWrite bool
		nextOffset  uint64
	}{
		{"late mark", 1200 * time.Millisecond, false, false, 3},
		{"late clear", 4 * time.Second, true, false, 7},
		{"mark already in progress", 600 * time.Millisecond, false, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newForwardSyncTipFixture(t, 24, true)
				store := f.cfg.forkChoice
				store.OnTick(f.currentSlot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
				head := store.HighestSeen()
				var peer *stallRangePeer
				if tc.duringWrite {
					// The in-flight write is a mark, and only an empty reply for a range past the held tip marks.
					peer = installChainTipRangePeer(t, f)
				} else {
					answer := f.tip
					if tc.newer {
						answer, _ = newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, head+1)
					}
					peer = installChainTipRangePeer(t, f, answer)
				}
				delay := func(ctx context.Context) {
					<-ctx.Done()
					time.Sleep(tc.delay)
				}
				if tc.duringWrite {
					request := make(chan context.Context, 1)
					peer.onRequest = func(ctx context.Context) { request <- ctx }
					f.cfg.ethClock = stallWriteClock{f.clock, func() {
						select {
						case ctx := <-request:
							delay(ctx)
						default:
						}
					}}
				} else {
					peer.onRequest = delay
				}

				ctx, cancel := context.WithTimeout(t.Context(), 17*time.Second)
				defer cancel()
				require.ErrorIs(t, chainTipSync(ctx, log.Root(), f.cfg, Args{seenSlot: head, targetSlot: f.currentSlot}), context.DeadlineExceeded)
				synctest.Wait()
				require.Len(t, peer.requests, 1, "the worker must reach the peer")
				next, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, head+tc.nextOffset)
				require.NoError(t, store.OnBlock(t.Context(), next, false, false, false))
				require.Equal(t, next.Block.Slot, store.HighestSeen())
				store.MarkStallObserved(f.currentSlot, next.Block.Slot)
				require.True(t, store.StallObserved(f.currentSlot))

				time.Sleep(tc.delay)
				synctest.Wait()
				observed := store.StallObserved(f.currentSlot)
				require.Truef(t, observed, "after handoff at highestSeen=%d, StallObserved=%t", next.Block.Slot, observed)
				child, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, next, next.Block.Slot+1)
				require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
				require.Equal(t, child.Block.Slot, store.HighestSeen())
				require.False(t, store.StallObserved(f.currentSlot), "the next slot must exceed the stored highestSeen")
			})
		})
	}
}

func TestChainTipSyncReturnsWhenCancelledRangeFinishes(t *testing.T) {
	const delay = 2 * time.Second
	for _, name := range []string{"parent cancellation", "stage timeout", "late RPC error", "target reached"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newForwardSyncTipFixture(t, 18, true)
				f.cfg.executionClient = nil
				store := f.cfg.forkChoice
				store.OnTick(f.currentSlot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
				target, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, store.HighestSeen()+1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				peer := installChainTipRangePeer(t, f)
				if name == "late RPC error" {
					peer.serve = nil
				}
				started := make(chan struct{})
				answered := make(chan struct{})
				peer.onRequest = func(requestCtx context.Context) {
					close(started)
					<-requestCtx.Done()
					time.Sleep(delay)
					close(answered)
				}
				result := make(chan error, 1)
				start := time.Now()
				go func() {
					result <- chainTipSync(ctx, log.Root(), f.cfg, Args{seenSlot: f.tip.Block.Slot, targetSlot: target.Block.Slot})
				}()
				select {
				case <-started:
				case <-time.After(25 * time.Second):
					t.Fatal("the worker never reached the peer")
				}
				defer func() {
					cancel()
					<-answered
					synctest.Wait()
				}()
				end := time.Now()
				var wantErr error
				switch name {
				case "parent cancellation", "late RPC error":
					cancel()
					wantErr = context.Canceled
				case "stage timeout":
					end = start.Add(25 * time.Second)
					wantErr = context.DeadlineExceeded
				case "target reached":
					require.NoError(t, store.OnBlock(t.Context(), target, false, false, false))
				}
				bound := end.Add(delay + 100*time.Millisecond)
				select {
				case err := <-result:
					require.ErrorIs(t, err, wantErr)
				case <-time.After(time.Until(bound)):
					t.Fatalf("chainTipSync still running %s after stage end", time.Since(end))
				}
				select {
				case <-answered:
				default:
					t.Fatalf("chainTipSync returned with the range outstanding, %s after stage end", time.Since(end))
				}
				require.GreaterOrEqual(t, time.Since(end), delay)
				require.LessOrEqual(t, time.Since(end), delay+100*time.Millisecond)
			})
		})
	}
}

func TestChainTipPollMarksOnlyEmptyRangesAndClearsNewerRange(t *testing.T) {
	for _, tc := range []struct {
		name         string
		slotsPast    uint64
		size         int
		newerBy      uint64
		markBefore   bool
		importDuring bool
		wantMark     bool
	}{
		{"empty range within tolerance", 8, 0, 0, false, false, false},
		{"empty range past tolerance", 9, 0, 0, false, false, true},
		{"short reply at nine slots", 9, 3, 0, false, false, false},
		{"short old prefix", 15, 2, 0, false, false, false},
		{"short old prefix keeps the mark", 15, 2, 0, true, false, true},
		{"newer by one", 9, 3, 1, false, false, false},
		{"newer within tolerance", 8, 3, 1, false, false, false},
		{"newer than the sample despite import", 17, 3, 4, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newForwardSyncTipFixture(t, 2+tc.slotsPast, true)
				store := f.cfg.forkChoice
				store.OnTick(f.currentSlot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
				first := f.tip
				second, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, first, first.Block.Slot+1)
				head, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, second, second.Block.Slot+1)
				require.NoError(t, store.OnBlock(t.Context(), second, false, false, false))
				require.NoError(t, store.OnBlock(t.Context(), head, false, false, false))
				require.Equal(t, head.Block.Slot, store.HighestSeen())
				last := head
				if tc.newerBy != 0 {
					last, _ = newChildOnEmptyParent(t, f.cfg.beaconCfg, second, head.Block.Slot+tc.newerBy)
				}
				if tc.newerBy != 0 || tc.markBefore {
					store.MarkStallObserved(f.currentSlot, head.Block.Slot)
					require.True(t, store.StallObserved(f.currentSlot))
				}
				chain := []*cltypes.SignedBeaconBlock{first, second, last}
				peer := installChainTipRangePeer(t, f, chain[:tc.size]...)
				if tc.importDuring {
					peer.onRequest = func(context.Context) {
						require.NoError(t, store.OnBlock(t.Context(), last, false, false, false))
						require.Equal(t, last.Block.Slot, store.HighestSeen())
						store.MarkStallObserved(f.currentSlot, store.HighestSeen())
						require.True(t, store.StallObserved(f.currentSlot))
					}
				}

				ctx, cancel := context.WithCancel(t.Context())
				replies := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock])
				done := make(chan struct{})
				go func() {
					defer close(done)
					startFetchingBlocksMissedByGossipAfterSomeTime(ctx, f.cfg, Args{seenSlot: head.Block.Slot, targetSlot: f.currentSlot}, replies, make(chan error, 1))
				}()
				defer func() { cancel(); <-done }()
				select {
				case reply := <-replies:
					if tc.size == 0 {
						require.Nil(t, reply)
					} else {
						require.NotNil(t, reply)
						require.Len(t, reply.Data, tc.size)
						for i, block := range reply.Data {
							require.Equal(t, chain[i].Block.Slot, block.Block.Slot)
						}
					}
				case <-time.After(25 * time.Second):
					t.Fatal("the worker did not deliver the range reply")
				}
				require.Len(t, peer.requests, 1)
				require.Equal(t, first.Block.Slot, peer.requests[0].start)
				require.Equal(t, tc.wantMark, store.StallObserved(f.currentSlot))
			})
		})
	}
}
