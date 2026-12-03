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

func (f *forwardSyncTipFixture) downloader(t *testing.T) *network.ForwardBeaconDownloader {
	t.Helper()
	d := network.NewForwardBeaconDownloader(t.Context(), f.cfg.rpc, f.cfg.beaconCfg)
	d.SetHighestProcessedSlot(f.cfg.forkChoice.HighestSeen())
	d.SetMinSlot(f.cfg.forkChoice.AnchorSlot())
	d.SetCurrentSlotSampler(f.clock.GetCurrentSlot)
	d.SetHighestSeenSampler(f.cfg.forkChoice.HighestSeen)
	d.SetEmptyRangeObserver(f.cfg.recordStall)
	d.SetProcessFunction(func(slot uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, slot, false, blocks, envelopes)
	})
	return d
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
		d := f.downloader(t)
		cfg.forkChoice.MarkStallObserved(f.currentSlot, cfg.forkChoice.HighestSeen())
		d.RequestMore(t.Context())
		require.False(t, cfg.forkChoice.StallObserved(f.currentSlot))
		require.Less(t, cfg.forkChoice.HighestSeen(), f.tip.Block.Slot)
		f.sentinel.laterBlocks = f.encode(t, f.emptyChild)
		d.RequestMore(t.Context())
		require.Equal(t, f.tip.Block.Slot, cfg.forkChoice.HighestSeen())
		require.False(t, cfg.forkChoice.StallObserved(f.currentSlot))
	})
}
