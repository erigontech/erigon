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

package network

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

func gloasFromGenesisConfig() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	return &cfg
}

func linkBeaconBlocks(t *testing.T, blocks ...*cltypes.SignedBeaconBlock) {
	t.Helper()
	for i := 1; i < len(blocks); i++ {
		root, err := blocks[i-1].Block.HashSSZ()
		require.NoError(t, err)
		blocks[i].Block.ParentRoot = root
	}
}

type stallObservation struct {
	stall       bool
	highestSeen uint64
}

func TestForwardBeaconDownloaderEmptyRangeObserver(t *testing.T) {
	for _, test := range []struct {
		name        string
		response    []*cltypes.SignedBeaconBlock
		err         error
		highestSeen uint64
		wantCalls   []stallObservation
	}{
		{name: "empty success", response: []*cltypes.SignedBeaconBlock{}, highestSeen: 10, wantCalls: []stallObservation{{true, 10}}},
		{name: "short overlap reply", response: []*cltypes.SignedBeaconBlock{makeFuluBlock(10)}, highestSeen: 10, wantCalls: []stallObservation{}},
		{name: "newer block success", response: []*cltypes.SignedBeaconBlock{makeFuluBlock(12)}, highestSeen: 10, wantCalls: []stallObservation{{false, 10}}},
		{name: "short reply below highest seen", response: []*cltypes.SignedBeaconBlock{makeFuluBlock(12)}, highestSeen: 15, wantCalls: []stallObservation{}},
		{name: "range below highest seen", response: []*cltypes.SignedBeaconBlock{}, highestSeen: 40, wantCalls: []stallObservation{}},
		{name: "nil reply", highestSeen: 10, wantCalls: []stallObservation{}},
		{name: "progress past fork choice", response: []*cltypes.SignedBeaconBlock{}, highestSeen: 5, wantCalls: []stallObservation{{true, 5}}},
		{name: "request error", err: errors.New("request failed"), wantCalls: []stallObservation{}},
		{name: "no peers", err: errors.Join(errors.New("wrapped"), peers.ErrNoPeers), wantCalls: []stallObservation{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := []stallObservation{}
				requestedStart := uint64(0)
				requestedCount := uint64(0)
				downloader := &ForwardBeaconDownloader{
					beaconCfg: &clparams.MainnetBeaconConfig,
					requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
						requestedStart = start
						requestedCount = count
						return test.response, "peer", test.err
					},
				}
				downloader.SetCurrentSlotSampler(func() uint64 { return 20 })
				downloader.SetHighestProcessedSlot(10)
				downloader.SetEmptyRangeObserver(func() uint64 { return test.highestSeen }, func(stall bool, highestSeen uint64) {
					calls = append(calls, stallObservation{stall, highestSeen})
				})

				downloader.RequestMore(t.Context())
				require.Equal(t, uint64(8), requestedStart)
				require.Equal(t, uint64(13), requestedCount)
				require.Equal(t, test.wantCalls, slices.Compact(calls))
			})
		})
	}
}

// A peer that answers every overlap request with the block we already have hides whether the slots above it are
// empty, so the downloader must ask that same peer for a bounded range past the sampled highest seen slot.
func TestForwardBeaconDownloaderProbesPastOverlapAtPeerTip(t *testing.T) {
	for _, tc := range []struct {
		name         string
		followUp     []*cltypes.SignedBeaconBlock
		err          error
		currentSlot  uint64
		knownGloas   bool
		wantRequests []cltypes.BeaconBlocksByRangeRequest
		wantCalls    []stallObservation
		wantSlots    []uint64
	}{
		{
			name: "empty follow-up marks the stall", followUp: []*cltypes.SignedBeaconBlock{}, currentSlot: 20,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantCalls:    []stallObservation{{true, 10}}, wantSlots: []uint64{10},
		},
		{
			name: "known Gloas block without held lookahead", followUp: []*cltypes.SignedBeaconBlock{}, currentSlot: 20, knownGloas: true,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantCalls:    []stallObservation{{true, 10}},
		},
		{
			name: "newer block in the follow-up clears and is imported", followUp: []*cltypes.SignedBeaconBlock{makeFuluBlock(11)}, currentSlot: 20,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantCalls:    []stallObservation{{false, 10}}, wantSlots: []uint64{10, 11},
		},
		{
			name: "disconnected Gloas follow-up keeps the overlap", followUp: []*cltypes.SignedBeaconBlock{makeGloasBlock(11, hash(1), hash(2))}, currentSlot: 20,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantCalls:    []stallObservation{{false, 10}}, wantSlots: []uint64{10},
		},
		{
			name: "nil follow-up keeps the signal", currentSlot: 20,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantSlots:    []uint64{10},
		},
		{
			name: "follow-up error keeps the signal", err: errors.New("no reply"), currentSlot: 20,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 13}, {StartSlot: 11, Count: 10}},
			wantSlots:    []uint64{10},
		},
		{
			name: "missed slot stays inside the head tolerance and asks only the overlap", followUp: []*cltypes.SignedBeaconBlock{}, currentSlot: 10,
			wantRequests: []cltypes.BeaconBlocksByRangeRequest{{StartSlot: 8, Count: 3}},
			wantSlots:    []uint64{10},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var requests []cltypes.BeaconBlocksByRangeRequest
				block := makeFuluBlock(10)
				beaconCfg := &clparams.MainnetBeaconConfig
				if tc.knownGloas {
					block = makeGloasBlock(10, hash(1), hash(2))
					beaconCfg = gloasFromGenesisConfig()
				}
				downloader := &ForwardBeaconDownloader{
					beaconCfg: beaconCfg,
					requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
						mu.Lock()
						requests = append(requests, cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count})
						mu.Unlock()
						return []*cltypes.SignedBeaconBlock{block}, "range-peer", nil
					},
					requestBlocksByRangeToPeer: func(_ context.Context, pid string, start, count uint64) ([]*cltypes.SignedBeaconBlock, error) {
						mu.Lock()
						requests = append(requests, cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count})
						mu.Unlock()
						require.Equal(t, "range-peer", pid)
						return tc.followUp, tc.err
					},
				}
				var calls []stallObservation
				downloader.SetCurrentSlotSampler(func() uint64 { return tc.currentSlot })
				downloader.SetHighestProcessedSlot(10)
				downloader.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, highestSeen uint64) {
					calls = append(calls, stallObservation{stall, highestSeen})
				})
				var processed []uint64
				downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					for _, block := range blocks {
						processed = append(processed, block.Block.Slot)
						highest = max(highest, block.Block.Slot)
					}
					return highest, nil
				})

				require.False(t, requestMoreWithin(t, downloader))
				require.Equal(t, tc.wantRequests, requests)
				require.Equal(t, tc.wantCalls, calls)
				require.Equal(t, tc.wantSlots, processed)
			})
		})
	}
}

func TestForwardBeaconDownloaderKeepsSuffixProbeAcrossConcurrentOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		secondStarted := make(chan struct{})
		suffixStarted := make(chan struct{})
		var requests atomic.Int32
		d := &ForwardBeaconDownloader{
			beaconCfg: &clparams.MainnetBeaconConfig,
			requestBlocksByRange: func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
				var ready <-chan struct{}
				if requests.Add(1) == 1 {
					ready = secondStarted
				} else {
					close(secondStarted)
					ready = suffixStarted
				}
				select {
				case <-ready:
					return []*cltypes.SignedBeaconBlock{makeFuluBlock(10)}, "peer", nil
				case <-ctx.Done():
					return nil, "", ctx.Err()
				}
			},
			requestBlocksByRangeToPeer: func(ctx context.Context, _ string, _, _ uint64) ([]*cltypes.SignedBeaconBlock, error) {
				close(suffixStarted)
				select {
				case <-time.After(forwardBeaconRequestInterval / 2):
					return []*cltypes.SignedBeaconBlock{}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHighestProcessedSlot(10)
		var observations []stallObservation
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, highestSeen uint64) {
			observations = append(observations, stallObservation{stall, highestSeen})
		})
		require.False(t, requestMoreWithin(t, d))
		require.Equal(t, []stallObservation{{true, 10}}, observations)
	})
}

func TestForwardBeaconDownloaderCanAcceptNewerPeerDuringSuffixProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int32
		suffixStarted := make(chan struct{})
		d := &ForwardBeaconDownloader{
			beaconCfg: &clparams.MainnetBeaconConfig,
			requestBlocksByRange: func(_ context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
				if requests.Add(1) == 1 {
					return []*cltypes.SignedBeaconBlock{makeFuluBlock(10)}, "known-tip-peer", nil
				}
				<-suffixStarted
				return []*cltypes.SignedBeaconBlock{makeFuluBlock(11)}, "newer-peer", nil
			},
			requestBlocksByRangeToPeer: func(ctx context.Context, _ string, _, _ uint64) ([]*cltypes.SignedBeaconBlock, error) {
				close(suffixStarted)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHighestProcessedSlot(10)
		var observations []stallObservation
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, highestSeen uint64) {
			observations = append(observations, stallObservation{stall, highestSeen})
		})
		var processed []uint64
		d.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			for _, block := range blocks {
				processed = append(processed, block.Block.Slot)
			}
			return highest, nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 3*forwardBeaconRequestInterval)
		defer cancel()
		require.False(t, d.RequestMore(ctx))
		require.Equal(t, []stallObservation{{false, 10}}, observations)
		require.Equal(t, []uint64{11}, processed)
	})
}

func TestForwardBeaconDownloaderKeepsOverlapAtSuffixDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int32
		d := &ForwardBeaconDownloader{
			beaconCfg: &clparams.MainnetBeaconConfig,
			requestBlocksByRange: func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
				if requests.Add(1) != 1 {
					<-ctx.Done()
					return nil, "", ctx.Err()
				}
				select {
				case <-time.After(forwardBeaconProbeTimeout - time.Second):
					return []*cltypes.SignedBeaconBlock{makeFuluBlock(10)}, "peer", nil
				case <-ctx.Done():
					return nil, "", ctx.Err()
				}
			},
			requestBlocksByRangeToPeer: func(ctx context.Context, _ string, _, _ uint64) ([]*cltypes.SignedBeaconBlock, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHighestProcessedSlot(10)
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(bool, uint64) {
			t.Error("an expired suffix must leave the stall unchanged")
		})
		var processed []uint64
		d.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			for _, block := range blocks {
				processed = append(processed, block.Block.Slot)
			}
			return highest, nil
		})
		require.False(t, d.RequestMore(t.Context()))
		require.Equal(t, []uint64{10}, processed)
	})
}

func TestForwardBeaconDownloaderOverlapProbeRange(t *testing.T) {
	for _, tc := range []struct {
		name                                        string
		reqSlot, reqCount, highestSeen, currentSlot uint64
		wantStart, wantCount                        uint64
		wantOK                                      bool
	}{
		{"suffix above the sample", 8, 13, 10, 20, 11, 10, true},
		{"reply did not reach above the sample", 8, 3, 10, 10, 0, 0, false},
		{"no slot above the sample exists yet", 8, 13, 10, 10, 0, 0, false},
		{"highest seen at the uint64 bound", 8, 13, math.MaxUint64, math.MaxUint64, 0, 0, false},
		{"suffix capped to the original request", 62, 15, 64, 1000, 65, 12, true},
		{"suffix end saturates at the uint64 bound", math.MaxUint64 - 3, 8, math.MaxUint64 - 2, math.MaxUint64, math.MaxUint64 - 1, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, count, ok := OverlapProbeRange(tc.reqSlot, tc.reqCount, tc.highestSeen, tc.currentSlot)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.wantStart, start)
			require.Equal(t, tc.wantCount, count)
		})
	}
}

func TestForwardBeaconDownloaderEmptyGloasScanCrossesForkBoundary(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	cfg.SlotsPerEpoch = 10
	cfg.GloasForkEpoch = 11

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 1)
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          cfg,
		gloasLookahead:     makeFuluBlock(98),
		gloasNextUnscanned: 99,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
		},
	}
	downloader.SetHighestProcessedSlot(97)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	request := <-requests
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: 99, Count: 33}, request)
	require.Eventually(t, func() bool {
		start, lookahead := downloader.nextRequestStart(false)
		return lookahead != nil && start == 132
	}, time.Second, 10*time.Millisecond)
	cancel()
	<-done

	require.Equal(t, uint64(97), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderCrossesForkBoundaryAfterEmptySlot(t *testing.T) {
	previous := forwardBeaconRequestInterval
	forwardBeaconRequestInterval = time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestInterval = previous })

	cfg := gloasFromGenesisConfig()
	cfg.GloasForkEpoch = 6
	chain := []*cltypes.SignedBeaconBlock{
		makeFuluBlock(188), makeFuluBlock(189), makeFuluBlock(190),
		makeGloasBlock(193, hash(0xaa), common.Hash{}), makeGloasBlock(194, hash(0xbb), hash(0xcc)),
	}
	linkBeaconBlocks(t, chain...)
	var mu sync.Mutex
	var requests []cltypes.BeaconBlocksByRangeRequest
	downloader := &ForwardBeaconDownloader{
		beaconCfg: cfg,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			mu.Lock()
			defer mu.Unlock()
			requests = append(requests, cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count})
			blocks := []*cltypes.SignedBeaconBlock{}
			for _, block := range chain {
				if block.Block.Slot >= start && block.Block.Slot-start < count {
					blocks = append(blocks, block)
				}
			}
			return blocks, "peer", nil
		},
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return 200 })
	downloader.SetHighestProcessedSlot(189)
	var processed []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			if block.Block.Slot > highest {
				processed = append(processed, block.Block.Slot)
				highest = block.Block.Slot
			}
		}
		return highest, nil
	})

	for i := 0; i < 3 && downloader.GetHighestProcessedSlot() < 193; i++ {
		downloader.RequestMore(t.Context())
	}

	require.Equal(t, uint64(193), downloader.GetHighestProcessedSlot(), "requests: %v", requests)
	require.Equal(t, []uint64{190, 193}, processed, "requests: %v", requests)
}

type countingBlockingSentinel struct {
	sentinelproto.SentinelClient
	active    atomic.Int32
	maximum   atomic.Int32
	overLimit chan struct{}
	drained   chan struct{}
	overOnce  sync.Once
	drainOnce sync.Once
}

type rotatingProbeSentinel struct {
	sentinelproto.SentinelClient
	response   []byte
	calls      atomic.Int32
	active     atomic.Int32
	maximum    atomic.Int32
	canceled   chan struct{}
	cancelOnce sync.Once
}

type switchableProbeSentinel struct {
	sentinelproto.SentinelClient
	response []byte
	delay    time.Duration
	healthy  atomic.Bool
	calls    atomic.Int32
}

type emptyThenBlockSentinel struct {
	sentinelproto.SentinelClient
	response      []byte
	emptyReturned chan struct{}
	allowBlock    chan struct{}
	calls         atomic.Int32
}

func (s *emptyThenBlockSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if s.calls.Add(1) == 1 {
		close(s.emptyReturned)
		return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "empty-peer"}}, nil
	}
	select {
	case <-s.allowBlock:
		return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: "block-peer"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *switchableProbeSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls.Add(1)
	if !s.healthy.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	time.Sleep(s.delay)
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: "healthy-peer"}}, nil
}

func (s *rotatingProbeSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	call := s.calls.Add(1)
	active := s.active.Add(1)
	defer s.active.Add(-1)
	for {
		maximum := s.maximum.Load()
		if active <= maximum || s.maximum.CompareAndSwap(maximum, active) {
			break
		}
	}
	if call <= 2 {
		<-ctx.Done()
		if call == 2 {
			s.cancelOnce.Do(func() { close(s.canceled) })
		}
		return nil, ctx.Err()
	}
	return &sentinelproto.ResponseData{
		Data: s.response,
		Peer: &sentinelproto.Peer{Pid: "healthy-peer"},
	}, nil
}

func newCountingBlockingSentinel() *countingBlockingSentinel {
	return &countingBlockingSentinel{
		overLimit: make(chan struct{}),
		drained:   make(chan struct{}),
	}
}

func (s *countingBlockingSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	active := s.active.Add(1)
	for {
		maximum := s.maximum.Load()
		if active <= maximum || s.maximum.CompareAndSwap(maximum, active) {
			break
		}
	}
	if active > 2 {
		s.overOnce.Do(func() { close(s.overLimit) })
	}
	<-ctx.Done()
	if s.active.Add(-1) == 0 {
		s.drainOnce.Do(func() { close(s.drained) })
	}
	return nil, ctx.Err()
}

type contextBlockingSentinel struct {
	sentinelproto.SentinelClient
	started  chan struct{}
	canceled chan struct{}
	start    sync.Once
	stop     sync.Once
}

type emptyAfterFallbackStartsSentinel struct {
	sentinelproto.SentinelClient
	fallbackStarted <-chan struct{}
}

func (s *emptyAfterFallbackStartsSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	select {
	case <-s.fallbackStarted:
		return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "empty-peer"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newContextBlockingSentinel() *contextBlockingSentinel {
	return &contextBlockingSentinel{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
}

func (s *contextBlockingSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.start.Do(func() { close(s.started) })
	<-ctx.Done()
	s.stop.Do(func() { close(s.canceled) })
	return nil, ctx.Err()
}

func newContextBlockingBeaconRPC(ctx context.Context, sentinel sentinelproto.SentinelClient) (*rpc.BeaconRpcP2P, *clparams.BeaconChainConfig) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
	return rpc.NewBeaconRpcP2P(ctx, sentinel, &cfg, clock), &cfg
}

func TestForwardRequestMoreCancelsOutstandingRequestsWhenBatchExpires(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newContextBlockingSentinel()
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, cfg)

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()

	select {
	case <-sentinel.started:
	case <-time.After(time.Second):
		t.Fatal("request did not reach the Sentinel boundary")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestMore did not return after its batch expired")
	}

	select {
	case <-sentinel.canceled:
	case <-time.After(time.Second):
		t.Fatal("batch expiration returned without canceling the outstanding request")
	}
}

func TestForwardRequestMoreEmptyResponseKeepsUnknownRange(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = time.Second
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 11
	digest, err := clock.ComputeForkDigest(cfg.GenesisEpoch)
	require.NoError(t, err)
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))

	sentinel := &emptyThenBlockSentinel{
		response:      response.Bytes(),
		emptyReturned: make(chan struct{}),
		allowBlock:    make(chan struct{}),
	}
	rpcClient, rpcCfg := newContextBlockingBeaconRPC(t.Context(), sentinel)
	downloader := NewForwardBeaconDownloader(t.Context(), rpcClient, rpcCfg)
	downloader.SetHighestProcessedSlot(10)
	processed := make(chan struct{}, 1)
	downloader.SetProcessFunction(func(_ uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processed <- struct{}{}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(t.Context())
		close(done)
	}()
	<-sentinel.emptyReturned
	require.Eventually(t, func() bool { return sentinel.calls.Load() >= 3 }, time.Second, time.Millisecond)
	require.Equal(t, uint64(10), downloader.GetHighestProcessedSlot())
	close(sentinel.allowBlock)
	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("valid response for the unknown range was not processed")
	}
	<-done
	require.Equal(t, uint64(11), downloader.GetHighestProcessedSlot())
}

func TestForwardRequestMoreBoundsActiveProbes(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newCountingBlockingSentinel()
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, cfg)

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()

	select {
	case <-sentinel.overLimit:
		t.Fatal("forward downloader exceeded two active probes")
	case <-done:
	}
	select {
	case <-sentinel.drained:
	case <-time.After(time.Second):
		t.Fatal("active probes did not drain after the request window closed")
	}
	require.LessOrEqual(t, sentinel.maximum.Load(), int32(2))
	require.Zero(t, sentinel.active.Load())
}

func TestForwardRequestMoreRotatesSlowP2PProbes(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GenesisEpoch)
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 1
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))

	sentinel := &rotatingProbeSentinel{response: response.Bytes()}
	// Outside the bubble: NewBeaconRpcP2P starts loops that outlive a request,
	// and a bubble may not end while they are parked.
	rpcClient := rpc.NewBeaconRpcP2P(t.Context(), sentinel, &cfg, clock)

	synctest.Test(t, func(t *testing.T) {
		// synctest treats a receive as durably blocking only for a channel created
		// inside the bubble, so this one cannot be built with the sentinel.
		sentinel.canceled = make(chan struct{})

		ctx := t.Context()
		downloader := NewForwardBeaconDownloader(ctx, rpcClient, &cfg)
		processed := make(chan int, 1)
		var processOnce sync.Once
		downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			processOnce.Do(func() { processed <- len(blocks) })
			return highest, nil
		})

		done := make(chan struct{})
		go func() {
			downloader.RequestMore(ctx)
			close(done)
		}()

		select {
		case blockCount := <-processed:
			require.Equal(t, 1, blockCount)
		case <-done:
			t.Fatal("request window ended before a healthy probe was processed")
		}
		<-sentinel.canceled
		<-done
	})

	require.GreaterOrEqual(t, sentinel.calls.Load(), int32(3))
	require.LessOrEqual(t, sentinel.maximum.Load(), int32(maxConcurrentForwardBeaconRequests))
	require.Zero(t, sentinel.active.Load())
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestForwardRequestMoreStartsHTTPFallbackWhileProbesAreSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previousInterval := forwardBeaconRequestInterval
		previousTimeout := forwardBeaconRequestTimeout
		previousFallbackDelay := forwardBeaconFallbackDelay
		previousClient := beaconAPIClient
		forwardBeaconRequestInterval = time.Millisecond
		forwardBeaconRequestTimeout = time.Second
		forwardBeaconFallbackDelay = 20 * time.Millisecond
		var fallbackStarted atomic.Bool
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			fallbackStarted.Store(true)
			return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
		})}
		defer func() {
			forwardBeaconRequestInterval = previousInterval
			forwardBeaconRequestTimeout = previousTimeout
			forwardBeaconFallbackDelay = previousFallbackDelay
			beaconAPIClient = previousClient
		}()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sentinel := newCountingBlockingSentinel()
		rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
		downloader := NewForwardBeaconDownloader(ctx, rpcClient, cfg)
		downloader.SetHTTPFallbackURL("http://beacon.invalid")

		downloader.RequestMore(ctx)
		require.True(t, fallbackStarted.Load(), "slow P2P probes prevented the HTTP fallback from starting")
	})
}

func TestForwardRequestMoreDoesNotPreferHTTPWithoutProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previousInterval := forwardBeaconRequestInterval
		previousTimeout := forwardBeaconRequestTimeout
		previousFallbackDelay := forwardBeaconFallbackDelay
		previousResponsePoll := forwardBeaconResponsePoll
		previousClient := beaconAPIClient
		forwardBeaconRequestInterval = time.Millisecond
		forwardBeaconRequestTimeout = 100 * time.Millisecond
		forwardBeaconFallbackDelay = 5 * time.Millisecond
		forwardBeaconResponsePoll = time.Millisecond
		defer func() {
			forwardBeaconRequestInterval = previousInterval
			forwardBeaconRequestTimeout = previousTimeout
			forwardBeaconFallbackDelay = previousFallbackDelay
			forwardBeaconResponsePoll = previousResponsePoll
			beaconAPIClient = previousClient
		}()

		cfg := clparams.MainnetBeaconConfig
		cfg.InitializeForkSchedule()
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
		digest, err := clock.ComputeForkDigest(cfg.GenesisEpoch)
		require.NoError(t, err)
		block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
		block.Block.Slot = 1
		encodedBlock, err := block.EncodeSSZ(nil)
		require.NoError(t, err)
		var p2pResponse bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&p2pResponse, block, digest[:]...))

		var httpCalls atomic.Int32
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			httpCalls.Add(1)
			if r.URL.Path != "/eth/v2/beacon/blocks/1" {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
			}
			header := http.Header{"Eth-Consensus-Version": []string{"phase0"}}
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(encodedBlock)), Request: r}, nil
		})}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sentinel := &switchableProbeSentinel{response: p2pResponse.Bytes()}
		rpcClient := rpc.NewBeaconRpcP2P(ctx, sentinel, &cfg, clock)
		downloader := NewForwardBeaconDownloader(ctx, rpcClient, &cfg)
		downloader.SetHTTPFallbackURL("http://beacon.invalid")
		var firstProcessCalls atomic.Int32
		downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			firstProcessCalls.Add(1)
			return highest, nil
		})

		downloader.RequestMore(ctx)
		require.Positive(t, httpCalls.Load())
		require.Equal(t, int32(1), firstProcessCalls.Load(), "HTTP response did not reach processing")
		require.False(t, sentinel.healthy.Load())
		p2pCalls := sentinel.calls.Load()
		firstHTTPCalls := httpCalls.Load()

		sentinel.healthy.Store(true)
		sentinel.delay = 20 * time.Millisecond
		forwardBeaconFallbackDelay = time.Second
		downloader.SetProcessFunction(func(_ uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			return blocks[len(blocks)-1].Block.Slot, nil
		})
		downloader.RequestMore(ctx)

		require.Greater(t, sentinel.calls.Load(), p2pCalls, "second request did not return to P2P")
		require.Equal(t, firstHTTPCalls, httpCalls.Load(), "second request incorrectly preferred HTTP")
		require.Equal(t, uint64(1), downloader.GetHighestProcessedSlot())
	})
}

func TestForwardRequestMoreEmptyP2PDoesNotInvalidateHTTPFallback(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousFallbackDelay := forwardBeaconFallbackDelay
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconFallbackDelay = 5 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconFallbackDelay = previousFallbackDelay
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 11
	encodedBlock, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	fallbackStarted := make(chan struct{})
	releaseFallback := make(chan struct{})
	var fallbackOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFallback) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackOnce.Do(func() { close(fallbackStarted) })
		<-releaseFallback
		if r.URL.Path != "/eth/v2/beacon/blocks/11" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Eth-Consensus-Version", "phase0")
		_, _ = w.Write(encodedBlock)
	}))
	t.Cleanup(func() {
		release()
		server.Close()
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := &emptyAfterFallbackStartsSentinel{fallbackStarted: fallbackStarted}
	rpcClient, rpcCfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, rpcCfg)
	downloader.SetHighestProcessedSlot(10)
	downloader.SetHTTPFallbackURL(server.URL)
	var processCalls atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processCalls.Add(1)
		return highest, nil
	})

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()
	select {
	case <-fallbackStarted:
	case <-time.After(time.Second):
		t.Fatal("HTTP fallback did not start")
	}
	require.Equal(t, uint64(10), downloader.GetHighestProcessedSlot(), "empty P2P response advanced the cursor")
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestMore did not finish")
	}
	require.Equal(t, int32(1), processCalls.Load(), "valid HTTP fallback was discarded after an empty P2P response")
}

func TestForwardRequestMoreBoundsPreferredHTTPFallback(t *testing.T) {
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestTimeout = 50 * time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestTimeout = previousTimeout })

	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newContextBlockingSentinel()
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, cfg)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("preferred HTTP fallback exceeded the request window")
	}
}

func TestForwardRequestMoreRejectsStalePreferredHTTPFallback(t *testing.T) {
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestTimeout = previousTimeout })

	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 11
	encodedBlock, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	fallbackStarted := make(chan struct{})
	releaseFallback := make(chan struct{})
	var fallbackOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFallback) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackOnce.Do(func() { close(fallbackStarted) })
		<-releaseFallback
		if r.URL.Path != "/eth/v2/beacon/blocks/11" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Eth-Consensus-Version", "phase0")
		_, _ = w.Write(encodedBlock)
	}))
	t.Cleanup(func() {
		release()
		server.Close()
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newContextBlockingSentinel()
	rpcClient, rpcCfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, rpcCfg)
	downloader.SetHighestProcessedSlot(10)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	var processCalls atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processCalls.Add(1)
		return highest, nil
	})

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()
	select {
	case <-fallbackStarted:
	case <-time.After(time.Second):
		t.Fatal("preferred HTTP fallback did not start")
	}
	downloader.SetHighestProcessedSlot(20)
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestMore did not finish")
	}
	require.Zero(t, processCalls.Load(), "stale preferred HTTP result was processed after the frontier advanced")
}

func TestForwardRequestMoreRejectsHTTPFallbackWhenFrontierAdvancesDuringFetch(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	previousFallbackDelay := forwardBeaconFallbackDelay
	previousResponsePoll := forwardBeaconResponsePoll
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 300 * time.Millisecond
	forwardBeaconFallbackDelay = 5 * time.Millisecond
	forwardBeaconResponsePoll = 100 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
		forwardBeaconFallbackDelay = previousFallbackDelay
		forwardBeaconResponsePoll = previousResponsePoll
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 11
	encodedBlock, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	requestsCompleted := make(chan struct{})
	var completedOnce sync.Once
	var completedRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if completedRequests.Add(1) == 42 {
				completedOnce.Do(func() { close(requestsCompleted) })
			}
		}()
		if r.URL.Path != "/eth/v2/beacon/blocks/11" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Eth-Consensus-Version", "phase0")
		_, _ = w.Write(encodedBlock)
	}))
	t.Cleanup(server.Close)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newContextBlockingSentinel()
	rpcClient, rpcCfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, rpcCfg)
	downloader.SetHighestProcessedSlot(10)
	downloader.SetHTTPFallbackURL(server.URL)
	var processCalls atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processCalls.Add(1)
		return highest, nil
	})

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()
	select {
	case <-requestsCompleted:
	case <-time.After(time.Second):
		t.Fatal("HTTP fallback did not complete")
	}
	downloader.SetHighestProcessedSlot(20)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestMore did not finish")
	}
	require.Zero(t, processCalls.Load(), "HTTP response was not revalidated before processing")
}

func TestForwardRequestMoreDropsHTTPPreferenceWhenFrontierAdvancesDuringEnvelopeFetch(t *testing.T) {
	const testTimeout = 5 * time.Second

	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 2 * time.Second
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	cfg := *gloasFromGenesisConfig()
	first := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	first.Block.Slot = 11
	first.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{1}
	second := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	second.Block.Slot = 12
	second.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{1}
	linkBeaconBlocks(t, first, second)
	firstEncoded, err := first.EncodeSSZ(nil)
	require.NoError(t, err)
	secondEncoded, err := second.EncodeSSZ(nil)
	require.NoError(t, err)

	envelopeStarted := make(chan struct{})
	releaseEnvelope := make(chan struct{})
	var envelopeOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseEnvelope) }) }
	var blockSecondHTTP atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/eth/v2/beacon/blocks/11":
			w.Header().Set("Eth-Consensus-Version", "gloas")
			_, _ = w.Write(firstEncoded)
		case r.URL.Path == "/eth/v2/beacon/blocks/12":
			w.Header().Set("Eth-Consensus-Version", "gloas")
			_, _ = w.Write(secondEncoded)
		case strings.HasPrefix(r.URL.Path, "/eth/v1/beacon/execution_payload_envelopes/"):
			envelopeOnce.Do(func() { close(envelopeStarted) })
			<-releaseEnvelope
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			if r.URL.Path == "/eth/v2/beacon/blocks/21" && blockSecondHTTP.Load() {
				<-r.Context().Done()
				return
			}
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() {
		release()
		server.Close()
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newContextBlockingSentinel()
	rpcClient, _ := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, gloasFromGenesisConfig())
	downloader.SetHighestProcessedSlot(10)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)

	firstDone := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(firstDone)
	}()
	select {
	case <-envelopeStarted:
	case <-time.After(testTimeout):
		t.Fatal("preferred HTTP response did not start envelope fetch")
	}
	downloader.SetHighestProcessedSlot(20)
	release()
	select {
	case <-firstDone:
	case <-time.After(testTimeout):
		t.Fatal("stale preferred HTTP request did not finish")
	}
	blockSecondHTTP.Store(true)

	secondDone := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(secondDone)
	}()
	select {
	case <-sentinel.started:
		cancel()
		<-secondDone
	case <-secondDone:
		t.Fatal("next request skipped P2P after the preferred HTTP result became stale")
	case <-time.After(testTimeout):
		t.Fatal("next request did not choose a transport")
	}
}

func TestForwardRequestMoreSynchronizesConcurrentProgressUpdates(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := newCountingBlockingSentinel()
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
	downloader := NewForwardBeaconDownloader(ctx, rpcClient, cfg)

	done := make(chan struct{})
	go func() {
		downloader.RequestMore(ctx)
		close(done)
	}()

	stopUpdates := make(chan struct{})
	updatesDone := make(chan struct{})
	go func() {
		defer close(updatesDone)
		for slot := uint64(1); ; slot++ {
			select {
			case <-stopUpdates:
				return
			default:
				downloader.SetHighestProcessedSlot(slot)
			}
		}
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestMore did not finish")
	}
	close(stopUpdates)
	<-updatesDone
	require.Positive(t, downloader.GetHighestProcessedSlot())
}

func TestShouldBanProcessPeer(t *testing.T) {
	processErr := errors.New("process failed")

	require.False(t, shouldBanProcessPeer("block-peer", fmt.Errorf("%w: %w", ErrUnattributableProcess, processErr)))
	require.True(t, shouldBanProcessPeer("block-peer", processErr))
	require.False(t, shouldBanProcessPeer("http-fallback", processErr))
}

func TestFetchBlocksFromBeaconAPIRejectsMissingConsensusVersion(t *testing.T) {
	block := makeGloasBlock(10, hash(0xaa), common.Hash{})
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	blocks, _, err := fetchBlocksFromBeaconAPI(t.Context(), server.URL, 10, 1, gloasFromGenesisConfig())
	require.Error(t, err)
	require.Empty(t, blocks)
}

func TestFetchBlocksFromBeaconAPIRejectsWrongSlot(t *testing.T) {
	block := makeGloasBlock(11, hash(0xaa), common.Hash{})
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Eth-Consensus-Version", "gloas")
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	blocks, _, err := fetchBlocksFromBeaconAPI(t.Context(), server.URL, 10, 1, gloasFromGenesisConfig())
	require.Error(t, err)
	require.Empty(t, blocks)
}

func TestFetchBlocksFromBeaconAPIRejectsVersionOutsideRequestedSlot(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
	block.Block.Slot = 10
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Eth-Consensus-Version", "fulu")
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	blocks, _, err := fetchBlocksFromBeaconAPI(t.Context(), server.URL, 10, 1, cfg)
	require.ErrorContains(t, err, "version mismatch")
	require.Empty(t, blocks)
}

func TestFetchBlocksFromBeaconAPIRejectsTrailingSSZData(t *testing.T) {
	block := makeGloasBlock(10, hash(0xaa), common.Hash{})
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	encoded = append(encoded, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Eth-Consensus-Version", "gloas")
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	blocks, _, err := fetchBlocksFromBeaconAPI(t.Context(), server.URL, 10, 1, gloasFromGenesisConfig())
	require.ErrorContains(t, err, "decode")
	require.Empty(t, blocks)
}

func TestFetchBlocksFromBeaconAPIBoundsErrorBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write(bytes.Repeat([]byte{'x'}, int(clparams.MaxChunkSize)+1))
	}))
	defer server.Close()

	_, _, err := fetchBlocksFromBeaconAPI(t.Context(), server.URL, 10, 1, gloasFromGenesisConfig())
	require.ErrorContains(t, err, "exceeds")
}

func TestFetchEnvelopesFromBeaconAPIUsesRootAndRejectsIdentityMismatch(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	block := makeGloasBlock(10, hash(0xaa), common.Hash{})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	envelope.Message.BeaconBlockRoot = common.HexToHash("0xdead")
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	requestedPath := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestedPath <- r.URL.Path
		w.Header().Set("Eth-Consensus-Version", "gloas")
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	received := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
	result := fetchEnvelopesFromBeaconAPI(t.Context(), server.URL, []*cltypes.SignedBeaconBlock{block}, [][32]byte{blockRoot}, received, cfg)
	require.Zero(t, result.fetched)
	require.Empty(t, received)
	require.Equal(t, "/eth/v1/beacon/execution_payload_envelopes/0x"+common.Hash(blockRoot).Hex()[2:], <-requestedPath)
}

func TestForwardBeaconDownloaderHTTPFailureWithoutP2PReturnsSafely(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	downloader := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	downloader.SetHighestProcessedSlot(9)
	downloader.SetCurrentSlotSampler(func() uint64 { return 10 })

	require.NotPanics(t, func() { downloader.RequestMore(t.Context()) })
}

func TestForwardBeaconDownloaderRetainsFrontierWhenHTTPFullEnvelopeIsMissing(t *testing.T) {
	first := makeGloasBlock(10, hash(0xaa), common.Hash{})
	lookahead := makeGloasBlock(11, hash(0xbb), hash(0xaa))
	linkBeaconBlocks(t, first, lookahead)
	firstEncoded, err := first.EncodeSSZ(nil)
	require.NoError(t, err)
	lookaheadEncoded, err := lookahead.EncodeSSZ(nil)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Eth-Consensus-Version", "gloas")
		switch {
		case strings.HasSuffix(r.URL.Path, "/beacon/blocks/10"):
			_, _ = w.Write(firstEncoded)
		case strings.HasSuffix(r.URL.Path, "/beacon/blocks/11"):
			_, _ = w.Write(lookaheadEncoded)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	downloader := NewForwardBeaconDownloader(context.Background(), nil, gloasFromGenesisConfig())
	downloader.SetHighestProcessedSlot(9)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	processed := 0
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processed += len(blocks)
		if len(blocks) == 0 {
			return highest, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())

	require.Zero(t, processed)
	require.Equal(t, uint64(9), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderRetainsSingleHTTPGloasBlockUntilLookahead(t *testing.T) {
	block := makeGloasBlock(10, hash(0xaa), common.Hash{})
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/beacon/blocks/10") {
			w.Header().Set("Eth-Consensus-Version", "gloas")
			_, _ = w.Write(encoded)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	downloader := NewForwardBeaconDownloader(context.Background(), nil, gloasFromGenesisConfig())
	downloader.SetHighestProcessedSlot(9)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	processed := 0
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processed += len(blocks)
		if len(blocks) == 0 {
			return highest, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())

	require.Zero(t, processed)
	require.Equal(t, uint64(9), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderScansPastGloasLookaheadGap(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+66, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, first, successor)

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 3)
	allowSuccessor := make(chan struct{})
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{first}, "block-peer", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
			case 3:
				<-allowSuccessor
				return []*cltypes.SignedBeaconBlock{successor}, "block-peer", nil
			default:
				return nil, "block-peer", errors.New("unexpected request")
			}
		},
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 66 })
	downloader.SetHighestProcessedSlot(frontier)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	firstRequest := <-requests
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: frontier - 2, Count: 33}, firstRequest)
	require.Empty(t, processedSlots)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(t.Context())
	}()
	emptyRequest := <-requests
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: frontier + 2, Count: 33}, emptyRequest)
	farRequest := <-requests
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: frontier + 35, Count: 32}, farRequest)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())
	close(allowSuccessor)
	<-done
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderRechecksNewSlotAfterNearHeadLookahead(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, first, successor)

	var currentSlot atomic.Uint64
	currentSlot.Store(frontier + 1)
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{first}, "block-peer", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{successor}, "block-peer", nil
			default:
				return nil, "block-peer", errors.New("unexpected request")
			}
		},
	}
	downloader.SetCurrentSlotSampler(currentSlot.Load)
	downloader.SetHighestProcessedSlot(frontier)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: frontier - 2, Count: 4}, <-requests)
	require.Empty(t, processedSlots)
	downloader.RequestMore(t.Context())
	select {
	case request := <-requests:
		t.Fatalf("requested future range before the slot existed: %+v", request)
	default:
	}

	currentSlot.Store(frontier + 2)
	downloader.RequestMore(t.Context())
	require.Equal(t, cltypes.BeaconBlocksByRangeRequest{StartSlot: frontier + 2, Count: 1}, <-requests)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderP2PEmptyActiveSlotRemainsRequestable(t *testing.T) {
	const frontier = uint64(100)
	lookahead := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, lookahead, successor)

	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = time.Second
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	var serveSuccessor atomic.Bool
	requestedStarts := make(chan uint64, 64)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          gloasFromGenesisConfig(),
		gloasLookahead:     lookahead,
		gloasNextUnscanned: frontier + 2,
		requestBlocksByRange: func(_ context.Context, start, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requestedStarts <- start
			if serveSuccessor.Load() {
				return []*cltypes.SignedBeaconBlock{successor}, "block-peer", nil
			}
			return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
		},
	}
	downloader.onRequestComplete = func(response *peerAndBlocks, _ bool) {
		if response == nil {
			cancelFirst()
		}
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 2 })
	downloader.SetHighestProcessedSlot(frontier)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(firstCtx)
	start, lookahead := downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, frontier+2, start)
	require.NotEmpty(t, requestedStarts)
	for len(requestedStarts) > 0 {
		require.Equal(t, frontier+2, <-requestedStarts)
	}

	serveSuccessor.Store(true)
	downloader.onRequestComplete = nil
	downloader.RequestMore(t.Context())
	require.Equal(t, frontier+2, <-requestedStarts)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderHTTPEmptyActiveSlotRemainsRequestable(t *testing.T) {
	const frontier = uint64(100)
	lookahead := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, lookahead, successor)
	successorEncoded, err := successor.EncodeSSZ(nil)
	require.NoError(t, err)

	var serveSuccessor atomic.Bool
	requestedSlots := make(chan uint64, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var slot uint64
		_, _ = fmt.Sscanf(r.URL.Path, "/eth/v2/beacon/blocks/%d", &slot)
		requestedSlots <- slot
		if serveSuccessor.Load() && slot == successor.Block.Slot {
			w.Header().Set("Eth-Consensus-Version", "gloas")
			_, _ = w.Write(successorEncoded)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)

	downloader := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
	downloader.gloasLookahead = lookahead
	downloader.gloasNextUnscanned = frontier + 2
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 2 })
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	require.Equal(t, frontier+2, <-requestedSlots)
	start, lookahead := downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, frontier+2, start)

	serveSuccessor.Store(true)
	downloader.RequestMore(t.Context())
	require.Equal(t, frontier+2, <-requestedSlots)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderRetriesCompletedGloasGapAfterEmptyResponse(t *testing.T) {
	const frontier = uint64(100)
	lookahead := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+5, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, lookahead, successor)

	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = time.Second
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
	})

	var serveSuccessor atomic.Bool
	requestedRanges := make(chan [2]uint64, 64)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          gloasFromGenesisConfig(),
		gloasLookahead:     lookahead,
		gloasNextUnscanned: frontier + 2,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requestedRanges <- [2]uint64{start, count}
			if serveSuccessor.Load() && start <= successor.Block.Slot && successor.Block.Slot < start+count {
				return []*cltypes.SignedBeaconBlock{successor}, "block-peer", nil
			}
			return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
		},
	}
	downloader.onRequestComplete = func(_ *peerAndBlocks, empty bool) {
		if empty {
			cancelFirst()
		}
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 6 })
	downloader.SetHighestProcessedSlot(frontier)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(firstCtx)
	start, lookahead := downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, frontier+6, start)

	serveSuccessor.Store(true)
	downloader.onRequestComplete = nil
	downloader.RequestMore(t.Context())
	var retried [2]uint64
	for len(requestedRanges) > 0 {
		candidate := <-requestedRanges
		if candidate[0] <= successor.Block.Slot && successor.Block.Slot < candidate[0]+candidate[1] {
			retried = candidate
		}
	}
	require.NotZero(t, retried)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderPacesUnavailableNextSlot(t *testing.T) {
	const frontier = uint64(100)
	ctx, cancel := context.WithCancel(t.Context())
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			t.Fatal("requested a range whose first slot does not exist")
			return nil, "", nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.gloasLookahead = makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	downloader.gloasNextUnscanned = frontier + 2
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 1 })

	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	select {
	case <-done:
		t.Fatal("unavailable next slot returned without pacing")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	<-done
}

func TestForwardBeaconDownloaderDoesNotSendZeroCountAfterSlotSampleMovesBack(t *testing.T) {
	const frontier = uint64(100)
	var samples atomic.Int32
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 1)
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			return nil, "peer-a", nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetCurrentSlotSampler(func() uint64 {
		if samples.Add(1) == 1 {
			return frontier
		}
		return frontier - 3
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	select {
	case request := <-requests:
		cancel()
		<-done
		require.NotZero(t, request.Count)
	case <-time.After(400 * time.Millisecond):
		cancel()
		<-done
	}
}

func TestForwardBeaconDownloaderHTTPScansPastGloasLookaheadGap(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+45, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, first, successor)
	firstEncoded, err := first.EncodeSSZ(nil)
	require.NoError(t, err)
	successorEncoded, err := successor.EncodeSSZ(nil)
	require.NoError(t, err)

	requestedSlots := make(chan uint64, 84)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var slot uint64
		_, _ = fmt.Sscanf(r.URL.Path, "/eth/v2/beacon/blocks/%d", &slot)
		requestedSlots <- slot
		w.Header().Set("Eth-Consensus-Version", "gloas")
		switch slot {
		case first.Block.Slot:
			_, _ = w.Write(firstEncoded)
		case successor.Block.Slot:
			_, _ = w.Write(successorEncoded)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	downloader := NewForwardBeaconDownloader(context.Background(), nil, gloasFromGenesisConfig())
	downloader.SetCurrentSlotSampler(func() uint64 { return frontier + 45 })
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	firstRange := make([]uint64, 42)
	for i := range firstRange {
		firstRange[i] = <-requestedSlots
	}
	require.Contains(t, firstRange, frontier+1)
	require.Contains(t, firstRange, frontier+42)
	require.Empty(t, processedSlots)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	downloader.RequestMore(t.Context())
	secondRange := make([]uint64, 3)
	for i := range secondRange {
		secondRange[i] = <-requestedSlots
	}
	require.Contains(t, secondRange, frontier+43)
	require.Contains(t, secondRange, frontier+45)
	require.NotContains(t, secondRange, frontier+1)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderRetainsGloasScanAcrossDuplicateAndCancellation(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(frontier+66, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, first, successor)
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 4)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{first}, "block-peer", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{first}, "block-peer", nil
			case 3:
				<-ctx.Done()
				return nil, "block-peer", ctx.Err()
			case 4:
				return []*cltypes.SignedBeaconBlock{successor}, "block-peer", nil
			default:
				return nil, "block-peer", errors.New("unexpected request")
			}
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	var processedSlots []uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			processedSlots = append(processedSlots, block.Block.Slot)
			highest = block.Block.Slot
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	require.Equal(t, frontier-2, (<-requests).StartSlot)
	downloader.RequestMore(t.Context())
	require.Equal(t, frontier+2, (<-requests).StartSlot)
	require.Empty(t, processedSlots)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	cancelCtx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(cancelCtx)
	}()
	canceledRequest := <-requests
	cancel()
	<-done
	require.Equal(t, frontier+2, canceledRequest.StartSlot)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	downloader.RequestMore(t.Context())
	retryRequest := <-requests
	require.Equal(t, canceledRequest, retryRequest)
	require.Equal(t, []uint64{frontier + 1}, processedSlots)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderPendingGloasScanDoesNotWrapAtMaxSlot(t *testing.T) {
	frontier := uint64(math.MaxUint64 - 1)
	last := makeGloasBlock(math.MaxUint64, hash(0xaa), common.Hash{})
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			if requestCount.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{last}, "block-peer", nil
			}
			<-ctx.Done()
			return nil, "block-peer", ctx.Err()
		},
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return math.MaxUint64 })
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	firstRequest := <-requests
	require.Equal(t, frontier-2, firstRequest.StartSlot)
	require.Equal(t, uint64(4), firstRequest.Count)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	secondRequest := <-requests
	cancel()
	<-done
	require.Equal(t, uint64(math.MaxUint64), secondRequest.StartSlot)
	require.Equal(t, uint64(1), secondRequest.Count)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderRetainsUnprocessedGloasSuffix(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	second := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	third := makeGloasBlock(frontier+3, hash(0xa3), hash(0xb2))
	fourth := makeGloasBlock(frontier+4, hash(0xa4), hash(0xb3))
	linkBeaconBlocks(t, first, second, third, fourth)
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			if requestCount.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{first, second, third}, "block-peer", nil
			}
			return []*cltypes.SignedBeaconBlock{third, fourth}, "block-peer", nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	var processedBatches [][]uint64
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		batch := make([]uint64, len(blocks))
		for i, block := range blocks {
			batch[i] = block.Block.Slot
		}
		processedBatches = append(processedBatches, batch)
		if len(processedBatches) == 1 {
			return first.Block.Slot, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())
	<-requests
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
	require.Equal(t, [][]uint64{{frontier + 1, frontier + 2}}, processedBatches)

	downloader.RequestMore(t.Context())
	secondRequest := <-requests
	require.Equal(t, frontier+3, secondRequest.StartSlot)
	require.Equal(t, [][]uint64{{frontier + 1, frontier + 2}, {frontier + 2, frontier + 3}}, processedBatches)
	require.Equal(t, frontier+3, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderPartialGloasRangeResumesAfterReturnedLookahead(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	lookahead := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	linkBeaconBlocks(t, first, lookahead)

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			if start == frontier-2 {
				return []*cltypes.SignedBeaconBlock{first, lookahead}, "peer-a", nil
			}
			<-ctx.Done()
			return nil, "peer-b", ctx.Err()
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) > 0 {
			return blocks[len(blocks)-1].Block.Slot, nil
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	require.Equal(t, frontier-2, (<-requests).StartSlot)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	next := <-requests
	cancel()
	<-done
	require.Equal(t, frontier+3, next.StartSlot)
}

func TestForwardBeaconDownloaderMixedOwnerProcessErrorRestartsOverlap(t *testing.T) {
	const frontier = uint64(100)
	cached := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	cachedRoot, err := cached.Block.HashSSZ()
	require.NoError(t, err)
	successor.Block.ParentRoot = cachedRoot

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 3)
	var requestCount atomic.Int32
	var banned []string
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		banPeer:   func(peerID string) { banned = append(banned, peerID) },
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{cached}, "peer-a", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{successor}, "peer-b", nil
			default:
				<-ctx.Done()
				return nil, "peer-c", ctx.Err()
			}
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) == 0 {
			return highest, nil
		}
		return highest, errors.New("cached block failed")
	})

	downloader.RequestMore(t.Context())
	<-requests
	downloader.RequestMore(t.Context())
	<-requests
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())
	require.Equal(t, []string{"peer-a"}, banned)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	retry := <-requests
	cancel()
	<-done
	require.Equal(t, frontier-2, retry.StartSlot)
}

func TestForwardBeaconDownloaderMixedOwnerProcessErrorBansCurrentPeerAfterLookahead(t *testing.T) {
	const frontier = uint64(100)
	cached := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	grandchild := makeGloasBlock(frontier+3, hash(0xa3), hash(0xb2))
	linkBeaconBlocks(t, cached, successor, grandchild)

	var requestCount atomic.Int32
	var banned []string
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		banPeer:   func(peerID string) { banned = append(banned, peerID) },
		requestBlocksByRange: func(_ context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			if requestCount.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{cached}, "peer-a", nil
			}
			return []*cltypes.SignedBeaconBlock{successor, grandchild}, "peer-b", nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) == 0 {
			return highest, nil
		}
		return cached.Block.Slot, errors.New("current response block failed")
	})

	downloader.RequestMore(t.Context())
	downloader.RequestMore(t.Context())

	require.Equal(t, []string{"peer-b"}, banned)
}

func TestForwardBeaconDownloaderSingleOwnerProcessErrorRestartsOverlap(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	firstRoot, err := first.Block.HashSSZ()
	require.NoError(t, err)
	successor.Block.ParentRoot = firstRoot

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			if requestCount.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{first, successor}, "peer-a", nil
			}
			<-ctx.Done()
			return nil, "peer-b", ctx.Err()
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) == 0 {
			return highest, nil
		}
		return highest, fmt.Errorf("%w: state gap", ErrUnattributableProcess)
	})

	downloader.RequestMore(t.Context())
	<-requests
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	retry := <-requests
	cancel()
	<-done
	require.Equal(t, frontier-2, retry.StartSlot)
}

func TestForwardBeaconDownloaderNoProgressRestartsOverlap(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	firstRoot, err := first.Block.HashSSZ()
	require.NoError(t, err)
	successor.Block.ParentRoot = firstRoot

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			return []*cltypes.SignedBeaconBlock{first, successor}, fmt.Sprintf("peer-%d", requestCount.Add(1)), nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	var processCount atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) == 0 || processCount.Add(1) == 1 {
			return highest, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())
	firstRequest := <-requests
	require.Equal(t, frontier-2, firstRequest.StartSlot)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	downloader.RequestMore(t.Context())
	secondRequest := <-requests
	require.Equal(t, frontier-2, secondRequest.StartSlot)
	require.Equal(t, frontier+1, downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderMissingFirstEnvelopeRestartsOverlap(t *testing.T) {
	const frontier = uint64(100)
	overlap1 := makeGloasBlock(frontier-2, hash(0x91), common.Hash{})
	overlap2 := makeGloasBlock(frontier-1, hash(0x92), common.Hash{})
	overlap3 := makeGloasBlock(frontier, hash(0x93), common.Hash{})
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	successor := makeGloasBlock(frontier+2, hash(0xa2), first.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash)
	linkBeaconBlocks(t, overlap1, overlap2, overlap3, first, successor)

	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	downloader := &ForwardBeaconDownloader{
		beaconCfg:       gloasFromGenesisConfig(),
		httpFallbackURL: server.URL,
		requestBlocksByRange: func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			return []*cltypes.SignedBeaconBlock{overlap1, overlap2, overlap3, first, successor}, "http-fallback", nil
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	firstRequest := <-requests
	require.Equal(t, frontier-2, firstRequest.StartSlot)
	downloader.RequestMore(t.Context())
	secondRequest := <-requests
	require.Equal(t, frontier-2, secondRequest.StartSlot)
}

func TestForwardBeaconDownloaderOverlapOnlyProgressRetainsLookahead(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier-2, hash(0xa1), common.Hash{})
	second := makeGloasBlock(frontier-1, hash(0xa2), hash(0xb1))
	third := makeGloasBlock(frontier, hash(0xa3), hash(0xb2))
	lookahead := makeGloasBlock(frontier+1, hash(0xa4), hash(0xb3))
	linkBeaconBlocks(t, first, second, third, lookahead)

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 2)
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			if requestCount.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{first, second, third, lookahead}, "peer-a", nil
			}
			<-ctx.Done()
			return nil, "peer-b", ctx.Err()
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			require.LessOrEqual(t, block.Block.Slot, highest)
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	firstRequest := <-requests
	require.Equal(t, frontier-2, firstRequest.StartSlot)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	next := <-requests
	cancel()
	<-done
	require.Equal(t, frontier+2, next.StartSlot)
}

func TestInvalidGloasResponseAction(t *testing.T) {
	require.Equal(t, "ban-peer", invalidGloasResponseAction("peer-a"))
	require.Equal(t, "disable-http", invalidGloasResponseAction("http-fallback"))
}

func TestForwardBeaconDownloaderRejectsDisconnectedGloasLookahead(t *testing.T) {
	const frontier = uint64(100)
	cached := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	disconnected := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	disconnected.Block.ParentRoot = hash(0xff)

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 3)
	var requestCount atomic.Int32
	var banned atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		banPeer: func(string) {
			banned.Add(1)
		},
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{cached}, "peer-a", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{disconnected}, "peer-b", nil
			default:
				<-ctx.Done()
				return nil, "peer-c", ctx.Err()
			}
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	var processed atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processed.Add(int32(len(blocks)))
		if len(blocks) == 0 {
			return highest, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())
	<-requests
	downloader.RequestMore(t.Context())
	<-requests
	require.Zero(t, processed.Load())
	require.Zero(t, banned.Load())
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	retry := <-requests
	cancel()
	<-done
	require.Equal(t, frontier-2, retry.StartSlot)
}

func TestForwardBeaconDownloaderRejectsDisconnectedGloasResponseSuffix(t *testing.T) {
	const frontier = uint64(100)
	cached := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	linked := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	disconnected := makeGloasBlock(frontier+3, hash(0xa3), hash(0xb2))
	cachedRoot, err := cached.Block.HashSSZ()
	require.NoError(t, err)
	linked.Block.ParentRoot = cachedRoot
	disconnected.Block.ParentRoot = hash(0xff)

	requests := make(chan cltypes.BeaconBlocksByRangeRequest, 3)
	var requestCount atomic.Int32
	banned := make(chan string, 1)
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		banPeer: func(pid string) {
			banned <- pid
		},
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
			switch requestCount.Add(1) {
			case 1:
				return []*cltypes.SignedBeaconBlock{cached}, "peer-a", nil
			case 2:
				return []*cltypes.SignedBeaconBlock{linked, disconnected}, "peer-b", nil
			default:
				<-ctx.Done()
				return nil, "peer-c", ctx.Err()
			}
		},
	}
	downloader.SetHighestProcessedSlot(frontier)
	var processed atomic.Int32
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		processed.Add(int32(len(blocks)))
		if len(blocks) == 0 {
			return highest, nil
		}
		return blocks[len(blocks)-1].Block.Slot, nil
	})

	downloader.RequestMore(t.Context())
	<-requests
	downloader.RequestMore(t.Context())
	<-requests
	require.Zero(t, processed.Load())
	require.Equal(t, "peer-b", <-banned)
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	retry := <-requests
	cancel()
	<-done
	require.Equal(t, frontier+2, retry.StartSlot)
}

func TestForwardBeaconDownloaderDisconnectedHTTPResponseFallsBackToP2P(t *testing.T) {
	const frontier = uint64(100)
	first := makeGloasBlock(frontier+1, hash(0xa1), common.Hash{})
	second := makeGloasBlock(frontier+2, hash(0xa2), hash(0xb1))
	second.Block.ParentRoot = hash(0xff)
	firstEncoded, err := first.EncodeSSZ(nil)
	require.NoError(t, err)
	secondEncoded, err := second.EncodeSSZ(nil)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Eth-Consensus-Version", "gloas")
		switch {
		case strings.HasSuffix(r.URL.Path, "/beacon/blocks/101"):
			_, _ = w.Write(firstEncoded)
		case strings.HasSuffix(r.URL.Path, "/beacon/blocks/102"):
			_, _ = w.Write(secondEncoded)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	downloader := NewForwardBeaconDownloader(context.Background(), nil, gloasFromGenesisConfig())
	downloader.SetHighestProcessedSlot(frontier)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.httpPreferred.Store(true)
	p2pRequests := make(chan cltypes.BeaconBlocksByRangeRequest, 1)
	downloader.requestBlocksByRange = func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
		p2pRequests <- cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count}
		<-ctx.Done()
		return nil, "peer-a", ctx.Err()
	}
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	require.False(t, downloader.httpPreferred.Load())
	require.Equal(t, frontier, downloader.GetHighestProcessedSlot())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()
	request := <-p2pRequests
	cancel()
	<-done
	require.Equal(t, frontier-2, request.StartSlot)
}

func TestForwardBeaconDownloaderHTTPEmptyWaitsForOverlappingGloasP2PResponse(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	previousFallbackDelay := forwardBeaconFallbackDelay
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 2 * time.Second
	forwardBeaconFallbackDelay = time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
		forwardBeaconFallbackDelay = previousFallbackDelay
	})

	lookahead := makeGloasBlock(101, hash(0xaa), common.Hash{})
	successor := makeGloasBlock(103, hash(0xbb), hash(0xcc))
	linkBeaconBlocks(t, lookahead, successor)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)

	p2pStarted := make(chan struct{})
	releaseP2P := make(chan struct{})
	httpComplete := make(chan struct{})
	var startOnce sync.Once
	var httpCompleteOnce sync.Once
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          gloasFromGenesisConfig(),
		gloasLookahead:     lookahead,
		gloasNextUnscanned: 102,
		onRequestComplete: func(_ *peerAndBlocks, empty bool) {
			if empty {
				httpCompleteOnce.Do(func() { close(httpComplete) })
			}
		},
		requestBlocksByRange: func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			startOnce.Do(func() { close(p2pStarted) })
			select {
			case <-releaseP2P:
				return []*cltypes.SignedBeaconBlock{successor}, "p2p-peer", nil
			case <-ctx.Done():
				return nil, "p2p-peer", ctx.Err()
			}
		},
	}
	downloader.SetHighestProcessedSlot(100)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) > 0 {
			return blocks[len(blocks)-1].Block.Slot, nil
		}
		return highest, nil
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(t.Context())
	}()
	<-p2pStarted
	<-httpComplete
	start, lookahead := downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, uint64(102), start)

	close(releaseP2P)
	<-done
	start, lookahead = downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, uint64(104), start)
	require.Equal(t, uint64(101), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderHTTPResponseWinsBeforeOverlappingGloasP2PResponse(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	previousTimeout := forwardBeaconRequestTimeout
	previousFallbackDelay := forwardBeaconFallbackDelay
	previousResponsePoll := forwardBeaconResponsePoll
	forwardBeaconRequestInterval = time.Millisecond
	forwardBeaconRequestTimeout = 2 * time.Second
	forwardBeaconFallbackDelay = time.Millisecond
	forwardBeaconResponsePoll = 200 * time.Millisecond
	t.Cleanup(func() {
		forwardBeaconRequestInterval = previousInterval
		forwardBeaconRequestTimeout = previousTimeout
		forwardBeaconFallbackDelay = previousFallbackDelay
		forwardBeaconResponsePoll = previousResponsePoll
	})

	lookahead := makeGloasBlock(101, hash(0xaa), common.Hash{})
	httpSuccessor := makeGloasBlock(103, hash(0xbb), hash(0xcc))
	p2pSuccessor := makeGloasBlock(104, hash(0xdd), hash(0xee))
	linkBeaconBlocks(t, lookahead, httpSuccessor)
	linkBeaconBlocks(t, lookahead, p2pSuccessor)
	httpEncoded, err := httpSuccessor.EncodeSSZ(nil)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/beacon/blocks/103") {
			w.Header().Set("Eth-Consensus-Version", "gloas")
			_, _ = w.Write(httpEncoded)
		} else {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	httpComplete := make(chan struct{})
	var httpCompleteOnce sync.Once
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          gloasFromGenesisConfig(),
		gloasLookahead:     lookahead,
		gloasNextUnscanned: 102,
		onRequestComplete: func(response *peerAndBlocks, _ bool) {
			if response != nil && response.fromHTTP {
				httpCompleteOnce.Do(func() { close(httpComplete) })
			}
		},
		requestBlocksByRange: func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			select {
			case <-httpComplete:
			case <-ctx.Done():
				return nil, "p2p-peer", ctx.Err()
			}
			return []*cltypes.SignedBeaconBlock{p2pSuccessor}, "p2p-peer", nil
		},
	}
	downloader.SetHighestProcessedSlot(100)
	downloader.SetHTTPFallbackURL(server.URL)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) > 0 {
			return blocks[len(blocks)-1].Block.Slot, nil
		}
		return highest, nil
	})

	downloader.RequestMore(t.Context())
	start, lookahead := downloader.nextRequestStart(false)
	require.NotNil(t, lookahead)
	require.Equal(t, uint64(144), start)
	require.Equal(t, uint64(101), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderOverlappingEmptyDoesNotSkipGloasLookahead(t *testing.T) {
	block := makeGloasBlock(101, hash(0xaa), common.Hash{})
	firstStarted := make(chan struct{})
	secondReturned := make(chan struct{})
	releaseFirst := make(chan struct{})
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg: &clparams.MainnetBeaconConfig,
		requestBlocksByRange: func(_ context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			switch requestCount.Add(1) {
			case 1:
				close(firstStarted)
				<-releaseFirst
				return []*cltypes.SignedBeaconBlock{block}, "block-peer", nil
			case 2:
				close(secondReturned)
				return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
			default:
				return nil, "block-peer", errors.New("unexpected request")
			}
		},
	}
	downloader.SetHighestProcessedSlot(100)
	downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return highest, nil
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(t.Context())
	}()

	<-firstStarted
	<-secondReturned
	require.Equal(t, uint64(100), downloader.GetHighestProcessedSlot())
	close(releaseFirst)
	<-done
	require.Equal(t, uint64(100), downloader.GetHighestProcessedSlot())
}

func TestForwardBeaconDownloaderAdvancesPendingGloasScanAfterOverlappingError(t *testing.T) {
	firstStarted := make(chan struct{})
	emptyReturned := make(chan struct{})
	releaseError := make(chan struct{})
	var requestCount atomic.Int32
	downloader := &ForwardBeaconDownloader{
		beaconCfg:          &clparams.MainnetBeaconConfig,
		gloasLookahead:     makeGloasBlock(101, hash(0xaa), common.Hash{}),
		gloasNextUnscanned: 102,
		requestBlocksByRange: func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			switch requestCount.Add(1) {
			case 1:
				close(firstStarted)
				<-releaseError
				return nil, "block-peer", errors.New("request failed")
			case 2:
				close(emptyReturned)
				return []*cltypes.SignedBeaconBlock{}, "block-peer", nil
			default:
				<-ctx.Done()
				return nil, "block-peer", ctx.Err()
			}
		},
	}
	downloader.SetHighestProcessedSlot(100)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		downloader.RequestMore(ctx)
	}()

	<-firstStarted
	<-emptyReturned
	require.Equal(t, uint64(100), downloader.GetHighestProcessedSlot())
	close(releaseError)
	require.Eventually(t, func() bool {
		start, lookahead := downloader.nextRequestStart(false)
		return lookahead != nil && start == 135
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, uint64(100), downloader.GetHighestProcessedSlot())
	cancel()
	<-done
}

func TestRetainBlocksBeforeMissingGloasEnvelopeKeepsCompletePrefix(t *testing.T) {
	first := makeGloasBlock(10, hash(0xaa), common.Hash{})
	second := makeGloasBlock(11, hash(0xbb), hash(0xaa))
	lookahead := makeGloasBlock(12, hash(0xcc), hash(0xbb))
	blocks := []*cltypes.SignedBeaconBlock{first, second}
	fullRoots := determineFullGloasRoots([]*cltypes.SignedBeaconBlock{first, second, lookahead}, len(blocks))
	firstRoot, err := first.Block.HashSSZ()
	require.NoError(t, err)

	retained := retainBlocksBeforeMissingGloasEnvelope(
		blocks,
		fullRoots,
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{firstRoot: {}},
	)

	require.Equal(t, blocks[:1], retained)
}

func (*rotatingProbeSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func (*switchableProbeSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func (*emptyThenBlockSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func TestStallSignalMarkedDuringRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &ForwardBeaconDownloader{
			beaconCfg: &clparams.MainnetBeaconConfig,
			requestBlocksByRange: func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
				return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
			},
		}
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHighestProcessedSlot(10)
		start := time.Now()
		var marks []time.Duration
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, _ uint64) {
			if stall {
				marks = append(marks, time.Since(start))
			}
		})
		d.RequestMore(t.Context())
		require.GreaterOrEqual(t, len(marks), 2, "at least two marks so the interval check has a pair")
		require.Less(t, marks[0], time.Second, "first mark at the first empty answer, not at the end of the round")
		for i := 1; i < len(marks); i++ {
			require.LessOrEqual(t, marks[i]-marks[i-1], 6*time.Second)
		}
	})
}

func TestStallSignalPendingGloasOldReply(t *testing.T) {
	for _, test := range []struct {
		name          string
		lookaheadSlot uint64
		response      []*cltypes.SignedBeaconBlock
		wantCalls     []bool
	}{
		{name: "old reply", lookaheadSlot: 65, response: []*cltypes.SignedBeaconBlock{makeGloasBlock(64, common.Hash{}, common.Hash{})}, wantCalls: []bool{}},
		{name: "empty reply", lookaheadSlot: 65, response: []*cltypes.SignedBeaconBlock{}, wantCalls: []bool{true}},
		{name: "empty reply behind a newer held tip", lookaheadSlot: 66, response: []*cltypes.SignedBeaconBlock{}, wantCalls: []bool{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
				d.SetHighestProcessedSlot(64)
				d.SetCurrentSlotSampler(func() uint64 { return 70 })
				d.gloasLookahead = makeGloasBlock(test.lookaheadSlot, common.Hash{1}, common.Hash{})
				d.gloasNextUnscanned = test.lookaheadSlot + 1
				calls := []bool{}
				d.SetEmptyRangeObserver(func() uint64 { return 65 }, func(stall bool, _ uint64) {
					calls = append(calls, stall)
				})
				d.requestBlocksByRange = func(_ context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					if start != test.lookaheadSlot+1 || start+count-1 != 70 {
						t.Errorf("unexpected range start=%d count=%d", start, count)
					}
					return test.response, "peer", nil
				}
				d.RequestMore(t.Context())
				require.Equal(t, test.wantCalls, calls)
			})
		})
	}
}

func phase0BlockAtSlot11(t *testing.T) (clparams.BeaconChainConfig, []byte) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	block.Block.Slot = 11
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	return cfg, encoded
}

func TestStallSignalHTTPNewerBlock(t *testing.T) {
	cfg, encoded := phase0BlockAtSlot11(t)
	for _, preferred := range []bool{true, false} {
		t.Run(fmt.Sprintf("preferred=%t", preferred), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				previousInterval, previousDelay, previousClient := forwardBeaconRequestInterval, forwardBeaconFallbackDelay, beaconAPIClient
				defer func() {
					forwardBeaconRequestInterval, forwardBeaconFallbackDelay, beaconAPIClient = previousInterval, previousDelay, previousClient
				}()
				forwardBeaconRequestInterval, forwardBeaconFallbackDelay = time.Millisecond, 20*time.Millisecond
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path != "/eth/v2/beacon/blocks/11" {
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
					}
					header := http.Header{"Eth-Consensus-Version": []string{"phase0"}}
					return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(encoded)), Request: r}, nil
				})}
				d := NewForwardBeaconDownloader(t.Context(), nil, &cfg)
				d.SetHighestProcessedSlot(10)
				d.SetCurrentSlotSampler(func() uint64 { return 20 })
				d.SetHTTPFallbackURL("http://beacon.invalid")
				d.httpPreferred.Store(preferred)
				d.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
				}
				calls := []bool{}
				var atProcess []bool
				d.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					atProcess = slices.Clone(calls)
					return highest, nil
				})
				d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
				d.RequestMore(t.Context())
				require.NotEmpty(t, atProcess, "the signal is cleared before the newer block is processed")
				require.False(t, atProcess[len(atProcess)-1], "the signal is cleared before the newer block is processed")
				require.False(t, calls[len(calls)-1])
			})
		})
	}
}

func TestPartialHTTPRangeClearsStallWithoutProcessing(t *testing.T) {
	cfg, encoded := phase0BlockAtSlot11(t)
	for _, preferred := range []bool{true, false} {
		t.Run(fmt.Sprintf("preferred=%t", preferred), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				previousClient := beaconAPIClient
				defer func() { beaconAPIClient = previousClient }()
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					status := http.StatusNotFound
					var body io.ReadCloser = http.NoBody
					header := http.Header{}
					switch r.URL.Path {
					case "/eth/v2/beacon/blocks/10":
						time.Sleep(time.Millisecond)
						status = http.StatusServiceUnavailable
					case "/eth/v2/beacon/blocks/11":
						status = http.StatusOK
						body = io.NopCloser(bytes.NewReader(encoded))
						header.Set("Eth-Consensus-Version", "phase0")
					}
					return &http.Response{StatusCode: status, Header: header, Body: body, Request: r}, nil
				})}
				d := NewForwardBeaconDownloader(t.Context(), nil, &cfg)
				d.SetHighestProcessedSlot(9)
				d.SetCurrentSlotSampler(func() uint64 { return 20 })
				d.SetHTTPFallbackURL("http://beacon.invalid")
				d.httpPreferred.Store(preferred)
				d.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
				}
				var calls []bool
				d.SetEmptyRangeObserver(func() uint64 { return 9 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
				d.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					t.Error("the failed range reached block processing")
					return highest, nil
				})
				d.RequestMore(t.Context())
				require.Contains(t, calls, false)
				require.False(t, calls[len(calls)-1])
			})
		})
	}
}

func TestReviewStallEmptyAfterNewerReply(t *testing.T) {
	cfg, encoded := phase0BlockAtSlot11(t)
	synctest.Test(t, func(t *testing.T) {
		previousInterval, previousDelay, previousClient := forwardBeaconRequestInterval, forwardBeaconFallbackDelay, beaconAPIClient
		defer func() {
			forwardBeaconRequestInterval, forwardBeaconFallbackDelay, beaconAPIClient = previousInterval, previousDelay, previousClient
		}()
		forwardBeaconRequestInterval, forwardBeaconFallbackDelay = time.Millisecond, 20*time.Millisecond
		d := NewForwardBeaconDownloader(t.Context(), nil, &cfg)
		d.SetHighestProcessedSlot(10)
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHTTPFallbackURL("http://beacon.invalid")
		d.httpPreferred.Store(true)
		d.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
		}
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/eth/v2/beacon/blocks/11" {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
			}
			d.SetHighestProcessedSlot(11)
			header := http.Header{"Eth-Consensus-Version": []string{"phase0"}}
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(encoded)), Request: r}, nil
		})}
		calls := []bool{}
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
		d.RequestMore(t.Context())
		require.Equal(t, []bool{false}, calls, "the newer reply blocks the empty reply's stall mark")
	})
}

func TestReviewStallHTTPEmptyPastHeldTip(t *testing.T) {
	for _, preferred := range []bool{true, false} {
		t.Run(fmt.Sprintf("preferred=%t", preferred), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				previousClient := beaconAPIClient
				defer func() { beaconAPIClient = previousClient }()
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
				})}
				d := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
				d.SetHighestProcessedSlot(64)
				d.SetCurrentSlotSampler(func() uint64 { return 70 })
				d.SetHTTPFallbackURL("http://beacon.invalid")
				d.httpPreferred.Store(preferred)
				d.gloasLookahead = makeGloasBlock(66, common.Hash{1}, common.Hash{})
				d.gloasNextUnscanned = 67
				d.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					if preferred {
						return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
					}
					return nil, "bad-peer", errors.New("probe failed")
				}
				calls := []bool{}
				d.SetEmptyRangeObserver(func() uint64 { return 66 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
				d.RequestMore(t.Context())
				if preferred {
					require.Equal(t, []bool{true}, calls, "an empty preferred-HTTP range past the already-seen held tip marks a stall")
				} else {
					require.Contains(t, calls, true, "the background HTTP fallback's empty reply marks a stall")
				}
			})
		})
	}
}

type slowRewardSentinel struct {
	*emptyThenBlockSentinel
	decoded atomic.Bool
}

func (s *slowRewardSentinel) RewardPeer(ctx context.Context, _ *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.decoded.Store(true)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestStallDecodedReplyAtRoundDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sentinel := &slowRewardSentinel{emptyThenBlockSentinel: &emptyThenBlockSentinel{
			emptyReturned: make(chan struct{}),
			allowBlock:    make(chan struct{}),
		}}
		close(sentinel.allowBlock)
		rpcClient, cfg := newContextBlockingBeaconRPC(t.Context(), sentinel)
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
		block.Block.Slot = 11
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
		digest, err := clock.ComputeForkDigest(cfg.GenesisEpoch)
		require.NoError(t, err)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
		sentinel.response = response.Bytes()

		d := NewForwardBeaconDownloader(t.Context(), rpcClient, cfg)
		d.SetHighestProcessedSlot(10)
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		var calls []bool
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		d.RequestMore(ctx)
		require.True(t, sentinel.decoded.Load(), "the RPC decoded slot 11 before the deadline")
		require.Equal(t, []bool{true, false}, calls, "the decoded newer reply clears the earlier empty mark")
	})
}

func TestStallHTTPEmptyWithoutHeldTip(t *testing.T) {
	for _, preferred := range []bool{true, false} {
		t.Run(fmt.Sprintf("preferred=%t", preferred), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var requests atomic.Int32
				previousClient := beaconAPIClient
				defer func() { beaconAPIClient = previousClient }()
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					requests.Add(1)
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
				})}
				d := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
				d.SetHighestProcessedSlot(64)
				d.SetCurrentSlotSampler(func() uint64 { return 80 })
				d.SetHTTPFallbackURL("http://beacon.invalid")
				d.httpPreferred.Store(preferred)
				d.requestBlocksByRange = func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					<-ctx.Done()
					return nil, "", ctx.Err()
				}
				timeout := time.Second
				if !preferred {
					timeout += forwardBeaconFallbackDelay
				}
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				var marks int
				d.SetEmptyRangeObserver(func() uint64 { return 64 }, func(stall bool, _ uint64) {
					if stall {
						marks++
					}
				})
				d.RequestMore(ctx)
				require.EqualValues(t, 16, requests.Load(), "HTTP answered every slot from 65 through 80")
				require.Equal(t, 1, marks, "the successful empty HTTP range past slot 64 marks the stall")
			})
		})
	}
}

func TestStallBackgroundHTTPNewerReplyAtCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, encoded := phase0BlockAtSlot11(t)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		previousClient := beaconAPIClient
		defer func() { beaconAPIClient = previousClient }()
		var requests atomic.Int32
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if requests.Add(1) == 10 {
				defer cancel()
			}
			if r.URL.Path != "/eth/v2/beacon/blocks/11" {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
			}
			header := http.Header{"Eth-Consensus-Version": []string{"phase0"}}
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(encoded)), Request: r}, nil
		})}
		d := NewForwardBeaconDownloader(ctx, nil, &cfg)
		d.SetHighestProcessedSlot(10)
		d.SetCurrentSlotSampler(func() uint64 { return 20 })
		d.SetHTTPFallbackURL("http://beacon.invalid")
		var probes atomic.Int32
		d.requestBlocksByRange = func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			if probes.Add(1) == 1 {
				return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
			}
			<-ctx.Done()
			return nil, "", ctx.Err()
		}
		var calls []bool
		d.SetEmptyRangeObserver(func() uint64 { return 10 }, func(stall bool, _ uint64) { calls = append(calls, stall) })
		d.RequestMore(ctx)
		require.EqualValues(t, 10, requests.Load())
		require.Equal(t, []bool{true, false}, calls, "the newer HTTP reply clears the earlier P2P mark")
	})
}

func TestPreferredHTTPProcessesBlockAtRoundDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, encoded := phase0BlockAtSlot11(t)

		previous := beaconAPIClient
		defer func() { beaconAPIClient = previous }()
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/eth/v2/beacon/blocks/12" {
				<-r.Context().Done()
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Eth-Consensus-Version": []string{"phase0"}},
				Body:       io.NopCloser(bytes.NewReader(encoded)),
				Request:    r,
			}, nil
		})}

		d := NewForwardBeaconDownloader(t.Context(), nil, &cfg)
		d.SetHTTPFallbackURL("http://beacon.invalid")
		d.httpPreferred.Store(true)
		d.SetHighestProcessedSlot(10)
		d.SetCurrentSlotSampler(func() uint64 { return 12 })
		var observations []bool
		d.SetEmptyRangeObserver(d.GetHighestProcessedSlot, func(stall bool, _ uint64) {
			observations = append(observations, stall)
		})
		d.SetProcessFunction(func(_ uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
			return blocks[len(blocks)-1].Block.Slot, nil
		})

		d.RequestMore(t.Context())
		require.Equal(t, []bool{false}, observations, "the HTTP range returned the newer block")
		require.EqualValues(t, 11, d.GetHighestProcessedSlot(), "decoded HTTP block must advance the processed slot at the round deadline")
	})
}

func TestPreferredHTTPEmptyRangeUsesAvailablePeer(t *testing.T) {
	for _, tc := range []struct {
		name            string
		highestSlot     uint64
		currentSlot     uint64
		rounds          int
		waitForDeadline bool
		message         string
	}{
		{"live round", 10, 11, 1, false, "empty preferred HTTP range must let a peer supply the missing block"},
		{"expired round", 104, 105, 2, true, "the peer must supply slot 105 in the round after the HTTP deadline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := clparams.MainnetBeaconConfig
				block := makeFuluBlock(tc.currentSlot)
				previous := beaconAPIClient
				defer func() { beaconAPIClient = previous }()
				lastPath := fmt.Sprintf("/eth/v2/beacon/blocks/%d", tc.currentSlot)
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if tc.waitForDeadline && r.URL.Path == lastPath {
						<-r.Context().Done()
					}
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
				})}

				d := NewForwardBeaconDownloader(t.Context(), nil, &cfg)
				d.SetHighestProcessedSlot(tc.highestSlot)
				d.SetCurrentSlotSampler(func() uint64 { return tc.currentSlot })
				d.SetHTTPFallbackURL("http://beacon.invalid")
				d.httpPreferred.Store(true)
				d.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					return []*cltypes.SignedBeaconBlock{block}, "peer", nil
				}
				d.SetProcessFunction(func(_ uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					return blocks[len(blocks)-1].Block.Slot, nil
				})

				for range tc.rounds {
					d.RequestMore(t.Context())
				}
				require.EqualValues(t, tc.currentSlot, d.GetHighestProcessedSlot(), tc.message)
			})
		})
	}
}

func TestEmptyRangeAtRoundDeadlineMatchesP2P(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		delayEmptyHTTPUntilDeadline(t, 19)

		for _, path := range []string{"P2P", "background HTTP", "preferred HTTP"} {
			ctx, cancel := context.WithTimeout(t.Context(), forwardBeaconFallbackDelay+time.Second)
			d := NewForwardBeaconDownloader(ctx, nil, &clparams.MainnetBeaconConfig)
			d.SetHighestProcessedSlot(10)
			d.SetCurrentSlotSampler(func() uint64 { return 19 })
			if path != "P2P" {
				d.SetHTTPFallbackURL("http://beacon.invalid")
			}
			d.httpPreferred.Store(path == "preferred HTTP")
			d.requestBlocksByRange = func(ctx context.Context, _, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
				<-ctx.Done()
				return []*cltypes.SignedBeaconBlock{}, "peer", nil
			}
			var marks int
			d.SetEmptyRangeObserver(d.GetHighestProcessedSlot, func(stall bool, _ uint64) {
				if stall {
					marks++
				}
			})
			d.RequestMore(ctx)
			cancel()
			require.Zerof(t, marks, "%s must discard an empty reply from the expired round", path)
		}
	})
}

func delayEmptyHTTPUntilDeadline(t *testing.T, lastSlot uint64) {
	t.Helper()
	previous := beaconAPIClient
	t.Cleanup(func() { beaconAPIClient = previous })
	lastPath := fmt.Sprintf("/eth/v2/beacon/blocks/%d", lastSlot)
	beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == lastPath {
			<-r.Context().Done()
		}
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
	})}
}

func TestPreferredHTTPDeadlineAdvancesHeldGloasTip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const currentSlot = 105
		delayEmptyHTTPUntilDeadline(t, currentSlot)
		d := NewForwardBeaconDownloader(t.Context(), nil, gloasFromGenesisConfig())
		d.SetHighestProcessedSlot(100)
		d.gloasLookahead = makeGloasBlock(101, common.Hash{1}, common.Hash{})
		d.gloasNextUnscanned = 102
		d.SetCurrentSlotSampler(func() uint64 { return currentSlot })
		d.SetHTTPFallbackURL("http://beacon.invalid")
		d.httpPreferred.Store(true)

		atTip := d.RequestMore(t.Context())
		next, _ := d.nextRequestStart(false)
		require.Truef(t, atTip && next == currentSlot, "atGloasTip=%t, next slot=%d, want true and %d after successful 404s", atTip, next, currentSlot)
	})
}
