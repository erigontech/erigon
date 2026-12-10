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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

const pqRangeFrontier = uint64(100)

// pqForwardChain returns linked Gloas blocks for slots from..to, all with EMPTY payloads.
func pqForwardChain(t *testing.T, from, to uint64) []*cltypes.SignedBeaconBlock {
	t.Helper()
	var blocks []*cltypes.SignedBeaconBlock
	for slot := from; slot <= to; slot++ {
		blocks = append(blocks, makeGloasBlock(slot, hash(byte(slot)), common.Hash{}))
	}
	linkBeaconBlocks(t, blocks...)
	return blocks
}

func blocksInRange(chain []*cltypes.SignedBeaconBlock, start, count uint64) []*cltypes.SignedBeaconBlock {
	var blocks []*cltypes.SignedBeaconBlock
	for _, block := range chain {
		if block.Block.Slot >= start && block.Block.Slot < start+count {
			blocks = append(blocks, block)
		}
	}
	return blocks
}

type pqRangeRun struct {
	requests  []cltypes.BeaconBlocksByRangeRequest
	processed []uint64
	banned    []string
}

const pqRangeParts = 8

// runPQForwardBatch runs one forward batch at PQ. The first request of each part is answered only after all parts are
// in flight. failures gives, per part start, how many requests fail before the part is served (-1: every request).
func runPQForwardBatch(t *testing.T, chain []*cltypes.SignedBeaconBlock, failures map[uint64]int, process ProcessFn) pqRangeRun {
	t.Helper()
	previousTimeout, previousInterval := forwardBeaconRequestTimeout, forwardBeaconRequestInterval
	forwardBeaconRequestTimeout, forwardBeaconRequestInterval = 2*time.Second, 50*time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestTimeout, forwardBeaconRequestInterval = previousTimeout, previousInterval })

	var run pqRangeRun
	var mu sync.Mutex
	allInFlight := make(chan struct{})
	downloader := &ForwardBeaconDownloader{
		beaconCfg: pqAtGenesisConfig(),
		banPeer: func(pid string) {
			mu.Lock()
			defer mu.Unlock()
			run.banned = append(run.banned, pid)
		},
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			mu.Lock()
			run.requests = append(run.requests, cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count})
			n := len(run.requests)
			fail := failures[start] != 0
			if failures[start] > 0 {
				failures[start]--
			}
			mu.Unlock()
			if n == pqRangeParts {
				close(allInFlight)
			}
			if n <= pqRangeParts {
				select {
				case <-allInFlight:
				case <-ctx.Done():
					return nil, "", ctx.Err()
				}
			}
			pid := fmt.Sprintf("peer-%d", start)
			if fail {
				return nil, pid, errors.New("unavailable")
			}
			return blocksInRange(chain, start, count), pid, nil
		},
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return pqRangeFrontier + 64 })
	downloader.SetHighestProcessedSlot(pqRangeFrontier)
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		for _, block := range blocks {
			run.processed = append(run.processed, block.Block.Slot)
		}
		return process(highest, blocks, envelopes)
	})

	downloader.RequestMore(t.Context())
	slices.SortStableFunc(run.requests, func(a, b cltypes.BeaconBlocksByRangeRequest) int { return int(a.StartSlot) - int(b.StartSlot) })
	return run
}

func processAll(highest uint64, blocks []*cltypes.SignedBeaconBlock, _ map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
	if len(blocks) == 0 {
		return highest, nil
	}
	return blocks[len(blocks)-1].Block.Slot, nil
}

func slotRange(from, to uint64) []uint64 {
	var slots []uint64
	for slot := from; slot <= to; slot++ {
		slots = append(slots, slot)
	}
	return slots
}

func TestForwardBeaconDownloaderRequestsConsecutiveRangesInParallelAtPQ(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, pqRangeFrontier+40)

	run := runPQForwardBatch(t, chain, nil, processAll)

	require.Equal(t, []cltypes.BeaconBlocksByRangeRequest{
		{StartSlot: 98, Count: 5},
		{StartSlot: 103, Count: 4},
		{StartSlot: 107, Count: 4},
		{StartSlot: 111, Count: 4},
		{StartSlot: 115, Count: 4},
		{StartSlot: 119, Count: 4},
		{StartSlot: 123, Count: 4},
		{StartSlot: 127, Count: 4},
	}, run.requests)
	require.Equal(t, slotRange(98, 129), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderRetriesFailedRangePart(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, pqRangeFrontier+40)

	run := runPQForwardBatch(t, chain, map[uint64]int{98: 1, 115: 2}, processAll)

	require.Len(t, run.requests, pqRangeParts+3)
	require.Equal(t, slotRange(98, 129), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderKeepsRangePartsBeforeFailedPart(t *testing.T) {
	previousProbeTimeout := forwardBeaconProbeTimeout
	forwardBeaconProbeTimeout = 500 * time.Millisecond
	t.Cleanup(func() { forwardBeaconProbeTimeout = previousProbeTimeout })
	chain := pqForwardChain(t, pqRangeFrontier-2, pqRangeFrontier+40)

	run := runPQForwardBatch(t, chain, map[uint64]int{115: -1}, processAll)

	require.Greater(t, len(run.requests), pqRangeParts+1)
	require.Equal(t, slotRange(98, 113), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderDropsUnlinkedRangePart(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, 114)
	fork := pqForwardChain(t, 115, pqRangeFrontier+40)
	fork[0].Block.ParentRoot = hash(0xff)
	linkBeaconBlocks(t, fork...)

	run := runPQForwardBatch(t, append(chain, fork...), nil, processAll)

	require.Equal(t, slotRange(98, 113), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderSendsOneRangeProbeAtATimeAtPQ(t *testing.T) {
	previousTimeout, previousInterval := forwardBeaconRequestTimeout, forwardBeaconRequestInterval
	forwardBeaconRequestTimeout, forwardBeaconRequestInterval = time.Second, 50*time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestTimeout, forwardBeaconRequestInterval = previousTimeout, previousInterval })

	var mu sync.Mutex
	var starts []uint64
	downloader := &ForwardBeaconDownloader{
		beaconCfg: pqAtGenesisConfig(),
		requestBlocksByRange: func(ctx context.Context, start, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			// A request on a context that has already ended never reaches a peer.
			if ctx.Err() == nil {
				mu.Lock()
				starts = append(starts, start)
				mu.Unlock()
			}
			<-ctx.Done()
			return nil, "slow-peer", ctx.Err()
		},
	}
	downloader.SetCurrentSlotSampler(func() uint64 { return pqRangeFrontier + 64 })
	downloader.SetHighestProcessedSlot(pqRangeFrontier)

	downloader.RequestMore(t.Context())

	slices.Sort(starts)
	require.Equal(t, []uint64{98, 103, 107, 111, 115, 119, 123, 127}, starts)
}

func TestRequestRangeInPartsIsNotEmptyWhenALaterPartFails(t *testing.T) {
	previousInterval := forwardBeaconRequestInterval
	forwardBeaconRequestInterval = 10 * time.Millisecond
	t.Cleanup(func() { forwardBeaconRequestInterval = previousInterval })
	downloader := &ForwardBeaconDownloader{
		requestBlocksByRange: func(_ context.Context, start, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			if start == 98 {
				return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
			}
			return nil, "failed-peer", errors.New("unavailable")
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	blocks, _, _, err := downloader.requestRangeInParts(ctx, 98, 33, 4)

	require.ErrorIs(t, err, errIncompleteRange)
	require.Empty(t, blocks)
}

func TestRequestRangeInPartsDoesNotRetryWithoutPeers(t *testing.T) {
	var requests atomic.Int32
	downloader := &ForwardBeaconDownloader{
		requestBlocksByRange: func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			requests.Add(1)
			return nil, "", peers.ErrNoPeers
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, _, _, err := downloader.requestRangeInParts(ctx, 98, 33, 8)

	require.ErrorIs(t, err, peers.ErrNoPeers)
	require.Equal(t, int32(8), requests.Load())
}

type envelopeRootCountSentinel struct {
	sentinelproto.SentinelClient
	mu         sync.Mutex
	rootCounts []uint64
}

func (s *envelopeRootCountSentinel) SendRequest(_ context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if req.Topic == communication.ExecutionPayloadEnvelopesByRootProtocolV1 {
		sszLength, _ := binary.Uvarint(req.Data)
		s.mu.Lock()
		s.rootCounts = append(s.rootCounts, sszLength/32)
		s.mu.Unlock()
	}
	return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "empty-peer"}}, nil
}

func TestForwardBeaconDownloaderRequestsEnvelopesInPartsAtPQ(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	requestEnvelopeBatchExpiration = 200 * time.Millisecond
	t.Cleanup(func() { requestEnvelopeBatchExpiration = previousExpiration })

	blocks := pqForwardChain(t, pqRangeFrontier+1, pqRangeFrontier+32)
	roots := make([][32]byte, 0, len(blocks))
	for _, block := range blocks {
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		roots = append(roots, root)
	}
	sentinel := &envelopeRootCountSentinel{}
	rpcClient, _ := newContextBlockingBeaconRPC(t.Context(), sentinel)
	downloader := &ForwardBeaconDownloader{beaconCfg: pqAtGenesisConfig(), rpc: rpcClient}

	downloader.fetchGloasEnvelopes(t.Context(), t.Context(), "block-peer", blocks, roots)

	require.GreaterOrEqual(t, len(sentinel.rootCounts), 4)
	require.LessOrEqual(t, slices.Max(sentinel.rootCounts), uint64(8))
}

func TestForwardBeaconDownloaderBansPeerOfFailedBlockInRangePart(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, pqRangeFrontier+40)

	run := runPQForwardBatch(t, chain, nil, func(uint64, []*cltypes.SignedBeaconBlock, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return 116, errors.New("invalid block 117")
	})

	require.Equal(t, []string{"peer-115"}, run.banned)
}
