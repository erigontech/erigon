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

// runPQForwardBatch runs one forward batch at PQ. Each range request is answered only after the four parts of the
// first batch are all in flight, and further requests wait until they are cancelled.
func runPQForwardBatch(t *testing.T, chain []*cltypes.SignedBeaconBlock, failPart uint64, process ProcessFn) pqRangeRun {
	t.Helper()
	previousTimeout := forwardBeaconRequestTimeout
	forwardBeaconRequestTimeout = 2 * time.Second
	t.Cleanup(func() { forwardBeaconRequestTimeout = previousTimeout })

	var run pqRangeRun
	var mu sync.Mutex
	var calls atomic.Int32
	allInFlight := make(chan struct{})
	downloader := &ForwardBeaconDownloader{
		beaconCfg: pqAtGenesisConfig(),
		banPeer: func(pid string) {
			mu.Lock()
			defer mu.Unlock()
			run.banned = append(run.banned, pid)
		},
		requestBlocksByRange: func(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			n := calls.Add(1)
			if n > 4 {
				<-ctx.Done()
				return nil, "late-peer", ctx.Err()
			}
			mu.Lock()
			run.requests = append(run.requests, cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: count})
			mu.Unlock()
			if n == 4 {
				close(allInFlight)
			}
			select {
			case <-allInFlight:
			case <-ctx.Done():
				return nil, "", ctx.Err()
			}
			pid := fmt.Sprintf("peer-%d", start)
			if start == failPart {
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
	slices.SortFunc(run.requests, func(a, b cltypes.BeaconBlocksByRangeRequest) int { return int(a.StartSlot) - int(b.StartSlot) })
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

	run := runPQForwardBatch(t, chain, 0, processAll)

	require.Equal(t, []cltypes.BeaconBlocksByRangeRequest{
		{StartSlot: 98, Count: 9}, {StartSlot: 107, Count: 8}, {StartSlot: 115, Count: 8}, {StartSlot: 123, Count: 8},
	}, run.requests)
	require.Equal(t, slotRange(98, 129), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderKeepsRangePartsBeforeFailedPart(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, pqRangeFrontier+40)

	run := runPQForwardBatch(t, chain, 115, processAll)

	require.Equal(t, slotRange(98, 113), run.processed)
	require.Empty(t, run.banned)
}

func TestForwardBeaconDownloaderDropsUnlinkedRangePart(t *testing.T) {
	chain := pqForwardChain(t, pqRangeFrontier-2, 114)
	fork := pqForwardChain(t, 115, pqRangeFrontier+40)
	fork[0].Block.ParentRoot = hash(0xff)
	linkBeaconBlocks(t, fork...)

	run := runPQForwardBatch(t, append(chain, fork...), 0, processAll)

	require.Equal(t, slotRange(98, 113), run.processed)
	require.Empty(t, run.banned)
}

func TestRequestRangeInPartsIsNotEmptyWhenALaterPartFails(t *testing.T) {
	downloader := &ForwardBeaconDownloader{
		requestBlocksByRange: func(_ context.Context, start, _ uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			if start == 98 {
				return []*cltypes.SignedBeaconBlock{}, "empty-peer", nil
			}
			return nil, "failed-peer", errors.New("unavailable")
		},
	}

	blocks, _, _, err := downloader.requestRangeInParts(t.Context(), 98, 33, 4)

	require.ErrorIs(t, err, errIncompleteRange)
	require.Empty(t, blocks)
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

	run := runPQForwardBatch(t, chain, 0, func(uint64, []*cltypes.SignedBeaconBlock, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		return 116, errors.New("invalid block 117")
	})

	require.Equal(t, []string{"peer-115"}, run.banned)
}
