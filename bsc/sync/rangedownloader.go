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

package bscsync

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// A generalized fork of the deleted polygon/sync block downloader
// (downloadBlocksUsingWaypoints): parallel, multi-peer, forward range fetch.
// The waypoint work-unit + Merkle-root trust anchor are replaced by fixed
// block-number ranges + structural verification (verifyChain). Everything else
// — the worker pool, gap truncation, per-window peer refresh, RAM-bounded
// worker count, backoff — mirrors bor.

// estBlockSize is a conservative per-block over-estimate (matching bor's
// waypoint sizing) used to bound worker count: a worker buffers a whole range,
// so RAM/worker ≈ rangeSize × estBlockSize.
const estBlockSize = 1 * datasize.MB

// insertFunc persists an ascending, gap-free batch of blocks. It is the seam
// bor filled with store.InsertBlocks; here it wraps the exec-module client.
type insertFunc func(ctx context.Context, blocks []*types.Block) error

// commitFunc makes head canonical and executes up to it. It returns a
// *badBlockError when execution rejects a block.
type commitFunc func(ctx context.Context, head *types.Header) error

// maxRejectingPeers is how many peers may serve the same rejected range before
// the downloader stops: when honest peers agree, the local node is at fault.
const maxRejectingPeers = 3

var errRejectedByPeers = errors.New("execution rejected the same blocks from several peers")

// badBlockError reports that execution rejected an inserted block; lastValid is
// the canonical head that execution kept.
type badBlockError struct {
	lastValid *types.Header
	reason    string
}

func (e *badBlockError) Error() string {
	return fmt.Sprintf("bad block after %d (%x): %s", e.lastValid.Number.Uint64(), e.lastValid.Hash(), e.reason)
}

type rangeService interface {
	ListPeersMayHaveBlockNum(blockNum uint64) []*p2p.PeerId
	FetchHeaders(ctx context.Context, start, end uint64, peerId *p2p.PeerId, opts ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error)
	FetchBodies(ctx context.Context, headers []*types.Header, peerId *p2p.PeerId, opts ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error)
	Penalize(ctx context.Context, peerId *p2p.PeerId) error
}

type blockRange struct {
	from, to uint64 // inclusive
}

type rangeSource struct {
	blockRange
	peer *p2p.PeerId
	tip  *types.Header
}

// downloadRanges fetches [from,to] forward in parallel range-chunks, calling
// insert with each assembled ascending batch. parent is the header at from-1
// (used to verify the first range links to the persisted chain); it may be nil
// only at genesis. It returns when the range is fully inserted or ctx is
// cancelled. Peer backoff uses peerBackoff (poll for peers, not bor's 1m
// steady-state wait).
func downloadRanges(ctx context.Context, logger log.Logger, svc rangeService, from, to uint64, parent *types.Header, fcuInterval uint64, insert insertFunc, commit commitFunc) error {
	maxWorkers := estimate.EstimatedRamPerWorker(datasize.ByteSize(rangeSize) * estBlockSize).WorkersByRAMOnly()
	prev := parent
	fetchStart := time.Now()
	var done uint64
	var uncommitted []rangeSource
	lastFcu := from - 1
	rejectedBy := map[common.Hash]map[p2p.PeerId]struct{}{} // range tip -> peers that served that rejected range

	// Ranges are generated lazily from a cursor rather than materialized up front:
	// a full-chain sync (0 → ~126M at 1024/range) would otherwise pre-allocate
	// ~123k range structs. nextFrom is the first not-yet-persisted block.
	for nextFrom := from; nextFrom <= to; {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		peers := svc.ListPeersMayHaveBlockNum(to)
		if len(peers) == 0 {
			logger.Warn("[bsc] no peers for range, backing off", "from", nextFrom, "to", to, "backoff", peerBackoff)
			if err := common.Sleep(ctx, peerBackoff); err != nil {
				return err
			}
			continue
		}

		remaining := (to-nextFrom)/rangeSize + 1
		numWorkers := min(uint64(maxWorkers), uint64(len(peers)), remaining)

		// Build just this batch of ranges (numWorkers of them) from the cursor.
		batch := make([]blockRange, 0, numWorkers)
		f := nextFrom
		for range numWorkers {
			t := min(f+rangeSize-1, to)
			batch = append(batch, blockRange{from: f, to: t})
			f = t + 1
		}

		blockBatches := make([][]*types.Block, len(batch))
		var wg sync.WaitGroup
		for i, r := range batch {
			i, r, peerID := i, r, peers[i]
			wg.Go(func() {
				blocks, err := fetchRangeFromPeer(ctx, svc, r.from, r.to, peerID)
				if err != nil {
					logger.Debug("[bsc] range fetch failed, will retry", "from", r.from, "to", r.to, "peer", peerID, "err", err)
					return // leaves blockBatches[i] nil → treated as a gap
				}
				blockBatches[i] = blocks
			})
		}
		wg.Wait()

		// Assemble in order; verify each range links to the previous (boundary +
		// intra-range + body checks via verifyChain). Stop at the first gap or
		// verification failure so we never insert a hole or a fork; the cursor
		// rewinds to the start of the failed range for retry.
		var assembled []*types.Block
		advanceTo := f // past the whole batch, unless a gap rewinds it
		commitNow := false
		for i, r := range batch {
			blocks := blockBatches[i]
			if len(blocks) == 0 {
				advanceTo = r.from
				break
			}
			// Either peer can be at fault when a range does not link to uncommitted
			// blocks, so execute those first and retry the range against the result.
			if len(uncommitted) > 0 && blocks[0].ParentHash() != prev.Hash() {
				logger.Debug("[bsc] range does not link to uncommitted blocks, committing them first", "from", r.from, "to", r.to, "peer", peers[i])
				commitNow = true
				advanceTo = r.from
				break
			}
			if err := verifyChain(prev, blocks); err != nil {
				logger.Debug("[bsc] range verify failed, will retry", "from", r.from, "to", r.to, "peer", peers[i], "err", err)
				penalize(ctx, logger, svc, peers[i])
				advanceTo = r.from
				break
			}
			assembled = append(assembled, blocks...)
			prev = blocks[len(blocks)-1].HeaderNoCopy()
			uncommitted = append(uncommitted, rangeSource{r, peers[i], prev})
		}
		nextFrom = advanceTo

		if len(assembled) > 0 {
			if err := insert(ctx, assembled); err != nil {
				return err
			}
			done += uint64(len(assembled))
			logger.Info("[bsc] downloaded blocks",
				"to", assembled[len(assembled)-1].NumberU64(),
				"workers", len(batch), "peers", len(peers),
				"blk/s", uint64(float64(done)/time.Since(fetchStart).Seconds()))
		}
		if len(uncommitted) == 0 {
			continue
		}
		if head := prev.Number.Uint64(); commitNow || head-lastFcu >= fcuInterval || head >= to {
			err := commit(ctx, prev)
			if bad, ok := errors.AsType[*badBlockError](err); ok {
				logger.Warn("[bsc] execution rejected block, will retry", "err", err)
				src, lastValid, err := findBadRange(ctx, commit, uncommitted, bad.lastValid)
				if err != nil {
					return err
				}
				tip := src.tip.Hash()
				if rejectedBy[tip] == nil {
					rejectedBy[tip] = map[p2p.PeerId]struct{}{}
				}
				rejectedBy[tip][*src.peer] = struct{}{}
				if len(rejectedBy[tip]) >= maxRejectingPeers {
					return fmt.Errorf("%w: blocks %d-%d: %w", errRejectedByPeers, src.from, src.to, bad)
				}
				penalize(ctx, logger, svc, src.peer)
				uncommitted = nil
				prev = lastValid
				lastFcu = lastValid.Number.Uint64()
				nextFrom = lastFcu + 1
				continue
			}
			if err != nil {
				return err
			}
			lastFcu = head
			uncommitted = nil
		}
	}
	return nil
}

// findBadRange commits the ranges one by one after lastValid, because execution
// reports the head it started from rather than the parent of the bad block. It
// returns the range that execution rejects and the last valid header.
func findBadRange(ctx context.Context, commit commitFunc, ranges []rangeSource, lastValid *types.Header) (rangeSource, *types.Header, error) {
	last := len(ranges) - 1
	for _, src := range ranges[:last] {
		if src.to <= lastValid.Number.Uint64() {
			continue
		}
		err := commit(ctx, src.tip)
		if bad, ok := errors.AsType[*badBlockError](err); ok {
			return src, bad.lastValid, nil
		}
		if err != nil {
			return rangeSource{}, nil, err
		}
		lastValid = src.tip
	}
	return ranges[last], lastValid, nil
}

func penalize(ctx context.Context, logger log.Logger, svc rangeService, peer *p2p.PeerId) {
	if err := svc.Penalize(ctx, peer); err != nil {
		logger.Debug("[bsc] failed to penalize peer", "peer", peer, "err", err)
	}
}
