// Copyright 2024 The Erigon Authors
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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// Input: the currently highest slot processed, the list of blocks we want to process,
// and a map of beacon block root -> envelope for GLOAS FULL blocks.
// Output: the new last new highest slot processed and an error possibly?
type ProcessFn func(
	highestSlotProcessed uint64,
	blocks []*cltypes.SignedBeaconBlock,
	envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (
	newHighestSlotProcessed uint64,
	err error)

var ErrUnattributableProcess = errors.New("unattributable process error")

type ForwardBeaconDownloader struct {
	ctx                   context.Context
	highestSlotProcessed  uint64
	highestSlotUpdateTime time.Time
	minSlot               uint64 // earliest requestable slot (e.g. checkpoint anchor)
	rpc                   *rpc.BeaconRpcP2P
	requestBlocksByRange  func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error)
	banPeer               func(string)
	process               ProcessFn
	currentSlot           func() uint64
	beaconCfg             *clparams.BeaconChainConfig
	httpFallbackURL       string      // beacon API base URL for HTTP fallback when P2P fails
	httpPreferred         atomic.Bool // set after first HTTP fallback success; skips P2P probing
	onRequestComplete     func(response *peerAndBlocks, empty bool)
	localEnvelope         func(common.Hash) *cltypes.SignedExecutionPayloadEnvelope

	mu                 sync.Mutex
	gloasLookahead     *cltypes.SignedBeaconBlock
	gloasLookaheadPeer string
	gloasNextUnscanned uint64
	gloasTipRetrySlot  uint64
	// gloasDownloadedParents maps the parent root of each downloaded, unprocessed block to its highest child slot; a
	// held block found in it has a downloaded child.
	gloasDownloadedParents map[common.Hash]uint64
	// keptRangeParts maps the start slot of each range part that arrived after a failed part to that part, so the next
	// range asks only for the parts it lacks (see requestRangeInParts).
	keptRangeParts map[uint64]rangePart
}

type rangePart struct {
	start, count uint64
	blocks       []*cltypes.SignedBeaconBlock
	peer         string
	err          error
}

const forwardRequestRetryInterval = 300 * time.Millisecond

const maxGloasDownloadedParents = 4096

// SetCurrentSlotSampler limits range requests to slots that can already exist.
func (f *ForwardBeaconDownloader) SetCurrentSlotSampler(currentSlot func() uint64) {
	f.currentSlot = currentSlot
}

// SetLocalEnvelopeSource sets a lookup for envelopes that do not need a download. It returns nil for unknown roots.
func (f *ForwardBeaconDownloader) SetLocalEnvelopeSource(localEnvelope func(common.Hash) *cltypes.SignedExecutionPayloadEnvelope) {
	f.localEnvelope = localEnvelope
}

func NewForwardBeaconDownloader(ctx context.Context, rpc *rpc.BeaconRpcP2P, beaconCfg *clparams.BeaconChainConfig) *ForwardBeaconDownloader {
	f := &ForwardBeaconDownloader{
		ctx:       ctx,
		rpc:       rpc,
		beaconCfg: beaconCfg,
	}
	if rpc != nil {
		f.requestBlocksByRange = rpc.SendBeaconBlocksByRangeReq
		f.banPeer = rpc.BanPeer
	}
	return f
}

// SetProcessFunction sets the function used to process segments.
func (f *ForwardBeaconDownloader) SetProcessFunction(fn ProcessFn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.process = fn
}

// SetHTTPFallbackURL sets the beacon API base URL for HTTP-based block fetching
// when P2P blocks_by_range requests fail. Derived from the checkpoint sync URL.
func (f *ForwardBeaconDownloader) SetHTTPFallbackURL(checkpointSyncURL string) {
	if checkpointSyncURL == "" {
		return
	}
	before, _, found := strings.Cut(checkpointSyncURL, "/eth/")
	if found {
		f.httpFallbackURL = before
	} else {
		// Accept bare base URL (no /eth/ path).
		f.httpFallbackURL = strings.TrimRight(checkpointSyncURL, "/")
	}
}

// SetMinSlot sets the earliest slot the downloader may request.
// After checkpoint sync the state only exists from the anchor slot onward,
// so the overlap (highestSlotProcessed-2) must not reach below this bound.
func (f *ForwardBeaconDownloader) SetMinSlot(slot uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.minSlot = slot
	if f.gloasLookahead != nil && f.gloasLookahead.Block.Slot < slot {
		f.clearGloasScan()
	}
}

// SetHighestProcessedSlot sets the highest processed slot so far.
func (f *ForwardBeaconDownloader) SetHighestProcessedSlot(highestSlotProcessed uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if highestSlotProcessed > f.highestSlotProcessed {
		f.highestSlotProcessed = highestSlotProcessed
		f.highestSlotUpdateTime = time.Now()
		if f.gloasLookahead != nil && f.gloasLookahead.Block.Slot <= highestSlotProcessed {
			f.clearGloasScan()
		}
	}
}

func (f *ForwardBeaconDownloader) progressSnapshot() (uint64, time.Time, uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.highestSlotProcessed, f.highestSlotUpdateTime, f.minSlot
}

type peerAndBlocks struct {
	peerId                 string
	blocks                 []*cltypes.SignedBeaconBlock
	httpSampledHighestSlot uint64
	fromHTTP               bool
	rangeStart             uint64
	rangeCount             uint64
	completedCount         uint64
	hadGloasPending        bool
	// blockPeers holds the peer of each block when the range came from several peers.
	blockPeers map[*cltypes.SignedBeaconBlock]string
}

func (r *peerAndBlocks) peerOf(block *cltypes.SignedBeaconBlock) string {
	if pid, ok := r.blockPeers[block]; ok {
		return pid
	}
	return r.peerId
}

// peerAfter returns the peer of the first block above slot in the sorted blocks.
func (r *peerAndBlocks) peerAfter(blocks []*cltypes.SignedBeaconBlock, slot uint64) string {
	for _, block := range blocks {
		if block.Block.Slot > slot {
			return r.peerOf(block)
		}
	}
	return r.peerId
}

var (
	forwardBeaconRequestInterval = 300 * time.Millisecond
	forwardBeaconRequestTimeout  = 30 * time.Second
	forwardBeaconProbeTimeout    = 21 * time.Second
	forwardBeaconFallbackDelay   = 5 * time.Second
	forwardBeaconResponsePoll    = 10 * time.Millisecond
	// forwardPartAttemptTimePerBlock sizes the deadline of one range part attempt, so a part held by a slow or silent peer
	// is asked from another peer before forwardBeaconProbeTimeout ends.
	forwardPartAttemptTimePerBlock = 3 * time.Second
	beaconAPIClient                = &http.Client{Timeout: 10 * time.Second}
)

const maxConcurrentForwardBeaconRequests = 2

// forwardBatchSlots is the slot range of one forward batch. When BlocksPerRangeRequest is smaller, the blocks (in parts of
// pqForwardPartSlots) and envelopes of the batch are requested in parts at the same time, and the sentinel picks a
// random peer for each part.
const forwardBatchSlots = uint64(32)

// pqForwardPartSlots is the slot count of one range part at PQ. A peer often serves PQ blocks at about 0.1 MB/s, so a
// part must arrive well within forwardBeaconProbeTimeout.
const pqForwardPartSlots = uint64(4)

// RequestMore downloads another batch and reports whether a held Gloas tip has no completed successor slot to request.
func (f *ForwardBeaconDownloader) RequestMore(ctx context.Context) (atGloasTip bool) {
	requestCtx, cancelRequests := context.WithTimeout(ctx, forwardBeaconRequestTimeout)
	defer cancelRequests()
	f.restartGloasScanAtHead()

	requestStart, hadGloasPending := f.nextRequestStart(true)
	const count = forwardBatchSlots
	partSlots, concurrentProbes := uint64(0), maxConcurrentForwardBeaconRequests
	if BlocksPerRangeRequest(f.beaconCfg, requestStart, count) < count {
		// A failed part is retried on its own, so a second probe for the same range only doubles the load.
		partSlots, concurrentProbes = pqForwardPartSlots, 1
	}
	if f.capAtCurrentSlot(requestStart, 1) == 0 {
		waitForForwardRequestRetry(ctx)
		return hadGloasPending
	}
	var atomicResp atomic.Value
	atomicResp.Store(peerAndBlocks{})
	var answeredEmpty atomic.Bool
	commitHTTPBlocks := func(sampledHighestSlot, httpStart, httpCount, completedHTTPCount uint64, hadGloasPending bool, blocks []*cltypes.SignedBeaconBlock) bool {
		if len(blocks) == 0 {
			return false
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.highestSlotProcessed != sampledHighestSlot || len(atomicResp.Load().(peerAndBlocks).blocks) > 0 {
			return false
		}
		log.Debug("[ForwardBeaconDownloader] fetched blocks from beacon API",
			"fromSlot", httpStart, "count", len(blocks))
		atomicResp.Store(peerAndBlocks{
			peerId:                 "http-fallback",
			blocks:                 blocks,
			httpSampledHighestSlot: sampledHighestSlot,
			fromHTTP:               true,
			rangeStart:             httpStart,
			rangeCount:             httpCount,
			completedCount:         completedHTTPCount,
			hadGloasPending:        hadGloasPending,
		})
		return true
	}

	// Fast path: when HTTP has been working, skip P2P probing entirely.
	if f.httpPreferred.Load() && f.httpFallbackURL != "" {
		httpStart, hadGloasPending := f.nextRequestStart(false)
		httpCount := capRequestCount(httpStart, count+10)
		httpCount, completedHTTPCount := f.requestCountsAtCurrentSlot(httpStart, httpCount)
		if httpCount == 0 {
			waitForForwardRequestRetry(ctx)
			return
		}
		highestSlotProcessed, _, _ := f.progressSnapshot()
		httpBlocks, httpErr := fetchBlocksFromBeaconAPI(requestCtx, f.httpFallbackURL, httpStart, httpCount, f.beaconCfg)
		switch {
		case httpErr == nil && len(httpBlocks) > 0:
			if !commitHTTPBlocks(highestSlotProcessed, httpStart, httpCount, completedHTTPCount, hadGloasPending, httpBlocks) {
				f.httpPreferred.Store(false)
			}
		case httpErr == nil && hadGloasPending:
			if completedHTTPCount > 0 {
				f.advanceGloasScanPast(lastSlotInRange(httpStart, completedHTTPCount))
			}
			waitForForwardRequestRetry(ctx)
			return f.scanReachedCurrentSlot()
		default:
			// HTTP failed — fall back to P2P probing.
			f.httpPreferred.Store(false)
		}
		if len(atomicResp.Load().(peerAndBlocks).blocks) > 0 {
			goto Process
		}
		if requestCtx.Err() != nil {
			return
		}
	}
	if f.requestBlocksByRange == nil {
		waitForForwardRequestRetry(ctx)
		return
	}

	{
		probeCtx, cancelProbes := context.WithCancel(requestCtx)
		var probeWG sync.WaitGroup
		probeSlots := make(chan struct{}, concurrentProbes)
		var httpFallbackRunning atomic.Bool
		noRequestableRange := make(chan struct{}, 1)
		stopProbes := func() {
			cancelProbes()
			probeWG.Wait()
		}
		defer stopProbes()
		var requestsMu sync.Mutex
		inFlightRequests := 0
		responseAccepted := false
		type emptyRangeResult struct {
			lastSlot uint64
			apply    func()
		}
		var pendingEmpty *emptyRangeResult
		beginRequest := func() bool {
			requestsMu.Lock()
			defer requestsMu.Unlock()
			if responseAccepted || pendingEmpty != nil {
				return false
			}
			inFlightRequests++
			return true
		}
		completeRequest := func(response *peerAndBlocks, empty *emptyRangeResult) {
			requestsMu.Lock()
			if response != nil && !responseAccepted {
				responseAccepted = true
				atomicResp.Store(*response)
			}
			if empty != nil && (pendingEmpty == nil || empty.lastSlot > pendingEmpty.lastSlot) {
				pendingEmpty = empty
			}
			inFlightRequests--
			if inFlightRequests == 0 {
				if !responseAccepted && pendingEmpty != nil {
					pendingEmpty.apply()
				}
				pendingEmpty = nil
			}
			requestsMu.Unlock()
			if f.onRequestComplete != nil {
				f.onRequestComplete(response, empty != nil)
			}
		}
		startHTTPFallback := func() {
			if f.httpFallbackURL == "" || answeredEmpty.Load() && f.scanReachedCurrentSlot() || !httpFallbackRunning.CompareAndSwap(false, true) {
				return
			}
			if !beginRequest() {
				httpFallbackRunning.Store(false)
				return
			}
			probeWG.Go(func() {
				var acceptedResponse *peerAndBlocks
				var emptyResponse *emptyRangeResult
				defer func() {
					httpFallbackRunning.Store(false)
					completeRequest(acceptedResponse, emptyResponse)
				}()

				latestHighestSlotProcessed, _, _ := f.progressSnapshot()
				httpStart, hadGloasPending := f.nextRequestStart(false)
				httpCount := capRequestCount(httpStart, count+10)
				httpCount, completedHTTPCount := f.requestCountsAtCurrentSlot(httpStart, httpCount)
				if httpCount == 0 {
					select {
					case noRequestableRange <- struct{}{}:
					default:
					}
					return
				}
				httpBlocks, httpErr := fetchBlocksFromBeaconAPI(probeCtx, f.httpFallbackURL, httpStart, httpCount, f.beaconCfg)
				if probeCtx.Err() != nil {
					return
				}
				if httpErr == nil && len(httpBlocks) > 0 {
					currentHighestSlotProcessed, _, _ := f.progressSnapshot()
					if currentHighestSlotProcessed == latestHighestSlotProcessed {
						response := peerAndBlocks{
							peerId:                 "http-fallback",
							blocks:                 httpBlocks,
							httpSampledHighestSlot: latestHighestSlotProcessed,
							fromHTTP:               true,
							rangeStart:             httpStart,
							rangeCount:             httpCount,
							completedCount:         completedHTTPCount,
							hadGloasPending:        hadGloasPending,
						}
						acceptedResponse = &response
					}
					return
				}
				if httpErr == nil && hadGloasPending {
					answeredEmpty.Store(true)
					if completedHTTPCount > 0 {
						emptyResponse = &emptyRangeResult{
							lastSlot: lastSlotInRange(httpStart, completedHTTPCount),
							apply:    func() { f.advanceGloasScanPast(lastSlotInRange(httpStart, completedHTTPCount)) },
						}
					}
					return
				}
				if httpErr != nil {
					log.Debug("[ForwardBeaconDownloader] HTTP fallback also failed", "err", httpErr)
				}
			})
		}

		// Start with a base interval; backoff increases it on repeated failures.
		baseInterval := forwardBeaconRequestInterval
		var consecutiveFailures atomic.Int32
		reqInterval := time.NewTicker(baseInterval)
		defer reqInterval.Stop()
		var fallbackTimer *time.Timer
		var fallbackTimerC <-chan time.Time
		if f.httpFallbackURL != "" {
			fallbackTimer = time.NewTimer(forwardBeaconFallbackDelay)
			fallbackTimerC = fallbackTimer.C
			defer fallbackTimer.Stop()
		}

	Loop:
		for {
			select {
			case <-reqInterval.C:
				if answeredEmpty.Load() && f.scanReachedCurrentSlot() {
					continue
				}
				select {
				case probeSlots <- struct{}{}:
				default:
					continue
				}
				if !beginRequest() {
					<-probeSlots
					continue
				}
				probeWG.Go(func() {
					defer func() { <-probeSlots }()
					var acceptedResponse *peerAndBlocks
					var emptyResponse *emptyRangeResult
					defer func() { completeRequest(acceptedResponse, emptyResponse) }()
					if len(atomicResp.Load().(peerAndBlocks).blocks) > 0 {
						return
					}
					highestSlotProcessed, highestSlotUpdateTime, _ := f.progressSnapshot()
					reqSlot, hadGloasPending := f.nextRequestStart(true)
					// Request one extra block beyond the batch for GLOAS lookahead:
					// the extra block lets determineFullGloasRoots check whether the
					// last batch block is FULL or EMPTY, instead of guessing FULL.
					reqCount := capRequestCount(reqSlot, count+1)

					reqCount, completedReqCount := f.requestCountsAtCurrentSlot(reqSlot, reqCount)
					if reqCount == 0 {
						select {
						case noRequestableRange <- struct{}{}:
						default:
						}
						return
					}

					// leave a warning if we are stuck for more than 90 seconds
					if time.Since(highestSlotUpdateTime) > 90*time.Second {
						log.Trace("Forward beacon downloader gets stuck", "time", time.Since(highestSlotUpdateTime).Seconds(), "highestSlotProcessed", highestSlotProcessed)
					}
					attemptCtx, cancelAttempt := context.WithTimeout(probeCtx, forwardBeaconProbeTimeout)
					responses, blockPeers, peerId, err := f.requestRangeInParts(attemptCtx, reqSlot, reqCount, partSlots)
					cancelAttempt()
					if probeCtx.Err() != nil {
						return
					}
					if err != nil {
						if errors.Is(err, peers.ErrNoPeers) {
							log.Debug("[Caplin] no peers available for beacon blocks by range request", "slot", reqSlot, "reqCount", reqCount)
						} else {
							// Peer returned an error response (e.g. rate limited, invalid request).
							// Do NOT ban — apply backoff instead.
							log.Debug("Beacon blocks by range request failed", "err", err, "peer", peerId, "slot", reqSlot, "reqCount", reqCount)
						}
						// Exponential backoff: 300ms, 600ms, 1.2s, 2.4s, capped at 5s
						failures := int(consecutiveFailures.Add(1))

						// HTTP fallback: after many consecutive P2P failures, try beacon API.
						// Start from highestSlotProcessed+1 (not reqSlot which includes overlap
						// before the anchor that would fail with ErrMissingSegment).
						// Request extra slots beyond count for GLOAS lookahead (sparse slots may
						// leave no block at exactly count+1; extra range ensures the lookahead).
						if failures >= 5 && f.httpFallbackURL != "" {
							if len(atomicResp.Load().(peerAndBlocks).blocks) > 0 {
								return
							}
							startHTTPFallback()
						}

						backoff := min(baseInterval*time.Duration(1<<uint(min(failures, 4))), 5*time.Second)
						reqInterval.Reset(backoff)
						return
					}
					if responses == nil {
						return
					}
					if len(responses) == 0 {
						if hadGloasPending {
							answeredEmpty.Store(true)
							if completedReqCount > 0 {
								emptyResponse = &emptyRangeResult{
									lastSlot: lastSlotInRange(reqSlot, completedReqCount),
									apply:    func() { f.advanceGloasScanPast(lastSlotInRange(reqSlot, completedReqCount)) },
								}
							}
							return
						}
						failures := int(consecutiveFailures.Add(1))
						if failures >= 5 && f.httpFallbackURL != "" {
							startHTTPFallback()
						}
						backoff := min(baseInterval*time.Duration(1<<uint(min(failures, 4))), 5*time.Second)
						reqInterval.Reset(backoff)
						return
					}
					// Success: reset backoff
					consecutiveFailures.Store(0)
					reqInterval.Reset(baseInterval)
					response := peerAndBlocks{
						peerId:          peerId,
						blocks:          responses,
						rangeStart:      reqSlot,
						rangeCount:      reqCount,
						hadGloasPending: hadGloasPending,
						blockPeers:      blockPeers,
					}
					acceptedResponse = &response
				})
			case <-noRequestableRange:
				waitForForwardRequestRetry(ctx)
				return f.scanReachedCurrentSlot()
			case <-requestCtx.Done():
				// No blocks received in time — return to let stale detection run.
				stopProbes()
				return
			case <-fallbackTimerC:
				startHTTPFallback()
				fallbackTimerC = nil
			default:
				if len(atomicResp.Load().(peerAndBlocks).blocks) > 0 {
					break Loop
				}
				requestsMu.Lock()
				probesDone := inFlightRequests == 0 && !responseAccepted
				requestsMu.Unlock()
				if probesDone && answeredEmpty.Load() && f.scanReachedCurrentSlot() {
					return true
				}
				time.Sleep(forwardBeaconResponsePoll)
			}
		}
		stopProbes()
	} // end P2P probing block

Process:
	resp := atomicResp.Load().(peerAndBlocks)
	processBlocks := resp.blocks
	pid := resp.peerId
	if resp.fromHTTP {
		highestSlotProcessed, _, _ := f.progressSnapshot()
		if highestSlotProcessed != resp.httpSampledHighestSlot {
			f.httpPreferred.Store(false)
			return
		}
	}
	slices.SortFunc(processBlocks, func(a, b *cltypes.SignedBeaconBlock) int {
		return cmp.Compare(a.Block.Slot, b.Block.Slot)
	})
	if anyGloasBlock(processBlocks) && !connectedGloasBlocks(processBlocks) {
		f.rejectInvalidGloasResponse(pid)
		return
	}
	f.mu.Lock()
	lookahead := f.gloasLookahead
	lookaheadPeer := f.gloasLookaheadPeer
	f.mu.Unlock()
	// A response processes or holds at most its first count+1 blocks, so the next block is the last child that matters.
	children := processBlocks[:min(len(processBlocks), int(count)+2)]
	if lookahead != nil {
		processBlocks = mergeGloasLookahead(processBlocks, lookahead)
	}

	slices.SortFunc(processBlocks, func(a, b *cltypes.SignedBeaconBlock) int {
		return cmp.Compare(a.Block.Slot, b.Block.Slot)
	})
	missingEnvelopeSlot := uint64(0)
	hasGloasBlocks := anyGloasBlock(processBlocks)
	if hasGloasBlocks && !connectedGloasBlocks(processBlocks) {
		f.mu.Lock()
		if lookahead != nil && f.gloasLookahead == lookahead {
			f.clearGloasScan()
		}
		f.mu.Unlock()
		return
	}
	f.mu.Lock()
	// The record is a bounded hint: dropping old entries can only let forward sync end at an older tip.
	if f.gloasDownloadedParents == nil || len(f.gloasDownloadedParents) >= maxGloasDownloadedParents {
		f.gloasDownloadedParents = map[common.Hash]uint64{}
	}
	for _, block := range children {
		f.gloasDownloadedParents[block.Block.ParentRoot] = max(f.gloasDownloadedParents[block.Block.ParentRoot], block.Block.Slot)
	}
	maps.DeleteFunc(f.gloasDownloadedParents, func(_ common.Hash, slot uint64) bool { return slot <= f.highestSlotProcessed })
	f.mu.Unlock()

	var envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	var nextGloasLookahead *cltypes.SignedBeaconBlock
	nextGloasCursor := nextSlotAfterRange(resp.rangeStart, resp.rangeCount)
	if hasGloasBlocks {
		// A Gloas block needs its successor to determine whether its envelope exists.
		processCount := min(int(count), len(processBlocks)-1)
		nextGloasLookahead = processBlocks[processCount]
		if pid == "http-fallback" && processCount+1 == len(processBlocks) {
			nextGloasCursor = nextSlotAfterRange(resp.rangeStart, resp.completedCount)
		} else {
			nextGloasCursor = saturatingIncrement(nextGloasLookahead.Block.Slot)
		}
		fullRoots := determineFullGloasRoots(processBlocks, processCount)
		processBlocks = processBlocks[:processCount]
		if len(fullRoots) > 0 {
			envelopes = f.fetchGloasEnvelopes(ctx, ctx, pid, processBlocks, fullRoots)
			retained := retainBlocksBeforeMissingGloasEnvelope(processBlocks, fullRoots, envelopes)
			if len(retained) < len(processBlocks) {
				log.Debug("[ForwardBeaconDownloader] retaining frontier before missing GLOAS envelope",
					"retainedBlocks", len(retained), "batchBlocks", len(processBlocks))
				nextGloasLookahead = processBlocks[len(retained)]
				nextGloasCursor = saturatingIncrement(nextGloasLookahead.Block.Slot)
				missingEnvelopeSlot = nextGloasLookahead.Block.Slot
				processBlocks = retained
			}
		}
	} else if uint64(len(processBlocks)) > count {
		// Non-GLOAS: still trim the extra lookahead block.
		processBlocks = processBlocks[:count]
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if resp.fromHTTP && f.highestSlotProcessed != resp.httpSampledHighestSlot {
		f.httpPreferred.Store(false)
		return
	}
	if f.process == nil {
		return
	}

	previousHighestSlotProcessed := f.highestSlotProcessed
	highestSlotProcessed, err := f.process(previousHighestSlotProcessed, processBlocks, envelopes)
	if err != nil && ctx.Err() != nil {
		return
	}
	if err != nil {
		if resp.fromHTTP {
			f.httpPreferred.Store(false)
		}
		if lookahead != nil && f.gloasLookahead == lookahead {
			f.clearGloasScan()
		}
		processPeer := resp.peerAfter(processBlocks, highestSlotProcessed)
		if lookahead != nil && highestSlotProcessed < lookahead.Block.Slot {
			processPeer = lookaheadPeer
		}
		if processPeer != "" && shouldBanProcessPeer(processPeer, err) && f.banPeer != nil {
			f.banPeer(processPeer)
		}
		return
	}
	attemptedNewSlot := missingEnvelopeSlot > f.highestSlotProcessed || slices.ContainsFunc(processBlocks, func(block *cltypes.SignedBeaconBlock) bool {
		return block.Block.Slot > f.highestSlotProcessed
	})
	if attemptedNewSlot && nextGloasLookahead != nil && highestSlotProcessed <= f.highestSlotProcessed {
		if resp.fromHTTP {
			f.httpPreferred.Store(false)
		}
		if lookahead != nil && f.gloasLookahead == lookahead {
			f.clearGloasScan()
		}
		return
	}
	if resp.fromHTTP {
		f.httpPreferred.Store(highestSlotProcessed > previousHighestSlotProcessed || nextGloasLookahead != nil)
	}
	if highestSlotProcessed > f.highestSlotProcessed {
		f.highestSlotProcessed = highestSlotProcessed
		f.highestSlotUpdateTime = time.Now()
	}
	for _, block := range processBlocks {
		if block.Block.Slot <= f.highestSlotProcessed {
			delete(f.gloasDownloadedParents, block.Block.ParentRoot)
		}
	}
	if nextGloasLookahead != nil {
		for _, block := range processBlocks {
			if block.Block.Slot > f.highestSlotProcessed {
				nextGloasLookahead = block
				nextGloasCursor = saturatingIncrement(block.Block.Slot)
				break
			}
		}
	}
	if nextGloasLookahead != nil && nextGloasLookahead.Block.Slot > f.highestSlotProcessed {
		f.gloasLookahead = nextGloasLookahead
		f.gloasLookaheadPeer = resp.peerOf(nextGloasLookahead)
		if nextGloasLookahead == lookahead {
			f.gloasLookaheadPeer = lookaheadPeer
		}
		f.gloasNextUnscanned = max(f.gloasNextUnscanned, nextGloasCursor, saturatingIncrement(nextGloasLookahead.Block.Slot))
	} else {
		f.clearGloasScan()
	}
	return false
}

var errIncompleteRange = errors.New("range parts failed or do not link")

// requestRangeInParts requests consecutive parts of the range at the same time and asks a failed or slow part again
// until ctx ends. Parts end on multiples of partSize, so the parts of consecutive ranges line up. It keeps the parts
// before the first one that fails or does not link to the blocks before it, and gives the peer of each block when there
// is more than one part. An empty result is returned only when every part answered empty. A kept part is used at most
// once and never as the first part, so it is checked against the blocks before it and a stale part cannot block a range.
func (f *ForwardBeaconDownloader) requestRangeInParts(ctx context.Context, start, count, partSize uint64) ([]*cltypes.SignedBeaconBlock, map[*cltypes.SignedBeaconBlock]string, string, error) {
	f.mu.Lock()
	kept := f.keptRangeParts
	f.keptRangeParts = nil
	f.mu.Unlock()
	if partSize == 0 || partSize >= count {
		blocks, pid, err := f.requestBlocksByRange(ctx, start, count)
		return blocks, nil, pid, err
	}
	var results []rangePart
	for partStart, last := start, lastSlotInRange(start, count); ; {
		partLast := partStart - partStart%partSize + partSize - 1
		if partLast < partStart || partLast > last {
			partLast = last
		}
		results = append(results, rangePart{start: partStart, count: partLast - partStart + 1})
		if partLast == last {
			break
		}
		partStart = partLast + 1
	}
	var wg sync.WaitGroup
	for i := range results {
		if part, ok := kept[results[i].start]; ok && i > 0 && part.count == results[i].count {
			results[i] = part
			continue
		}
		wg.Go(func() {
			part := &results[i]
			partStart, partCount := part.start, part.count
			for {
				attemptStart := time.Now()
				attemptCtx, cancelAttempt := context.WithTimeout(ctx, time.Duration(partCount)*forwardPartAttemptTimePerBlock)
				part.blocks, part.peer, part.err = f.requestBlocksByRange(attemptCtx, partStart, partCount)
				cancelAttempt()
				log.Debug("[ForwardBeaconDownloader] range part attempt", "start", partStart, "count", partCount, "peer", part.peer,
					"blocks", len(part.blocks), "took", time.Since(attemptStart), "err", part.err)
				if part.err == nil || ctx.Err() != nil || errors.Is(part.err, peers.ErrNoPeers) {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(forwardBeaconRequestInterval):
				}
			}
		})
	}
	wg.Wait()
	for i := range results {
		part := &results[i]
		if part.err != nil {
			continue
		}
		slices.SortFunc(part.blocks, func(a, b *cltypes.SignedBeaconBlock) int { return cmp.Compare(a.Block.Slot, b.Block.Slot) })
		if !connectedGloasBlocks(part.blocks) {
			f.rejectInvalidGloasResponse(part.peer)
			part.err = errIncompleteRange
		}
	}

	blocks := []*cltypes.SignedBeaconBlock{}
	blockPeers := map[*cltypes.SignedBeaconBlock]string{}
	answered := 0
	for _, part := range results {
		if part.err != nil {
			break
		}
		if len(blocks) > 0 && len(part.blocks) > 0 && !connectedGloasBlocks([]*cltypes.SignedBeaconBlock{blocks[len(blocks)-1], part.blocks[0]}) {
			break
		}
		for _, block := range part.blocks {
			blockPeers[block] = part.peer
		}
		blocks = append(blocks, part.blocks...)
		answered++
	}
	if answered < len(results) && results[answered].err != nil {
		kept = map[uint64]rangePart{}
		for _, part := range results[answered+1:] {
			if part.err == nil {
				kept[part.start] = part
			}
		}
		f.mu.Lock()
		f.keptRangeParts = kept
		f.mu.Unlock()
	}
	if len(blocks) > 0 || answered == len(results) {
		return blocks, blockPeers, results[0].peer, nil
	}
	if results[0].err != nil {
		return nil, nil, results[0].peer, results[0].err
	}
	return nil, nil, results[0].peer, errIncompleteRange
}

func waitForForwardRequestRetry(ctx context.Context) {
	timer := time.NewTimer(forwardRequestRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (f *ForwardBeaconDownloader) capAtCurrentSlot(start, count uint64) uint64 {
	requestCount, _ := f.requestCountsAtCurrentSlot(start, count)
	return requestCount
}

func (f *ForwardBeaconDownloader) requestCountsAtCurrentSlot(start, count uint64) (requestCount, completedCount uint64) {
	if count == 0 || f.currentSlot == nil {
		return count, count
	}
	currentSlot := f.currentSlot()
	if start > currentSlot {
		return 0, 0
	}
	requestCount = count
	if count-1 > currentSlot-start {
		requestCount = currentSlot - start + 1
	}
	if start >= currentSlot {
		return requestCount, 0
	}
	completedCount = min(count, currentSlot-start)
	return requestCount, completedCount
}

func (f *ForwardBeaconDownloader) nextRequestStart(overlap bool) (uint64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gloasLookahead != nil {
		return f.gloasNextUnscanned, true
	}
	start := saturatingIncrement(f.highestSlotProcessed)
	if overlap && f.highestSlotProcessed > 2 {
		start = f.highestSlotProcessed - 2
	}
	if start < f.minSlot {
		start = f.minSlot
	}
	return start, false
}

func (f *ForwardBeaconDownloader) restartGloasScanAtHead() {
	if f.currentSlot == nil {
		return
	}
	currentSlot := f.currentSlot()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gloasLookahead != nil && f.gloasNextUnscanned >= currentSlot {
		f.gloasNextUnscanned = saturatingIncrement(f.gloasLookahead.Block.Slot)
	}
}

func (f *ForwardBeaconDownloader) scanReachedCurrentSlot() bool {
	if f.currentSlot == nil {
		return false
	}
	currentSlot := f.currentSlot()
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gloasLookahead != nil && f.gloasNextUnscanned >= currentSlot
}

func (f *ForwardBeaconDownloader) fetchGloasEnvelopes(
	ctx context.Context,
	p2pCtx context.Context,
	pid string,
	blocks []*cltypes.SignedBeaconBlock,
	fullRoots [][32]byte,
) map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope {
	var local map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	if f.localEnvelope != nil {
		for _, root := range fullRoots {
			if envelope := f.localEnvelope(root); envelope != nil {
				if local == nil {
					local = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
				}
				local[root] = envelope
			}
		}
		if len(local) > 0 {
			if fullRoots = FilterReceived(fullRoots, local); len(fullRoots) == 0 {
				return local
			}
		}
	}
	var envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	validate := NewEnvelopeBlockValidator(f.beaconCfg, blockLookup(blocks))
	// P2P failed for blocks that came from the beacon API, so skip its long envelope timeout.
	if pid != "http-fallback" || f.httpFallbackURL == "" {
		envelopes = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, len(fullRoots))
		var envelopesMu sync.Mutex
		var wg sync.WaitGroup
		partSize := BlocksPerRangeRequest(f.beaconCfg, blocks[0].Block.Slot, forwardBatchSlots)
		for roots := range slices.Chunk(fullRoots, int(partSize)) {
			wg.Go(func() {
				received, envErr := RequestEnvelopesFrantically(p2pCtx, f.rpc, roots, validate, nil, blocks...)
				if envErr != nil {
					log.Debug("[ForwardBeaconDownloader] failed to get envelopes via P2P", "err", envErr)
				}
				envelopesMu.Lock()
				defer envelopesMu.Unlock()
				maps.Copy(envelopes, received)
			})
		}
		wg.Wait()
	}
	if f.httpFallbackURL != "" && len(envelopes) < len(fullRoots) {
		if envelopes == nil {
			envelopes = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
		}
		// Keep HTTP results separate so P2P envelopes are not checked again here.
		missingRoots := FilterReceived(fullRoots, envelopes)
		httpEnvelopes := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
		httpResult := fetchEnvelopesFromBeaconAPI(ctx, f.httpFallbackURL, blocks, missingRoots, httpEnvelopes, f.beaconCfg)
		for root, envelope := range httpEnvelopes {
			if err := validate(envelope); err != nil {
				log.Debug("[ForwardBeaconDownloader] discarded invalid HTTP envelope", "root", root, "err", err)
				continue
			}
			envelopes[root] = envelope
		}
		if httpResult.fetched > 0 {
			log.Debug("[ForwardBeaconDownloader] fetched envelopes from beacon API", "count", httpResult.fetched)
		}
	}
	log.Debug("[ForwardBeaconDownloader] envelope fetch result",
		"fullRoots", len(fullRoots), "received", len(envelopes),
		"batchBlocks", len(blocks),
		"firstSlot", blocks[0].Block.Slot,
		"lastSlot", blocks[len(blocks)-1].Block.Slot)
	if len(local) == 0 {
		return envelopes
	}
	maps.Copy(local, envelopes)
	return local
}

// ImportHeldGloasTip processes the held Gloas block, then passes it to importTip with the envelope that arrives within
// envelopeTimeout (nil if none) and the time the fetch ended, and reports whether both succeeded. A tip whose fetch
// or processing is cut short by ctx cancellation is kept with its retry slot. Otherwise a tip that processing rejects is
// dropped, and any other tip that is not imported is tried again in the next slot. A held block that is the parent of
// a downloaded block has a successor and is left to the batch path.
func (f *ForwardBeaconDownloader) ImportHeldGloasTip(ctx context.Context, envelopeTimeout time.Duration, importTip func(tip *cltypes.SignedBeaconBlock, root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) bool) bool {
	f.mu.Lock()
	tip, tipPeer, retrySlot := f.gloasLookahead, f.gloasLookaheadPeer, f.gloasTipRetrySlot
	f.mu.Unlock()
	if tip == nil {
		return false
	}
	root, err := tip.Block.HashSSZ()
	if err != nil || f.currentSlot != nil && f.currentSlot() < retrySlot {
		return false
	}
	f.mu.Lock()
	_, hasDownloadedChild := f.gloasDownloadedParents[root]
	f.mu.Unlock()
	if hasDownloadedChild {
		return false
	}

	blocks := []*cltypes.SignedBeaconBlock{tip}
	envelopeCtx, cancel := context.WithTimeout(ctx, envelopeTimeout)
	p2pTimeout := envelopeTimeout
	if f.httpFallbackURL != "" {
		p2pTimeout /= 2
	}
	p2pCtx, cancelP2P := context.WithTimeout(envelopeCtx, p2pTimeout)
	envelopes := f.fetchGloasEnvelopes(envelopeCtx, p2pCtx, tipPeer, blocks, [][32]byte{root})
	receivedAt := time.Now()
	cancelP2P()
	cancel()
	if ctx.Err() != nil {
		return false
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	highestSlotProcessed, err := f.process(f.highestSlotProcessed, blocks, nil)
	if err != nil && ctx.Err() != nil {
		return false
	}
	if err != nil || highestSlotProcessed < tip.Block.Slot || !importTip(tip, root, envelopes[root], receivedAt) {
		if f.currentSlot != nil {
			f.gloasTipRetrySlot = saturatingIncrement(f.currentSlot())
		}
		if err != nil {
			if tipPeer == "http-fallback" {
				f.httpPreferred.Store(false)
			}
			if shouldBanProcessPeer(tipPeer, err) && f.banPeer != nil {
				f.banPeer(tipPeer)
			}
			f.clearGloasScan()
		}
		return false
	}
	f.highestSlotProcessed = highestSlotProcessed
	f.highestSlotUpdateTime = time.Now()
	f.clearGloasScan()
	return true
}

func (f *ForwardBeaconDownloader) advanceGloasScanPast(lastSlot uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gloasLookahead != nil {
		f.gloasNextUnscanned = max(f.gloasNextUnscanned, saturatingIncrement(lastSlot))
	}
}

func (f *ForwardBeaconDownloader) clearGloasScan() {
	f.gloasLookahead = nil
	f.gloasLookaheadPeer = ""
	f.gloasNextUnscanned = 0
}

func mergeGloasLookahead(blocks []*cltypes.SignedBeaconBlock, lookahead *cltypes.SignedBeaconBlock) []*cltypes.SignedBeaconBlock {
	lookaheadRoot, lookaheadErr := lookahead.Block.HashSSZ()
	merged := make([]*cltypes.SignedBeaconBlock, 0, len(blocks)+1)
	merged = append(merged, lookahead)
	for _, block := range blocks {
		if lookaheadErr == nil {
			root, err := block.Block.HashSSZ()
			if err == nil && root == lookaheadRoot {
				continue
			}
		}
		merged = append(merged, block)
	}
	return merged
}

func connectedGloasBlocks(blocks []*cltypes.SignedBeaconBlock) bool {
	for i := 1; i < len(blocks); i++ {
		root, err := blocks[i-1].Block.HashSSZ()
		if err != nil || blocks[i].Block.ParentRoot != root {
			return false
		}
	}
	return true
}

const (
	banInvalidGloasResponse         = "ban-peer"
	disableHTTPInvalidGloasResponse = "disable-http"
)

func invalidGloasResponseAction(pid string) string {
	if pid == "http-fallback" {
		return disableHTTPInvalidGloasResponse
	}
	return banInvalidGloasResponse
}

func (f *ForwardBeaconDownloader) rejectInvalidGloasResponse(pid string) {
	switch invalidGloasResponseAction(pid) {
	case banInvalidGloasResponse:
		if f.banPeer != nil {
			f.banPeer(pid)
		}
	case disableHTTPInvalidGloasResponse:
		f.httpPreferred.Store(false)
	}
}

func capRequestCount(start, count uint64) uint64 {
	if count == 0 || count-1 <= math.MaxUint64-start {
		return count
	}
	return math.MaxUint64 - start + 1
}

func lastSlotInRange(start, count uint64) uint64 {
	if count == 0 {
		return start
	}
	return start + capRequestCount(start, count) - 1
}

func nextSlotAfterRange(start, count uint64) uint64 {
	return saturatingIncrement(lastSlotInRange(start, count))
}

func saturatingIncrement(slot uint64) uint64 {
	if slot == math.MaxUint64 {
		return slot
	}
	return slot + 1
}

func retainBlocksBeforeMissingGloasEnvelope(blocks []*cltypes.SignedBeaconBlock, fullRoots [][32]byte, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) []*cltypes.SignedBeaconBlock {
	for _, root := range fullRoots {
		if envelopes[common.Hash(root)] != nil {
			continue
		}
		for i, block := range blocks {
			blockRoot, err := block.Block.HashSSZ()
			if err != nil || blockRoot == root {
				return blocks[:i]
			}
		}
		return nil
	}
	return blocks
}

func shouldBanProcessPeer(pid string, err error) bool {
	return pid != "http-fallback" && !errors.Is(err, ErrUnattributableProcess)
}

// anyGloasBlock returns true if any block in the list is GLOAS version or later.
func anyGloasBlock(blocks []*cltypes.SignedBeaconBlock) bool {
	for _, block := range blocks {
		if block.Version() >= clparams.GloasVersion {
			return true
		}
	}
	return false
}

// determineFullGloasRoots uses consecutive blocks in a sorted batch to determine which
// GLOAS blocks are FULL (payload was delivered). A block[i] is FULL when:
//
//	block[i+1].bid.ParentBlockHash == block[i].bid.BlockHash
//
// processCount is the number of blocks to return roots for. blocks may contain one extra
// lookahead block beyond processCount to determine the last batch block's FULL/EMPTY status.
// Only roots for blocks[:processCount] are returned; the lookahead block's root is never included.
func determineFullGloasRoots(blocks []*cltypes.SignedBeaconBlock, processCount int) [][32]byte {
	var roots [][32]byte
	for i := 0; i < processCount && i < len(blocks); i++ {
		block := blocks[i]
		if block.Version() < clparams.GloasVersion {
			continue
		}
		bid := block.Block.Body.GetSignedExecutionPayloadBid()
		if bid == nil || bid.Message == nil {
			continue
		}

		isFull := false
		if i+1 < len(blocks) {
			nextBlock := blocks[i+1]
			if nextBlock.Version() >= clparams.GloasVersion {
				nextBid := nextBlock.Block.Body.GetSignedExecutionPayloadBid()
				if nextBid != nil && nextBid.Message != nil {
					isFull = nextBid.Message.ParentBlockHash == bid.Message.BlockHash
				}
			}
		}

		if isFull {
			root, err := block.Block.HashSSZ()
			if err == nil {
				roots = append(roots, root)
			}
		}
	}
	return roots
}

// fetchBlocksFromBeaconAPI fetches blocks from a beacon API endpoint as a fallback
// when P2P blocks_by_range requests fail. Skipped slots (404) are silently ignored.
func fetchBlocksFromBeaconAPI(ctx context.Context, baseURL string, startSlot, count uint64, beaconCfg *clparams.BeaconChainConfig) ([]*cltypes.SignedBeaconBlock, error) {
	type slotResult struct {
		slot  uint64
		block *cltypes.SignedBeaconBlock
		err   error
	}

	results := make([]slotResult, count)
	client := beaconAPIClient
	sem := make(chan struct{}, 8) // limit concurrent requests
	var wg sync.WaitGroup
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for i := range count {
		slot := startSlot + i
		idx := i
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
			case <-requestCtx.Done():
				results[idx].err = requestCtx.Err()
				return
			}
			defer func() { <-sem }()

			results[idx].slot = slot
			reqURL := fmt.Sprintf("%s/eth/v2/beacon/blocks/%d", baseURL, slot)
			req, err := http.NewRequestWithContext(requestCtx, "GET", reqURL, nil)
			if err != nil {
				results[idx].err = err
				cancel()
				return
			}
			req.Header.Set("Accept", "application/octet-stream")

			resp, err := client.Do(req)
			if err != nil {
				results[idx].err = fmt.Errorf("HTTP block fetch slot %d: %w", slot, err)
				cancel()
				return
			}
			body, readErr := readBeaconAPIResponseBody(resp)
			if readErr != nil {
				results[idx].err = fmt.Errorf("HTTP block read slot %d: %w", slot, readErr)
				cancel()
				return
			}
			if resp.StatusCode == http.StatusNotFound {
				return // Skipped slot — block stays nil
			}
			if resp.StatusCode != http.StatusOK {
				results[idx].err = fmt.Errorf("HTTP block fetch slot %d: status %d", slot, resp.StatusCode)
				cancel()
				return
			}

			version, err := httpConsensusVersion(resp.Header.Get("Eth-Consensus-Version"))
			if err != nil {
				results[idx].err = fmt.Errorf("HTTP block version slot %d: %w", slot, err)
				cancel()
				return
			}
			if err := validateHTTPBlockVersion(beaconCfg, slot, version); err != nil {
				results[idx].err = err
				cancel()
				return
			}
			block := cltypes.NewSignedBeaconBlock(beaconCfg, version)
			if err := block.DecodeSSZStrict(body, int(version)); err != nil {
				results[idx].err = fmt.Errorf("HTTP block decode slot %d: %w", slot, err)
				cancel()
				return
			}
			if block.Block == nil {
				results[idx].err = fmt.Errorf("HTTP block slot %d has no message", slot)
				cancel()
				return
			}
			if block.Block.Slot != slot {
				results[idx].err = fmt.Errorf("HTTP block slot mismatch: requested %d, received %d", slot, block.Block.Slot)
				cancel()
				return
			}
			results[idx].block = block
		})
	}
	wg.Wait()

	var blocks []*cltypes.SignedBeaconBlock
	for _, r := range results {
		if r.err != nil {
			return blocks, r.err
		}
		if r.block != nil {
			blocks = append(blocks, r.block)
		}
	}
	return blocks, nil
}

func readBeaconAPIResponseBody(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(clparams.MaxChunkSize)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) > clparams.MaxChunkSize {
		return nil, fmt.Errorf("response body exceeds %d bytes", clparams.MaxChunkSize)
	}
	return body, nil
}

func httpConsensusVersion(header string) (clparams.StateVersion, error) {
	header = strings.ToLower(strings.TrimSpace(header))
	if header == "" {
		return 0, errors.New("missing Eth-Consensus-Version header")
	}
	return clparams.StringToClVersion(header)
}

func validateHTTPBlockVersion(beaconCfg *clparams.BeaconChainConfig, slot uint64, version clparams.StateVersion) error {
	if beaconCfg == nil || beaconCfg.SlotsPerEpoch == 0 {
		return errors.New("invalid beacon chain config")
	}
	expected := beaconCfg.GetCurrentStateVersion(slot / beaconCfg.SlotsPerEpoch)
	if version != expected {
		return fmt.Errorf("HTTP block version mismatch at slot %d: expected %s, received %s", slot, expected, version)
	}
	return nil
}

type fetchEnvelopeHTTPResult struct {
	fetched int
}

// fetchEnvelopesFromBeaconAPI fetches envelopes for the requested block roots.
// Callers must check bid commitments and the payload hash before treating an envelope as available.
func fetchEnvelopesFromBeaconAPI(
	ctx context.Context,
	baseURL string,
	blocks []*cltypes.SignedBeaconBlock,
	fullRoots [][32]byte,
	received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
	beaconCfg *clparams.BeaconChainConfig,
) fetchEnvelopeHTTPResult {
	// Build root-to-slot mapping from blocks
	rootToSlot := make(map[common.Hash]uint64, len(blocks))
	for _, blk := range blocks {
		root, err := blk.Block.HashSSZ()
		if err == nil {
			rootToSlot[root] = blk.Block.Slot
		}
	}

	type envResult struct {
		hash     common.Hash
		envelope *cltypes.SignedExecutionPayloadEnvelope
	}

	// Filter roots that need fetching
	var toFetch []struct {
		root [32]byte
		slot uint64
	}
	for _, root := range fullRoots {
		h := common.Hash(root)
		slot, ok := rootToSlot[h]
		if !ok {
			continue
		}
		toFetch = append(toFetch, struct {
			root [32]byte
			slot uint64
		}{root, slot})
	}

	if len(toFetch) == 0 {
		return fetchEnvelopeHTTPResult{}
	}

	results := make([]envResult, len(toFetch))
	client := beaconAPIClient
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup

	for i, item := range toFetch {
		idx := i
		slot := item.slot
		root := item.root
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			reqURL := fmt.Sprintf("%s/eth/v1/beacon/execution_payload_envelopes/0x%x", baseURL, root)
			req, err := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
			if err != nil {
				return
			}
			req.Header.Set("Accept", "application/octet-stream")

			resp, err := client.Do(req)
			if err != nil {
				return
			}
			body, err := readBeaconAPIResponseBody(resp)
			if err != nil {
				return
			}
			if resp.StatusCode == http.StatusNotFound {
				return
			}
			if resp.StatusCode != http.StatusOK {
				return
			}
			version, err := cltypes.ParseExecutionPayloadEnvelopeVersion(resp.Header.Get("Eth-Consensus-Version"))
			if err != nil {
				log.Debug("[ForwardBeaconDownloader] HTTP envelope consensus version invalid", "slot", slot, "err", err)
				return
			}
			if err := validateHTTPBlockVersion(beaconCfg, slot, version); err != nil {
				return
			}

			envelope := &cltypes.SignedExecutionPayloadEnvelope{
				Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(beaconCfg, version),
			}
			if err := envelope.DecodeSSZStrict(body, int(version)); err != nil {
				log.Debug("[ForwardBeaconDownloader] HTTP envelope decode failed", "root", common.Hash(root), "err", err)
				return
			}
			if envelope.Message == nil {
				return
			}
			if err := envelope.ValidateForConfig(beaconCfg); err != nil {
				log.Debug("[ForwardBeaconDownloader] HTTP envelope validation failed", "slot", slot, "err", err)
				return
			}
			if envelope.Message.BeaconBlockRoot != common.Hash(root) {
				log.Debug("[ForwardBeaconDownloader] HTTP envelope block root mismatch", "slot", slot, "requested", common.Hash(root), "received", envelope.Message.BeaconBlockRoot)
				return
			}
			results[idx] = envResult{hash: common.Hash(root), envelope: envelope}
		})
	}
	wg.Wait()

	result := fetchEnvelopeHTTPResult{}
	for _, r := range results {
		if r.envelope != nil {
			received[r.hash] = r.envelope
			result.fetched++
		}
	}
	return result
}

// GetHighestProcessedSlot retrieve the highest processed slot we accumulated.
func (f *ForwardBeaconDownloader) GetHighestProcessedSlot() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.highestSlotProcessed
}
