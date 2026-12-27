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

package handlers

import (
	"context"
	"math"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/common"
)

// peerProtocolKey uniquely identifies a (peer, protocol) pair for rate limiting.
type peerProtocolKey struct {
	peerID   string
	protocol string
}

// tokenBucket implements a simple token bucket rate limiter.
type tokenBucket struct {
	mu         sync.Mutex
	tokens     float64
	maxTokens  float64
	refillRate float64 // tokens per second
	lastRefill time.Time
	inUse      bool
}

func newTokenBucket(maxTokens float64, refillRate float64, now time.Time) *tokenBucket {
	return &tokenBucket{
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		refillRate: refillRate,
		lastRefill: now,
	}
}

func (tb *tokenBucket) tryConsume(n int, now time.Time) (wait time.Duration) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill(now)

	cost := float64(n)
	if missing := min(cost, tb.maxTokens) - tb.tokens; missing > 0 {
		return time.Duration(math.Ceil(missing / tb.refillRate * float64(time.Second)))
	}
	tb.tokens -= cost
	return 0
}

func (tb *tokenBucket) refill(now time.Time) {
	elapsed := now.Sub(tb.lastRefill).Seconds()
	if elapsed > 0 {
		tb.tokens += elapsed * tb.refillRate
		if tb.tokens > tb.maxTokens {
			tb.tokens = tb.maxTokens
		}
		tb.lastRefill = now
	}
}

func (tb *tokenBucket) tryStartRebuild(now time.Time) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.inUse {
		return false
	}
	tb.refill(now)
	if tb.tokens < 0 {
		return false
	}
	tb.inUse = true
	return true
}

func (tb *tokenBucket) finishRebuild(now time.Time, held float64, charge bool) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if charge {
		tb.tokens -= held
		tb.lastRefill = now
	}
	tb.inUse = false
}

// protocolRateConfig defines the rate limit for a protocol.
type protocolRateConfig struct {
	maxTokens  float64 // burst capacity
	refillRate float64 // tokens per second
}

const maxConcurrentRequests = 2

const maxStreamsPerProtocol = 2 * maxConcurrentRequests

const maxRunningRequestsPerPeer = 5

const maxRateLimitWait = 4 * time.Second

// cleanupInterval is how often the background goroutine sweeps stale entries.
const cleanupInterval = 5 * time.Minute

// bucketIdleExpiry is how long a token bucket must be unused before it is evicted.
const bucketIdleExpiry = 10 * time.Minute

type peerRateLimiter struct {
	// protocolLimits maps protocol name -> rate config
	protocolLimits map[string]protocolRateConfig

	// buckets maps (peerID, protocol) -> token bucket
	buckets sync.Map // map[peerProtocolKey]*tokenBucket

	concurrencyMu sync.Mutex
	concurrency   map[peerProtocolKey]int // an idle peer has no entry

	peers map[string]*openStreams

	now func() time.Time
}

type openStreams struct {
	count   int
	running *semaphore.Weighted
}

const envelopeRebuildKey = "envelope_rebuild"

// blockRateBurst is the token bucket capacity of the block protocols.
const blockRateBurst = 256

func newPeerRateLimiter() *peerRateLimiter {
	rl := &peerRateLimiter{
		protocolLimits: make(map[string]protocolRateConfig),
		concurrency:    make(map[peerProtocolKey]int),
		peers:          make(map[string]*openStreams),
		now:            time.Now,
	}

	// Rate limits aligned with other consensus clients.
	// Format: maxTokens (burst), refillRate (tokens/second)
	blockRate := protocolRateConfig{maxTokens: blockRateBurst, refillRate: 12.8} // 128 per 10s
	blobRate := protocolRateConfig{maxTokens: 72, refillRate: 7.2}               // 72 per 10s
	dataColRate := protocolRateConfig{maxTokens: 16384, refillRate: 1638.4}      // 16384 per 10s (proportional to blockRate × NumberOfColumns)
	lcRate := protocolRateConfig{maxTokens: 128, refillRate: 12.8}               // 128 per 10s
	pingRate := protocolRateConfig{maxTokens: 2, refillRate: 0.6}
	goodbyeRate := protocolRateConfig{maxTokens: 1, refillRate: 1} // 1 per second
	statusRate := protocolRateConfig{maxTokens: 5, refillRate: 1}  // 5 burst, 1 per second
	metadataRate := protocolRateConfig{maxTokens: 2, refillRate: 0.6}
	envelopeRate := protocolRateConfig{maxTokens: 256, refillRate: 12.8} // 128 per 10s

	rl.protocolLimits[communication.BeaconBlocksByRangeProtocolV2] = blockRate
	rl.protocolLimits[communication.BeaconBlocksByRootProtocolV2] = blockRate
	rl.protocolLimits[communication.BeaconBlocksByHeadProtocolV1] = blockRate
	rl.protocolLimits[communication.BlobSidecarByRangeProtocolV1] = blobRate
	rl.protocolLimits[communication.BlobSidecarByRootProtocolV1] = blobRate
	rl.protocolLimits[communication.DataColumnSidecarsByRangeProtocolV1] = dataColRate
	rl.protocolLimits[communication.DataColumnSidecarsByRootProtocolV1] = dataColRate
	rl.protocolLimits[communication.ExecutionPayloadEnvelopesByRangeProtocolV1] = envelopeRate
	rl.protocolLimits[communication.ExecutionPayloadEnvelopesByRootProtocolV1] = envelopeRate
	rl.protocolLimits[communication.PingProtocolV1] = pingRate
	rl.protocolLimits[communication.GoodbyeProtocolV1] = goodbyeRate
	rl.protocolLimits[communication.StatusProtocolV1] = statusRate
	rl.protocolLimits[communication.StatusProtocolV2] = statusRate
	rl.protocolLimits[communication.MetadataProtocolV1] = metadataRate
	rl.protocolLimits[communication.MetadataProtocolV2] = metadataRate
	rl.protocolLimits[communication.MetadataProtocolV3] = metadataRate
	rl.protocolLimits[communication.MetadataProtocolV4] = metadataRate
	rl.protocolLimits[communication.LightClientOptimisticUpdateProtocolV1] = lcRate
	rl.protocolLimits[communication.LightClientFinalityUpdateProtocolV1] = lcRate
	rl.protocolLimits[communication.LightClientBootstrapProtocolV1] = lcRate
	rl.protocolLimits[communication.LightClientUpdatesByRangeProtocolV1] = lcRate
	return rl
}

func (rl *peerRateLimiter) envelopeRebuildBucket(peerID string) *tokenBucket {
	key := peerProtocolKey{peerID: peerID, protocol: envelopeRebuildKey}
	if bucket, ok := rl.buckets.Load(key); ok {
		return bucket.(*tokenBucket)
	}
	newBucket := newTokenBucket(1, 1, rl.now()) // One second of credit per second bounds sustained slot use to half.
	bucket, _ := rl.buckets.LoadOrStore(key, newBucket)
	return bucket.(*tokenBucket)
}

func (rl *peerRateLimiter) tryStartEnvelopeRebuild(peerID string) *tokenBucket {
	bucket := rl.envelopeRebuildBucket(peerID)
	if !bucket.tryStartRebuild(rl.now()) {
		return nil
	}
	return bucket
}

func (rl *peerRateLimiter) finishEnvelopeRebuild(bucket *tokenBucket, elapsed time.Duration, charge bool) {
	bucket.finishRebuild(rl.now(), elapsed.Seconds(), charge)
}

func (rl *peerRateLimiter) consumeTokens(peerID string, protocol string, cost int) (wait time.Duration) {
	if cost <= 0 {
		return 0
	}
	key := peerProtocolKey{peerID: peerID, protocol: protocol}
	cfg, hasCfg := rl.protocolLimits[protocol]
	if !hasCfg {
		return 0
	}
	now := rl.now()
	bucketI, ok := rl.buckets.Load(key)
	if !ok {
		bucketI, _ = rl.buckets.LoadOrStore(key, newTokenBucket(cfg.maxTokens, cfg.refillRate, now))
	}
	bucket := bucketI.(*tokenBucket)
	return bucket.tryConsume(cost, now)
}

func (rl *peerRateLimiter) waitForTokens(ctx context.Context, peerID string, protocol string, cost int, deadline time.Time) (waited time.Duration, paid bool) {
	for {
		wait := rl.consumeTokens(peerID, protocol, cost)
		if wait == 0 {
			return waited, true
		}
		wait = min(wait, time.Until(deadline))
		if wait <= 0 || common.Sleep(ctx, wait) != nil {
			return waited, false
		}
		waited += wait
	}
}

func (rl *peerRateLimiter) startRequest(ctx context.Context, peerID string, deadline time.Time) (running *semaphore.Weighted, waited time.Duration) {
	rl.concurrencyMu.Lock()
	running = rl.peers[peerID].running
	rl.concurrencyMu.Unlock()
	if running.TryAcquire(1) {
		return running, 0
	}
	start := time.Now()
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if running.Acquire(ctx, 1) != nil {
		running = nil
	}
	return running, time.Since(start)
}

func (rl *peerRateLimiter) acquireConcurrency(peerID string, protocol string) bool {
	key := peerProtocolKey{peerID: peerID, protocol: protocol}
	rl.concurrencyMu.Lock()
	defer rl.concurrencyMu.Unlock()
	if rl.concurrency[key] >= maxStreamsPerProtocol {
		return false
	}
	rl.concurrency[key]++
	peer := rl.peers[peerID]
	if peer == nil {
		peer = &openStreams{running: semaphore.NewWeighted(maxRunningRequestsPerPeer)}
		rl.peers[peerID] = peer
	}
	peer.count++
	return true
}

func (rl *peerRateLimiter) releaseConcurrency(peerID string, protocol string) {
	key := peerProtocolKey{peerID: peerID, protocol: protocol}
	rl.concurrencyMu.Lock()
	defer rl.concurrencyMu.Unlock()
	rl.concurrency[key]--
	if rl.concurrency[key] == 0 {
		delete(rl.concurrency, key)
	}
	peer := rl.peers[peerID]
	peer.count--
	if peer.count == 0 {
		delete(rl.peers, peerID)
	}
}

// startCleanup runs a background goroutine that periodically evicts stale
// entries from the sync.Maps to prevent unbounded memory growth as peers
// connect and disconnect over time.
func (rl *peerRateLimiter) startCleanup(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(cleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				rl.cleanup()
			}
		}
	}()
}

func (rl *peerRateLimiter) cleanup() {
	now := rl.now()

	// Remove idle token buckets (not accessed within bucketIdleExpiry).
	rl.buckets.Range(func(key, value any) bool {
		bucket := value.(*tokenBucket)
		bucket.mu.Lock()
		idle := now.Sub(bucket.lastRefill) > bucketIdleExpiry
		bucket.mu.Unlock()
		if idle {
			rl.buckets.Delete(key)
		}
		return true
	})
}
