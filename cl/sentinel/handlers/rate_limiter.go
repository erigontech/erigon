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

	"github.com/erigontech/erigon/cl/sentinel/communication"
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

func newTokenBucket(maxTokens float64, refillRate float64) *tokenBucket {
	return &tokenBucket{
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		refillRate: refillRate,
		lastRefill: time.Now(),
	}
}

// tryConsume attempts to consume n tokens. Returns true if allowed.
func (tb *tokenBucket) tryConsume(n int) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill(time.Now())

	cost := float64(n)
	if tb.tokens >= cost {
		tb.tokens -= cost
		return true
	}
	return false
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
	// If elapsed <= 0, lastRefill is in the future (set by punishment). No
	// tokens are refilled and lastRefill stays advanced until real time
	// catches up, preventing burst regeneration during punishment.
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
	// noPunishment is for messages peers send on every connection: an
	// exhausted bucket must recover at refillRate, not lock the peer out.
	noPunishment bool
}

// maxConcurrentRequestsPerPeer is the maximum number of concurrent in-flight
// requests a single peer can have across all protocols.
const maxConcurrentRequestsPerPeer = 5

// punishmentDuration is how long a peer is blocked after exceeding the rate limit.
const punishmentDuration = 30 * time.Second

// cleanupInterval is how often the background goroutine sweeps stale entries.
const cleanupInterval = 5 * time.Minute

// bucketIdleExpiry is how long a token bucket must be unused before it is evicted.
const bucketIdleExpiry = 10 * time.Minute

// peerRateLimiter enforces per-peer, per-protocol rate limits and per-peer
// concurrent stream caps on incoming ReqResp handlers.
type peerRateLimiter struct {
	// protocolLimits maps protocol name -> rate config
	protocolLimits map[string]protocolRateConfig

	// buckets maps (peerID, protocol) -> token bucket
	buckets sync.Map // map[peerProtocolKey]*tokenBucket

	// concurrency maps peerID -> current in-flight request count
	concurrencyMu sync.Mutex
	concurrency   map[string]int // an idle peer has no entry

	// punished maps (peerID, protocol) -> punishment expiry time
	punished sync.Map // map[peerProtocolKey]time.Time

	now func() time.Time
}

const envelopeRebuildKey = "envelope_rebuild"

// blockRateBurst is the token bucket capacity of the block protocols.
const blockRateBurst = 128

func newPeerRateLimiter() *peerRateLimiter {
	rl := &peerRateLimiter{
		protocolLimits: make(map[string]protocolRateConfig),
		concurrency:    make(map[string]int),
		now:            time.Now,
	}

	// Rate limits aligned with other consensus clients.
	// Format: maxTokens (burst), refillRate (tokens/second)
	blockRate := protocolRateConfig{maxTokens: blockRateBurst, refillRate: 12.8}       // 128 per 10s
	blobRate := protocolRateConfig{maxTokens: 72, refillRate: 7.2}                     // 72 per 10s
	dataColRate := protocolRateConfig{maxTokens: 16384, refillRate: 1638.4}            // 16384 per 10s (proportional to blockRate × NumberOfColumns)
	lcRate := protocolRateConfig{maxTokens: 128, refillRate: 12.8}                     // 128 per 10s
	pingRate := protocolRateConfig{maxTokens: 2, refillRate: 0.2}                      // 2 per 10s
	goodbyeRate := protocolRateConfig{maxTokens: 1, refillRate: 1, noPunishment: true} // 1 per second
	statusRate := protocolRateConfig{maxTokens: 5, refillRate: 1, noPunishment: true}  // 5 burst, 1 per second
	metadataRate := protocolRateConfig{maxTokens: 2, refillRate: 0.2}                  // 2 per 10s

	// A rebuild limit can cut an admitted response short, so the retry must wait for refill instead of being punished.
	envelopeRate := protocolRateConfig{maxTokens: 128, refillRate: 12.8, noPunishment: true} // 128 per 10s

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
	newBucket := newTokenBucket(1, 1) // One second of credit per second bounds sustained slot use to half.
	newBucket.lastRefill = rl.now()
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

// allowRequest checks whether a request from peerID on the given protocol should be allowed.
// cost is the number of tokens to consume (typically 1 for the initial admission check).
// Returns true if the request is allowed, false if it should be rejected. Running out of tokens punishes the peer, unless
// noPunishment is set. A request during a punishment is rejected without extending it.
func (rl *peerRateLimiter) allowRequest(peerID string, protocol string, cost int) bool {
	key := peerProtocolKey{peerID: peerID, protocol: protocol}

	// Check punishment first.
	if expiry, ok := rl.punished.Load(key); ok && time.Now().Before(expiry.(time.Time)) {
		return false
	}

	if rl.consumeTokens(peerID, protocol, cost) {
		return true
	}
	if cfg := rl.protocolLimits[protocol]; !cfg.noPunishment {
		rl.punish(key, cfg)
	}
	return false
}

func (rl *peerRateLimiter) punish(key peerProtocolKey, cfg protocolRateConfig) {
	// Drain the bucket and suppress refill during punishment. Advance
	// lastRefill so only tokens accumulated *after* the punishment
	// expires are available. We leave a small grace window (enough for
	// 1 token) so the peer's first admission check can succeed rather
	// than triggering an infinite punishment loop.
	if bucketI, ok := rl.buckets.Load(key); ok {
		bucket := bucketI.(*tokenBucket)
		grace := time.Duration(math.Ceil(float64(time.Second) / cfg.refillRate))
		bucket.mu.Lock()
		bucket.tokens = 0
		bucket.lastRefill = time.Now().Add(punishmentDuration - grace)
		bucket.mu.Unlock()
	}
	rl.punished.Store(key, time.Now().Add(punishmentDuration))
}

// consumeTokens charges cost tokens for the given peer and protocol.
// If there are too few tokens, it returns false and charges nothing. It does not punish the peer:
// a batch can cost more than a recovering bucket holds, so punishing here would never let the peer recover.
// Zero costs succeed and negative costs are rejected.
func (rl *peerRateLimiter) consumeTokens(peerID string, protocol string, cost int) bool {
	// Negative costs may be caused by overflow and must never bypass charging.
	if cost <= 0 {
		return cost == 0
	}
	key := peerProtocolKey{peerID: peerID, protocol: protocol}
	cfg, hasCfg := rl.protocolLimits[protocol]
	if !hasCfg {
		return true
	}
	bucketI, ok := rl.buckets.Load(key)
	if !ok {
		bucketI, _ = rl.buckets.LoadOrStore(key, newTokenBucket(cfg.maxTokens, cfg.refillRate))
	}
	bucket := bucketI.(*tokenBucket)
	return bucket.tryConsume(cost)
}

// acquireConcurrency tries to increment the in-flight count for a peer.
// Returns true if the request is allowed (under the concurrency cap).
func (rl *peerRateLimiter) acquireConcurrency(peerID string) bool {
	rl.concurrencyMu.Lock()
	defer rl.concurrencyMu.Unlock()
	if rl.concurrency[peerID] >= maxConcurrentRequestsPerPeer {
		return false
	}
	rl.concurrency[peerID]++
	return true
}

// releaseConcurrency decrements the in-flight count for a peer.
func (rl *peerRateLimiter) releaseConcurrency(peerID string) {
	rl.concurrencyMu.Lock()
	defer rl.concurrencyMu.Unlock()
	if rl.concurrency[peerID] <= 1 {
		delete(rl.concurrency, peerID)
		return
	}
	rl.concurrency[peerID]--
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
	now := time.Now()

	// Remove expired punishments.
	rl.punished.Range(func(key, value any) bool {
		if now.After(value.(time.Time)) {
			rl.punished.CompareAndDelete(key, value)
		}
		return true
	})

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
