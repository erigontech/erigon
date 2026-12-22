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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setRateLimiterLastRefill(t *testing.T, rl *peerRateLimiter, key peerProtocolKey, lastRefill time.Time) {
	t.Helper()
	bucketI, ok := rl.buckets.Load(key)
	require.True(t, ok)
	bucket := bucketI.(*tokenBucket)
	bucket.mu.Lock()
	bucket.lastRefill = lastRefill
	bucket.mu.Unlock()
}

func TestRateLimiter_AllowRequest(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"
	proto := communication.BeaconBlocksByRangeProtocolV2

	// First 128 single-token requests should be allowed (burst capacity).
	for i := range 128 {
		require.True(t, rl.allowRequest(peer, proto, 1), "request %d should be allowed", i)
	}

	// 129th request should be rejected (burst exhausted).
	require.False(t, rl.allowRequest(peer, proto, 1), "request 129 should be rate-limited")

	// A different peer should still be allowed.
	require.True(t, rl.allowRequest("16Uiu2peer2", proto, 1), "different peer should be allowed")
}

func TestRateLimiter_PingLimit(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"
	proto := communication.PingProtocolV1

	// Ping limit is 2 burst.
	require.True(t, rl.allowRequest(peer, proto, 1))
	require.True(t, rl.allowRequest(peer, proto, 1))
	require.False(t, rl.allowRequest(peer, proto, 1), "3rd ping should be rate-limited")
}

func testRateLimiterRecoversWithoutPunishment(t *testing.T, protocolName string, burst int) {
	t.Helper()
	rl := newPeerRateLimiter()
	peerID := "16Uiu2peer1"
	key := peerProtocolKey{peerID: peerID, protocol: protocolName}

	require.True(t, rl.allowRequest(peerID, protocolName, 1))
	setRateLimiterLastRefill(t, rl, key, time.Now().Add(time.Hour))
	for range burst - 1 {
		require.True(t, rl.allowRequest(peerID, protocolName, 1))
	}
	require.False(t, rl.allowRequest(peerID, protocolName, 1))

	_, punished := rl.punished.Load(key)
	assert.False(t, punished)
	setRateLimiterLastRefill(t, rl, key, time.Now().Add(-time.Second))
	assert.True(t, rl.allowRequest(peerID, protocolName, 1))
}

func TestRateLimiter_StatusRecoversWithoutPunishment(t *testing.T) {
	for _, protocolName := range []string{communication.StatusProtocolV1, communication.StatusProtocolV2} {
		t.Run(protocolName, func(t *testing.T) {
			testRateLimiterRecoversWithoutPunishment(t, protocolName, 5)
		})
	}
}

func TestRateLimiter_GoodbyeRecoversWithoutPunishment(t *testing.T) {
	testRateLimiterRecoversWithoutPunishment(t, communication.GoodbyeProtocolV1, 1)
}

func TestRateLimiter_EnvelopeRebuildDebtRefills(t *testing.T) {
	rl := newPeerRateLimiter()
	now := time.Now()
	rl.now = func() time.Time { return now }
	peerID := "16Uiu2peer1"
	key := peerProtocolKey{peerID: peerID, protocol: envelopeRebuildKey}

	bucket := rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, 2*time.Second, true)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
	setRateLimiterLastRefill(t, rl, key, now.Add(-2*time.Second))
	bucket = rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, 0, false)
}

func TestRateLimiter_EnvelopeRebuildCreditIsCapped(t *testing.T) {
	rl := newPeerRateLimiter()
	now := time.Now()
	rl.now = func() time.Time { return now }
	peerID := "16Uiu2peer1"
	key := peerProtocolKey{peerID: peerID, protocol: envelopeRebuildKey}

	bucket := rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, 0, false)
	setRateLimiterLastRefill(t, rl, key, now.Add(-time.Hour))
	bucket = rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, 1500*time.Millisecond, true)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
}

func TestRateLimiter_EnvelopeRebuildChargeDoesNotRefillSlotTime(t *testing.T) {
	rl := newPeerRateLimiter()
	now := time.Now()
	rl.now = func() time.Time { return now }
	peerID := "16Uiu2peer1"

	for range 3 {
		bucket := rl.tryStartEnvelopeRebuild(peerID)
		require.NotNil(t, bucket)
		now = now.Add(500 * time.Millisecond)
		rl.finishEnvelopeRebuild(bucket, 500*time.Millisecond, true)
	}
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
}

func TestRateLimiter_EnvelopeRebuildInProgressDoesNotRefillCredit(t *testing.T) {
	rl := newPeerRateLimiter()
	now := time.Now()
	rl.now = func() time.Time { return now }
	peerID := "16Uiu2peer1"

	bucket := rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, time.Second, true)
	bucket = rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	now = now.Add(2 * time.Second)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
	rl.finishEnvelopeRebuild(bucket, 2*time.Second, true)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
	now = now.Add(time.Second)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
	now = now.Add(time.Second)
	bucket = rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, bucket)
	rl.finishEnvelopeRebuild(bucket, 0, false)
}

func TestRateLimiter_EnvelopeRebuildFinishUsesAdmittedBucket(t *testing.T) {
	rl := newPeerRateLimiter()
	peerID := "16Uiu2peer1"
	key := peerProtocolKey{peerID: peerID, protocol: envelopeRebuildKey}

	first := rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, first)
	rl.buckets.Delete(key)
	second := rl.tryStartEnvelopeRebuild(peerID)
	require.NotNil(t, second)
	rl.finishEnvelopeRebuild(first, 0, false)
	require.Nil(t, rl.tryStartEnvelopeRebuild(peerID))
	rl.finishEnvelopeRebuild(second, 0, false)
}

func TestRateLimiter_Concurrency(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"

	// Acquire up to the limit.
	for i := range maxConcurrentRequestsPerPeer {
		require.True(t, rl.acquireConcurrency(peer), "acquire %d should succeed", i)
	}

	// One more should fail.
	require.False(t, rl.acquireConcurrency(peer), "should fail at concurrency limit")

	// Release one and try again.
	rl.releaseConcurrency(peer)
	require.True(t, rl.acquireConcurrency(peer), "should succeed after release")
}

func TestRateLimiter_PunishmentBlocksRequests(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"
	proto := communication.PingProtocolV1

	// Exhaust ping tokens to trigger punishment.
	rl.allowRequest(peer, proto, 1)
	rl.allowRequest(peer, proto, 1)
	require.False(t, rl.allowRequest(peer, proto, 1)) // triggers punishment

	// Subsequent requests should also be rejected (punishment in effect).
	require.False(t, rl.allowRequest(peer, proto, 1))

	// Different protocol from the same peer should still work.
	require.True(t, rl.allowRequest(peer, communication.StatusProtocolV1, 1))
}

func TestRateLimiter_UnknownProtocolAllowed(t *testing.T) {
	rl := newPeerRateLimiter()
	// Protocols not in the rate limit map should be allowed (no rate config = no limit).
	for range 1000 {
		require.True(t, rl.allowRequest("peer1", "/unknown/protocol/v1", 1))
	}
}

func TestRateLimiter_PerItemCost(t *testing.T) {
	// The clock does not move, so the bucket does not refill.
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peer := "16Uiu2peer1"
		proto := communication.BeaconBlocksByRangeProtocolV2 // burst = 128

		// A single request consuming 96 tokens should succeed.
		require.True(t, rl.allowRequest(peer, proto, 1))   // wrapper admission: 1 token
		require.True(t, rl.consumeTokens(peer, proto, 95)) // handler: 95 more (96 total)
		// 128 - 96 = 32 tokens remaining.

		key := peerProtocolKey{peerID: peer, protocol: proto}

		// Another request for 96 blocks should fail (only 32 tokens left).
		require.True(t, rl.allowRequest(peer, proto, 1))    // admission: 1 token (31 left)
		require.False(t, rl.consumeTokens(peer, proto, 95)) // 95 > 31, rejected

		// The rejected batch costs only its admission token, so a smaller one still fits.
		require.True(t, rl.allowRequest(peer, proto, 1))
		require.True(t, rl.consumeTokens(peer, proto, 15))

		// Every rejected batch costs an admission token, so a peer that keeps sending them is punished in the end.
		for range 15 {
			require.True(t, rl.allowRequest(peer, proto, 1))
			require.False(t, rl.consumeTokens(peer, proto, 95))
		}
		require.False(t, rl.allowRequest(peer, proto, 1))
		_, punished := rl.punished.Load(key)
		require.True(t, punished)
	})
}

// A punished peer that keeps retrying the largest batch must be served once the bucket has refilled.
func TestRateLimiter_PunishedPeerRecoversWithBatchRequests(t *testing.T) {
	for _, protocolName := range []string{
		communication.BeaconBlocksByRangeProtocolV2,
		communication.BeaconBlocksByRootProtocolV2,
		communication.BeaconBlocksByHeadProtocolV1,
		communication.BlobSidecarByRangeProtocolV1,
		communication.BlobSidecarByRootProtocolV1,
		communication.DataColumnSidecarsByRangeProtocolV1,
		communication.DataColumnSidecarsByRootProtocolV1,
		communication.LightClientUpdatesByRangeProtocolV1,
	} {
		t.Run(protocolName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				peerID := "16Uiu2peer1"
				burst := int(rl.protocolLimits[protocolName].maxTokens)

				require.True(t, rl.allowRequest(peerID, protocolName, burst))
				require.False(t, rl.allowRequest(peerID, protocolName, 1))
				punishedAt := time.Now()

				for !rl.allowRequest(peerID, protocolName, 1) || !rl.consumeTokens(peerID, protocolName, burst-1) {
					require.Less(t, time.Since(punishedAt), punishmentDuration+20*time.Second, "the peer never recovered")
					time.Sleep(time.Second)
				}
				require.GreaterOrEqual(t, time.Since(punishedAt), punishmentDuration)
			})
		})
	}
}

func TestRateLimiter_AdmissionAtPunishmentExpiry(t *testing.T) {
	for protocolName, cfg := range newPeerRateLimiter().protocolLimits {
		if cfg.noPunishment {
			continue
		}
		t.Run(protocolName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				peerID := "16Uiu2peer1"

				require.True(t, rl.allowRequest(peerID, protocolName, int(cfg.maxTokens)))
				require.False(t, rl.allowRequest(peerID, protocolName, 1))
				time.Sleep(punishmentDuration - time.Nanosecond)
				require.False(t, rl.allowRequest(peerID, protocolName, 1))
				time.Sleep(time.Nanosecond)
				require.True(t, rl.allowRequest(peerID, protocolName, 1))
			})
		})
	}
}

// A request admitted before the punishment can try to charge its batch during it. The refused charge must not extend the
// punishment.
func TestRateLimiter_BatchChargeDoesNotExtendPunishment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peerID := "16Uiu2peer1"
		protocolName := communication.BeaconBlocksByRangeProtocolV2

		require.True(t, rl.allowRequest(peerID, protocolName, blockRateBurst))
		require.False(t, rl.allowRequest(peerID, protocolName, 1))
		time.Sleep(punishmentDuration / 2)
		require.False(t, rl.consumeTokens(peerID, protocolName, 31))
		time.Sleep(punishmentDuration / 2)
		require.True(t, rl.allowRequest(peerID, protocolName, 1))
	})
}

func TestRateLimiter_ConsumeTokensNonPositiveCost(t *testing.T) {
	rl := newPeerRateLimiter()
	require.True(t, rl.consumeTokens("peer1", communication.PingProtocolV1, 0))
	require.False(t, rl.consumeTokens("peer1", communication.PingProtocolV1, -5))
}

func TestRateLimiter_PunishmentDrainsBucket(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"
	proto := communication.BeaconBlocksByRangeProtocolV2 // burst = 128, refill = 12.8/s

	// Exhaust tokens to trigger punishment.
	require.True(t, rl.allowRequest(peer, proto, 128))
	require.False(t, rl.allowRequest(peer, proto, 1)) // triggers punishment + drain

	// Verify the bucket was drained and lastRefill was advanced.
	key := peerProtocolKey{peerID: peer, protocol: proto}
	bucketI, ok := rl.buckets.Load(key)
	require.True(t, ok)
	bucket := bucketI.(*tokenBucket)
	bucket.mu.Lock()
	require.Equal(t, float64(0), bucket.tokens, "bucket should be drained to 0")
	require.True(t, bucket.lastRefill.After(time.Now().Add(punishmentDuration-2*time.Second)),
		"lastRefill should be advanced near the punishment expiry")
	bucket.mu.Unlock()

	// Simulate the punishment period elapsing: move lastRefill to just before
	// now (by the grace window), then clear the punishment entry.
	grace := time.Duration(float64(time.Second) / 12.8) // 1/refillRate
	bucket.mu.Lock()
	bucket.lastRefill = time.Now().Add(-grace)
	bucket.mu.Unlock()
	rl.punished.Delete(key)

	// After punishment, only ~1 token from the grace window is available.
	// A single admission succeeds but a large batch does not — the peer
	// cannot burst 128 items immediately like it could without the drain.
	require.True(t, rl.allowRequest(peer, proto, 1))    // ~1 token available
	require.False(t, rl.consumeTokens(peer, proto, 95)) // not enough for a full batch
}

func TestRateLimiter_Cleanup(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"
	proto := communication.PingProtocolV1

	// Exhaust tokens to create bucket + punishment entries.
	rl.allowRequest(peer, proto, 1)
	rl.allowRequest(peer, proto, 1)
	rl.allowRequest(peer, proto, 1) // triggers punishment

	key := peerProtocolKey{peerID: peer, protocol: proto}

	// Verify entries exist.
	_, hasBucket := rl.buckets.Load(key)
	require.True(t, hasBucket)
	_, hasPunishment := rl.punished.Load(key)
	require.True(t, hasPunishment)

	// Run cleanup — bucket and punishment should survive (recently used / not expired).
	rl.cleanup()

	_, hasBucket = rl.buckets.Load(key)
	require.True(t, hasBucket, "recent bucket should survive cleanup")
	_, hasPunishment = rl.punished.Load(key)
	require.True(t, hasPunishment, "unexpired punishment should survive cleanup")

	rl.punished.Store(key, time.Now().Add(-time.Nanosecond))
	rl.cleanup()
	_, hasPunishment = rl.punished.Load(key)
	require.False(t, hasPunishment, "expired punishment should be removed")
}

func TestRateLimiter_ConcurrentCallKeepsNewPunishment(t *testing.T) {
	peerID := "16Uiu2peer1"
	protocolName := communication.PingProtocolV1
	key := peerProtocolKey{peerID: peerID, protocol: protocolName}
	for name, concurrentCall := range map[string]func(*peerRateLimiter){
		"cleanup":   (*peerRateLimiter).cleanup,
		"admission": func(rl *peerRateLimiter) { rl.allowRequest(peerID, protocolName, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				require.True(t, rl.allowRequest(peerID, protocolName, 2))
				require.False(t, rl.allowRequest(peerID, protocolName, 1))

				var stop atomic.Bool
				var wg sync.WaitGroup
				wg.Go(func() {
					for !stop.Load() {
						concurrentCall(rl)
					}
				})
				defer wg.Wait()
				defer stop.Store(true)

				for i := range 100_000 {
					rl.punished.Store(key, time.Now().Add(-time.Nanosecond))
					require.False(t, rl.allowRequest(peerID, protocolName, 1))
					_, punished := rl.punished.Load(key)
					require.True(t, punished, "round %d: the new punishment was removed", i)
				}
			})
		})
	}
}

func TestRateLimiter_ConcurrencyEntryFreedWithLastRelease(t *testing.T) {
	rl := newPeerRateLimiter()
	peer := "16Uiu2peer1"

	require.True(t, rl.acquireConcurrency(peer))
	require.True(t, rl.acquireConcurrency(peer))
	rl.releaseConcurrency(peer)
	require.Equal(t, 1, rl.concurrency[peer])
	rl.releaseConcurrency(peer)
	require.NotContains(t, rl.concurrency, peer)
}
