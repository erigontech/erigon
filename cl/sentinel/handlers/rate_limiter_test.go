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
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/sentinel/communication"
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

func setBucketTokens(t *testing.T, rl *peerRateLimiter, key peerProtocolKey, tokens float64) {
	t.Helper()
	bucketI, ok := rl.buckets.Load(key)
	require.True(t, ok)
	bucket := bucketI.(*tokenBucket)
	bucket.mu.Lock()
	bucket.tokens = tokens
	bucket.lastRefill = rl.now()
	bucket.mu.Unlock()
}

func TestRateLimiter_BurstPerPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peer := "16Uiu2peer1"
		proto := communication.BeaconBlocksByRangeProtocolV2

		for i := range blockRateBurst {
			require.Zero(t, rl.consumeTokens(peer, proto, 1), "request %d should be served at once", i)
		}

		require.Equal(t, time.Second*10/128, rl.consumeTokens(peer, proto, 1), "a request over the burst should wait")
		require.Zero(t, rl.consumeTokens("16Uiu2peer2", proto, 1), "different peer should be served at once")
	})
}

func TestRateLimiter_PingLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peer := "16Uiu2peer1"
		proto := communication.PingProtocolV1

		require.Zero(t, rl.consumeTokens(peer, proto, 1))
		require.Zero(t, rl.consumeTokens(peer, proto, 1))
		require.InDelta(t, 5*time.Second/3, rl.consumeTokens(peer, proto, 1), float64(time.Microsecond), "3rd ping should wait")
	})
}

func TestRateLimiter_EmptyBucketPaysConcurrentRequestsWithinTheWait(t *testing.T) {
	for protocolName, cfg := range newPeerRateLimiter().protocolLimits {
		t.Run(protocolName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				peerID := "16Uiu2peer1"
				require.Zero(t, rl.consumeTokens(peerID, protocolName, int(cfg.maxTokens)))
				refill := time.Duration(float64(time.Second) / cfg.refillRate)

				type result struct {
					waited time.Duration
					paid   bool
				}
				start := time.Now()
				results := make(chan result, maxConcurrentRequests)
				for range maxConcurrentRequests {
					go func() {
						waited, paid := rl.waitForTokens(t.Context(), peerID, protocolName, 1, start.Add(maxRateLimitWait-100*time.Millisecond))
						results <- result{waited, paid}
					}()
				}

				for i := range maxConcurrentRequests {
					got := <-results
					require.True(t, got.paid, "stream %d", i)
					require.Equal(t, time.Since(start), got.waited)
					require.InDelta(t, time.Duration(i+1)*refill, got.waited, float64(time.Microsecond))
				}
			})
		})
	}
}

func TestRateLimiter_TwoFullRequestsInARowArePaidAtOnce(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for protocolName, items := range map[string]int{
		communication.BeaconBlocksByRangeProtocolV2:              MaxRequestsBlocks,
		communication.BeaconBlocksByRootProtocolV2:               MaxRequestsBlocks,
		communication.BeaconBlocksByHeadProtocolV1:               int(cfg.MaxRequestBlocksDeneb),
		communication.ExecutionPayloadEnvelopesByRangeProtocolV1: int(cfg.MaxRequestPayloadsLimit()),
		communication.ExecutionPayloadEnvelopesByRootProtocolV1:  int(cfg.MaxRequestPayloadsLimit()),
	} {
		t.Run(protocolName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				for i := range 2 {
					require.Zero(t, rl.consumeTokens("16Uiu2peer1", protocolName, 1), "admission of request %d", i)
					require.Zero(t, rl.consumeTokens("16Uiu2peer1", protocolName, items-1), "items of request %d", i)
				}
			})
		})
	}
}

func TestRateLimiter_RetriesPayTheLargestResponse(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for protocolName, tc := range map[string]struct {
		items int
		want  time.Duration
	}{
		communication.BeaconBlocksByRangeProtocolV2:              {MaxRequestsBlocks, 7578125 * time.Microsecond},
		communication.BeaconBlocksByRootProtocolV2:               {MaxRequestsBlocks, 7578125 * time.Microsecond},
		communication.BeaconBlocksByHeadProtocolV1:               {int(cfg.MaxRequestBlocksDeneb), 10156250 * time.Microsecond},
		communication.BlobSidecarByRangeProtocolV1:               {maxBlobsThroughputPerRequest, 10277778 * time.Microsecond},
		communication.BlobSidecarByRootProtocolV1:                {maxBlobsThroughputPerRequest, 10277778 * time.Microsecond},
		communication.DataColumnSidecarsByRangeProtocolV1:        {int(cfg.MaxRequestDataColumnSidecars), 10001221 * time.Microsecond},
		communication.DataColumnSidecarsByRootProtocolV1:         {int(cfg.MaxRequestDataColumnSidecars), 10001221 * time.Microsecond},
		communication.LightClientUpdatesByRangeProtocolV1:        {maxLightClientsPerRequest, 7890625 * time.Microsecond},
		communication.ExecutionPayloadEnvelopesByRangeProtocolV1: {int(cfg.MaxRequestPayloadsLimit()), 10156250 * time.Microsecond},
		communication.ExecutionPayloadEnvelopesByRootProtocolV1:  {int(cfg.MaxRequestPayloadsLimit()), 10156250 * time.Microsecond},
	} {
		t.Run(protocolName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newPeerRateLimiter()
				peerID := "16Uiu2peer1"
				require.Zero(t, rl.consumeTokens(peerID, protocolName, int(rl.protocolLimits[protocolName].maxTokens)))

				start := time.Now()
				for paid := false; !paid; {
					deadline := time.Now().Add(maxRateLimitWait)
					_, admitted := rl.waitForTokens(t.Context(), peerID, protocolName, 1, deadline)
					require.True(t, admitted)
					_, paid = rl.waitForTokens(t.Context(), peerID, protocolName, tc.items-1, deadline)
				}
				require.InDelta(t, tc.want, time.Since(start), float64(time.Microsecond))
			})
		})
	}
}

func TestRateLimiter_CostAboveTheCapacityIsPaidFromAFullBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peerID := "16Uiu2peer1"
		protocolName := communication.BeaconBlocksByHeadProtocolV1

		waited, paid := rl.waitForTokens(t.Context(), peerID, protocolName, 2*blockRateBurst, time.Now())

		require.True(t, paid)
		require.Zero(t, waited)
		require.Equal(t, 20*time.Second+time.Second*10/128, rl.consumeTokens(peerID, protocolName, 1), "the excess must be paid back before the next request")
	})
}

func TestRateLimiter_WaitEndsWithTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peerID := "16Uiu2peer1"
		require.Zero(t, rl.consumeTokens(peerID, communication.PingProtocolV1, 2))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		start := time.Now()
		_, paid := rl.waitForTokens(ctx, peerID, communication.PingProtocolV1, 1, start.Add(maxRateLimitWait))

		require.False(t, paid)
		require.Equal(t, time.Second, time.Since(start))
	})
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
	proto := communication.BeaconBlocksByRangeProtocolV2

	// Acquire up to the limit.
	for i := range maxStreamsPerProtocol {
		require.True(t, rl.acquireConcurrency(peer, proto), "acquire %d should succeed", i)
	}

	// One more should fail.
	require.False(t, rl.acquireConcurrency(peer, proto), "should fail at concurrency limit")
	require.True(t, rl.acquireConcurrency(peer, communication.BeaconBlocksByRootProtocolV2), "another protocol has its own limit")
	require.True(t, rl.acquireConcurrency("16Uiu2peer2", proto), "another peer has its own limit")

	// Release one and try again.
	rl.releaseConcurrency(peer, proto)
	require.True(t, rl.acquireConcurrency(peer, proto), "should succeed after release")
}

func TestRateLimiter_UnknownProtocolAllowed(t *testing.T) {
	rl := newPeerRateLimiter()
	// Protocols not in the rate limit map should be allowed (no rate config = no limit).
	for range 1000 {
		require.Zero(t, rl.consumeTokens("peer1", "/unknown/protocol/v1", 1))
	}
}

func TestRateLimiter_PerItemCost(t *testing.T) {
	// The clock does not move, so the bucket does not refill.
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		peer := "16Uiu2peer1"
		proto := communication.BeaconBlocksByRangeProtocolV2
		require.Zero(t, rl.consumeTokens(peer, proto, blockRateBurst-128))

		// A single request consuming 96 tokens should succeed.
		require.Zero(t, rl.consumeTokens(peer, proto, 1))  // wrapper admission: 1 token
		require.Zero(t, rl.consumeTokens(peer, proto, 95)) // handler: 95 more (96 total)
		// 128 - 96 = 32 tokens remaining.

		require.Zero(t, rl.consumeTokens(peer, proto, 1)) // admission: 1 token (31 left)
		require.Equal(t, 5*time.Second, rl.consumeTokens(peer, proto, 31+64))

		require.Zero(t, rl.consumeTokens(peer, proto, 31), "a batch that has to wait must not be charged")
	})
}

func TestRateLimiter_NonPositiveCostKeepsTheBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		require.Zero(t, rl.consumeTokens("peer1", communication.PingProtocolV1, 2))
		require.Zero(t, rl.consumeTokens("peer1", communication.PingProtocolV1, 0))
		require.Zero(t, rl.consumeTokens("peer1", communication.PingProtocolV1, -5))
		require.InDelta(t, 5*time.Second/3, rl.consumeTokens("peer1", communication.PingProtocolV1, 1), float64(time.Microsecond))
	})
}

func TestRateLimiter_Cleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := newPeerRateLimiter()
		key := peerProtocolKey{peerID: "16Uiu2peer1", protocol: communication.PingProtocolV1}
		require.Zero(t, rl.consumeTokens(key.peerID, key.protocol, 1))

		time.Sleep(bucketIdleExpiry)
		rl.cleanup()
		_, hasBucket := rl.buckets.Load(key)
		require.True(t, hasBucket, "recent bucket should survive cleanup")

		time.Sleep(time.Nanosecond)
		rl.cleanup()
		_, hasBucket = rl.buckets.Load(key)
		require.False(t, hasBucket, "idle bucket should be removed")
	})
}

func TestRateLimiter_PeerKeepsItsSlotsWhileAStreamIsOpen(t *testing.T) {
	rl := newPeerRateLimiter()
	const peer = "16Uiu2peer1"
	require.True(t, rl.acquireConcurrency(peer, communication.BeaconBlocksByRangeProtocolV2))
	for range maxRunningRequestsPerPeer {
		running, waited := rl.startRequest(t.Context(), peer, time.Now())
		require.NotNil(t, running)
		require.Zero(t, waited)
	}

	require.True(t, rl.acquireConcurrency(peer, communication.BeaconBlocksByRootProtocolV2))
	rl.releaseConcurrency(peer, communication.BeaconBlocksByRootProtocolV2)
	rl.cleanup()
	running, _ := rl.startRequest(t.Context(), peer, time.Now())
	require.Nil(t, running, "all slots of the peer are in use")

	rl.releaseConcurrency(peer, communication.BeaconBlocksByRangeProtocolV2)
	require.Empty(t, rl.peers)
}

func TestRateLimiter_ConcurrencyEntryFreedWithLastRelease(t *testing.T) {
	rl := newPeerRateLimiter()
	key := peerProtocolKey{peerID: "16Uiu2peer1", protocol: communication.PingProtocolV1}

	require.True(t, rl.acquireConcurrency(key.peerID, key.protocol))
	require.True(t, rl.acquireConcurrency(key.peerID, key.protocol))
	rl.releaseConcurrency(key.peerID, key.protocol)
	require.Equal(t, 1, rl.concurrency[key])
	rl.releaseConcurrency(key.peerID, key.protocol)
	require.NotContains(t, rl.concurrency, key)
}
