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

package registry

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTimeBasedRateLimiterRefreshesLimitEachWindow(t *testing.T) {
	limit := 2
	callbackCalls := 0
	limiter := newTimeBasedRateLimiter(time.Hour, func() int {
		callbackCalls++
		return limit
	})

	require.True(t, limiter.tryAcquire())
	require.True(t, limiter.tryAcquire())
	require.False(t, limiter.tryAcquire())
	require.Equal(t, 1, callbackCalls)

	limit = 3
	require.False(t, limiter.tryAcquire())
	require.Equal(t, 1, callbackCalls)
	limiter.start = time.Now().Add(-2 * time.Hour)
	require.True(t, limiter.tryAcquire())
	require.True(t, limiter.tryAcquire())
	require.True(t, limiter.tryAcquire())
	require.False(t, limiter.tryAcquire())
	require.Equal(t, 2, callbackCalls)

	limit = 1
	require.False(t, limiter.tryAcquire())
	limiter.start = time.Now().Add(-2 * time.Hour)
	require.True(t, limiter.tryAcquire())
	require.False(t, limiter.tryAcquire())
	require.Equal(t, 3, callbackCalls)
}

func TestTokenBucketRateLimiterSweepKeepsActiveBuckets(t *testing.T) {
	limiter := newTokenBucketRateLimiter(0.001, 1)
	require.True(t, limiter.acquire("a"))
	require.False(t, limiter.acquire("a"))

	limiter.lastSweep = time.Time{}
	require.False(t, limiter.acquire("a"))
	require.Contains(t, limiter.limiter, "a")

	limiter.limiter["a"].lastAccess = time.Now().Add(-4 * time.Minute)
	require.True(t, limiter.acquire("b"))
	require.Contains(t, limiter.limiter, "a")

	limiter.lastSweep = time.Time{}
	require.True(t, limiter.acquire("c"))
	require.NotContains(t, limiter.limiter, "a")
}

func TestPeerTimeBasedRateLimiterKeepsABudgetPerPeer(t *testing.T) {
	now := time.Unix(1000, 0)
	limit, limitCalls := 2, 0
	limiter := newPeerTimeBasedRateLimiter(time.Minute, func() int { limitCalls++; return limit })
	limiter.now = func() time.Time { return now }

	require.True(t, limiter.tryAcquire("a"))
	require.True(t, limiter.tryAcquire("a"))
	require.False(t, limiter.tryAcquire("a"))
	require.True(t, limiter.tryAcquire("b"))
	require.Equal(t, 1, limitCalls, "the limit is read once per window, not once per peer")

	now = now.Add(30 * time.Second)
	require.True(t, limiter.tryAcquire("c"))
	require.False(t, limiter.tryAcquire("a"))

	limit = 3
	now = now.Add(31 * time.Second)
	require.True(t, limiter.tryAcquire("a"), "a peer's window refreshes after the duration")
	require.True(t, limiter.tryAcquire("a"))
	require.True(t, limiter.tryAcquire("a"))
	require.False(t, limiter.tryAcquire("a"))
	require.Equal(t, 2, limitCalls)
	require.NotContains(t, limiter.windows, "b", "expired windows are dropped")
	require.Contains(t, limiter.windows, "c")

	require.True(t, limiter.tryAcquire("c"))
	require.True(t, limiter.tryAcquire("c"))
	require.False(t, limiter.tryAcquire("c"))
	now = now.Add(30 * time.Second)
	require.True(t, limiter.tryAcquire("c"), "a peer's window refreshes after the duration, before the shared one")
	require.Equal(t, 2, limitCalls)
}

func TestPeerTimeBasedRateLimiterConcurrentAcquiresOnOneKey(t *testing.T) {
	const limit = 100
	limiter := newPeerTimeBasedRateLimiter(time.Hour, func() int { return limit })
	var acquired atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 10 {
				if limiter.tryAcquire("a") {
					acquired.Add(1)
				}
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, limit, acquired.Load())
}
