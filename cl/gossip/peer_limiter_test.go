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

package gossip

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPeerLimiterKeepsABudgetPerKey(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	l := NewPeerLimiter(2, 4, func() time.Time { return now })
	allowed := func(key string) (n int) {
		for range 10 {
			if l.Allow(key) {
				n++
			}
		}
		return n
	}
	require.Equal(t, 4, allowed("a"))
	require.Equal(t, 4, allowed("b"))

	now = now.Add(500*time.Millisecond - 1)
	require.Equal(t, 0, allowed("a"))
	now = now.Add(1)
	require.Equal(t, 1, allowed("a"))

	now = now.Add(time.Hour)
	require.Equal(t, 4, allowed("a"), "an idle key saves up no more than the burst")
}

func TestPeerLimiterSweepsOnlyFullBuckets(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	l := NewPeerLimiter(0.05, 1, func() time.Time { return now }) // one token in 20 s
	require.True(t, l.Allow("a"))

	now = now.Add(11 * time.Second)
	require.True(t, l.Allow("b"))
	require.Contains(t, l.buckets, "a")
	require.False(t, l.Allow("a"), "a sweep gave new budget to a used bucket")

	now = now.Add(11 * time.Second)
	require.True(t, l.Allow("c"))
	require.NotContains(t, l.buckets, "a")
	require.Contains(t, l.buckets, "b")

	now = now.Add(peerLimiterSweepInterval)
	require.False(t, l.Allow("c"))
	require.Contains(t, l.buckets, "b", "swept again within the interval")
}

func TestPeerLimiterConcurrentCallsOnOneKey(t *testing.T) {
	t.Parallel()
	const burst, perSecond = 4, 500
	start := time.Unix(1000, 0)
	now := start
	l := NewPeerLimiter(perSecond, burst, func() time.Time {
		now = now.Add(time.Millisecond)
		return now
	})
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 1000 {
				if l.Allow("a") {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, allowed.Load(), int64(burst+perSecond*now.Sub(start).Seconds()))
}
