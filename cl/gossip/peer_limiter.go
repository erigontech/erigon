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
	"maps"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const peerLimiterSweepInterval = 10 * time.Second

// PeerLimiter keeps one token bucket for each key.
type PeerLimiter struct {
	mu        sync.Mutex
	buckets   map[string]*rate.Limiter
	rate      rate.Limit
	burst     int
	now       func() time.Time
	lastSweep time.Time
}

func NewPeerLimiter(ratePerSecond float64, burst int, now func() time.Time) *PeerLimiter {
	return &PeerLimiter{buckets: make(map[string]*rate.Limiter), rate: rate.Limit(ratePerSecond), burst: burst, now: now}
}

// Allow takes one token of key and reports whether there was one.
func (l *PeerLimiter) Allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now() // Under the lock: an older time would move a bucket back and refill it twice.
	if now.Sub(l.lastSweep) > peerLimiterSweepInterval {
		l.lastSweep = now
		// A full bucket is the same as no bucket.
		maps.DeleteFunc(l.buckets, func(_ string, b *rate.Limiter) bool { return b.TokensAt(now) >= float64(l.burst) })
	}
	bucket, ok := l.buckets[key]
	if !ok {
		bucket = rate.NewLimiter(l.rate, l.burst)
		l.buckets[key] = bucket
	}
	return bucket.AllowN(now, 1)
}
