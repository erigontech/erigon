package registry

import (
	"sync"
	"time"
)

type timeBasedRateLimiter struct {
	duration    time.Duration
	start       time.Time
	maxRequests func() int
	limit       int
	counter     int

	mu sync.Mutex
}

func newTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) *timeBasedRateLimiter {
	return &timeBasedRateLimiter{
		duration:    duration,
		maxRequests: maxRequests,
	}
}

// tryAcquire tries to acquire a token from the rate limiter. It returns true if a token was acquired, false otherwise.
func (r *timeBasedRateLimiter) tryAcquire() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if time.Since(r.start) > r.duration {
		r.start = time.Now()
		r.limit = r.maxRequests()
		r.counter = 0
	}

	if r.counter < r.limit {
		r.counter++
		return true
	}

	return false
}

// peerLimiterNow is the clock of new per-peer limiters, so that a test can keep a registered limiter in one window.
var peerLimiterNow = time.Now

// peerTimeBasedRateLimiter gives every key its own counter. All keys share one window and one limit, read once per
// window.
type peerTimeBasedRateLimiter struct {
	mu          sync.Mutex
	duration    time.Duration
	maxRequests func() int
	start       time.Time
	limit       int
	counters    map[string]int
	now         func() time.Time
}

func newPeerTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) *peerTimeBasedRateLimiter {
	return &peerTimeBasedRateLimiter{
		duration:    duration,
		maxRequests: maxRequests,
		counters:    make(map[string]int),
		now:         peerLimiterNow,
	}
}

func (r *peerTimeBasedRateLimiter) tryAcquire(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if now.Sub(r.start) > r.duration {
		r.start = now
		r.limit = r.maxRequests()
		r.counters = make(map[string]int)
	}

	if r.counters[key] >= r.limit {
		return false
	}
	r.counters[key]++
	return true
}
