package registry

import (
	"maps"
	"sync"
	"time"

	"golang.org/x/time/rate"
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

// peerTimeBasedRateLimiter gives every key its own window. All keys share one limit, read once per window.
type peerTimeBasedRateLimiter struct {
	mu          sync.Mutex
	duration    time.Duration
	maxRequests func() int
	start       time.Time
	limit       int
	windows     map[string]*peerWindow
	now         func() time.Time
}

type peerWindow struct {
	start   time.Time
	counter int
}

func newPeerTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) *peerTimeBasedRateLimiter {
	return &peerTimeBasedRateLimiter{
		duration:    duration,
		maxRequests: maxRequests,
		windows:     make(map[string]*peerWindow),
		now:         time.Now,
	}
}

func (r *peerTimeBasedRateLimiter) tryAcquire(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if now.Sub(r.start) > r.duration {
		r.start = now
		r.limit = r.maxRequests()
		maps.DeleteFunc(r.windows, func(_ string, w *peerWindow) bool { return now.Sub(w.start) > r.duration })
	}

	w, ok := r.windows[key]
	if !ok || now.Sub(w.start) > r.duration {
		w = &peerWindow{start: now}
		r.windows[key] = w
	}
	if w.counter >= r.limit {
		return false
	}
	w.counter++
	return true
}

type tokenBucketLimiter struct {
	limiter    *rate.Limiter
	lastAccess time.Time
}

type tokenBucketRateLimiter struct {
	limiter   map[string]*tokenBucketLimiter
	mu        sync.Mutex
	rate      rate.Limit
	burst     int
	lastSweep time.Time
	now       func() time.Time
}

func newTokenBucketRateLimiter(ratePerSecond float64, burst int) *tokenBucketRateLimiter {
	return &tokenBucketRateLimiter{
		limiter: make(map[string]*tokenBucketLimiter),
		rate:    rate.Limit(ratePerSecond),
		burst:   burst,
		now:     time.Now,
	}
}

func (r *tokenBucketRateLimiter) acquire(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if now.Sub(r.lastSweep) > 10*time.Second {
		r.lastSweep = now
		maps.DeleteFunc(r.limiter, func(_ string, l *tokenBucketLimiter) bool {
			return now.Sub(l.lastAccess) > 3*time.Minute
		})
	}

	limiter, ok := r.limiter[key]
	if !ok {
		limiter = &tokenBucketLimiter{limiter: rate.NewLimiter(r.rate, r.burst)}
		r.limiter[key] = limiter
	}

	limiter.lastAccess = now
	return limiter.limiter.AllowN(now, 1)
}
