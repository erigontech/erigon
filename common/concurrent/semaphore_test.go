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

package concurrent

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSemaphoreTryAcquireIsBounded(t *testing.T) {
	s := NewSemaphore(2)
	require.True(t, s.TryAcquire())
	require.True(t, s.TryAcquire())
	require.False(t, s.TryAcquire())
	s.Release()
	require.True(t, s.TryAcquire())
}

func TestSemaphoreAcquireWaitsForRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		acquired := make(chan struct{})
		go func() {
			assert.NoError(t, s.Acquire(context.Background()))
			close(acquired)
		}()
		synctest.Wait()
		select {
		case <-acquired:
			t.Fatal("Acquire returned while no permit was free")
		default:
		}
		s.Release()
		synctest.Wait()
		select {
		case <-acquired:
		default:
			t.Fatal("Acquire did not return after Release")
		}
	})
}

// Every release reaches a waiter, so all waiters get a permit in the end.
func TestSemaphoreReleasesWakeAWaiterEach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const permits, waiters = 4, 8
		s := NewSemaphore(permits)
		for range permits {
			require.True(t, s.TryAcquire())
		}
		var acquired atomic.Int64
		for range waiters {
			go func() {
				assert.NoError(t, s.Acquire(context.Background()))
				acquired.Add(1)
			}()
		}
		synctest.Wait()
		require.Zero(t, acquired.Load())
		for range permits {
			s.Release()
		}
		synctest.Wait()
		require.Equal(t, int64(permits), acquired.Load())
		for range permits {
			s.Release()
		}
		synctest.Wait()
		require.Equal(t, int64(waiters), acquired.Load())
	})
}

func TestSemaphoreAcquireCancelKeepsPermits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error)
		go func() { errc <- s.Acquire(ctx) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-errc, context.Canceled)
		s.Release()
		require.True(t, s.TryAcquire(), "a cancelled Acquire must not take the permit")
	})
}

func TestSemaphoreParallelNeverExceedsLimit(t *testing.T) {
	const limit = 3
	s := NewSemaphore(limit)
	var held, maxHeld atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 5_000 {
				if !assert.NoError(t, s.Acquire(context.Background())) {
					return
				}
				n := held.Add(1)
				for m := maxHeld.Load(); n > m && !maxHeld.CompareAndSwap(m, n); m = maxHeld.Load() {
				}
				held.Add(-1)
				s.Release()
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, maxHeld.Load(), int64(limit))
	for range limit {
		require.True(t, s.TryAcquire(), "every permit must come back")
	}
	require.False(t, s.TryAcquire())
}

// GOMAXPROCS can grow after NewSemaphore, so currentP can exceed the shard count.
func TestSemaphoreGOMAXPROCSGrows(t *testing.T) {
	prev := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prev)
	const limit = 3
	s := NewSemaphore(limit)
	runtime.GOMAXPROCS(16)
	var held, maxHeld atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 2_000 {
				if !assert.NoError(t, s.Acquire(context.Background())) {
					return
				}
				n := held.Add(1)
				for m := maxHeld.Load(); n > m && !maxHeld.CompareAndSwap(m, n); m = maxHeld.Load() {
				}
				held.Add(-1)
				s.Release()
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, maxHeld.Load(), int64(limit))
	for range limit {
		require.True(t, s.TryAcquire(), "every permit must come back")
	}
	require.False(t, s.TryAcquire())
}

func TestSemaphoreTryAcquireLeavesAFreePermitToAWaiter(t *testing.T) {
	s := NewSemaphore(1)
	s.waiters.Add(1)
	require.False(t, s.TryAcquire())
	s.waiters.Add(-1)
	require.True(t, s.TryAcquire())
}

// A wake-up is not a grant: a waiter whose ctx is done when it runs again takes no permit.
func TestSemaphoreCancelledWaiterGetsNoPermit(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // the woken waiter runs only once the test blocks
	synctest.Test(t, func(t *testing.T) {
		for range 64 {
			s := NewSemaphore(1)
			require.True(t, s.TryAcquire())
			ctx, cancel := context.WithCancel(t.Context())
			res := make(chan error, 1)
			go func() { res <- s.Acquire(ctx) }()
			synctest.Wait()
			s.Release()
			cancel()
			require.ErrorIs(t, <-res, context.Canceled)
			require.True(t, s.TryAcquire(), "the cancelled waiter kept the permit")
		}
	})
}

// A new blocking caller queues behind a waiter that a Release already woke, as in semaphore.Weighted.
func TestSemaphoreNewAcquireQueuesBehindAWokenWaiter(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // the woken waiter runs only after the new caller
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(t.Context()) }()
		synctest.Wait()
		s.Release()
		go func() { second <- s.Acquire(t.Context()) }()
		synctest.Wait()
		require.Len(t, first, 1, "the waiter that was there first got no permit")
		require.Empty(t, second)
		require.NoError(t, <-first)
		s.Release()
		require.NoError(t, <-second)
	})
}

// A cancelled waiter that a Release picked passes the permit to the next waiter.
func TestSemaphoreCancelledWaiterPassesThePermitOn(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // the woken waiter runs only once the test blocks
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		ctx, cancel := context.WithCancel(t.Context())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(ctx) }()
		synctest.Wait()
		go func() { second <- s.Acquire(t.Context()) }()
		synctest.Wait()
		s.Release()
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		require.NoError(t, <-second)
	})
}
