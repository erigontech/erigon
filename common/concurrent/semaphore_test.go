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

func TestNewSemaphoreRejectsNegativePermits(t *testing.T) {
	require.PanicsWithValue(t, "concurrent: permits < 0", func() { NewSemaphore(-1) })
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

func TestSemaphoreCancelledWaiterGetsNoPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		ctx := &cancelWithoutDone{Context: context.Background()}
		res := make(chan error, 1)
		go func() { res <- s.Acquire(ctx) }()
		synctest.Wait()
		ctx.cancelled.Store(true)
		s.Release()
		require.ErrorIs(t, <-res, context.Canceled)
		require.True(t, s.TryAcquire(), "the cancelled waiter kept the permit")
	})
}

// cancelWithoutDone reports a cancel from Err but never closes Done, so a waiter wakes only through a grant.
type cancelWithoutDone struct {
	context.Context
	cancelled atomic.Bool
}

func (c *cancelWithoutDone) Err() error {
	if c.cancelled.Load() {
		return context.Canceled
	}
	return nil
}

func TestSemaphoreReleaseServesTheOldestWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(t.Context()) }()
		synctest.Wait()
		go func() { second <- s.Acquire(t.Context()) }()
		synctest.Wait()
		s.Release()
		synctest.Wait()
		require.Len(t, first, 1)
		require.NoError(t, <-first)
		require.Empty(t, second)
		s.Release()
		require.NoError(t, <-second)
	})
}

func TestSemaphoreCancelledOldestWaiterLeavesTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		ctx, cancel := context.WithCancel(t.Context())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(ctx) }()
		synctest.Wait()
		go func() { second <- s.Acquire(t.Context()) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		s.Release()
		require.NoError(t, <-second)
		require.False(t, s.TryAcquire())
		s.Release()
		require.True(t, s.TryAcquire())
	})
}

func TestSemaphoreReleaseGrantsBeforeTheWaiterRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		require.True(t, s.TryAcquire())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(t.Context()) }()
		synctest.Wait()
		s.Release()
		for i := range s.shards {
			require.Zero(t, s.shards[i].free.Load())
		}
		require.False(t, s.TryAcquire())
		go func() { second <- s.Acquire(t.Context()) }()
		synctest.Wait()
		require.NoError(t, <-first)
		require.Empty(t, second)
		s.Release()
		require.NoError(t, <-second)
	})
}

func TestSemaphoreGrantedWaiterDoesNotBlockTryAcquire(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // makes it likely that the granted waiter has not run yet at the TryAcquire
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(2)
		require.True(t, s.TryAcquire())
		require.True(t, s.TryAcquire())
		res := make(chan error, 1)
		go func() { res <- s.Acquire(t.Context()) }()
		synctest.Wait()
		s.Release()
		s.Release()
		require.True(t, s.TryAcquire())
		require.NoError(t, <-res)
	})
}

// A grant and a cancel of the same waiter race: whichever wins, the permit ends up with the
// waiter or back in the semaphore, never lost. Release then cancel on one P wakes the waiter
// through the grant with its ctx already done; a concurrent Release also lands after the cancel.
func TestSemaphoreGrantRacingCancelKeepsEveryPermit(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, procs := range []int{1, runtime.NumCPU()} {
		runtime.GOMAXPROCS(procs)
		grantRacingCancel(t, false)
		grantRacingCancel(t, true)
	}
}

func grantRacingCancel(t *testing.T, concurrentRelease bool) {
	synctest.Test(t, func(t *testing.T) {
		for range 10_000 {
			s := NewSemaphore(1)
			require.True(t, s.TryAcquire())
			ctx, cancel := context.WithCancel(t.Context())
			res := make(chan error, 1)
			go func() { res <- s.Acquire(ctx) }()
			synctest.Wait()
			if concurrentRelease {
				var release sync.WaitGroup
				release.Go(s.Release)
				cancel()
				release.Wait()
			} else {
				s.Release()
				cancel()
			}
			if err := <-res; err == nil {
				s.Release()
			}
			require.True(t, s.TryAcquire(), "a permit was lost")
			require.False(t, s.TryAcquire(), "a permit was counted twice")
		}
	})
}
