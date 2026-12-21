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
	"sync/atomic"
)

// Semaphore limits how many callers hold a permit at once. While no caller waits, Acquire and
// Release take no lock. Free permits are counted per P, so callers on different Ps do not share
// a cache line; Release puts the permit on its own P's shard, so the sum over shards stays exact.
// A new caller takes no permit while another waits, as in semaphore.Weighted, but waiters are
// woken in no fixed order.
type Semaphore struct {
	shards  []semaphoreShard
	waiters atomic.Int64
	// wake holds at most one pending wake-up, so a Release wakes one waiter, not all of them.
	// A woken waiter that gets a permit passes the wake-up on, so releases that came while
	// one wake-up was pending still reach other waiters.
	wake chan struct{}
}

type semaphoreShard struct {
	free atomic.Int64
	_    [120]byte // keep each counter on its own cache line
}

func NewSemaphore(permits int64) *Semaphore {
	s := &Semaphore{shards: make([]semaphoreShard, runtime.GOMAXPROCS(0)), wake: make(chan struct{}, 1)}
	n := int64(len(s.shards))
	for i := range s.shards {
		s.shards[i].free.Store(permits / n)
	}
	s.shards[0].free.Add(permits % n)
	return s
}

// TryAcquire takes a free permit unless a caller is waiting for one.
func (s *Semaphore) TryAcquire() bool {
	return s.waiters.Load() == 0 && s.take()
}

// take takes a permit from the current P's shard first, then from the others.
func (s *Semaphore) take() bool {
	start := currentP()
	for i := range s.shards {
		free := &s.shards[(start+i)%len(s.shards)].free
		for f := free.Load(); f > 0; f = free.Load() {
			if free.CompareAndSwap(f, f-1) {
				return true
			}
		}
	}
	return false
}

// Acquire waits for a permit or for ctx to be done.
func (s *Semaphore) Acquire(ctx context.Context) error {
	if s.TryAcquire() {
		return nil
	}
	// The waiter counts itself before it re-checks free, so Release either sees the waiter or the waiter sees the permit.
	s.waiters.Add(1)
	defer s.waiters.Add(-1)
	for {
		if s.take() {
			if s.waiters.Load() > 1 {
				s.signal()
			}
			return nil
		}
		select {
		case <-s.wake:
			if err := ctx.Err(); err != nil {
				s.signal() // the wake-up was meant for a waiter that can still take the permit
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *Semaphore) Release() {
	s.shards[currentP()%len(s.shards)].free.Add(1)
	if s.waiters.Load() > 0 {
		s.signal()
	}
}

func (s *Semaphore) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
