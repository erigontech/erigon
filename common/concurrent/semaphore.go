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
	"container/list"
	"context"
	"runtime"
	"sync"
	"sync/atomic"
)

// Semaphore limits how many callers hold a permit at once. While no caller waits, Acquire and
// Release take no lock. Free permits are counted per P: a caller takes from its own P's shard
// first and from the others only when that one is empty, and Release puts the permit on its own
// P's shard, so the sum over shards stays exact. As in semaphore.Weighted, a new caller that sees a
// waiter takes no permit, and waiters get permits in the order they came.
type Semaphore struct {
	shards  []semaphoreShard
	waiters atomic.Int64 // queued callers, plus one that is about to queue; while it is 0, Release takes no mu

	mu    sync.Mutex
	queue list.List // of chan struct{}, in arrival order; Release takes a permit for the head and closes its channel
}

type semaphoreShard struct {
	free atomic.Int64
	_    [120]byte // keep each counter on its own cache line
}

func NewSemaphore(permits int64) *Semaphore {
	if permits < 0 {
		panic("concurrent: permits < 0")
	}
	s := &Semaphore{shards: make([]semaphoreShard, runtime.GOMAXPROCS(0))}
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
	s.mu.Lock()
	// The waiter counts itself before it checks free, so Release either sees the waiter or the waiter sees the permit.
	s.waiters.Add(1)
	if s.queue.Len() == 0 && s.take() {
		s.waiters.Add(-1)
		s.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	waiter := s.queue.PushBack(ready)
	s.mu.Unlock()

	select {
	case <-ready:
		if ctx.Err() != nil {
			s.Release()
			return ctx.Err()
		}
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		select {
		case <-ready: // granted while ctx was done
			s.mu.Unlock()
			s.Release()
		default:
			s.queue.Remove(waiter)
			s.waiters.Add(-1)
			s.mu.Unlock()
		}
		return ctx.Err()
	}
}

func (s *Semaphore) Release() {
	s.shards[currentP()%len(s.shards)].free.Add(1)
	if s.waiters.Load() == 0 {
		return
	}
	s.mu.Lock()
	for s.queue.Len() > 0 && s.take() {
		close(s.queue.Remove(s.queue.Front()).(chan struct{}))
		s.waiters.Add(-1)
	}
	s.mu.Unlock()
}
