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
	"sync"
	"sync/atomic"
)

// ClosingWaitGroup counts registered callers and refuses new ones once BeginClose has latched.
// TryAdd and Done take no lock: TryAdd counts itself before it checks the latch, so BeginClose
// either sees the count or TryAdd sees the latch. The count is a ShardedCounter, so TryAdd and Done
// on different Ps write no shared cache line; only a Done or refused TryAdd that sees a waiter
// sums the shards. The mutex is taken only to wake Wait.
type ClosingWaitGroup struct {
	n       ShardedCounter
	closing atomic.Bool
	waiters atomic.Int64
	mu      sync.Mutex
	cond    sync.Cond // L is set lazily under mu, so the zero value is ready to use
}

// TryAdd registers the caller on the group unless BeginClose has latched.
func (g *ClosingWaitGroup) TryAdd() bool {
	if g.closing.Load() {
		return false // a refused caller must not touch the count, or a stream of them keeps Wait from seeing 0
	}
	shard := g.n.Add(1)
	if g.closing.Load() {
		g.n.AddAt(shard, -1)
		g.wakeIfIdle()
		return false
	}
	return true
}

func (g *ClosingWaitGroup) Done() {
	g.n.Add(-1)
	g.wakeIfIdle()
}

func (g *ClosingWaitGroup) wakeIfIdle() {
	if g.waiters.Load() == 0 {
		return
	}
	n := g.n.Sum()
	if n < 0 {
		panic("concurrent.ClosingWaitGroup: negative counter")
	}
	if n == 0 {
		g.mu.Lock()
		g.condLocked().Broadcast()
		g.mu.Unlock()
	}
}

// Len is the number of registered callers that have not called Done.
func (g *ClosingWaitGroup) Len() int64 { return g.n.Sum() }

// TryGo is sync.WaitGroup.Go with the close latch: it runs f in a registered
// goroutine, or returns false without running it once BeginClose has latched.
func (g *ClosingWaitGroup) TryGo(f func()) bool {
	if !g.TryAdd() {
		return false
	}
	go func() {
		defer g.Done()
		f()
	}()
	return true
}

// BeginClose latches the group closed, returning false if it was already latched
// so Close is idempotent.
func (g *ClosingWaitGroup) BeginClose() bool {
	return g.closing.CompareAndSwap(false, true)
}

// Wait returns once every registered caller has called Done. After BeginClose the count only falls,
// so a Wait that follows BeginClose joins every caller.
func (g *ClosingWaitGroup) Wait() {
	// The waiter counts itself before it checks the count, so Done either sees the waiter or the waiter sees 0.
	g.waiters.Add(1)
	defer g.waiters.Add(-1)
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.n.Sum() > 0 {
		g.condLocked().Wait()
	}
}

func (g *ClosingWaitGroup) condLocked() *sync.Cond {
	if g.cond.L == nil {
		g.cond.L = &g.mu
	}
	return &g.cond
}
