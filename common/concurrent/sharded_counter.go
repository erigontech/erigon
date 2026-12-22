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
	"runtime"
	"sync/atomic"
)

// ShardedCounter is a counter split over per-P shards on separate cache lines, so adds on
// different Ps write no shared line. Sum reads the shards one by one, so an add that is undone
// must be undone on the shard it went to: otherwise Sum can see the undo without the add.
// The zero value is ready to use.
type ShardedCounter struct {
	shards atomic.Pointer[[]counterShard]
}

type counterShard struct {
	n atomic.Int64
	_ [120]byte // keep each counter on its own cache line
}

func (c *ShardedCounter) load() []counterShard {
	if s := c.shards.Load(); s != nil {
		return *s
	}
	s := make([]counterShard, runtime.GOMAXPROCS(0))
	c.shards.CompareAndSwap(nil, &s)
	return *c.shards.Load()
}

// Add adds delta on the current P's shard and returns that shard for AddAt.
func (c *ShardedCounter) Add(delta int64) (shard int) {
	s := c.load()
	shard = currentP() % len(s)
	s[shard].n.Add(delta)
	return shard
}

func (c *ShardedCounter) AddAt(shard int, delta int64) { c.load()[shard].n.Add(delta) }

func (c *ShardedCounter) Sum() int64 {
	s := c.load()
	var sum int64
	for i := range s {
		sum += s[i].n.Load()
	}
	return sum
}
