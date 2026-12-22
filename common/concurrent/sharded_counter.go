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
// different Ps write no shared line. The shards are sized to GOMAXPROCS at first use; Ps added
// later share shards. Each shard counts adds and subtractions apart, and both only
// grow. Load reads every subtraction before any add, so it never reports less than the count had at
// some moment during the call. So while the count is never negative, a Load of 0 means it was 0
// then, even while counts move between shards. The zero value is ready to use.
type ShardedCounter struct {
	shards atomic.Pointer[[]counterShard]
}

type counterShard struct {
	added, subtracted atomic.Int64
	_                 [112]byte // keep each shard on its own cache line
}

func (c *ShardedCounter) load() []counterShard {
	if s := c.shards.Load(); s != nil {
		return *s
	}
	s := make([]counterShard, runtime.GOMAXPROCS(0))
	c.shards.CompareAndSwap(nil, &s)
	return *c.shards.Load()
}

// Add adds delta on the current P's shard.
func (c *ShardedCounter) Add(delta int64) {
	s := c.load()
	shard := &s[currentP()%len(s)]
	if delta >= 0 {
		shard.added.Add(delta)
	} else {
		shard.subtracted.Add(-delta)
	}
}

func (c *ShardedCounter) Load() int64 {
	p := c.shards.Load()
	if p == nil {
		return 0
	}
	s := *p
	var sum int64
	for i := range s {
		sum -= s[i].subtracted.Load()
	}
	for i := range s {
		sum += s[i].added.Load()
	}
	return sum
}
