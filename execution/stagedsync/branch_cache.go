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

package stagedsync

import (
	"bytes"
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	dbstate "github.com/erigontech/erigon/db/state"
)

const (
	branchCacheShards     = 64
	branchCacheShardLimit = 1024
)

type branchCacheEntry struct {
	data []byte
	step kv.Step
}

type branchCacheShard struct {
	mu sync.Mutex
	m  map[string]branchCacheEntry
}

// branchCache keeps commitment branch records read from files across blocks. Every branch write drops its key,
// so an entry always holds the latest value.
type branchCache struct {
	seed   maphash.Seed
	shards [branchCacheShards]branchCacheShard

	hits, misses atomic.Uint64
}

var branchCacheOn = dbg.EnvBool("BRANCH_CACHE", true)

var crossBlockBranches = newBranchCache()

func newBranchCache() *branchCache {
	c := &branchCache{seed: maphash.MakeSeed()}
	for i := range c.shards {
		c.shards[i].m = make(map[string]branchCacheEntry, branchCacheShardLimit)
	}
	if branchCacheOn {
		dbstate.CommitmentBranchWritten = c.drop
	}
	return c
}

func (c *branchCache) shard(key string) *branchCacheShard {
	return &c.shards[maphash.String(c.seed, key)%branchCacheShards]
}

func (c *branchCache) get(key []byte) ([]byte, kv.Step, bool) {
	s := c.shard(string(key))
	s.mu.Lock()
	e, ok := s.m[string(key)]
	s.mu.Unlock()
	if ok {
		c.hits.Add(1)
	} else {
		c.misses.Add(1)
	}
	return e.data, e.step, ok
}

func (c *branchCache) put(key, data []byte, step kv.Step) {
	s := c.shard(string(key))
	s.mu.Lock()
	if len(s.m) >= branchCacheShardLimit {
		clear(s.m)
	}
	s.m[string(key)] = branchCacheEntry{data: bytes.Clone(data), step: step}
	s.mu.Unlock()
}

func (c *branchCache) drop(key string) {
	s := c.shard(key)
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}
