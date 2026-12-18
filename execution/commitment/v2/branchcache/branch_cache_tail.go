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

package branchcache

import (
	"fmt"
	"sync/atomic"

	"github.com/elastic/go-freelru"

	"github.com/erigontech/erigon/common/cachebudget"
)

const (
	tailMinCapacity = 512
	tailEntryBytes  = 512
)

type tailLRU struct {
	*freelru.ShardedLRU[uint64, *branchCacheEntry]
	reserved atomic.Int64
}

func newTailLRU(maxCapacity uint32) *tailLRU {
	minCapacity := min(maxCapacity, tailMinCapacity)
	granted := int64(minCapacity) * tailEntryBytes
	cachebudget.Global.Take(granted)
	granted += cachebudget.Global.ReserveUpTo(int64(maxCapacity-minCapacity) * tailEntryBytes)
	capacity := uint32(granted / tailEntryBytes)
	shards := uint32(branchCacheTailShards)
	for shards > 1 && capacity < 16*shards {
		shards /= 16
	}
	capacity -= capacity % shards
	reserved := int64(capacity) * tailEntryBytes
	cachebudget.Global.Release(granted - reserved)
	lru, err := freelru.NewShardedWithSize[uint64, *branchCacheEntry](shards, capacity, capacity+capacity/4, u64ident)
	if err != nil {
		panic(fmt.Sprintf("BranchCache tail: NewShardedWithSize(%d): %s", capacity, err))
	}
	t := &tailLRU{ShardedLRU: lru}
	t.reserved.Store(reserved)
	return t
}

func (t *tailLRU) Close() {
	cachebudget.Global.Release(t.reserved.Swap(0))
}
