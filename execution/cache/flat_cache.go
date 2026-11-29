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

package cache

import (
	"bytes"
	"sync"
	"sync/atomic"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/maphash"
	"github.com/erigontech/erigon/execution/cache/coherence"
)

// FlatCache is a byte-bounded key-value cache whose storage holds no Go
// pointers: slot metadata and key/value bytes live in a few large arrays, so
// the garbage collector neither scans nor counts its entries. It is
// set-associative: a key's hash picks one bucket of flatWays slots, and a full
// bucket evicts its least frequently read slot. A key and value that do not fit
// in a slot are not cached.
type FlatCache struct {
	shards    []flatShard
	shardMask uint64
	ways      int // slots per bucket
	width     int // key+value bytes per slot
	capacityB datasize.ByteSize

	coh coherence.Gen

	hits         atomic.Uint64
	misses       atomic.Uint64
	inserts      atomic.Uint64
	oversize     atomic.Uint64
	evictions    atomic.Uint64
	staleEvicted atomic.Uint64
}

type flatShard struct {
	mu      sync.RWMutex
	meta    []flatSlot
	data    []byte
	buckets uint64
	used    int64
	_       [64]byte // keep shard locks on separate cache lines
}

type flatSlot struct {
	hash  uint64
	txNum uint64
	epoch uint32
	freq  atomic.Uint32
	klen  uint8
	vlen  uint8
	flags uint8
}

const (
	flatUsed  = 1 << 0
	flatNil   = 1 << 1 // value is nil (a cached negative), not empty
	flatWays  = 8
	flatShift = 10
	flatMaxF  = 15
)

const flatSlotOverheadBytes = 32 // unsafe.Sizeof(flatSlot{})

// NewFlatCache sizes the cache to capacityBytes of slots, each holding up to
// width bytes of key and value.
func NewFlatCache(capacityBytes datasize.ByteSize, width int) *FlatCache {
	nShards := uint64(1) << flatShift
	slotBytes := uint64(width + flatSlotOverheadBytes)
	totalBuckets := max(uint64(capacityBytes)/(slotBytes*flatWays), nShards)
	perShard := totalBuckets / nShards
	c := &FlatCache{shards: make([]flatShard, nShards), shardMask: nShards - 1, ways: flatWays, width: width, capacityB: capacityBytes}
	for i := range c.shards {
		s := &c.shards[i]
		s.buckets = perShard
		s.meta = make([]flatSlot, perShard*flatWays)
		s.data = make([]byte, int(perShard)*flatWays*width)
	}
	return c
}

func (c *FlatCache) locate(key []byte) (h uint64, s *flatShard, first int) {
	h = maphash.Hash(key)
	s = &c.shards[h&c.shardMask]
	first = int((h>>flatShift)%s.buckets) * c.ways
	return h, s, first
}

func (c *FlatCache) slotKV(s *flatShard, i int) []byte {
	return s.data[i*c.width : (i+1)*c.width]
}

// find returns the slot index holding key, or -1.
func (c *FlatCache) find(s *flatShard, h uint64, first int, key []byte) int {
	for i := first; i < first+c.ways; i++ {
		m := &s.meta[i]
		if m.flags&flatUsed != 0 && m.hash == h && int(m.klen) == len(key) && bytes.Equal(c.slotKV(s, i)[:m.klen], key) {
			return i
		}
	}
	return -1
}

func (c *FlatCache) Get(key []byte) ([]byte, bool) {
	v, _, ok := c.GetWithTxNum(key)
	return v, ok
}

// GetWithTxNum returns a copy of the value: the slot may be overwritten once
// the shard lock is released.
func (c *FlatCache) GetWithTxNum(key []byte) ([]byte, uint64, bool) {
	h, s, first := c.locate(key)
	coh := c.coh.Snapshot()
	s.mu.RLock()
	i := c.find(s, h, first, key)
	if i < 0 {
		s.mu.RUnlock()
		c.misses.Add(1)
		return nil, 0, false
	}
	m := &s.meta[i]
	if coh.IsStale(m.txNum, m.epoch) {
		s.mu.RUnlock()
		c.dropStale(key)
		c.staleEvicted.Add(1)
		c.misses.Add(1)
		return nil, 0, false
	}
	var v []byte
	if m.flags&flatNil == 0 {
		kv := c.slotKV(s, i)
		v = make([]byte, m.vlen)
		copy(v, kv[m.klen:int(m.klen)+int(m.vlen)])
	}
	txNum := m.txNum
	if f := m.freq.Load(); f < flatMaxF {
		m.freq.CompareAndSwap(f, f+1)
	}
	s.mu.RUnlock()
	c.hits.Add(1)
	return v, txNum, true
}

func (c *FlatCache) Put(key []byte, value []byte, txNum uint64) {
	c.put(key, value, txNum, true)
}

func (c *FlatCache) PutIfAbsent(key []byte, value []byte, txNum uint64) {
	c.put(key, value, txNum, false)
}

func (c *FlatCache) put(key []byte, value []byte, txNum uint64, overwrite bool) {
	h, s, first := c.locate(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	i := c.find(s, h, first, key)
	if i >= 0 && !overwrite && !c.coh.IsStale(s.meta[i].txNum, s.meta[i].epoch) {
		return
	}
	if len(key)+len(value) > c.width {
		c.oversize.Add(1)
		if i >= 0 {
			s.meta[i].flags = 0 // the write supersedes the cached value
			s.used--
		}
		return
	}
	freq := uint32(1)
	if i >= 0 {
		freq = s.meta[i].freq.Load()
	} else {
		i = c.victim(s, first)
	}
	m := &s.meta[i]
	kv := c.slotKV(s, i)
	copy(kv, key)
	copy(kv[len(key):], value)
	m.hash, m.txNum, m.epoch = h, txNum, c.coh.Epoch()
	m.klen, m.vlen = uint8(len(key)), uint8(len(value))
	m.flags = flatUsed
	if value == nil {
		m.flags |= flatNil
	}
	m.freq.Store(freq)
	c.inserts.Add(1)
}

// victim picks a free slot in the bucket, else evicts the least frequently read
// one and ages the rest, so a once-hot slot does not stay forever.
func (c *FlatCache) victim(s *flatShard, first int) int {
	best, bestF := -1, uint32(flatMaxF+1)
	for i := first; i < first+c.ways; i++ {
		m := &s.meta[i]
		if m.flags&flatUsed == 0 {
			s.used++
			return i
		}
		if f := m.freq.Load(); f < bestF {
			best, bestF = i, f
		}
	}
	for i := first; i < first+c.ways; i++ {
		if i != best {
			if f := s.meta[i].freq.Load(); f > 0 {
				s.meta[i].freq.Store(f - 1)
			}
		}
	}
	c.evictions.Add(1)
	return best
}

func (c *FlatCache) Delete(key []byte) {
	c.removeIf(key, func(*flatSlot) bool { return true })
}

func (c *FlatCache) dropStale(key []byte) {
	c.removeIf(key, func(m *flatSlot) bool { return c.coh.IsStale(m.txNum, m.epoch) })
}

func (c *FlatCache) removeIf(key []byte, cond func(*flatSlot) bool) {
	h, s, first := c.locate(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := c.find(s, h, first, key); i >= 0 && cond(&s.meta[i]) {
		s.meta[i].flags = 0
		s.used--
	}
}

// Clear empties every shard before resetting coherence, so an entry still in
// flight from the retired data is judged by coherence that carries the unwind.
func (c *FlatCache) Clear() {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		clear(s.meta)
		s.used = 0
	}
	c.coh.Reset()
	for i := range c.shards {
		c.shards[i].mu.Unlock()
	}
}

func (c *FlatCache) Close() {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		s.meta, s.data, s.buckets, s.used = make([]flatSlot, c.ways), make([]byte, c.ways*c.width), 1, 0
		s.mu.Unlock()
	}
}

func (c *FlatCache) Unwind(unwindToTxNum uint64) { c.coh.Unwind(unwindToTxNum) }

func (c *FlatCache) Len() int {
	var n int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		n += s.used
		s.mu.RUnlock()
	}
	return int(n)
}

func (c *FlatCache) SizeBytes() int64 {
	return int64(c.Len()) * int64(c.width+flatSlotOverheadBytes)
}

func (c *FlatCache) CapacityBytes() datasize.ByteSize { return c.capacityB }

func (c *FlatCache) PrintStatsAndReset(name string) {
	hits, misses := c.hits.Swap(0), c.misses.Swap(0)
	var hitRate float64
	if hits+misses > 0 {
		hitRate = float64(hits) / float64(hits+misses) * 100
	}
	log.Debug(name+" cache stats", "mode", "flat",
		"hits", hits, "misses", misses, "hit_rate", hitRate,
		"inserts", c.inserts.Swap(0), "oversize", c.oversize.Swap(0), "evictions", c.evictions.Swap(0),
		"stale_evicted", c.staleEvicted.Swap(0), "epoch", c.coh.Epoch(),
		"entries", c.Len(), "capacity_mb", int64(c.capacityB/datasize.MB))
}
