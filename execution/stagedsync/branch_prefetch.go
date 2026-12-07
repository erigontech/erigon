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
	"context"
	"hash/maphash"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
)

const (
	branchPrefetchQueue    = 1 << 16
	branchPrefetchPerTx    = 256
	branchPrefetchShards   = 64
	branchPrefetchMaxBytes = 1 << 30
)

type prefetchItem struct {
	account [32]byte
	slot    [32]byte
	storage bool
}

type prefetchedRecord struct {
	data []byte
	step kv.Step
	refs *commitment.LeafRefs
}

func (r prefetchedRecord) size(key string) int64 {
	return int64(len(key) + len(r.data))
}

// The keys and data of records live in arena.
type prefetchedShard struct {
	mu      sync.RWMutex
	records map[string]prefetchedRecord
	arena   common.Arena
}

// spareQueue hands a closed prefetcher's queue to the next one: allocating 4 MB per block is visible on the newPayload path.
var spareQueue = make(chan chan prefetchItem, 1)

// spareRecords hands a closed prefetcher's cleared shard maps to the next one, so they are not grown again every block.
var spareRecords = make(chan *[branchPrefetchShards]map[string]prefetchedRecord, 1)

type branchPrefetcher struct {
	work   chan prefetchItem
	stop   chan struct{}
	wg     sync.WaitGroup
	seed   maphash.Seed
	shards [branchPrefetchShards]prefetchedShard
	bytes  atomic.Int64

	dropped atomic.Uint64
}

func newBranchPrefetcher(ctx context.Context, db kv.TemporalRoDB) *branchPrefetcher {
	p := newPrefetchRecords()
	select {
	case p.work = <-spareQueue:
	default:
		p.work = make(chan prefetchItem, branchPrefetchQueue)
	}
	ctx = kv.WithNonBlockingAcquire(ctx)
	for range v3.BranchPrefetchWorkers() {
		p.wg.Go(func() { p.run(ctx, db) })
	}
	return p
}

func newPrefetchRecords() *branchPrefetcher {
	p := &branchPrefetcher{seed: maphash.MakeSeed(), stop: make(chan struct{})}
	var spare *[branchPrefetchShards]map[string]prefetchedRecord
	select {
	case spare = <-spareRecords:
	default:
	}
	for i := range p.shards {
		if spare != nil {
			p.shards[i].records = spare[i]
		} else {
			p.shards[i].records = make(map[string]prefetchedRecord)
		}
	}
	return p
}

// recycle hands the shard maps to the next prefetcher after close. They are cleared first: their keys point into this
// prefetcher's arenas, and the next block must not see this block's records. Lookups on p miss from now on.
func (p *branchPrefetcher) recycle() {
	var maps [branchPrefetchShards]map[string]prefetchedRecord
	for i := range p.shards {
		s := &p.shards[i]
		s.mu.Lock()
		clear(s.records)
		maps[i], s.records = s.records, nil
		s.mu.Unlock()
	}
	select {
	case spareRecords <- &maps:
	default:
	}
}

func (p *branchPrefetcher) add(it prefetchItem) {
	select {
	case p.work <- it:
	default:
		p.dropped.Add(1)
	}
}

func (p *branchPrefetcher) close() {
	for {
		select {
		case <-p.work:
		default:
			close(p.stop)
			p.wg.Wait()
			if cap(p.work) == branchPrefetchQueue {
				select {
				case spareQueue <- p.work:
				default:
				}
			}
			return
		}
	}
}

func (p *branchPrefetcher) shard(key []byte) *prefetchedShard {
	return &p.shards[maphash.Bytes(p.seed, key)%branchPrefetchShards]
}

func (p *branchPrefetcher) lookup(key []byte) (prefetchedRecord, bool) {
	s := p.shard(key)
	s.mu.RLock()
	r, ok := s.records[string(key)]
	s.mu.RUnlock()
	return r, ok
}

func (p *branchPrefetcher) get(key []byte) ([]byte, kv.Step, bool) {
	r, ok := p.lookup(key)
	return r.data, r.step, ok
}

func (p *branchPrefetcher) leafRefs(key, data []byte) *commitment.LeafRefs {
	r, ok := p.lookup(key)
	if !ok || len(r.data) != len(data) || &r.data[0] != &data[0] {
		return nil
	}
	return r.refs
}

// put stores the record, then queues its leaf refs in refs; a record another worker stored first is not hashed again.
func (p *branchPrefetcher) put(key, data []byte, step kv.Step, refs *pathLeafRefs) []byte {
	if p.bytes.Load() >= branchPrefetchMaxBytes {
		return data
	}
	s := p.shard(key)
	s.mu.Lock()
	if old, ok := s.records[string(key)]; ok {
		s.mu.Unlock()
		return old.data
	}
	key = s.arena.Intern(key)
	if len(data) > 0 {
		data = s.arena.Intern(data)
	} else {
		data = data[:0:0]
	}
	r := prefetchedRecord{data: data, step: step}
	s.records[unsafe.String(unsafe.SliceData(key), len(key))] = r
	p.bytes.Add(r.size(string(key)))
	s.mu.Unlock()
	if n := refs.add(key, data); n > 0 {
		p.bytes.Add(int64(32 * n)) // charged now, so the cap counts hashes that set publishes later
	}
	return data
}

// pathLeafRefs hashes the leaf refs of the records one worker stored for one path in one v3.LeafRefBatch call, so
// records with one or two long leaves fill its lanes too. A record is visible without refs until set.
type pathLeafRefs struct {
	batch   v3.LeafRefBatch
	keys    []byte
	keyEnds []int
	refs    []*commitment.LeafRefs
}

// add queues the record's long leaves and returns how many hashes it queued.
func (b *pathLeafRefs) add(key, data []byte) int {
	refs, _ := b.batch.Add(key, data)
	if refs == nil {
		return 0
	}
	b.keys = append(b.keys, key...)
	b.keyEnds = append(b.keyEnds, len(b.keys))
	b.refs = append(b.refs, refs)
	return bits.OnesCount16(refs.Mask)
}

func (b *pathLeafRefs) set(p *branchPrefetcher) {
	b.batch.Hash()
	start := 0
	for i, end := range b.keyEnds {
		key := b.keys[start:end]
		start = end
		s := p.shard(key)
		s.mu.Lock()
		if r, ok := s.records[string(key)]; ok { // the first record of a key stays: this worker stored it
			r.refs = b.refs[i]
			s.records[string(key)] = r
		}
		s.mu.Unlock()
	}
	clear(b.refs)
	b.keys, b.keyEnds, b.refs = b.keys[:0], b.keyEnds[:0], b.refs[:0]
}

func (p *branchPrefetcher) run(ctx context.Context, db kv.TemporalRoDB) {
	var refs pathLeafRefs
	for {
		var it prefetchItem
		select {
		case it = <-p.work:
		case <-p.stop:
			return
		}
		tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
		if err != nil {
			continue
		}
		read := func(key []byte) []byte {
			if data, _, ok := p.get(key); ok {
				return data
			}
			data, step, err := tx.GetLatest(kv.CommitmentDomain, key, kv.GetLatestOptions{})
			if err != nil {
				return nil
			}
			return p.put(key, data, step, &refs)
		}
		p.walkChunk(it, read, &refs)
		tx.Rollback()
	}
}

func (p *branchPrefetcher) walkChunk(it prefetchItem, read func(key []byte) []byte, refs *pathLeafRefs) {
	it.touch(read)
	refs.set(p)
	for range branchPrefetchPerTx - 1 {
		select {
		case next := <-p.work:
			next.touch(read)
			refs.set(p)
		default:
			return
		}
	}
}

func (it *prefetchItem) touch(read func(key []byte) []byte) {
	var slot []byte
	if it.storage {
		slot = it.slot[:]
	}
	v3.PrefetchPath(read, it.account[:], slot)
}
