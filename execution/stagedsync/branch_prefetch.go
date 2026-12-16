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
	"context"
	"hash/maphash"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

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
	walked  bool
}

var (
	WalkProbeItems, WalkProbeWalkedItems   atomic.Uint64
	WalkProbeNs, WalkProbeWalkedNs         atomic.Int64
	WalkProbeReads, WalkProbeWalkedReads   atomic.Uint64
	WalkProbeFoldMiss, WalkProbeFoldMissNs atomic.Int64
	WalkProbeMissIdle, WalkProbeMissKeyLen atomic.Int64
)

type prefetchedRecord struct {
	data []byte
	step kv.Step
	refs *commitment.LeafRefs
}

func (r prefetchedRecord) size(key string) int64 {
	return int64(len(key) + len(r.data))
}

type prefetchedShard struct {
	mu      sync.RWMutex
	records map[string]prefetchedRecord
}

// spareQueue hands a closed prefetcher's queue to the next one: allocating 4 MB per block is visible on the newPayload path.
var spareQueue = make(chan chan prefetchItem, 1)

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
	for i := range p.shards {
		p.shards[i].records = make(map[string]prefetchedRecord)
	}
	return p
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
	data = bytes.Clone(data)
	s := p.shard(key)
	s.mu.Lock()
	if old, ok := s.records[string(key)]; ok {
		s.mu.Unlock()
		return old.data
	}
	r := prefetchedRecord{data: data, step: step}
	s.records[string(key)] = r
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
	start := time.Now()
	var reads uint64
	orig := read
	counted := func(key []byte) []byte { reads++; return orig(key) }
	defer func() {
		if it.walked {
			WalkProbeWalkedNs.Add(int64(time.Since(start)))
			WalkProbeWalkedReads.Add(reads)
		} else {
			WalkProbeNs.Add(int64(time.Since(start)))
			WalkProbeReads.Add(reads)
		}
	}()
	read = counted
	var slot []byte
	if it.storage {
		slot = it.slot[:]
	}
	v3.PrefetchPath(read, it.account[:], slot)
}
