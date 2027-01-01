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

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/types"
)

const (
	branchPrefetchQueue    = 1 << 16
	branchPrefetchPerTx    = 256
	branchPrefetchShards   = 64
	branchPrefetchMaxBytes = 1 << 30
)

type prefetchItem struct {
	key  [eip8297.StorageKeyLength]byte
	size uint8
}

func prefetchKey(key, slot []byte) prefetchItem {
	var it prefetchItem
	n := copy(it.key[:], key)
	it.size = uint8(n + copy(it.key[n:], slot))
	return it
}

type prefetchedRecord struct {
	data []byte
	step kv.Step
	refs *commitment.LeafRefs
}

func (r prefetchedRecord) size(key string) int64 {
	size := len(key) + len(r.data)
	if r.refs != nil {
		size += 32 * len(r.refs.Refs)
		for _, prefix := range r.refs.Prefixes {
			size += len(prefix)
		}
		for i := range r.refs.PBinInternal {
			ref := &r.refs.PBinInternal[i]
			size += 3*2 + len(ref.Left) + len(ref.Right) + len(ref.Hash) + len(ref.Prefix)
		}
	}
	return int64(size)
}

type prefetchedShard struct {
	mu      sync.RWMutex
	records map[string]prefetchedRecord
}

type branchPrefetcher struct {
	spareQueue chan chan prefetchItem

	bin       *branchPrefetcher
	binDomain kv.Domain
	work      chan prefetchItem
	stop      chan struct{}
	wg        sync.WaitGroup
	seed      maphash.Seed
	shards    [branchPrefetchShards]prefetchedShard
	bytes     *atomic.Int64

	dropped atomic.Uint64
}

func newBranchPrefetcher(ctx context.Context, db kv.TemporalRoDB, spareQueue chan chan prefetchItem) *branchPrefetcher {
	p := newPrefetchRecords()
	workers := v3.BranchPrefetchWorkers()
	if workers == 0 {
		return p
	}
	p.spareQueue = spareQueue
	select {
	case p.work = <-spareQueue:
	default:
		p.work = make(chan prefetchItem, branchPrefetchQueue)
	}
	ctx = kv.WithNonBlockingAcquire(ctx)
	for range workers {
		p.wg.Go(func() { p.run(ctx, db) })
	}
	return p
}

func newPrefetchRecords() *branchPrefetcher {
	p := &branchPrefetcher{seed: maphash.MakeSeed(), stop: make(chan struct{}), bytes: new(atomic.Int64)}
	for i := range p.shards {
		p.shards[i].records = make(map[string]prefetchedRecord)
	}
	return p
}

// hasWorkers is false with one P: then nothing fills the records, and add queues nothing.
func (p *branchPrefetcher) hasWorkers() bool { return p.work != nil }

func (p *branchPrefetcher) add(it prefetchItem) {
	if !p.hasWorkers() {
		return
	}
	select {
	case p.work <- it:
	default:
		p.dropped.Add(1)
	}
}

func (p *branchPrefetcher) addBinaryKey(key []byte) {
	p.add(prefetchKey(key, nil))
}

func (p *branchPrefetcher) addBinaryAccount(address []byte) {
	key := eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey)
	p.addBinaryKey(key)
	key[len(key)-1] = eip8297.CodeHashLeafKey
	p.addBinaryKey(key)
	key[len(key)-1] = eip8297.DelegationLeafKey
	p.addBinaryKey(key)
}

func (p *branchPrefetcher) addBinaryBAL(bal types.BlockAccessList) {
	var keys eip8297.DigestCache
	for i := range bal {
		ac := &bal[i]
		if len(ac.BalanceChanges)+len(ac.NonceChanges)+len(ac.CodeChanges)+len(ac.StorageChanges) == 0 {
			continue
		}
		p.addBinaryAccount(ac.Address[:])
		var latest *types.CodeChange
		for _, change := range ac.CodeChanges {
			if change != nil && (latest == nil || change.Index > latest.Index) {
				latest = change
			}
		}
		if latest != nil {
			hash := crypto.Keccak256Hash(latest.Bytecode)
			for i := range (len(latest.Bytecode) + eip8297.ChunkDataLen - 1) / eip8297.ChunkDataLen {
				p.addBinaryKey(eip8297.TreeKeyCodeChunk(hash, i))
			}
		}
		for _, sc := range ac.StorageChanges {
			slot := sc.Slot.Value()
			p.addBinaryKey(keys.StorageKey(ac.Address[:], slot[:]))
		}
	}
}

func (p *branchPrefetcher) close() {
	for {
		select {
		case <-p.work:
		default:
			close(p.stop)
			p.wg.Wait()
			if cap(p.work) != branchPrefetchQueue {
				return
			}
			select {
			case p.spareQueue <- p.work:
			default:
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
	if !ok || r.refs == nil || len(data) == 0 || len(r.data) != len(data) {
		return nil
	}
	if &r.data[0] != &data[0] && (len(r.refs.PBinInternal) == 0 || !bytes.Equal(r.data, data)) {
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
	if refs == nil {
		r.refs = pbt.ComputeLeafRefs(key, data)
	}
	s.records[string(key)] = r
	p.bytes.Add(r.size(string(key)))
	s.mu.Unlock()
	if refs != nil {
		if n := refs.add(key, data); n > 0 {
			p.bytes.Add(int64(32 * n)) // charged now, so the cap counts hashes that set publishes later
		}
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
		read := func(records *branchPrefetcher, domain kv.Domain, batch *pathLeafRefs) func([]byte) []byte {
			return func(key []byte) []byte {
				if data, _, ok := records.get(key); ok {
					return data
				}
				data, step, err := tx.GetLatest(domain, key, kv.GetLatestOptions{})
				if err != nil {
					return nil
				}
				return records.put(key, data, step, batch)
			}
		}
		p.walkChunk(it, read(p, kv.CommitmentDomain, &refs), read(p.bin, p.binDomain, nil), &refs)
		tx.Rollback()
	}
}

func (p *branchPrefetcher) walkChunk(it prefetchItem, read, readBin func(key []byte) []byte, refs *pathLeafRefs) {
	it.touch(read, readBin)
	refs.set(p)
	for range branchPrefetchPerTx - 1 {
		select {
		case next := <-p.work:
			next.touch(read, readBin)
			refs.set(p)
		default:
			return
		}
	}
}

func (it *prefetchItem) touch(read, readBin func(key []byte) []byte) {
	switch it.size {
	case 32:
		v3.PrefetchPath(read, it.key[:32], nil)
	case 64:
		v3.PrefetchPath(read, it.key[:32], it.key[32:64])
	default:
		pbt.PrefetchPath(readBin, it.key[:it.size])
	}
}
