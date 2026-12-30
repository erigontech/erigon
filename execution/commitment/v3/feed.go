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

package v3

import (
	"bytes"
	"context"
	"runtime"
	"slices"
	"strings"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
)

const hashParallelMin = 2048

type feedEntry struct {
	plainKey  string
	hashedKey []byte
	update    *commitment.Update
}

func hashFeed(items []feedEntry, workers int) {
	if len(items) < hashParallelMin {
		workers = 1
	}
	parallelFor((len(items)+hashBatch-1)/hashBatch, workers, 1, func(b int) {
		hashFeedBatch(items[b*hashBatch : min((b+1)*hashBatch, len(items))])
	})
}

const hashBatch = 64

// hashFeedBatch hashes the keys of up to hashBatch items. Inputs the keccak cache misses are hashed in one
// keccak.SumMany256 call.
func hashFeedBatch(items []feedEntry) {
	var (
		hashes     [2 * hashBatch]common.Hash
		misses     [2 * hashBatch][]byte
		missAt     [2 * hashBatch]int
		missHashes [2 * hashBatch][32]byte
		offsets    [hashBatch + 1]int
		n, m       int
	)
	hash := func(d []byte) {
		if h, ok := crypto.Keccak256Cached(d); ok {
			hashes[n] = h
		} else {
			misses[m], missAt[m] = d, n
			m++
		}
		n++
	}
	for i := range items {
		key := common.ToBytesZeroCopy(items[i].plainKey)
		hash(key[:min(len(key), length.Addr)])
		if len(key) > length.Addr {
			hash(key[length.Addr:])
		}
		offsets[i+1] = 64 * n
	}
	keccak.SumMany256(misses[:m], missHashes[:m])
	for j := range m {
		hashes[missAt[j]] = missHashes[j]
		crypto.Keccak256CachePut(misses[j], missHashes[j])
	}
	paths := make([]byte, 64*n)
	for j := range n {
		nibbles.Expand(hashes[j][:], paths[64*j:])
	}
	for i := range items {
		items[i].hashedKey = paths[offsets[i]:offsets[i+1]:offsets[i+1]]
	}
}

func compareFeed(a, b feedEntry) int {
	if c := bytes.Compare(a.hashedKey, b.hashedKey); c != 0 {
		return c
	}
	return strings.Compare(a.plainKey, b.plainKey)
}

func bucketBy[T any](items []T, bucket func(*T) int) [257]int {
	var bounds [257]int
	for i := range items {
		bounds[bucket(&items[i])+1]++
	}
	for b := 1; b < len(bounds); b++ {
		bounds[b] += bounds[b-1]
	}
	next := bounds
	for b := range 256 {
		for next[b] < bounds[b+1] {
			for c := bucket(&items[next[b]]); c != b; c = bucket(&items[next[b]]) {
				items[next[b]], items[next[c]] = items[next[c]], items[next[b]]
				next[c]++
			}
			next[b]++
		}
	}
	return bounds
}

func partitionFeed(items []feedEntry, workers int) ([]storageTask, []accountEntry, int, error) {
	bounds := bucketBy(items, func(e *feedEntry) int { return int(e.hashedKey[0])<<4 | int(e.hashedKey[1]) })
	var storage [256][]storageTask
	var accounts [256][]accountEntry
	var errs [256]error
	parallelFor(256, workers, 1, func(b int) {
		bucket := items[bounds[b]:bounds[b+1]]
		slices.SortFunc(bucket, compareFeed)
		storage[b], accounts[b], errs[b] = partitionSorted(bucket)
	})
	offset := 0
	for b, err := range &errs {
		if err != nil {
			return nil, nil, 0, err
		}
		offsetStorage(accounts[b], offset)
		offset += len(storage[b])
	}
	return slices.Concat(storage[:]...), slices.Concat(accounts[:]...), len(items), nil
}

func offsetStorage(accounts []accountEntry, offset int) {
	for i := range accounts {
		if accounts[i].storageIndex >= 0 {
			accounts[i].storageIndex += offset
		}
	}
}

func partitionUpdates(ctx context.Context, updates *commitment.Updates, workers int, sorted func([]feedEntry) error) ([]storageTask, []accountEntry, int, error) {
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	items := make([]feedEntry, 0, updates.Size())
	if err := updates.Drain(func(plainKey string, update *commitment.Update) error {
		items = append(items, feedEntry{plainKey: plainKey, update: update})
		return nil
	}); err != nil {
		return nil, nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	hashFeed(items, workers)
	if workers > 1 && len(items) >= hashParallelMin && sorted == nil {
		return partitionFeed(items, workers)
	}
	slices.SortFunc(items, compareFeed)
	if sorted != nil {
		if err := sorted(items); err != nil {
			return nil, nil, 0, err
		}
	}

	storage, accounts, err := partitionSorted(items)
	return storage, accounts, len(items), err
}

func partitionAccounts(feed []commitment.FeedAccount, workers int) ([]storageTask, []accountEntry) {
	if len(feed) == 0 {
		return nil, nil
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	bounds := bucketBy(feed, func(a *commitment.FeedAccount) int { return int(a.Hash[0]) })
	var storage [256][]storageTask
	accounts := make([]accountEntry, len(feed))
	parallelFor(256, workers, 1, func(b int) {
		bucket := feed[bounds[b]:bounds[b+1]]
		if len(bucket) == 0 {
			return
		}
		slices.SortFunc(bucket, func(x, y commitment.FeedAccount) int { return bytes.Compare(x.Hash[:], y.Hash[:]) })
		keys, tasks := len(bucket), 0
		for i := range bucket {
			keys += len(bucket[i].Slots)
			if u := bucket[i].Update; len(bucket[i].Slots) != 0 || u != nil && (u.Deleted() || u.DeleteStorageSubtree) {
				tasks++
			}
		}
		nibs := make([]byte, 64*keys)
		entries := make([]storageEntry, keys-len(bucket))
		expand := func(hash *[32]byte) []byte {
			out := nibs[:64:64]
			nibs = nibs[64:]
			nibbles.Expand(hash[:], out)
			return out
		}
		p := &partitioner{
			accounts: accounts[bounds[b]:bounds[b+1]:bounds[b+1]],
			storage:  make([]storageTask, 0, tasks),
		}
		for i := range bucket {
			fa := &bucket[i]
			p.accounts[i] = accountEntry{hashedKey: expand(&fa.Hash), update: fa.Update, storageIndex: -1}
			if len(fa.Slots) == 0 {
				continue
			}
			slices.SortFunc(fa.Slots, func(x, y commitment.FeedSlot) int { return bytes.Compare(x.Hash[:], y.Hash[:]) })
			task := storageTask{addrHash: fa.Hash, entries: entries[:len(fa.Slots):len(fa.Slots)]}
			entries = entries[len(fa.Slots):]
			for j := range fa.Slots {
				v := fa.Slots[j].Value
				task.entries[j] = storageEntry{path: expand(&fa.Slots[j].Hash), value: v, deleted: len(v) == 0}
			}
			p.accounts[i].storageIndex = len(p.storage)
			p.storage = append(p.storage, task)
		}
		storage[b], _ = p.done()
	})
	offset := 0
	for b := range storage {
		if len(storage[b]) > 0 {
			offsetStorage(accounts[bounds[b]:bounds[b+1]], offset)
			offset += len(storage[b])
		}
	}
	return slices.Concat(storage[:]...), accounts
}
