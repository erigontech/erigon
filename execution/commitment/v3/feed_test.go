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
	"math/rand"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
)

// feedKeys returns accounts and slots of a few addresses in random order, as Updates.Drain gives them.
func feedKeys(n int, seed int64) []feedEntry {
	rng := rand.New(rand.NewSource(seed))
	items := make([]feedEntry, 0, n)
	addr := make([]byte, 20)
	for len(items) < n {
		rng.Read(addr)
		if rng.Intn(2) == 0 {
			items = append(items, feedEntry{plainKey: string(addr)})
		}
		for range rng.Intn(100) {
			slot := make([]byte, 32)
			rng.Read(slot)
			items = append(items, feedEntry{plainKey: string(append(bytes.Clone(addr), slot...))})
		}
	}
	items = items[:n]
	rng.Shuffle(n, func(i, j int) { items[i], items[j] = items[j], items[i] })
	return items
}

// uncachedHashedKey is KeyToHexNibbleHash without the keccak cache that hashFeed fills.
func uncachedHashedKey(key []byte) []byte {
	if len(key) <= length.Addr {
		h := keccak.Sum256(key)
		out := make([]byte, 64)
		nibbles.Expand(h[:], out)
		return out
	}
	out := make([]byte, 128)
	h := keccak.Sum256(key[:length.Addr])
	nibbles.Expand(h[:], out)
	h = keccak.Sum256(key[length.Addr:])
	nibbles.Expand(h[:], out[64:])
	return out
}

func TestHashFeedMatchesKeyToHexNibbleHash(t *testing.T) {
	for _, tc := range []struct{ n, workers int }{
		{3 * hashParallelMin, 1},
		{3 * hashParallelMin, 4},
		{hashParallelMin + 1, 64}, // more workers than batches, and a one-key last batch
	} {
		items := feedKeys(tc.n, 1)
		hashFeed(items, tc.workers)
		for i, e := range items {
			require.Equal(t, uncachedHashedKey([]byte(e.plainKey)), e.hashedKey, "keys %d, workers %d, item %d", tc.n, tc.workers, i)
		}
	}
}

func TestHashFeedBatchOwnership(t *testing.T) {
	items := make([]feedEntry, hashBatch+1)
	for i := range items {
		key := make([]byte, length.Addr+32*(i%2))
		key[0] = byte(i)
		items[i].plainKey = string(key)
	}
	hashFeed(items, 1)
	for i := range items {
		path := items[i].hashedKey
		require.Equal(t, len(path), cap(path))
		require.Equal(t, uncachedHashedKey([]byte(items[i].plainKey)), path)
		clear(path)
	}
}
