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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/commitment"
)

// feedKeys mixes accounts, runs of slots under one address and an account followed by its own slots, with runs
// longer than one hash batch.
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
	return items[:n]
}

func TestHashFeedMatchesKeyToHexNibbleHash(t *testing.T) {
	for _, workers := range []int{1, 4} {
		items := feedKeys(3*hashParallelMin, 1)
		hashFeed(items, workers)
		for i, e := range items {
			require.Equal(t, commitment.KeyToHexNibbleHash([]byte(e.plainKey)), e.hashedKey, "workers %d, item %d", workers, i)
		}
	}
}
