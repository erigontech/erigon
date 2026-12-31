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

package txpool

import (
	"slices"
	"sync"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/erigontech/erigon/common"
)

type blobStore struct {
	mu      sync.RWMutex
	bundles map[common.Hash][]blobStoreEntry
	cells   *lru.Cache[common.Hash, *[goethkzg.CellsPerExtBlob]*goethkzg.Cell]
}

const blobCellsCacheSize = 256

type blobStoreEntry struct {
	bundle  PoolBlobBundle
	txnHash common.Hash
}

func newBlobStore() *blobStore {
	cells, _ := lru.New[common.Hash, *[goethkzg.CellsPerExtBlob]*goethkzg.Cell](blobCellsCacheSize)
	return &blobStore{bundles: make(map[common.Hash][]blobStoreEntry), cells: cells}
}

func (s *blobStore) put(blobHash, txnHash common.Hash, bundle PoolBlobBundle) {
	if bundle.Cells != nil {
		s.cells.Add(blobHash, bundle.Cells)
		bundle.Cells = nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bundles[blobHash] = append(s.bundles[blobHash], blobStoreEntry{bundle: bundle, txnHash: txnHash})
}

func (s *blobStore) remove(txnHash common.Hash, blobHashes []common.Hash) {
	if len(blobHashes) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range blobHashes {
		entries := s.bundles[h]
		i := slices.IndexFunc(entries, func(e blobStoreEntry) bool { return e.txnHash == txnHash })
		if i < 0 {
			continue
		}
		if len(entries) > 1 {
			s.bundles[h] = slices.Delete(entries, i, i+1)
			continue
		}
		delete(s.bundles, h)
		s.cells.Remove(h)
	}
}

func (s *blobStore) get(blobHashes []common.Hash) []PoolBlobBundle {
	bundles := make([]PoolBlobBundle, len(blobHashes))
	s.mu.RLock()
	defer s.mu.RUnlock()
	for i, h := range blobHashes {
		if entries := s.bundles[h]; len(entries) > 0 {
			bundles[i] = entries[len(entries)-1].bundle
			bundles[i].Cells, _ = s.cells.Get(h)
		}
	}
	return bundles
}
