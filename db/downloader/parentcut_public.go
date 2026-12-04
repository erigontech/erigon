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

package downloader

import (
	"sync"

	"github.com/anacrolix/torrent/metainfo"
)

// PublicSet names the torrents a fork node may exchange with anyone: the
// parent's manifest pinned at the cut and the files it lists. Everything else
// is the fork's own, and private to its members.
type PublicSet struct {
	mu     sync.RWMutex
	public map[metainfo.Hash]struct{}
}

// NewPublicSet starts from the parent manifest the fork pins. A zero hash
// pins none, so nothing is public.
func NewPublicSet(parentManifest metainfo.Hash) *PublicSet {
	s := &PublicSet{public: map[metainfo.Hash]struct{}{}}
	if parentManifest != (metainfo.Hash{}) {
		s.public[parentManifest] = struct{}{}
	}
	return s
}

// Add records files the parent's manifest lists.
func (s *PublicSet) Add(hashes ...metainfo.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range hashes {
		s.public[h] = struct{}{}
	}
}

// Private reports whether h may be exchanged with fork members only.
func (s *PublicSet) Private(h metainfo.Hash) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.public[h]
	return !ok
}
