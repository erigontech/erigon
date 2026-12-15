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

package services

import (
	"slices"
	"sync"
)

type seenValidators struct {
	mu   sync.RWMutex
	bits []uint64
}

func (s *seenValidators) contains(index uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	word := index / 64
	return word < uint64(len(s.bits)) && s.bits[word]&(1<<(index%64)) != 0
}

func (s *seenValidators) claim(index uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	word, mask := index/64, uint64(1)<<(index%64)
	if word >= uint64(len(s.bits)) {
		s.bits = slices.Grow(s.bits, int(word)+1-len(s.bits))[:word+1]
	}
	if s.bits[word]&mask != 0 {
		return false
	}
	s.bits[word] |= mask
	return true
}
