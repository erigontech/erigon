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

import "sync"

type seenValidators struct {
	mu      sync.RWMutex
	bits    bitset
	pending map[uint64]struct{}
}

func (s *seenValidators) contains(index uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bits.contains(index)
}

func (s *seenValidators) claim(index uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bits.claim(index)
}

func (s *seenValidators) claimPending(index uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.bits.claim(index) {
		return false
	}
	if s.pending == nil {
		s.pending = make(map[uint64]struct{})
	}
	s.pending[index] = struct{}{}
	return true
}

func (s *seenValidators) isPending(index uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.pending[index]
	return ok
}

func (s *seenValidators) releasePending(index uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, index)
}

func (s *seenValidators) claimOrErrIgnore(index uint64) error {
	if !s.claim(index) {
		return ErrIgnore
	}
	return nil
}
