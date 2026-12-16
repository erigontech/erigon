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
	"sync"

	"github.com/erigontech/erigon/common"
)

type seenValidators struct {
	mu            sync.RWMutex
	bits          bitset
	signatures    []common.Bytes96
	signatureBits bitset
	pending       map[uint64]struct{}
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

func (s *seenValidators) remember(index uint64, signature common.Bytes96) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= uint64(len(s.signatures)) {
		s.signatures = append(s.signatures, make([]common.Bytes96, index+1-uint64(len(s.signatures)))...)
	}
	s.signatures[index] = signature
	s.signatureBits.claim(index)
	delete(s.pending, index)
}

func (s *seenValidators) signatureMatches(index uint64, signature common.Bytes96) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.signatureBits.contains(index) && s.signatures[index] == signature
}
