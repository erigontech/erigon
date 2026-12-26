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
	"hash/maphash"
	"sync"

	"github.com/erigontech/erigon/common"
)

var signatureHashSeed = maphash.MakeSeed()

type seenValidators struct {
	mu         sync.RWMutex
	bits       bitset
	signatures map[uint64]uint64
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

func (s *seenValidators) claimOrRestore(index uint64, signature common.Bytes96, immediate bool) (restore bool, err error) {
	if s.claim(index) {
		return false, nil
	}
	if immediate && s.signatureMatches(index, signature) {
		return true, nil
	}
	return false, ErrIgnore
}

func (s *seenValidators) remember(index uint64, signature common.Bytes96) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.signatures == nil {
		s.signatures = make(map[uint64]uint64)
	}
	s.signatures[index] = maphash.Bytes(signatureHashSeed, signature[:])
}

func (s *seenValidators) signatureMatches(index uint64, signature common.Bytes96) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	digest, ok := s.signatures[index]
	return ok && digest == maphash.Bytes(signatureHashSeed, signature[:])
}
