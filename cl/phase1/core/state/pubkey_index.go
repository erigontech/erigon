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

package state

import (
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// maxPubKeySize bounds the key sizes a validator record can carry today.
const maxPubKeySize = 64

// pubKeyKey is a comparable map key for a variable-length public key.
type pubKeyKey struct {
	n uint8
	b [maxPubKeySize]byte
}

func makePubKeyKey(key []byte) (pubKeyKey, bool) {
	if len(key) > maxPubKeySize {
		return pubKeyKey{}, false
	}
	k := pubKeyKey{n: uint8(len(key))}
	copy(k.b[:], key)
	return k, true
}

// pubkeyIndexBase is immutable after construction and shared by a state and its copies.
type pubkeyIndexBase struct {
	entries map[pubKeyKey]uint64
	length  int
}

// pubkeyIndex answers from delta first, then from base entries below limit.
// A state whose registry is shorter than base's must not see the entries past limit.
type pubkeyIndex struct {
	base  *pubkeyIndexBase
	limit int
	delta map[pubKeyKey]uint64
}

func newPubkeyIndex(validators *solid.ValidatorSet) pubkeyIndex {
	length := validators.Length()
	entries := make(map[pubKeyKey]uint64, length)
	for index, validator := range validators.All(0, length) {
		if key, ok := makePubKeyKey(validator.PublicKeyBytes()); ok {
			entries[key] = uint64(index)
		}
	}
	return pubkeyIndex{base: &pubkeyIndexBase{entries: entries, length: length}, limit: length}
}

func pubkeyIndexFromBase(src pubkeyIndex, validators *solid.ValidatorSet) pubkeyIndex {
	from := min(src.limit, validators.Length())
	// A duplicate key keeps its last index, which a shorter registry may not see.
	if src.base == nil || (from < src.base.length && len(src.base.entries) != src.base.length) {
		return newPubkeyIndex(validators)
	}
	copied := pubkeyIndex{base: src.base, limit: from}
	if deltaLength := validators.Length() - from; deltaLength > 0 {
		copied.delta = make(map[pubKeyKey]uint64, deltaLength)
	}
	for index, validator := range validators.All(from, validators.Length()) {
		key, ok := makePubKeyKey(validator.PublicKeyBytes())
		if !ok {
			continue
		}
		copied.delta[key] = uint64(index)
	}
	return copied
}

func (p *pubkeyIndex) add(key []byte, index uint64) {
	k, ok := makePubKeyKey(key)
	if !ok {
		return
	}
	if p.delta == nil {
		p.delta = make(map[pubKeyKey]uint64)
	}
	p.delta[k] = index
}

func (p *pubkeyIndex) get(key []byte) (uint64, bool) {
	k, ok := makePubKeyKey(key)
	if !ok {
		return 0, false
	}
	if index, ok := p.delta[k]; ok {
		return index, true
	}
	if p.base == nil {
		return 0, false
	}
	if index, ok := p.base.entries[k]; ok && index < uint64(p.limit) {
		return index, true
	}
	return 0, false
}
