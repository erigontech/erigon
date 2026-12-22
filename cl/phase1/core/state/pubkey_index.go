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
	"encoding/binary"
	"math"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// pubkeyIndexBase is immutable after construction and shared by a state and its copies.
type pubkeyIndexBase struct {
	// prefixes maps key bytes 8..15 to the index, or to collidedPrefix when several keys share them.
	// A PQ key in its 48-byte form starts with 8 zero bytes, and a legacy-derived XMSS key ends with 8 zero bytes.
	prefixes   map[uint64]uint64
	collided   map[[48]byte]uint64
	length     int
	duplicates bool
}

const collidedPrefix = math.MaxUint64

func pubkeyPrefix(key *[48]byte) uint64 { return binary.LittleEndian.Uint64(key[8:16]) }

func (b *pubkeyIndexBase) addCollided(key [48]byte, index uint64) {
	if b.collided == nil {
		b.collided = make(map[[48]byte]uint64)
	}
	if _, ok := b.collided[key]; ok {
		b.duplicates = true
	}
	b.collided[key] = index
}

// pubkeyIndex answers from delta first, then from base. delta holds every registry key from limit on;
// limit only bounds how much of base pubkeyIndexFromBase may reuse.
type pubkeyIndex struct {
	base          *pubkeyIndexBase
	limit         int
	delta         map[[48]byte]uint64
	syncCommittee *syncCommitteeIndices
}

// syncCommitteeIndices is immutable after construction and shared by a state and its copies.
type syncCommitteeIndices struct {
	committee []byte
	indices   []uint64
}

func newPubkeyIndex(validators *solid.ValidatorSet) pubkeyIndex {
	length := validators.Length()
	base := &pubkeyIndexBase{prefixes: make(map[uint64]uint64, length), length: length}
	for index, validator := range validators.All(0, length) {
		key := validator.PublicKey()
		prefix := pubkeyPrefix(&key)
		first, seen := base.prefixes[prefix]
		switch {
		case !seen:
			base.prefixes[prefix] = uint64(index)
			continue
		case first != collidedPrefix:
			base.addCollided(validators.Get(int(first)).PublicKey(), first)
			base.prefixes[prefix] = collidedPrefix
		}
		base.addCollided(key, uint64(index))
	}
	return pubkeyIndex{base: base, limit: length}
}

func pubkeyIndexFromBase(src pubkeyIndex, validators *solid.ValidatorSet) pubkeyIndex {
	from := min(src.limit, validators.Length())
	// A duplicate key keeps its last index, which a shorter registry may not see.
	if src.base == nil || (from < src.base.length && src.base.duplicates) {
		return newPubkeyIndex(validators)
	}
	copied := pubkeyIndex{base: src.base, limit: from}
	if deltaLength := validators.Length() - from; deltaLength > 0 {
		copied.delta = make(map[[48]byte]uint64, deltaLength)
	}
	for index, validator := range validators.All(from, validators.Length()) {
		copied.delta[validator.PublicKey()] = uint64(index)
	}
	return copied
}

func (p *pubkeyIndex) add(key [48]byte, index uint64) {
	if p.delta == nil {
		p.delta = make(map[[48]byte]uint64)
	}
	p.delta[key] = index
	p.syncCommittee = nil
}

func (p *pubkeyIndex) get(key [48]byte, validators *solid.ValidatorSet) (uint64, bool) {
	index, ok := p.delta[key]
	if !ok && p.base != nil {
		index, ok = p.base.prefixes[pubkeyPrefix(&key)]
		if index == collidedPrefix {
			index, ok = p.base.collided[key]
		}
	}
	if !ok || index >= uint64(validators.Length()) || validators.Get(int(index)).PublicKey() != key {
		return 0, false
	}
	return index, true
}
