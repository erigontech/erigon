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
	"fmt"
	"math/bits"
)

// Said is what a layered store answers for one key.
type Said string

const (
	SaidRecord    Said = "record"
	SaidTombstone Said = "tombstone"
	SaidNothing   Said = "nothing"
)

// SaidOf reads an answer. A zero-length value is how a domain records a delete,
// so it is an answer and not absence.
func SaidOf(data []byte) Said {
	switch {
	case data == nil:
		return SaidNothing
	case len(data) == 0:
		return SaidTombstone
	default:
		return SaidRecord
	}
}

// LayeredRead answers one node key with the bytes the layer stack resolves to
// and the name of the layer that supplied them.
type LayeredRead func(key []byte) (data []byte, layer string, err error)

// BrokenClaim is a child record a parent's hash asserts and the store does not
// supply.
type BrokenClaim struct {
	ParentKey   []byte
	ParentLayer string
	ParentDepth int
	Nibble      int
	ChildKey    []byte
	ChildDepth  int
	ChildLayer  string
	ChildSaid   Said
}

func (b BrokenClaim) String() string {
	return fmt.Sprintf("%x at depth %d (%s) claims nibble %x, but %x at depth %d is %s in %s",
		b.ParentKey, b.ParentDepth, b.ParentLayer, b.Nibble, b.ChildKey, b.ChildDepth, b.ChildSaid, b.ChildLayer)
}

// ParseNodeKey splits a node key into the parts NodeKey built it from.
func ParseNodeKey(key []byte) (tag byte, addrHash, path []byte, ok bool) {
	if len(key) < 2 {
		return 0, nil, nil, false
	}
	tag = key[0]
	hashLen := 0
	switch tag {
	case tagAccountNode:
	case tagStorageNode:
		hashLen = 32
	default:
		return 0, nil, nil, false
	}
	depth := int(key[len(key)-1])
	if depth > 64 || len(key) != 1+hashLen+PackedLen(depth)+1 {
		return 0, nil, nil, false
	}
	return tag, key[1 : 1+hashLen], unpackPath(key[1+hashLen:len(key)-1], depth, nil), true
}

// CheckClaims reports every child the record names that the store does not
// answer with a record of its own.
func CheckClaims(parentKey, parentValue []byte, parentLayer string, read LayeredRead) ([]BrokenClaim, error) {
	tag, addrHash, parentPath, ok := ParseNodeKey(parentKey)
	if !ok {
		return nil, fmt.Errorf("%w: %x", errNodeKey, parentKey)
	}
	if len(parentValue) == 0 {
		return nil, nil
	}
	depth := len(parentPath)
	if err := Validate(parentValue, depth); err != nil {
		return nil, err
	}
	record := Record{data: parentValue, depth: depth}
	if record.isLeafRoot() {
		return nil, nil
	}
	l := record.layout()

	var broken []BrokenClaim
	claim := func(nib int, childPath []byte) error {
		childKey := NodeKey(tag, addrHash, childPath, nil)
		data, childLayer, err := read(childKey)
		if err != nil {
			return err
		}
		said := SaidOf(data)
		if said == SaidRecord {
			return nil
		}
		broken = append(broken, BrokenClaim{
			ParentKey:   parentKey,
			ParentLayer: parentLayer,
			ParentDepth: depth,
			Nibble:      nib,
			ChildKey:    childKey,
			ChildDepth:  len(childPath),
			ChildLayer:  childLayer,
			ChildSaid:   said,
		})
		return nil
	}

	if selfExt := record.SelfExt(); len(selfExt) != 0 {
		if err := claim(bits.TrailingZeros16(l.child), decodeExtensionInto(selfExt, nil)); err != nil {
			return nil, err
		}
		return broken, nil
	}
	childPath := make([]byte, 0, 64)
	for m := l.tree(); m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		childPath = append(append(append(childPath[:0], parentPath...), byte(nib)), decodeExtensionInto(record.extAt(l, nib), nil)...)
		if err := claim(nib, childPath); err != nil {
			return nil, err
		}
	}
	return broken, nil
}
