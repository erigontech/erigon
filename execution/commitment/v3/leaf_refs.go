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
	"math/bits"
	"sync"

	"github.com/erigontech/erigon/execution/commitment"
)

const leafRefsMaxLeaves = 16

type leafRefsScratch struct {
	msgs      [leafRefsMaxLeaves][]byte
	encodings [leafRefsMaxLeaves * leafRefScratch]byte
}

var leafRefsScratchPool = sync.Pool{New: func() any { return new(leafRefsScratch) }}

type leafRefSource interface {
	LeafRefs(key, data []byte) *commitment.LeafRefs
}

func leafRefsOf(ctx brancher, key, data []byte) *commitment.LeafRefs {
	if s, ok := ctx.(leafRefSource); ok {
		return s.LeafRefs(key, data)
	}
	return nil
}

func (c *meteredContext) LeafRefs(key, data []byte) *commitment.LeafRefs {
	return leafRefsOf(c.PatriciaContext, key, data)
}

func ComputeLeafRefs(key, data []byte) (*commitment.LeafRefs, error) {
	if len(key) < 2 || len(data) == 0 {
		return nil, nil
	}
	plane, depth := key[0], int(key[len(key)-1])
	if depth == 0 || depth > 63 || plane != PlaneAccount && plane != PlaneStorage || Validate(data, depth) != nil {
		return nil, nil
	}
	record := Record{data: data, depth: depth}
	l := record.layout()
	if l.leaf == 0 {
		return nil, nil
	}
	var path [64]byte
	n := node{path: path[:depth], record: record, layout: l, plane: plane, childMask: l.child, leafMask: l.leaf, hashMask: l.child &^ l.leaf}
	var inline [leafRefScratch]byte
	var firstLongLen int
	var firstNib int
	var mask uint16
	for m := l.leaf; m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		encoded, err := appendLeafEncoding(&n, nib, false, inline[:0])
		if err != nil {
			return nil, err
		}
		if len(encoded) < 32 {
			continue
		}
		firstLongLen = len(encoded)
		firstNib = nib
		mask |= uint16(1) << nib
		break
	}
	if firstLongLen == 0 {
		return nil, nil
	}
	scratch := leafRefsScratchPool.Get().(*leafRefsScratch)
	defer func(s *leafRefsScratch) {
		clear(s.msgs[:])
		leafRefsScratchPool.Put(s)
	}(scratch)
	msgs := scratch.msgs[:0]
	encodings := scratch.encodings[:firstLongLen]
	copy(encodings, inline[:firstLongLen])
	msgs = append(msgs, encodings)
	for m := l.leaf &^ ((uint16(1) << uint(firstNib+1)) - 1); m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		start := len(encodings)
		encoded, err := appendLeafEncoding(&n, nib, false, encodings)
		if err != nil {
			return nil, err
		}
		encodings = encoded
		if len(encoded)-start < 32 {
			continue
		}
		mask |= uint16(1) << nib
		msgs = append(msgs, encoded[start:])
	}
	refs := &commitment.LeafRefs{Mask: mask, Refs: make([][32]byte, len(msgs))}
	sumMany256(msgs, refs.Refs)
	return refs, nil
}

func (n *node) cachedLeafRef(nib int) ([]byte, bool) {
	r := n.refs
	bit := uint16(1) << nib
	if r == nil || r.Mask&bit == 0 || !n.stored(nib) {
		return nil, false
	}
	return r.Refs[bits.OnesCount16(r.Mask&(bit-1))][:], true
}
