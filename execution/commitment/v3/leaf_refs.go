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

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/execution/commitment"
)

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
	var small [2 * leafRefScratch]byte
	var msgs [16][]byte
	enc, count := small[:0], 0
	if bits.OnesCount16(l.leaf) > 2 {
		var encodings [16 * leafRefScratch]byte
		enc = encodings[:0]
	}
	var mask uint16
	for m := l.leaf; m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		start := len(enc)
		var err error
		if enc, err = appendLeafEncoding(&n, nib, false, enc); err != nil {
			return nil, err
		}
		if len(enc)-start < 32 {
			continue
		}
		mask |= uint16(1) << nib
		msgs[count] = enc[start:]
		count++
	}
	if mask == 0 {
		return nil, nil
	}
	refs := &commitment.LeafRefs{Mask: mask, Refs: make([][32]byte, count)}
	keccak.SumMany256(msgs[:count], refs.Refs)
	return refs, nil
}

// LeafRefBatch hashes the long leaves of many records in one keccak.SumMany256 call, so records with one or two
// long leaves fill its lanes too.
type LeafRefBatch struct {
	enc  []byte
	ends []int
	msgs [][]byte
	refs []*commitment.LeafRefs
}

// Add appends the record's long leaves to the batch. The returned refs get their hashes in Hash; nil when the
// record has no long leaf.
func (b *LeafRefBatch) Add(key, data []byte) (*commitment.LeafRefs, error) {
	var path [64]byte
	n, ok := leafRefNode(key, data, &path)
	if !ok {
		return nil, nil
	}
	encLen, endsLen := len(b.enc), len(b.ends)
	enc, ends, mask, err := appendLongLeaves(&n, b.enc, b.ends)
	if err != nil || mask == 0 {
		b.enc, b.ends = enc[:encLen], ends[:endsLen]
		return nil, err
	}
	b.enc, b.ends = enc, ends
	refs := &commitment.LeafRefs{Mask: mask}
	b.refs = append(b.refs, refs)
	return refs, nil
}

// Hash fills the refs returned by Add since the last Hash and empties the batch.
func (b *LeafRefBatch) Hash() {
	if len(b.refs) == 0 {
		return
	}
	out := make([][32]byte, len(b.ends))
	if len(b.ends) < 3 {
		sumEach(b.enc, b.ends, out)
	} else {
		b.msgs = b.msgs[:0]
		start := 0
		for _, end := range b.ends {
			b.msgs, start = append(b.msgs, b.enc[start:end]), end
		}
		keccak.SumMany256(b.msgs, out)
		clear(b.msgs)
	}
	for _, r := range b.refs {
		n := bits.OnesCount16(r.Mask)
		r.Refs, out = out[:n:n], out[n:]
	}
	clear(b.refs)
	b.enc, b.ends, b.refs = b.enc[:0], b.ends[:0], b.refs[:0]
}

func leafRefNode(key, data []byte, path *[64]byte) (node, bool) {
	if len(key) < 2 || len(data) == 0 {
		return node{}, false
	}
	plane, depth := key[0], int(key[len(key)-1])
	if depth == 0 || depth > 63 || plane != PlaneAccount && plane != PlaneStorage || Validate(data, depth) != nil {
		return node{}, false
	}
	record := Record{data: data, depth: depth}
	l := record.layout()
	if l.leaf == 0 {
		return node{}, false
	}
	return node{path: path[:depth], record: record, layout: l, plane: plane, childMask: l.child, leafMask: l.leaf, hashMask: l.child &^ l.leaf}, true
}

// appendLongLeaves appends the leaf encodings of 32 bytes or more to enc and the end of each to ends.
func appendLongLeaves(n *node, enc []byte, ends []int) (_ []byte, _ []int, mask uint16, err error) {
	for m := n.leafMask; m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		start := len(enc)
		next, err := appendLeafEncoding(n, nib, false, enc)
		if err != nil {
			return enc, ends, 0, err
		}
		if enc = next; len(enc)-start < 32 {
			enc = enc[:start]
			continue
		}
		mask |= uint16(1) << nib
		ends = append(ends, len(enc))
	}
	return enc, ends, mask, nil
}

// sumEach hashes enc[ends[i-1]:ends[i]] into out[i].
func sumEach(enc []byte, ends []int, out [][32]byte) {
	start := 0
	for i, end := range ends {
		out[i], start = keccak.Sum256(enc[start:end]), end
	}
}

func (n *node) cachedLeafRef(nib int) ([]byte, bool) {
	r := n.refs
	bit := uint16(1) << nib
	if r == nil || r.Mask&bit == 0 || !n.stored(nib) {
		return nil, false
	}
	return r.Refs[bits.OnesCount16(r.Mask&(bit-1))][:], true
}
