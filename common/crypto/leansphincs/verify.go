// Copyright 2026 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
// (modifications)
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

// Package leansphincs verifies leanSPHINCS signatures as specified in
// [ethereum/lean-sphincs]. The two key profiles use the same verifier.
//
// [ethereum/lean-sphincs]: https://github.com/ethereum/lean-sphincs/blob/27c690a43fef4df2077002ab50bbbd0fd5c79f49/formal/Scheme/Spec.lean
package leansphincs

import (
	"bytes"
	"encoding/binary"
)

const (
	MessageSize   = 40
	PublicKeySize = 2 * n // PK.seed || PK.root
	SignatureSize = n + forsSigSize + layers*wotsSigSize + treeHeight*n

	layers     = 3
	treeHeight = 5 + 5 + 20 // total hypertree height; equals the sum of layerHeights
	context    = "leanSPHINCS:160-v1"
)

// layerHeights are the heights of the hypertree layers, bottom first.
var layerHeights = [layers]uint32{5, 5, 20}

// md is the byte length holding the forsTrees indices of forsHeight bits each.
const md = (forsTrees*forsHeight + 7) / 8

// frame is FIPS 205's framing of a message under the context:
// 0x00 || len(context) || context.
var frame = append([]byte{0, byte(len(context))}, context...)

// position returns the tree and leaf of the hypertree index at a layer.
func position(index uint32, layer int) (tree uint64, leaf uint32) {
	e := index
	for l := range layer {
		e >>= layerHeights[l]
	}
	return uint64(e >> layerHeights[layer]), e & (1<<layerHeights[layer] - 1)
}

// digest is FIPS 205's H_msg, Keccak-256(R || P || root || frame || m): the
// first forsTrees*forsHeight bits are the FORS indices, forsHeight bits each.
// The hypertree leaf index follows: the low 25 bits of the next four bytes
// select the tree, and the low 5 bits of the fifth byte its bottom-layer leaf.
func (h *hasher) digest(r, pub, msg []byte) (index uint32, indices [forsTrees]uint32) {
	h.kh.Reset()
	_, _ = h.kh.Write(r)
	_, _ = h.kh.Write(pub)
	_, _ = h.kh.Write(frame)
	_, _ = h.kh.Write(msg)
	_, _ = h.kh.Read(h.out[:])
	d := &h.out
	for c := range indices {
		bit := c * forsHeight
		w := binary.BigEndian.Uint32(d[bit/8:])
		indices[c] = w >> (32 - forsHeight - bit%8) & (1<<forsHeight - 1)
	}
	tree := binary.BigEndian.Uint32(d[md:]) & (1<<(treeHeight-5) - 1)
	leaf := uint32(d[md+4]) & (1<<5 - 1)
	return tree<<5 | leaf, indices
}

// Verify reports whether sig is a valid leanSPHINCS signature of msg under
// the public key pub. It returns false for any malformed input.
func Verify(pub, msg, sig []byte) bool {
	if len(pub) != PublicKeySize || len(msg) != MessageSize || len(sig) != SignatureSize {
		return false
	}
	h := newHasher(pub[:n])
	index, indices := h.digest(sig[:n], pub, msg)
	tree, leaf := position(index, 0)
	m := h.forsPkFromSig(tree, leaf, &indices, sig[n:n+forsSigSize])
	at := n + forsSigSize
	for layer := range layers {
		tree, leaf := position(index, layer)
		var ok bool
		if m, ok = h.wotsPkFromSig(byte(layer), tree, leaf, &m, sig[at:at+wotsSigSize]); !ok {
			return false
		}
		at += wotsSigSize
		height := int(layerHeights[layer]) * n
		m = h.climb(m, leaf, sig[at:at+height], func(z, i uint32) {
			h.setAdrs(byte(layer), tree, adrsTree, 0, z, i)
		})
		at += height
	}
	return bytes.Equal(m[:], pub[n:])
}
