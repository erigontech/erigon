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

// Package leansphincs verifies leanSPHINCS, the stateless hash-based
// post-quantum signature scheme proposed for Ethereum transactions.
//
// leanSPHINCS is SLH-DSA (FIPS 205) over Keccak-256 truncated to 18 bytes,
// with a WOTS+C one-time signature, a FORS few-time signature of 16 trees of
// height 10, and a three-layer hypertree of heights 5, 5 and 18.
//
// The reference is the Lean specification in [ethereum/lean-sphincs], module
// Scheme/Spec.lean, which evm/sphincs.py there follows.
//
// [ethereum/lean-sphincs]: https://github.com/ethereum/lean-sphincs/tree/e03316dff00781c6e11a9ddaba15d3f6b63a87d5
package leansphincs

import "bytes"

// Sizes of the scheme's byte strings.
const (
	MessageSize   = 36    // a message
	PublicKeySize = 2 * n // P || root
	SignatureSize = n + forsSigSize + layers*wotsSigSize + (5+5+18)*n
)

const (
	layers  = 3
	context = "leanSPHINCS:n18:h5.5.18:k16a10w16v36T340"
)

// layerHeights are the heights of the hypertree layers, bottom first.
var layerHeights = [layers]uint32{5, 5, 18}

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

// digest is FIPS 205's H_msg, Keccak-256(R || P || root || frame || m): its
// first 160 bits are the FORS indices, 10 bits each, and the next 28 bits the
// hypertree index, bottom layer lowest.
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
		w := uint32(d[bit/8])<<16 | uint32(d[bit/8+1])<<8 | uint32(d[bit/8+2])
		indices[c] = w >> (24 - forsHeight - bit%8) & (1<<forsHeight - 1)
	}
	index = (uint32(d[20])<<16|uint32(d[21])<<8|uint32(d[22]))&(1<<23-1)<<5 | uint32(d[23])&(1<<5-1)
	return index, indices
}

// Verify reports whether sig is a valid leanSPHINCS signature of msg under
// the public key pub. It returns false for any malformed input and never
// panics.
func Verify(pub, msg, sig []byte) bool {
	if len(pub) != PublicKeySize || len(msg) != MessageSize || len(sig) != SignatureSize {
		return false
	}
	var h hasher
	copy(h.buf[:n], pub[:n])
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
