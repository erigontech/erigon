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
// leanSPHINCS is SLH-DSA (FIPS 205) over Keccak-256 truncated to 16 bytes,
// with a WOTS+C one-time signature, a FORS few-time signature of 24 trees of
// height 10, and a three-layer hypertree of heights 8, 8 and 10.
//
// The EIP-8141 revision implemented here pins the [EthLib Sphincs module] for
// verification and the public key and signature encodings. The reference
// implementation is now maintained in leanVM's [lean_sphincs crate].
//
// [EthLib Sphincs module]: https://github.com/ethereum/EthLib/tree/f0e41b61ed6349f7ae35e8a4528c7da847bf27a8/EthLib/Cryptography/Sphincs
// [lean_sphincs crate]: https://github.com/leanEthereum/leanVM/tree/f26be5b12a353776deca4bd44c5834c9bc773691/crates/lean_sphincs
package leansphincs

import (
	"bytes"
	"encoding/binary"
)

// Sizes of the scheme's byte strings.
const (
	MessageSize   = 32    // the message is a 256-bit hash
	PublicKeySize = 2 * n // PK.seed || PK.root
	SignatureSize = 7740
)

const (
	chains      = 64  // WOTS+ chains per one-time key (8n / w with w = 2)
	chainLength = 4   // positions per chain (2^w)
	targetSum   = 128 // digit sum every WOTS+C codeword must have
	counterLen  = 4   // WOTS+C counter, big-endian

	forsTrees  = 24 // FORS trees per instance
	forsHeight = 10 // height of each FORS tree

	layers = 3

	forsOpeningSize = n + forsHeight*n                          // secret and path of one FORS tree
	sigForsOffset   = n                                         // after the randomizer
	sigLayersOffset = sigForsOffset + forsTrees*forsOpeningSize // after the FORS openings
)

// layerHeights are the tree heights of the hypertree layers, bottom first.
var layerHeights = [layers]uint32{8, 8, 10}

// layerSigSize is the size of a layer signature: counter, chain values, path.
func layerSigSize(layer int) int {
	return counterLen + chains*n + int(layerHeights[layer])*n
}

// Verify reports whether sig is a valid leanSPHINCS signature of msg under
// the public key pub. It returns false for any malformed input and never
// panics.
func Verify(pub, msg, sig []byte) bool {
	if len(pub) != PublicKeySize || len(msg) != MessageSize || len(sig) != SignatureSize {
		return false
	}
	var h hasher
	h.setPkSeed(pub[:n])
	leaves, idx := splitDigest(h.hMsg(sig[:n], pub, msg))

	m := h.forsPkFromSig(sig[sigForsOffset:sigLayersOffset], idx, &leaves)
	off := sigLayersOffset
	for l := range layers {
		size := layerSigSize(l)
		var ok bool
		if m, ok = h.layerRoot(l, idx, m, sig[off:off+size]); !ok {
			return false
		}
		off += size
	}
	return bytes.Equal(m[:], pub[n:])
}

// layerRoot recovers the root of the layer tree that holds the one-time key
// of idx, from the WOTS+C signature of m and the authentication path.
func (h *hasher) layerRoot(layer int, idx uint64, m node, lsig []byte) (node, bool) {
	tree, leaf := otsKey(layer, idx)
	x, ok := h.wotsLeafFromSig(uint32(layer), tree, leaf, m, lsig[:counterLen+chains*n])
	if !ok {
		return node{}, false
	}
	return h.fold(uint32(layer), tree, adrsTree, 0, 0, leaf, x, lsig[counterLen+chains*n:]), true
}

// hMsg computes the 34-byte message digest in counter mode:
// Keccak256(R || PK.seed || PK.root || M || BE32(i)) for i = 0, 1.
// The digest lives in h until the next call.
func (h *hasher) hMsg(r, pub, msg []byte) *[64]byte {
	for i := range 2 {
		clear(h.out[:4])
		h.out[3] = byte(i)
		h.sum(h.digest[32*i:32*i+32], r, pub, msg, h.out[:4])
	}
	return &h.digest
}

// splitDigest reads the 24 FORS leaf indices, each 10 bits, from the first
// 30 digest bytes, then the 18-bit tree index and the 8-bit leaf index that
// together select the bottom leaf idx.
func splitDigest(d *[64]byte) (leaves [forsTrees]uint32, idx uint64) {
	for k := range leaves {
		off := forsHeight * k
		v := binary.BigEndian.Uint32(d[off/8:])
		leaves[k] = (v >> (32 - forsHeight - off%8)) & (1<<forsHeight - 1)
	}
	tree := (uint64(d[30])<<16 | uint64(d[31])<<8 | uint64(d[32])) & (1<<18 - 1)
	return leaves, tree<<layerHeights[0] | uint64(d[33])
}

// otsKey returns the tree and leaf of the one-time key on the given layer
// that lies above bottom leaf idx.
func otsKey(layer int, idx uint64) (tree uint64, leaf uint32) {
	var below uint32
	for l := range layer {
		below += layerHeights[l]
	}
	height := layerHeights[layer]
	return idx >> (below + height), uint32(idx>>below) & (1<<height - 1)
}
