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

package leansphincs

// FORS parameters: forsTrees trees of height forsHeight under each leaf of
// the bottom layer.
const (
	forsTrees  = 16
	forsHeight = 10

	forsOpeningSize = (forsHeight + 1) * n // the secret and path of one tree
	forsSigSize     = forsTrees * forsOpeningSize
)

// forsAdrs sets the address of the node at height z and index i of tree c of
// the FORS instance at (tree, leaf).
func (h *hasher) forsAdrs(tree uint64, leaf, c, z, i uint32) {
	h.setAdrs(0, tree, adrsForsTree, leaf, z, c<<(forsHeight-z)+i)
}

// forsPkFromRoots hashes the roots of the trees into the FORS public key.
func (h *hasher) forsPkFromRoots(tree uint64, leaf uint32, roots *[forsTrees * n]byte) node {
	h.setAdrs(0, tree, adrsForsRoots, leaf, 0, 0)
	copy(h.buf[offMsg:], roots[:])
	return h.th(forsTrees * n)
}

// forsPkFromSig recovers the FORS public key from the openings of the secrets
// at indices.
func (h *hasher) forsPkFromSig(tree uint64, leaf uint32, indices *[forsTrees]uint32, sig []byte) node {
	var roots [forsTrees * n]byte
	for c := range uint32(forsTrees) {
		opening, s := sig[c*forsOpeningSize:(c+1)*forsOpeningSize], indices[c]
		h.forsAdrs(tree, leaf, c, 0, s)
		v := node(opening[:n])
		v = h.thNode(&v)
		v = h.climb(v, s, opening[n:], func(z, i uint32) { h.forsAdrs(tree, leaf, c, z, i) })
		copy(roots[c*n:], v[:])
	}
	return h.forsPkFromRoots(tree, leaf, &roots)
}
