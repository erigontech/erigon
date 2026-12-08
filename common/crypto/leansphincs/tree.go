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

// Every bottom leaf idx has its own FORS instance. Its addresses use the
// bottom one-time key: layer 0, that key's tree, and its leaf as key pair.
// Node j at height z of FORS tree k has node index k<<(forsHeight-z) + j.

// forsPkFromSig recovers the FORS public key of instance idx from the 24
// openings in fsig, one per tree: the leaf secret and the authentication
// path, for the leaves selected by the message digest.
func (h *hasher) forsPkFromSig(fsig []byte, idx uint64, leaves *[forsTrees]uint32) node {
	tree, leaf := otsKey(0, idx)
	var roots [forsTrees * n]byte
	for k := range uint32(forsTrees) {
		opening := fsig[k*forsOpeningSize : (k+1)*forsOpeningSize]
		s := leaves[k]
		h.setAdrs(0, tree, adrsForsTree, leaf)
		h.setWord3(k<<forsHeight + s)
		y := h.thNode(node(opening[:n]))
		root := h.fold(0, tree, adrsForsTree, leaf, k<<forsHeight, s, y, opening[n:])
		copy(roots[k*n:], root[:])
	}
	h.setAdrs(0, tree, adrsForsRoots, leaf)
	copy(h.buf[offMsg:], roots[:])
	return h.th(len(roots))
}

// fold climbs from leaf j along the authentication path to the root of a
// Merkle tree. The path holds one sibling per height, lowest first. The
// parent of the node at height z gets height z+1 and node index
// base>>(z+1) + j>>1, where base is the index of the tree's first leaf
// (k<<forsHeight for FORS tree k, 0 for a hypertree tree).
func (h *hasher) fold(layer uint32, tree uint64, typ, keyPair, base, j uint32, cur node, path []byte) node {
	for z := uint32(0); z < uint32(len(path)/n); z++ {
		sibling := node(path[z*n : (z+1)*n])
		h.setAdrs(layer, tree, typ, keyPair)
		h.setWord2(z + 1)
		h.setWord3(base>>(z+1) + j>>1)
		if j&1 == 0 {
			cur = h.thPair(cur, sibling)
		} else {
			cur = h.thPair(sibling, cur)
		}
		j >>= 1
	}
	return cur
}
