// Copyright 2019 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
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

package trie

import (
	"bytes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/rlp"
)

const maxListIndexBytes = 9

// DeriveListRoot computes the trie root of a list keyed by RLP-encoded indices.
// It calls encodeIndex in lexicographic key order with an empty buffer. The callback
// writes the item's encoded bytes, which the builder stores as an RLP string in the leaf.
func DeriveListRoot(size int, encodeIndex func(int, *bytes.Buffer)) common.Hash {
	if size <= 0 {
		return empty.RootHash
	}

	// RLP encodes zero as 0x80, so indices 1 through 127 sort before it.
	zeroPos := min(size-1, 127)
	var indexBuf [maxListIndexBytes]byte
	var keys [2][2*len(indexBuf) + 1]byte
	var pendingKey []byte
	var pendingValue bytes.Buffer
	var h listHasher
	// A missing neighbor has depth -1. Keys with no shared prefix branch at depth 0.
	prevDepth := -1
	for pos := range size {
		index := pos
		switch {
		case pos < zeroPos:
			index++
		case pos == zeroPos:
			index = 0
		}
		n := rlp.EncodeU64ToBuf(uint64(index), indexBuf[:])
		nextKey := keys[pos%2][:2*n+1]
		nibbles.Expand(indexBuf[:n], nextKey)
		nextKey[len(nextKey)-1] = nibbles.Terminator
		if pendingKey != nil {
			// The pending leaf's parent branch is at the longest prefix its key
			// shares with either neighbor, so hashing waits until the next key is known.
			nextDepth := nibbles.CommonPrefixLen(pendingKey, nextKey)
			h.addLeaf(pendingKey, pendingValue.Bytes(), prevDepth, nextDepth)
			prevDepth = nextDepth
		}
		pendingKey = nextKey
		pendingValue.Reset()
		encodeIndex(index, &pendingValue)
	}
	h.addLeaf(pendingKey, pendingValue.Bytes(), prevDepth, -1)
	return h.stack[0].hash()
}

type listHasher struct {
	hashBuilder
	groups [2 * maxListIndexBytes]uint16 // child masks for open branches, indexed by nibble depth
}

func (h *listHasher) addLeaf(key, value []byte, depth, nextDepth int) {
	hashLeaf(&h.hashBuilder, key[max(depth, nextDepth)+1:], rlp.RlpEncodedBytes(value))

	// Close the branches the next key leaves and join them to their parents.
	for depth > nextDepth {
		h.branch(h.groups[depth] | 1<<key[depth])
		h.groups[depth] = 0
		parent := depth - 1
		for parent > nextDepth && h.groups[parent] == 0 {
			parent--
		}
		if parent+1 < depth {
			h.extension(key[parent+1 : depth])
		}
		depth = parent
	}
	if nextDepth >= 0 {
		h.groups[nextDepth] |= 1 << key[nextDepth]
	}
}
