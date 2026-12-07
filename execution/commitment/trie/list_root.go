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

// DeriveListRoot computes the trie root of a list keyed by RLP-encoded indices.
func DeriveListRoot(size int, encodeIndex func(int, *bytes.Buffer)) common.Hash {
	if size <= 0 {
		return empty.RootHash
	}

	// RLP encodes zero as 0x80, so indices 1 through 127 sort before it.
	zeroPos := min(size-1, 127)
	var indexBuf [9]byte
	var keys [2][2*len(indexBuf) + 1]byte
	var key []byte
	var value bytes.Buffer
	var h listHasher
	for pos := range size {
		index := pos
		switch {
		case pos < zeroPos:
			index++
		case pos == zeroPos:
			index = 0
		}
		n := rlp.EncodeU64ToBuf(uint64(index), indexBuf[:])
		next := keys[pos%2][:2*n+1]
		nibbles.Expand(indexBuf[:n], next)
		next[len(next)-1] = nibbles.Terminator
		if key != nil {
			h.addLeaf(key, next, value.Bytes())
		}
		key = next
		value.Reset()
		encodeIndex(index, &value)
	}
	h.addLeaf(key, nil, value.Bytes())
	return h.stack[0].hash()
}

type listHasher struct {
	hashBuilder
	groups []uint16 // child masks for open branches, indexed by nibble depth
}

func (h *listHasher) addLeaf(key, next, value []byte) {
	// A depth of -1 puts the node at the root, with no branch nibble to skip.
	nextDepth := -1
	if next != nil {
		nextDepth = nibbles.CommonPrefixLen(key, next)
	}
	depth := len(h.groups) - 1
	hashLeaf(&h.hashBuilder, key[max(depth, nextDepth)+1:], rlp.RlpEncodedBytes(value))

	// Close the branches the next key leaves and join them to their parents.
	for depth > nextDepth {
		h.branch(h.groups[depth] | 1<<key[depth])
		h.groups = h.groups[:depth]
		for len(h.groups) > 0 && h.groups[len(h.groups)-1] == 0 {
			h.groups = h.groups[:len(h.groups)-1]
		}
		parent := max(len(h.groups)-1, nextDepth)
		if parent+1 < depth {
			h.extension(key[parent+1 : depth])
		}
		depth = len(h.groups) - 1
	}
	if nextDepth >= 0 {
		for len(h.groups) <= nextDepth {
			h.groups = append(h.groups, 0)
		}
		h.groups[nextDepth] |= 1 << key[nextDepth]
	}
}
