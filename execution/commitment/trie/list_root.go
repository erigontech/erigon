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

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/rlp"
)

const maxListIndexBytes = 9

// leafHeaderMax bounds a leaf node's header: list prefix, compact key and the value's string prefix.
const leafHeaderMax = 32

// listChunk leaves are encoded and hashed in one keccak.SumMany256 call, so a four-lane
// kernel hashes four leaves per permutation while memory stays bounded.
const listChunk = 64

type listKey struct {
	n   int
	hex [2*maxListIndexBytes + 1]byte
}

func (k *listKey) set(index int) {
	var indexBuf [maxListIndexBytes]byte
	n := rlp.EncodeU64ToBuf(uint64(index), indexBuf[:])
	k.n = 2*n + 1
	nibbles.Expand(indexBuf[:n], k.hex[:k.n])
	k.hex[k.n-1] = nibbles.Terminator
}

func (k *listKey) bytes() []byte { return k.hex[:k.n] }

// DeriveListRoot computes the trie root of a list keyed by RLP-encoded indices.
// It calls encodeIndex in lexicographic key order with an empty buffer. The callback
// writes the item's encoded bytes, which the builder stores as an RLP string in the leaf.
func DeriveListRoot(size int, encodeIndex func(int, *bytes.Buffer)) common.Hash {
	if size <= 0 {
		return empty.RootHash
	}

	// RLP encodes zero as 0x80, so indices 1 through 127 sort before it.
	zeroPos := min(size-1, 127)
	index := func(pos int) int {
		switch {
		case pos < zeroPos:
			return pos + 1
		case pos == zeroPos:
			return 0
		}
		return pos
	}

	// keys[i] and depths[i] belong to leaf first+i. depths[i] is where leaves i-1 and i
	// branch; a missing neighbor has depth -1, keys with no shared prefix branch at depth 0.
	var keys [listChunk + 1]listKey
	var depths [listChunk + 1]int
	var spans [listChunk][2]int
	var msgs [listChunk][]byte
	var hashes [listChunk][32]byte
	var buf, header bytes.Buffer
	var gap [leafHeaderMax]byte
	var compactBuf [maxListIndexBytes + 2]byte
	var prefix [9]byte
	var h listHasher
	keys[0].set(index(0))
	depths[0] = -1
	for first := 0; first < size; first += listChunk {
		n := min(listChunk, size-first)
		for i := 1; i <= n; i++ {
			depths[i] = -1
			if first+i < size {
				keys[i].set(index(first + i))
				depths[i] = nibbles.CommonPrefixLen(keys[i-1].bytes(), keys[i].bytes())
			}
		}

		// Each value is encoded behind a gap that its node header is then copied into, so the
		// node is contiguous without copying the value.
		buf.Reset()
		for i := range n {
			buf.Write(gap[:])
			valueStart := buf.Len()
			encodeIndex(index(first+i), &buf)
			value := buf.Bytes()[valueStart:]
			compact := nibbles.HexToCompactInto(compactBuf[:0], keys[i].hex[max(depths[i], depths[i+1])+1:keys[i].n])
			valueLen := rlp.StringLen(value)
			header.Reset()
			_ = rlp.EncodeListPrefix(rlp.StringLen(compact)+valueLen, &header, prefix[:])
			_ = rlp.EncodeString(compact, &header, prefix[:])
			if valueLen > len(value) { // a single byte below 0x80 is its own encoding
				_ = rlp.EncodeStringPrefix(len(value), &header, prefix[:])
			}
			start := valueStart - header.Len()
			copy(buf.Bytes()[start:], header.Bytes())
			spans[i] = [2]int{start, buf.Len()}
		}

		all := buf.Bytes()
		hashed := 0
		for _, sp := range spans[:n] {
			if sp[1]-sp[0] >= length.Hash {
				msgs[hashed] = all[sp[0]:sp[1]]
				hashed++
			}
		}
		keccak.SumMany256(msgs[:hashed], hashes[:hashed])

		hashed = 0
		for i, sp := range spans[:n] {
			var ref trieRef
			if node := all[sp[0]:sp[1]]; len(node) >= length.Hash {
				ref[0] = rlp.EmptyStringCode + length.Hash
				copy(ref[1:], hashes[hashed][:])
				hashed++
			} else {
				copy(ref[:], node)
			}
			h.addLeaf(ref, keys[i].bytes(), depths[i], depths[i+1])
		}
		keys[0], depths[0] = keys[n], depths[n]
	}
	return h.stack[0].hash()
}

type listHasher struct {
	hashBuilder
	groups [2 * maxListIndexBytes]uint16 // child masks for open branches, indexed by nibble depth
}

func (h *listHasher) addLeaf(ref trieRef, key []byte, depth, nextDepth int) {
	h.stack = append(h.stack, ref)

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
