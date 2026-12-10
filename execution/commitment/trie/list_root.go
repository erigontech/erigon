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
	"sync"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/rlp"
)

const maxListIndexBytes = 9

// A chunk of leaves is encoded and then hashed in one keccak.SumMany256 call, so a four-lane
// kernel hashes four leaves per permutation. It ends at listChunk leaves or listChunkBytes,
// so the buffer holds at most listChunkBytes plus one leaf; the byte bound leaves room for
// four large receipts, so the lanes stay full on blocks with few heavy receipts.
const (
	listChunk      = 64
	listChunkBytes = 4 << 20
)

// maxPooledListBuf bounds the buffer kept for reuse, so one huge item does not pin its memory.
const maxPooledListBuf = 2 * listChunkBytes

var listBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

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

// listIndex maps a leaf position in key order to its list index:
// RLP encodes zero as 0x80, so indices 1 through 127 sort before it.
func listIndex(pos, size int) int {
	zeroPos := min(size-1, 127)
	switch {
	case pos < zeroPos:
		return pos + 1
	case pos == zeroPos:
		return 0
	}
	return pos
}

// DeriveListRoot computes the trie root of a list keyed by RLP-encoded indices.
// It calls encodeIndex in lexicographic key order. The callback appends the item's encoded
// bytes to the buffer and must not reset or read it; the builder stores them as an RLP
// string in the leaf.
func DeriveListRoot(size int, encodeIndex func(int, *bytes.Buffer)) common.Hash {
	if size <= 0 {
		return empty.RootHash
	}
	// keys[i] and depths[i] belong to leaf first+i. depths[i] is where leaves i-1 and i
	// branch; a missing neighbor has depth -1, keys with no shared prefix branch at depth 0.
	var keys [listChunk + 1]listKey
	var depths [listChunk + 1]int
	var spans [listChunk][2]int
	var msgs [listChunk][]byte
	var hashes [listChunk][32]byte
	var compactBuf [maxListIndexBytes + 2]byte
	var prefix [9]byte
	var h listHasher
	buf, value := listBufPool.Get().(*bytes.Buffer), listBufPool.Get().(*bytes.Buffer)
	defer putListBuf(buf)
	defer putListBuf(value)
	keys[0].set(listIndex(0, size))
	depths[0] = -1
	for first := 0; first < size; {
		maxN := min(listChunk, size-first)
		for i := 1; i <= maxN; i++ {
			depths[i] = -1
			if first+i < size {
				keys[i].set(listIndex(first+i, size))
				depths[i] = nibbles.CommonPrefixLen(keys[i-1].bytes(), keys[i].bytes())
			}
		}

		buf.Reset()
		n := 0
		for n < maxN && buf.Len() < listChunkBytes {
			value.Reset()
			encodeIndex(listIndex(first+n, size), value)
			compact := nibbles.HexToCompactInto(compactBuf[:0], keys[n].hex[max(depths[n], depths[n+1])+1:keys[n].n])
			start := buf.Len()
			_ = rlp.EncodeListPrefix(rlp.StringLen(compact)+rlp.StringLen(value.Bytes()), buf, prefix[:])
			_ = rlp.EncodeString(compact, buf, prefix[:])
			_ = rlp.EncodeString(value.Bytes(), buf, prefix[:])
			spans[n] = [2]int{start, buf.Len()}
			n++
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
		clear(msgs[:hashed])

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
			h.stack = append(h.stack, ref)
			h.closeBranches(keys[i].bytes(), depths[i], depths[i+1])
		}
		keys[0], depths[0] = keys[n], depths[n]
		first += n
	}
	return h.stack[0].hash()
}

func putListBuf(b *bytes.Buffer) {
	if b.Cap() <= maxPooledListBuf {
		b.Reset()
		listBufPool.Put(b)
	}
}

type listHasher struct {
	hashBuilder
	groups [2 * maxListIndexBytes]uint16 // child masks for open branches, indexed by nibble depth
}

// closeBranches closes the branches that the next key, which branches at nextDepth, leaves
// after the leaf at key, and joins them to their parents.
func (h *listHasher) closeBranches(key []byte, depth, nextDepth int) {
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
