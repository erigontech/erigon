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
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/rlp"
)

const maxListIndexBytes = 9

// A chunk of leaves is encoded and then hashed with keccak.SumMany256, so a four-lane kernel
// hashes four leaves per permutation; a chunk of listParallelBytes or more is hashed in groups
// on several cores. A chunk ends at listChunk leaves, or past listChunkBytes at the next multiple
// of the lane count. That leaves no lane empty only when every leaf of the chunk is hashed: a leaf
// below 32 bytes is embedded in its parent and takes no lane. A leaf of listOwnLeafBytes or more
// keeps its buffer and the next leaf takes another one: growing one shared buffer to the byte
// bound would allocate about twice the chunk.
const (
	listChunk         = 64
	listChunkBytes    = 4 << 20
	listOwnLeafBytes  = 32 << 10
	listParallelBytes = 1 << 20
)

// maxLeafHeader is the list prefix, the compact key as an RLP string, and the value's prefix.
const maxLeafHeader = 9 + (1 + maxListIndexBytes + 1) + 9

// listBufs holds the leaf buffers of one DeriveListRoot call.
var listBufs = sync.Pool{New: func() any { return &[]*bytes.Buffer{new(bytes.Buffer)} }}

// maxPooledListBytes bounds what one pool entry keeps: every buffer stays as large as its largest leaf ever.
const maxPooledListBytes = 8 << 20

func putListBufs(bufs *[]*bytes.Buffer) {
	if fitsListPool(*bufs) {
		listBufs.Put(bufs)
	}
}

func fitsListPool(bufs []*bytes.Buffer) bool {
	total := 0
	for _, buf := range bufs {
		total += buf.Cap()
	}
	return total <= maxPooledListBytes
}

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
	var leaves [listChunk][]byte
	var msgs [listChunk][]byte
	var hashes [listChunk][32]byte
	var h listHasher
	var header [maxLeafHeader]byte
	bufs := listBufs.Get().(*[]*bytes.Buffer)
	defer putListBufs(bufs)
	lanes := keccak.SumManyLanes()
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

		cur := 0
		(*bufs)[0].Reset()
		n, hashed, chunkBytes := 0, 0, 0
		for n < maxN && (chunkBytes < listChunkBytes || n%lanes != 0) {
			// The header depends on the value, so it is written into a gap left before the value.
			buf := (*bufs)[cur]
			start := buf.Len()
			buf.Write(header[:])
			encodeIndex(listIndex(first+n, size), buf)
			leaf := buf.Bytes()[start:]
			value := leaf[maxLeafHeader:]
			compact := nibbles.HexToCompactInto(h.keyBuf[:0], keys[n].hex[max(depths[n], depths[n+1])+1:keys[n].n])
			headerLen := rlp.EncodeListPrefixToBuf(rlp.StringLen(compact)+rlp.StringLen(value), header[:])
			headerLen += rlp.EncodeStringToBuf(compact, header[headerLen:])
			headerLen += rlp.EncodeStringPrefixToBuf(value, header[headerLen:])
			leaf = leaf[maxLeafHeader-headerLen:]
			copy(leaf, header[:headerLen])
			if len(leaf) >= listOwnLeafBytes {
				if cur++; cur == len(*bufs) {
					*bufs = append(*bufs, new(bytes.Buffer))
				}
				(*bufs)[cur].Reset()
			}
			leaves[n] = leaf
			if len(leaf) >= length.Hash {
				msgs[hashed] = leaf
				hashed++
			}
			chunkBytes += len(leaf)
			n++
		}
		if chunkBytes >= listParallelBytes {
			sumManyParallel(msgs[:hashed], hashes[:hashed])
		} else {
			keccak.SumMany256(msgs[:hashed], hashes[:hashed])
		}
		clear(msgs[:hashed])

		hashed = 0
		for i := range n {
			var ref trieRef
			if node := leaves[i]; len(node) >= length.Hash {
				ref[0] = rlp.EmptyStringCode + length.Hash
				copy(ref[1:], hashes[hashed][:])
				hashed++
			} else {
				copy(ref[:], node)
			}
			h.stack = append(h.stack, ref)
			h.closeBranches(keys[i].bytes(), depths[i], depths[i+1])
		}
		clear(leaves[:n])
		keys[0], depths[0] = keys[n], depths[n]
		first += n
	}
	return h.stack[0].hash()
}

// sumManyParallel is keccak.SumMany256 with groups of messages spread over cores. A group fills one kernel's lanes,
// which beats a core per message on hyper-threaded cores, unless that leaves fewer than two groups.
// The goroutines get copies of msgs and out, so that the caller's arrays stay on its stack.
func sumManyParallel(msgs [][]byte, out [][32]byte) {
	group := keccak.SumManyLanes()
	if len(msgs) < 2*group {
		group = 1
	}
	in, sums := slices.Clone(msgs), make([][32]byte, len(msgs))
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(runtime.GOMAXPROCS(0), (len(in)+group-1)/group) {
		wg.Go(func() {
			for i := int(next.Add(int64(group))) - group; i < len(in); i = int(next.Add(int64(group))) - group {
				j := min(i+group, len(in))
				keccak.SumMany256(in[i:j], sums[i:j])
			}
		})
	}
	wg.Wait()
	copy(out, sums)
}

type listHasher struct {
	hashBuilder
	groups [2 * length.Hash]uint16 // child masks for open branches, indexed by nibble depth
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

type StateRoot struct {
	h     listHasher
	key   [2*length.Hash + 1]byte
	value []byte
	depth int
}

func (r *StateRoot) Add(key, encoded []byte) error {
	if len(key) != length.Hash || len(encoded) == 0 {
		return errors.New("invalid state trie leaf")
	}
	var next [2*length.Hash + 1]byte
	nibbles.Expand(key, next[:])
	next[len(next)-1] = nibbles.Terminator
	depth := -1
	if len(r.value) != 0 {
		if bytes.Compare(r.key[:], next[:]) >= 0 {
			return errors.New("state trie keys must be strictly increasing")
		}
		depth = nibbles.CommonPrefixLen(r.key[:], next[:])
		r.flush(depth)
	}
	r.key = next
	r.depth = depth
	r.value = append(r.value[:0], encoded...)
	return nil
}

func (r *StateRoot) flush(next int) {
	hashLeaf(&r.h.hashBuilder, r.key[max(r.depth, next)+1:], rlp.RlpEncodedBytes(r.value))
	r.h.closeBranches(r.key[:], r.depth, next)
}

func (r *StateRoot) Root() common.Hash {
	if len(r.value) == 0 {
		return empty.RootHash
	}
	r.flush(-1)
	root := r.h.stack[0].hash()
	r.h.stack = r.h.stack[:0]
	r.value = r.value[:0]
	return root
}
