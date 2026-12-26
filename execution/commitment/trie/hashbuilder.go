// Copyright 2024 The Erigon Authors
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
	"io"
	"math/bits"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/rlp"
)

// Each slot holds the RLP of a child reference, either an embedded node or a prefixed hash.
type trieRef [1 + length.Hash]byte

func (r *trieRef) bytes() []byte {
	if r[0] == rlp.EmptyStringCode+length.Hash {
		return r[:]
	}
	return r[:1+int(r[0]-rlp.EmptyListCode)]
}

func (r *trieRef) hash() common.Hash {
	if r[0] == rlp.EmptyStringCode+length.Hash {
		return common.Hash(r[1:])
	}
	return keccak.Sum256(r.bytes())
}

type hashBuilder struct {
	stack  []trieRef
	sha    keccak.Hasher
	writer ByteArrayWriter
	inline trieRef
	keyBuf [length.Hash + 1]byte
	prefix [9]byte
}

// Both the inline buffer and Keccak absorb the full encoding without I/O errors.
func (hb *hashBuilder) nodeWriter(size int) io.Writer {
	if size < length.Hash {
		hb.writer.Setup(hb.inline[:], 0)
		return &hb.writer
	}
	hb.sha.Reset()
	return &hb.sha
}

func (hb *hashBuilder) finishNode(size int, ref *trieRef) {
	if size < length.Hash {
		*ref = hb.inline
		return
	}
	ref[0] = rlp.EmptyStringCode + length.Hash
	_, _ = hb.sha.Read(ref[1:])
}

func (hb *hashBuilder) shortNodeWriter(key []byte, valueLen int) (io.Writer, int) {
	compact := nibbles.HexToCompactInto(hb.keyBuf[:0], key)
	payloadLen := rlp.StringLen(compact) + valueLen
	size := rlp.ListLen(payloadLen)
	w := hb.nodeWriter(size)
	_ = rlp.EncodeListPrefix(payloadLen, w, hb.prefix[:])
	_ = rlp.EncodeString(compact, w, hb.prefix[:])
	return w, size
}

// The type parameter avoids a heap allocation per leaf for the slice-backed value.
func hashLeaf[V rlp.RlpSerializable](hb *hashBuilder, key []byte, value V) {
	w, size := hb.shortNodeWriter(key, value.DoubleRLPLen())
	_ = value.ToDoubleRLP(w, hb.prefix[:])
	hb.stack = append(hb.stack, trieRef{})
	hb.finishNode(size, &hb.stack[len(hb.stack)-1])
}

func (hb *hashBuilder) extension(key []byte) {
	top := &hb.stack[len(hb.stack)-1]
	child := top.bytes()
	w, size := hb.shortNodeWriter(key, len(child))
	_, _ = w.Write(child)
	hb.finishNode(size, top)
}

func (hb *hashBuilder) branch(mask uint16) {
	first := len(hb.stack) - bits.OnesCount16(mask)
	children := hb.stack[first:]
	payloadLen := 17
	for i := range children {
		payloadLen += len(children[i].bytes()) - 1
	}
	size := rlp.ListLen(payloadLen)
	w := hb.nodeWriter(size)
	_ = rlp.EncodeListPrefix(payloadLen, w, hb.prefix[:])
	hb.prefix[0] = rlp.EmptyStringCode
	emptyString := hb.prefix[:1]
	for digit := range 16 {
		if mask&(1<<digit) == 0 {
			_, _ = w.Write(emptyString)
		} else {
			_, _ = w.Write(children[0].bytes())
			children = children[1:]
		}
	}
	_, _ = w.Write(emptyString) // Branch value.
	hb.stack = hb.stack[:first+1]
	hb.finishNode(size, &hb.stack[first])
}
