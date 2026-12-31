// Copyright 2026 The Erigon Authors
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

package pbtfixtures

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"golang.org/x/crypto/sha3"

	"github.com/erigontech/erigon/common"
)

const (
	maxReferenceKeyLength = 8192
	valueLength           = 32
)

const (
	referenceLeafTag   byte = 0x00
	referenceBranchTag byte = 0x01
)

type Entry struct {
	Key   []byte
	Value []byte
}

type Node interface{ node() }

type Leaf struct {
	Key   []byte
	Value []byte
}

type Branch struct {
	Prefix []byte
	Left   Node
	Right  Node
}

func (*Leaf) node()   {}
func (*Branch) node() {}

type Tree struct {
	Root Node
}

func (t *Tree) Insert(key, value []byte) {
	if len(key) < 1 || len(key) > maxReferenceKeyLength {
		panic(fmt.Sprintf("eip8297: key length %d out of range", len(key)))
	}
	if len(value) != valueLength {
		panic(fmt.Sprintf("eip8297: value of %d bytes, want %d", len(value), valueLength))
	}
	if t.Root == nil {
		t.Root = &Leaf{Key: slices.Clone(key), Value: slices.Clone(value)}
		return
	}
	t.Root = insert(t.Root, BitsFromBytes(key), key, value, 0)
}

func insert(node Node, bits, key, value []byte, depth int) Node {
	if leaf, ok := node.(*Leaf); ok {
		if bytes.Equal(leaf.Key, key) {
			leaf.Value = slices.Clone(value)
			return leaf
		}
		otherBits := BitsFromBytes(leaf.Key)
		limit := min(len(bits), len(otherBits))
		run := 0
		for depth+run < limit && bits[depth+run] == otherBits[depth+run] {
			run++
		}
		if depth+run >= limit {
			panic("eip8297: insert violates prefix-freedom")
		}
		newLeaf := &Leaf{Key: slices.Clone(key), Value: slices.Clone(value)}
		branch := &Branch{Prefix: slices.Clone(bits[depth : depth+run])}
		if bits[depth+run] == 0 {
			branch.Left, branch.Right = newLeaf, leaf
		} else {
			branch.Left, branch.Right = leaf, newLeaf
		}
		return branch
	}

	branch := node.(*Branch)
	matched := 0
	for matched < len(branch.Prefix) && depth+matched < len(bits) && bits[depth+matched] == branch.Prefix[matched] {
		matched++
	}
	if depth+matched >= len(bits) {
		panic("eip8297: insert violates prefix-freedom")
	}
	if matched == len(branch.Prefix) {
		split := depth + matched
		if bits[split] == 0 {
			branch.Left = insert(branch.Left, bits, key, value, split+1)
		} else {
			branch.Right = insert(branch.Right, bits, key, value, split+1)
		}
		return branch
	}

	survivor := &Branch{
		Prefix: slices.Clone(branch.Prefix[matched+1:]),
		Left:   branch.Left,
		Right:  branch.Right,
	}
	newLeaf := &Leaf{Key: slices.Clone(key), Value: slices.Clone(value)}
	newBranch := &Branch{Prefix: slices.Clone(branch.Prefix[:matched])}
	if bits[depth+matched] == 0 {
		newBranch.Left, newBranch.Right = newLeaf, survivor
	} else {
		newBranch.Left, newBranch.Right = survivor, newLeaf
	}
	return newBranch
}

func (t *Tree) RootHash() common.Hash { return merkelize(t.Root, nil) }

func StateRoot(entries []Entry) common.Hash {
	return StateRootWithHash(entries, nil)
}

func StateRootWithHash(entries []Entry, sum func([]byte) common.Hash) common.Hash {
	var tree Tree
	for _, entry := range entries {
		tree.Insert(entry.Key, entry.Value)
	}
	return merkelize(tree.Root, sum)
}

func BitsFromBytes(data []byte) []byte {
	bits := make([]byte, 0, len(data)*8)
	for _, value := range data {
		for i := range 8 {
			bits = append(bits, (value>>(7-i))&1)
		}
	}
	return bits
}

func EncodeBitPrefix(prefix []byte) []byte {
	if len(prefix) >= 1<<16 {
		panic(fmt.Sprintf("eip8297: prefix of %d bits exceeds the encodable count", len(prefix)))
	}
	out := make([]byte, 2+(len(prefix)+7)/8)
	binary.BigEndian.PutUint16(out, uint16(len(prefix)))
	for i, bit := range prefix {
		out[2+i/8] |= bit << (7 - i%8)
	}
	return out
}

func merkelize(node Node, sum func([]byte) common.Hash) common.Hash {
	if node == nil {
		return common.Hash{}
	}
	var preimage []byte
	switch current := node.(type) {
	case *Leaf:
		preimage = append(preimage, referenceLeafTag)
		preimage = append(preimage, current.Key...)
		preimage = append(preimage, current.Value...)
	case *Branch:
		left := merkelize(current.Left, sum)
		right := merkelize(current.Right, sum)
		preimage = append(preimage, referenceBranchTag)
		preimage = append(preimage, EncodeBitPrefix(current.Prefix)...)
		preimage = append(preimage, left[:]...)
		preimage = append(preimage, right[:]...)
	}
	if sum != nil {
		return common.Hash(sum(preimage))
	}
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(preimage)
	return common.BytesToHash(h.Sum(nil))
}

func MerkelizeWith(node Node, sum func([]byte) common.Hash) common.Hash {
	return merkelize(node, sum)
}
