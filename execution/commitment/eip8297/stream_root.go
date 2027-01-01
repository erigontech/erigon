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

package eip8297

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"

	"github.com/erigontech/erigon/common"
)

const maxReferenceKeyLength = 8192

var ErrStreamRootHash = errors.New("eip8297: stream root hash function is nil")

type streamRootBranch struct {
	split int
	left  common.Hash
}

type StreamRootBuilder struct {
	sum      HashFn
	branches []streamRootBranch
	prevKey  []byte
	buf      []byte
	right    common.Hash
	err      error
}

func NewStreamRootBuilder(sum HashFn) (*StreamRootBuilder, error) {
	if sum == nil {
		return nil, ErrStreamRootHash
	}
	return &StreamRootBuilder{sum: sum}, nil
}

func (b *StreamRootBuilder) Add(key, value []byte) error {
	if b.err != nil {
		return b.err
	}
	if err := validateStreamRootLeaf(b.prevKey, key, value); err != nil {
		b.err = err
		return err
	}
	b.add(key, value)
	return nil
}

func (b *StreamRootBuilder) add(key, value []byte) {
	if len(b.prevKey) > 0 {
		b.push(streamRootCommonPrefix(b.prevKey, key))
	}
	b.prevKey = append(b.prevKey[:0], key...)
	b.buf = LeafPreimage(b.buf[:0], key, value)
	b.right = b.sum(b.buf)
}

func (b *StreamRootBuilder) push(split int) {
	var left common.Hash
	left, b.branches = b.fold(split)
	b.branches = append(b.branches, streamRootBranch{split: split, left: left})
}

func (b *StreamRootBuilder) fold(parent int) (common.Hash, []streamRootBranch) {
	root, open := b.right, b.branches
	for len(open) > 0 && open[len(open)-1].split > parent {
		branch := open[len(open)-1]
		open = open[:len(open)-1]
		start := parent + 1
		if len(open) > 0 {
			start = max(start, open[len(open)-1].split+1)
		}
		root = b.hashBranch(start, branch.split, branch.left, root)
	}
	return root, open
}

func (b *StreamRootBuilder) RootHash() (common.Hash, error) {
	if b.err != nil {
		return common.Hash{}, b.err
	}
	if len(b.prevKey) == 0 {
		return EmptyTreeHash, nil
	}
	root, _ := b.fold(-1)
	return root, nil
}

func validateStreamRootLeaf(prev, key, value []byte) error {
	if len(key) == 0 || len(key) > maxReferenceKeyLength {
		return fmt.Errorf("eip8297: key length %d out of range", len(key))
	}
	if len(value) != ValueLength {
		return fmt.Errorf("eip8297: value of %d bytes, want %d", len(value), ValueLength)
	}
	if [ValueLength]byte(value) == [ValueLength]byte{} {
		return errors.New("eip8297: zero values are not stored")
	}
	if bytes.Compare(key, prev) <= 0 {
		return errors.New("eip8297: stream keys are not strictly ascending")
	}
	if len(prev) > 0 && bytes.HasPrefix(key, prev) {
		return errors.New("eip8297: stream keys are not prefix-free")
	}
	return nil
}

func streamRootCommonPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	for i := range n {
		if diff := a[i] ^ b[i]; diff != 0 {
			return i*8 + bits.LeadingZeros8(diff)
		}
	}
	return n * 8
}

func (b *StreamRootBuilder) hashBranch(start, end int, left, right common.Hash) common.Hash {
	data := binary.BigEndian.AppendUint16(append(b.buf[:0], BranchTag), uint16(end-start))
	shift := uint(start % 8)
	for i := start; i < end; i += 8 {
		v := b.prevKey[i/8] << shift
		if i/8+1 < len(b.prevKey) {
			v |= b.prevKey[i/8+1] >> (8 - shift)
		}
		data = append(data, v)
	}
	if used := (end - start) % 8; used != 0 {
		data[len(data)-1] &= 0xff << (8 - used)
	}
	data = append(data, left[:]...)
	data = append(data, right[:]...)
	b.buf = data
	return b.sum(data)
}
