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

package solid

import (
	"encoding/binary"
	"slices"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/ssz"
)

// AggregationCommittees is ProgressiveList[ProgressiveList[ValidatorIndex]]: the aggregators of each committee of a slot.
type AggregationCommittees struct {
	Committees [][]uint64 `json:"committees"`
}

func NewAggregationCommitteeWindow(size int) *VectorSSZ[*AggregationCommittees] {
	return NewVectorSSZ[*AggregationCommittees](size)
}

func (c *AggregationCommittees) EncodingSizeSSZ() int {
	size := 4 * len(c.Committees)
	for _, committee := range c.Committees {
		size += 8 * len(committee)
	}
	return size
}

func (c *AggregationCommittees) EncodeSSZ(buf []byte) ([]byte, error) {
	offset := 4 * len(c.Committees)
	for _, committee := range c.Committees {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(offset))
		offset += 8 * len(committee)
	}
	for _, committee := range c.Committees {
		for _, index := range committee {
			buf = binary.LittleEndian.AppendUint64(buf, index)
		}
	}
	return buf, nil
}

func (c *AggregationCommittees) DecodeSSZ(buf []byte, _ int) error {
	c.Committees = nil
	if len(buf) == 0 {
		return nil
	}
	if len(buf) < 4 {
		return ssz.ErrLowBufferSize
	}
	first := binary.LittleEndian.Uint32(buf)
	if first == 0 || first%4 != 0 || int(first) > len(buf) {
		return ssz.ErrBadOffset
	}
	count := int(first / 4)
	c.Committees = make([][]uint64, count)
	for i := range count {
		start := binary.LittleEndian.Uint32(buf[4*i:])
		end := uint32(len(buf))
		if i+1 < count {
			end = binary.LittleEndian.Uint32(buf[4*(i+1):])
		}
		if start > end || int(end) > len(buf) {
			return ssz.ErrBadOffset
		}
		if (end-start)%8 != 0 {
			return ssz.ErrBufferNotRounded
		}
		committee := make([]uint64, (end-start)/8)
		for j := range committee {
			committee[j] = binary.LittleEndian.Uint64(buf[int(start)+8*j:])
		}
		c.Committees[i] = committee
	}
	return nil
}

func (c *AggregationCommittees) HashSSZ() ([32]byte, error) {
	roots := make([][32]byte, len(c.Committees))
	for i, committee := range c.Committees {
		packed := make([]byte, 0, 8*len(committee))
		for _, index := range committee {
			packed = binary.LittleEndian.AppendUint64(packed, index)
		}
		var err error
		if roots[i], err = merkle_tree.ProgressiveBasicListRoot(packed, uint64(len(committee))); err != nil {
			return [32]byte{}, err
		}
	}
	return merkle_tree.ProgressiveListRoot(roots, uint64(len(roots)))
}

func (c *AggregationCommittees) Copy() *AggregationCommittees {
	committees := make([][]uint64, len(c.Committees))
	for i, committee := range c.Committees {
		committees[i] = slices.Clone(committee)
	}
	return &AggregationCommittees{Committees: committees}
}

func (c *AggregationCommittees) Clone() clonable.Clonable {
	return &AggregationCommittees{}
}

func (c *AggregationCommittees) Static() bool { return false }
