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

package solid

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/ssz"
)

// byteBasedUint64Slice packs four uint64 values into each 32-byte leaf of a copy-on-write list.
type byteBasedUint64Slice struct {
	list cowList[packedUint64s]
	l    int // values
	c    int // limit in values
}

func NewUint64Slice(limit int) *byteBasedUint64Slice {
	arr := &byteBasedUint64Slice{c: limit}
	arr.list.init((limit + 3) / 4)
	return arr
}

func (arr *byteBasedUint64Slice) Clear() {
	arr.list.clear()
	arr.l = 0
}

// CopyTo shares storage with target; each side copies a chunk before its first write to it.
func (arr *byteBasedUint64Slice) CopyTo(target *byteBasedUint64Slice) {
	arr.list.copyTo(&target.list)
	target.l, target.c = arr.l, arr.c
}

var uint64Pow10 = [20]uint64{
	0,
	1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

func decimalLen(v uint64) int {
	t := (bits.Len64(v) * 1233) >> 12
	if v >= uint64Pow10[t] {
		return t + 1
	}
	return t
}

func (arr *byteBasedUint64Slice) MarshalJSON() ([]byte, error) {
	if arr == nil {
		return []byte("null"), nil
	}
	if arr.l == 0 {
		return []byte("[]"), nil
	}
	per := arr.list.layout.chunkLeaves()
	size := arr.l*3 + 1
	for i := 0; i < arr.l; {
		ci, off := arr.list.locate(i >> 2)
		n := min((per-off)*4, arr.l-i)
		data := arr.list.chunks[ci].Load().data[off*32 : off*32+n*8]
		for j := 0; j < len(data); j += 8 {
			size += decimalLen(binary.LittleEndian.Uint64(data[j:]))
		}
		i += n
	}
	buf := make([]byte, 0, size)
	buf = append(buf, '[')
	for i := 0; i < arr.l; {
		ci, off := arr.list.locate(i >> 2)
		n := min((per-off)*4, arr.l-i)
		data := arr.list.chunks[ci].Load().data[off*32 : off*32+n*8]
		for j := 0; j < len(data); j += 8 {
			if i > 0 || j > 0 {
				buf = append(buf, ',', '"')
			} else {
				buf = append(buf, '"')
			}
			buf = strconv.AppendUint(buf, binary.LittleEndian.Uint64(data[j:]), 10)
			buf = append(buf, '"')
		}
		i += n
	}
	buf = append(buf, ']')
	return buf, nil
}

func (arr *byteBasedUint64Slice) UnmarshalJSON(buf []byte) error {
	values, err := unmarshalUint64StringsJSON(buf)
	if err != nil {
		return err
	}
	return arr.replace(values)
}

func unmarshalUint64StringsJSON(buf []byte) ([]uint64, error) {
	var strs []string
	if err := json.Unmarshal(buf, &strs); err != nil {
		return nil, err
	}
	values := make([]uint64, len(strs))
	for i, s := range strs {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return nil, err
		}
		values[i] = v
	}
	return values, nil
}

func (arr *byteBasedUint64Slice) replace(values []uint64) error {
	buf := make([]byte, 0, len(values)*8)
	for _, v := range values {
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	return arr.DecodeSSZ(buf, 0)
}

func (arr *byteBasedUint64Slice) Range(fn func(index int, value uint64, length int) bool) {
	for i := 0; i < arr.l; i++ {
		if !fn(i, arr.Get(i), arr.l) {
			return
		}
	}
}

// Pop removes and returns the last element of the slice.
func (arr *byteBasedUint64Slice) Pop() uint64 {
	v := arr.Get(arr.l - 1)
	buf, _ := arr.EncodeSSZ(nil)
	arr.list.decode(buf[:len(buf)-8])
	arr.l--
	return v
}

func (arr *byteBasedUint64Slice) Append(v uint64) {
	i := arr.l
	if i%4 == 0 {
		var leaf packedUint64s
		binary.LittleEndian.PutUint64(leaf[:], v)
		arr.list.append(leaf[:])
	} else {
		binary.LittleEndian.PutUint64(arr.list.write(i / 4)[i%4*8:], v)
	}
	arr.l++
}

func (arr *byteBasedUint64Slice) Get(index int) uint64 {
	if uint(index) >= uint(arr.l) {
		panic("index out of range")
	}
	return binary.LittleEndian.Uint64(arr.list.elem(index >> 2)[index&3*8:])
}

// Set skips unchanged values, so they do not copy a shared chunk.
func (arr *byteBasedUint64Slice) Set(index int, v uint64) {
	if arr.Get(index) == v {
		return
	}
	binary.LittleEndian.PutUint64(arr.list.write(index >> 2)[index&3*8:], v)
}

// SetAscending writes values[k] at indices[k] for strictly ascending indices.
// Each touched chunk is copied at most once, and only if one of its values changes.
func (arr *byteBasedUint64Slice) SetAscending(indices, values []uint64) {
	ci, leaf := -1, -1
	var ch *cowChunk
	var private bool
	for k, idx := range indices {
		i := int(idx)
		if uint(i) >= uint(arr.l) {
			panic("index out of range")
		}
		c, off := arr.list.locate(i >> 2)
		if c != ci {
			ci, leaf, ch, private = c, -1, arr.list.chunks[c].Load(), false
		}
		pos := off*32 + i&3*8
		if binary.LittleEndian.Uint64(ch.data[pos:]) == values[k] {
			continue
		}
		if !private {
			ch, private = arr.list.privateChunk(c), true
		}
		binary.LittleEndian.PutUint64(ch.data[pos:], values[k])
		if off != leaf {
			arr.list.markDirty(ch, off)
			leaf = off
		}
	}
}

func (arr *byteBasedUint64Slice) Length() int {
	return arr.l
}

// Cap returns the capacity (maximum number of elements) of the slice.
func (arr *byteBasedUint64Slice) Cap() int {
	return arr.c
}

var errUint64ListLayout = errors.New("uint64 list hashed with the wrong layout")

func (arr *byteBasedUint64Slice) HashListSSZ() ([32]byte, error) {
	if arr.l > arr.c {
		return [32]byte{}, fmt.Errorf("uint64 list length exceeds limit: %d > %d", arr.l, arr.c)
	}
	if arr.list.layout.progressive() {
		return [32]byte{}, errUint64ListLayout
	}
	return arr.hashWithLength(), nil
}

func (arr *byteBasedUint64Slice) HashListSSZProgressive() ([32]byte, error) {
	if !arr.list.layout.progressive() {
		return [32]byte{}, errUint64ListLayout
	}
	return arr.hashWithLength(), nil
}

func (arr *byteBasedUint64Slice) hashWithLength() [32]byte {
	core := arr.list.coreRoot()
	lengthRoot := merkle_tree.Uint64Root(uint64(arr.l))
	return crypto.Sha256(core[:], lengthRoot[:])
}

func (arr *byteBasedUint64Slice) SetProgressiveHashing(enabled bool) {
	arr.list.setProgressive(enabled)
}

func (arr *byteBasedUint64Slice) HashVectorSSZ() ([32]byte, error) {
	return arr.list.coreRoot(), nil
}

func (arr *byteBasedUint64Slice) EncodeSSZ(buf []byte) ([]byte, error) {
	start, full := len(buf), arr.l/4
	buf = slices.Grow(buf, arr.l*8)[:start+arr.l*8]
	arr.list.readInto(buf[start:start+full*32], 0)
	if arr.l%4 > 0 {
		copy(buf[start+full*32:], arr.list.elem(full))
	}
	return buf, nil
}

func (arr *byteBasedUint64Slice) DecodeSSZ(buf []byte, _ int) error {
	if len(buf)%8 > 0 {
		return ssz.ErrBadDynamicLength
	}
	if l := len(buf) / 8; l > arr.c {
		return fmt.Errorf("uint64 list length exceeds limit: %d > %d", l, arr.c)
	}
	arr.list.decode(buf)
	arr.l = len(buf) / 8
	return nil
}

func (arr *byteBasedUint64Slice) EncodingSizeSSZ() int {
	return arr.l * 8
}
