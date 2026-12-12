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
	"encoding/json"
	"fmt"

	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/ssz"
)

type uint64VectorSSZ struct {
	u *byteBasedUint64Slice
}

func NewUint64VectorSSZ(size int) Uint64VectorSSZ {
	o := NewUint64Slice(size)
	o.list.reset((size+3)/4, nil)
	o.l = size
	return &uint64VectorSSZ{
		u: o,
	}
}

func (arr uint64VectorSSZ) MarshalJSON() ([]byte, error) {
	return json.Marshal(arr.u)
}

func (arr *uint64VectorSSZ) UnmarshalJSON(buf []byte) error {
	values, err := unmarshalUint64StringsJSON(buf)
	if err != nil {
		return err
	}
	if len(values) != arr.Cap() {
		return fmt.Errorf("uint64 vector length mismatch: %d != %d", len(values), arr.Cap())
	}
	return arr.u.replace(values)
}

func (arr *uint64VectorSSZ) Clear() {
	arr.u.Clear()
}

func (*uint64VectorSSZ) Static() bool {
	return true
}

func (arr *uint64VectorSSZ) CopyTo(target IterableSSZ[uint64]) {
	c := target.(*uint64VectorSSZ)
	arr.u.CopyTo(c.u)
}

// Bytes returns a copy of the SSZ encoding.
func (arr *uint64VectorSSZ) Bytes() []byte {
	out, _ := arr.u.EncodeSSZ(nil)
	return out
}

func (arr *uint64VectorSSZ) Range(fn func(index int, value uint64, length int) bool) {
	arr.u.Range(fn)
}

func (arr *uint64VectorSSZ) Get(index int) uint64 {
	return arr.u.Get(index)
}

func (arr *uint64VectorSSZ) Set(index int, v uint64) {
	arr.u.Set(index, v)
}

func (arr *uint64VectorSSZ) SetAscending(indices, values []uint64) {
	arr.u.SetAscending(indices, values)
}

func (arr *uint64VectorSSZ) Length() int {
	return arr.u.Length()
}

func (arr *uint64VectorSSZ) Cap() int {
	return arr.u.Cap()
}

func (arr *uint64VectorSSZ) HashSSZ() ([32]byte, error) {
	return arr.u.HashVectorSSZ()
}

func (arr *uint64VectorSSZ) Clone() clonable.Clonable {
	return NewUint64VectorSSZ(arr.Length())
}

func (arr *uint64VectorSSZ) EncodeSSZ(buf []byte) (dst []byte, err error) {
	return arr.u.EncodeSSZ(buf)
}

func (arr *uint64VectorSSZ) DecodeSSZ(buf []byte, version int) error {
	if len(buf) < arr.Length()*8 {
		return ssz.ErrLowBufferSize
	}
	return arr.u.DecodeSSZ(buf[:arr.Length()*8], version)
}

func (arr *uint64VectorSSZ) EncodingSizeSSZ() int {
	return arr.u.EncodingSizeSSZ()
}

func (arr *uint64VectorSSZ) Pop() uint64 {
	panic("not implemented")
}

func (arr *uint64VectorSSZ) Append(uint64) {
	panic("not implemented")
}
