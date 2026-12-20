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
	"fmt"
	"strconv"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
)

type RawUint64List struct {
	u []uint64
	c int

	hahsBuffer []byte
	cachedHash common.Hash
}

func NewRawUint64List(limit int, u []uint64) *RawUint64List {
	return &RawUint64List{
		c: limit,
		u: u,
	}
}

func (arr *RawUint64List) SetCap(c int) {
	if arr.c != c {
		arr.cachedHash = common.Hash{}
	}
	arr.c = c
}

func (arr *RawUint64List) Clear() {
	arr.cachedHash = common.Hash{}
	arr.u = arr.u[:0]
}

func (arr *RawUint64List) Append(value uint64) {
	arr.cachedHash = common.Hash{}
	arr.u = append(arr.u, value)
}

func (arr *RawUint64List) Get(index int) uint64 {
	return arr.u[index]
}

func (arr *RawUint64List) Set(index int, v uint64) {
	arr.cachedHash = common.Hash{}
	arr.u[index] = v
}

func (arr *RawUint64List) CopyTo(target IterableSSZ[uint64]) {
	if c, ok := target.(*RawUint64List); ok {
		c.u = append(c.u[:0], arr.u...)
		c.cachedHash = common.Hash{}
		if c.c == arr.c {
			c.cachedHash = arr.cachedHash
		}
		return
	}
	panic("incompatible type")
}

func (arr *RawUint64List) Range(fn func(index int, value uint64, length int) bool) {
	for i, v := range arr.u {
		cont := fn(i, v, len(arr.u))
		if !cont {
			break
		}
	}
}

func (arr *RawUint64List) Static() bool {
	return false
}

func (arr *RawUint64List) Bytes() []byte {
	return arr.appendBytes(nil)
}

func (arr *RawUint64List) appendBytes(dst []byte) []byte {
	for _, v := range arr.u {
		dst = binary.LittleEndian.AppendUint64(dst, v)
	}
	return dst
}

func (arr *RawUint64List) EncodeSSZ(buf []byte) (dst []byte, err error) {
	if len(arr.u) > arr.c {
		return nil, fmt.Errorf("uint64 list length exceeds limit: %d > %d", len(arr.u), arr.c)
	}
	return arr.appendBytes(buf), nil
}

func (arr *RawUint64List) DecodeSSZ(buf []byte, _ int) error {
	if len(buf)%8 != 0 {
		return fmt.Errorf("invalid uint64 list byte length: %d", len(buf))
	}
	if len(buf)/8 > arr.c {
		return fmt.Errorf("uint64 list length exceeds limit: %d > %d", len(buf)/8, arr.c)
	}
	arr.cachedHash = common.Hash{}
	arr.u = make([]uint64, len(buf)/8)
	for i := range arr.u {
		arr.u[i] = binary.LittleEndian.Uint64(buf[i*8:])
	}
	return nil
}

func (arr *RawUint64List) Length() int {
	return len(arr.u)
}

func (arr *RawUint64List) Cap() int {
	return arr.c
}

func (arr *RawUint64List) Clone() clonable.Clonable {
	return &RawUint64List{}
}

func (arr *RawUint64List) EncodingSizeSSZ() int {
	return len(arr.u) * 8
}

func (arr *RawUint64List) SetReusableHashBuffer(buf []byte) {
	arr.hahsBuffer = buf
}

func (arr *RawUint64List) hashBufLength() int {
	return ((len(arr.u) + 3) / 4) * length.Hash
}

func (arr *RawUint64List) HashSSZ() ([32]byte, error) {
	if len(arr.u) > arr.c {
		return [32]byte{}, fmt.Errorf("uint64 list length exceeds limit: %d > %d", len(arr.u), arr.c)
	}
	if arr.cachedHash != (common.Hash{}) {
		return arr.cachedHash, nil
	}
	if cap(arr.hahsBuffer) < arr.hashBufLength() {
		arr.hahsBuffer = make([]byte, 0, arr.hashBufLength())
	}
	depth := merkle_tree.GetDepth((uint64(arr.c)*8 + 31) / 32)

	lnRoot := merkle_tree.Uint64Root(uint64(len(arr.u)))
	if len(arr.u) == 0 {
		arr.cachedHash = crypto.Sha256(merkle_tree.ZeroHashes[depth][:], lnRoot[:])
		return arr.cachedHash, nil
	}

	arr.hahsBuffer = arr.hahsBuffer[:arr.hashBufLength()]
	clear(arr.hahsBuffer)
	for i, v := range arr.u {
		binary.LittleEndian.PutUint64(arr.hahsBuffer[i*8:], v)
	}

	elements := arr.hahsBuffer
	for i := 0; i < int(depth); i++ {
		layerLen := len(elements)
		if layerLen%64 == 32 {
			elements = append(elements, merkle_tree.ZeroHashes[i][:]...)
		}
		outputLen := len(elements) / 2
		if err := merkle_tree.HashByteSlice(elements, elements); err != nil {
			return [32]byte{}, err
		}
		elements = elements[:outputLen]
	}

	arr.cachedHash = crypto.Sha256(elements[:32], lnRoot[:])
	return arr.cachedHash, nil
}

func (arr *RawUint64List) HashSSZProgressive() ([32]byte, error) {
	return merkle_tree.ProgressiveBasicListRoot(arr.Bytes(), uint64(len(arr.u)))
}

func (arr *RawUint64List) Pop() uint64 {
	panic("k")
}

func (arr *RawUint64List) MarshalJSON() ([]byte, error) {
	// convert it to a list of strings
	strs := make([]string, len(arr.u))
	for i, v := range arr.u {
		strs[i] = strconv.FormatUint(v, 10)
	}
	return json.Marshal(strs)
}

func (arr *RawUint64List) UnmarshalJSON(data []byte) error {
	values, err := unmarshalUint64StringsJSON(data)
	if err != nil {
		return err
	}
	if len(values) > arr.c {
		return fmt.Errorf("uint64 list length exceeds limit: %d > %d", len(values), arr.c)
	}
	arr.u = values
	arr.cachedHash = common.Hash{}
	return nil
}
