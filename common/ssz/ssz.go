// Copyright 2021 The Erigon Authors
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

package ssz

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common/clonable"
)

var (
	BaseExtraDataSSZOffsetHeader = 536
	BaseExtraDataSSZOffsetBlock  = 508
)

type HashableSSZ interface {
	HashSSZ() ([32]byte, error)
}

type EncodableSSZ interface {
	Marshaler
	Unmarshaler
}

type Marshaler interface {
	EncodeSSZ([]byte) ([]byte, error)
	EncodingSizeSSZ() int
}

type Unmarshaler interface {
	DecodeSSZ(buf []byte, version int) error
	clonable.Clonable
}

// StrictUnmarshaler supports recursive strict decoding, which rejects
// non-canonical offsets, non-canonical boolean encodings, and trailing bytes.
type StrictUnmarshaler interface {
	DecodeSSZStrict(buf []byte, version int) error
}

func decodeObjectStrict(obj Unmarshaler, buf []byte, version int) error {
	if obj, ok := obj.(StrictUnmarshaler); ok {
		return obj.DecodeSSZStrict(buf, version)
	}
	return obj.DecodeSSZ(buf, version)
}

func Uint64SSZ(x uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, x)
	return b
}

func Uint64SSZDecode(buf []byte) uint64 {
	return binary.LittleEndian.Uint64(buf)
}

func OffsetSSZ(x uint32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, x)
	return b
}

// EncodeOffset writes offset as a four-byte little-endian SSZ offset.
// buf must contain at least four bytes.
func EncodeOffset(buf []byte, offset uint32) {
	binary.LittleEndian.PutUint32(buf, offset)
}

// DecodeOffset reads a four-byte little-endian SSZ offset.
// x must contain at least four bytes.
func DecodeOffset(x []byte) uint32 {
	return binary.LittleEndian.Uint32(x)
}

func UnmarshalUint64SSZ(x []byte) uint64 {
	return binary.LittleEndian.Uint64(x)
}

func DecodeDynamicList[T Unmarshaler](bytes []byte, start, end uint32, _max uint64, version int) ([]T, error) {
	return DecodeDynamicListWithDecoder[T](bytes, start, end, _max, version, false, nil)
}

// DecodeDynamicListStrict rejects non-canonical offset tables and propagates
// strict decoding to elements that support it. Elements without
// DecodeSSZStrict are decoded with DecodeSSZ.
func DecodeDynamicListStrict[T Unmarshaler](bytes []byte, start, end uint32, _max uint64, version int) ([]T, error) {
	return DecodeDynamicListWithDecoder[T](bytes, start, end, _max, version, true, nil)
}

// DecodeDynamicListWithDecoder uses decode for each freshly cloned element, while
// retaining the ordinary or strict list offset and length checks. A nil callback
// uses the element's ordinary or strict decoder.
func DecodeDynamicListWithDecoder[T Unmarshaler](bytes []byte, start, end uint32, _max uint64, version int, strict bool, decode func(T, []byte, int) error) ([]T, error) {
	if start > end || len(bytes) < int(end) {
		return nil, ErrBadOffset
	}
	buf := bytes[start:end]
	var elementsNum, currentOffset uint32
	// In a canonical variable-element list, the first offset is the byte length
	// of the offset table; dividing it by four yields the element count.
	if strict && len(buf) != 0 {
		if len(buf) < 4 {
			return nil, ErrLowBufferSize
		}
		currentOffset = DecodeOffset(buf)
		switch {
		case currentOffset < 4:
			return nil, ErrOffsetBelowTable
		case currentOffset%4 != 0:
			return nil, ErrOffsetUnaligned
		case currentOffset > uint32(len(buf)):
			return nil, ErrOffsetPastEnd
		}
		elementsNum = currentOffset / 4
	} else if len(buf) >= 4 {
		currentOffset = DecodeOffset(buf)
		elementsNum = currentOffset / 4
	}
	inPos := 4
	if uint64(elementsNum) > _max {
		return nil, errors.Join(ErrTooBigList, fmt.Errorf("DecodeDynamicList: expected %d elements, got %d", _max, elementsNum))
	}
	objs := make([]T, elementsNum)
	// Read and validate the whole offset table before decoding any element.
	offsets := make([]uint32, elementsNum)
	if elementsNum > 0 {
		offsets[0] = currentOffset
	}
	for i := 1; i < int(elementsNum); i++ {
		if len(buf[inPos:]) < 4 {
			return nil, ErrLowBufferSize
		}
		offsets[i] = DecodeOffset(buf[inPos:])
		inPos += 4
	}
	// Equal consecutive offsets are valid because variable-size elements may
	// have empty encodings.
	for i, offset := range offsets {
		if int(offset) > len(buf) {
			return nil, ErrOffsetPastEnd
		}
		if i > 0 && offset < offsets[i-1] {
			return nil, ErrOffsetOrder
		}
	}
	// Decode each element from its validated offset range.
	for i := range objs {
		endOffset := uint32(len(buf))
		if i != len(objs)-1 {
			endOffset = offsets[i+1]
		}
		objs[i] = objs[i].Clone().(T)
		var err error
		switch {
		case decode != nil:
			err = decode(objs[i], buf[offsets[i]:endOffset], version)
		case strict:
			err = decodeObjectStrict(objs[i], buf[offsets[i]:endOffset], version)
		default:
			err = objs[i].DecodeSSZ(buf[offsets[i]:endOffset], version)
		}
		if err != nil {
			return nil, err
		}
	}
	return objs, nil
}

func DecodeStaticList[T Unmarshaler](bytes []byte, start, end, bytesPerElement uint32, _max uint64, version int) ([]T, error) {
	return decodeStaticList[T](bytes, start, end, bytesPerElement, _max, version, false)
}

// DecodeStaticListStrict propagates strict decoding to elements that support
// it. Elements without DecodeSSZStrict are decoded with DecodeSSZ.
func DecodeStaticListStrict[T Unmarshaler](bytes []byte, start, end, bytesPerElement uint32, _max uint64, version int) ([]T, error) {
	return decodeStaticList[T](bytes, start, end, bytesPerElement, _max, version, true)
}

func decodeStaticList[T Unmarshaler](bytes []byte, start, end, bytesPerElement uint32, _max uint64, version int, strict bool) ([]T, error) {
	if start > end || len(bytes) < int(end) {
		return nil, ErrBadOffset
	}
	buf := bytes[start:end]
	elementsNum := uint64(len(buf)) / uint64(bytesPerElement)
	// Check for errors
	if uint32(len(buf))%bytesPerElement != 0 {
		return nil, ErrBufferNotRounded
	}
	if elementsNum > _max {
		return nil, errors.Join(ErrTooBigList, fmt.Errorf("DecodeStaticList: expected %d elements, got %d", _max, elementsNum))
	}
	objs := make([]T, elementsNum)
	for i := range objs {
		objs[i] = objs[i].Clone().(T)
		elemStart := i * int(bytesPerElement)
		elemEnd := elemStart + int(bytesPerElement)
		var err error
		if strict {
			err = decodeObjectStrict(objs[i], buf[elemStart:elemEnd], version)
		} else {
			err = objs[i].DecodeSSZ(buf[elemStart:elemEnd], version)
		}
		if err != nil {
			return nil, err
		}
	}
	return objs, nil
}

func EncodeDynamicList[T Marshaler](buf []byte, objs []T) (dst []byte, err error) {
	dst = buf
	// Attestation
	subOffset := len(objs) * 4
	for _, attestation := range objs {
		dst = append(dst, OffsetSSZ(uint32(subOffset))...)
		subOffset += attestation.EncodingSizeSSZ()
	}
	for _, obj := range objs {
		dst, err = obj.EncodeSSZ(dst)
		if err != nil {
			return
		}
	}
	return
}
