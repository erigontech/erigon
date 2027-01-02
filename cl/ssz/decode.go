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

package ssz2

import (
	"encoding/binary"
	"fmt"
	"reflect"

	"github.com/erigontech/erigon/common/ssz"
)

func UnmarshalSSZ(buf []byte, version int, schema ...any) error {
	return unmarshalSSZ(buf, version, false, schema...)
}

// UnmarshalSSZStrict rejects non-canonical container offsets, boolean
// encodings other than 0 or 1, and trailing bytes when the schema has no
// variable-size fields. It propagates strict decoding to nested objects that
// support it; objects without DecodeSSZStrict are decoded with DecodeSSZ.
func UnmarshalSSZStrict(buf []byte, version int, schema ...any) error {
	return unmarshalSSZ(buf, version, true, schema...)
}

func decodeObjectSSZStrict(obj SizedObjectSSZ, buf []byte, version int) error {
	if obj, ok := obj.(ssz.StrictUnmarshaler); ok {
		return obj.DecodeSSZStrict(buf, version)
	}
	return obj.DecodeSSZ(buf, version)
}

// unmarshalSSZ decodes the fixed section first, recording offsets for
// variable-size fields, then decodes each variable field from its offset range.
// Strict mode also propagates strict decoding to nested values.
func unmarshalSSZ(buf []byte, version int, strict bool, schema ...any) (err error) {
	// The schema is runtime-typed, so convert unexpected schema or bounds
	// panics into decode errors.
	defer func() {
		if err2 := recover(); err2 != nil {
			err = fmt.Errorf("panic while decoding: %v", err2)
		}
	}()
	fixedSize, dynamic := fixedPartSize(schema)
	if len(buf) < fixedSize {
		return ssz.ErrLowBufferSize
	}
	// Without variable-size fields, a canonical encoding is exactly the fixed section.
	if strict && !dynamic && len(buf) != fixedSize {
		return ssz.ErrTrailingBytes
	}

	position := 0
	offsets := []int{}
	dynamicObjs := []SizedObjectSSZ{}

	for i, element := range schema {
		switch obj := element.(type) {
		case *uint64:
			*obj = binary.LittleEndian.Uint64(buf[position:])
			position += 8
		case []byte:
			copy(obj, buf[position:])
			position += len(obj)
		case *bool:
			if strict && buf[position] > 1 {
				return fmt.Errorf("%w: %d", ssz.ErrInvalidBool, buf[position])
			}
			*obj = buf[position] != 0
			position += 1
		case SizedObjectSSZ:
			if obj.Static() {
				size := obj.EncodingSizeSSZ()
				if strict {
					err = decodeObjectSSZStrict(obj, buf[position:position+size], version)
				} else {
					err = obj.DecodeSSZ(buf[position:position+size], version)
				}
				if err != nil {
					return fmt.Errorf("static element %d: %w", i, err)
				}
				position += size
			} else {
				offsets = append(offsets, int(binary.LittleEndian.Uint32(buf[position:])))
				dynamicObjs = append(dynamicObjs, obj)
				position += 4
			}
		default:
			panic(fmt.Errorf("RTFM, bad schema component %d. Type %v", i, reflect.TypeOf(element).Name()))
		}
	}

	// Canonical SSZ has no gap between the fixed and variable sections.
	if strict && len(offsets) != 0 && offsets[0] != position {
		return ssz.ErrFirstOffset
	}
	// The whole offset table is checked before any variable-size field is decoded.
	for i := 1; i < len(offsets); i++ {
		if offsets[i] < offsets[i-1] {
			return ssz.ErrOffsetOrder
		}
	}
	// Once the offsets are in order, only the last one can be past the end.
	if len(offsets) != 0 && offsets[len(offsets)-1] > len(buf) {
		return ssz.ErrOffsetPastEnd
	}

	// Consecutive offsets delimit each variable-size field; the final field
	// extends to the end of the container.
	for i, obj := range dynamicObjs {
		endOffset := len(buf)
		if i != len(dynamicObjs)-1 {
			endOffset = offsets[i+1]
		}
		if strict {
			err = decodeObjectSSZStrict(obj, buf[offsets[i]:endOffset], version)
		} else {
			err = obj.DecodeSSZ(buf[offsets[i]:endOffset], version)
		}
		if err != nil {
			return fmt.Errorf("dynamic element (sz:%d) %d/%s: %w", endOffset-offsets[i], i, reflect.TypeOf(obj), err)
		}
	}

	return
}

// fixedPartSize returns the size of the fixed section of schema, in which each
// variable-size field takes a 4-byte offset, and whether schema has such a field.
func fixedPartSize(schema []any) (size int, dynamic bool) {
	for _, element := range schema {
		switch obj := element.(type) {
		case *uint64:
			size += 8
		case []byte:
			size += len(obj)
		case *bool:
			size++
		case SizedObjectSSZ:
			if obj.Static() {
				size += obj.EncodingSizeSSZ()
			} else {
				size += 4
				dynamic = true
			}
		}
	}
	return size, dynamic
}
