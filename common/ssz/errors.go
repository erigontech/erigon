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
	"errors"
	"fmt"
)

var (
	ErrLowBufferSize    = errors.New("ssz(DecodeSSZ): bad encoding size")
	ErrBadDynamicLength = errors.New("ssz(DecodeSSZ): bad dynamic length")
	ErrBadOffset        = errors.New("ssz(DecodeSSZ): invalid offset")
	ErrTrailingBytes    = errors.New("ssz(DecodeSSZ): trailing bytes")
	ErrBufferNotRounded = errors.New("ssz(DecodeSSZ): badly rounded operator")
	ErrTooBigList       = errors.New("ssz(DecodeSSZ): list too big")

	ErrInvalidBool          = errors.New("ssz(DecodeSSZ): boolean is neither 0 nor 1")
	ErrBitvectorPadding     = errors.New("ssz(DecodeSSZ): bitvector sets a bit past its length")
	ErrBitlistEmpty         = errors.New("ssz(DecodeSSZ): bitlist is empty")
	ErrBitlistNoDelimiter   = errors.New("ssz(DecodeSSZ): bitlist has no delimiter bit")
	ErrBitlistTrailingZeros = errors.New("ssz(DecodeSSZ): bitlist has zero bytes after its delimiter")
)

// Each offset fault wraps ErrBadOffset.
var (
	ErrFirstOffset      = fmt.Errorf("%w: first offset is not the end of the fixed part", ErrBadOffset)
	ErrOffsetBelowTable = fmt.Errorf("%w: first offset points inside the offset table", ErrBadOffset)
	ErrOffsetUnaligned  = fmt.Errorf("%w: first offset is not a multiple of 4", ErrBadOffset)
	ErrOffsetOrder      = fmt.Errorf("%w: offset is below the previous offset", ErrBadOffset)
	ErrOffsetPastEnd    = fmt.Errorf("%w: offset is past the end of the input", ErrBadOffset)
)
