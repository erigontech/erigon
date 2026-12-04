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

package v3

import (
	"slices"

	"github.com/erigontech/erigon/execution/commitment/nibbles"
)

func PackedLen(nibbleCount int) int {
	if nibbleCount < 0 {
		panic("negative nibble count")
	}
	return (nibbleCount + 1) / 2
}

func PackPath(nibs []byte, dst []byte) []byte {
	packed := PackedLen(len(nibs))
	dst = slices.Grow(dst[:0], packed)[:packed]
	nibbles.Pack(nibs, dst)
	return dst
}

func PackedMatches(packed []byte, nibbles []byte) bool {
	if len(packed) != PackedLen(len(nibbles)) {
		return false
	}
	for i, nib := range nibbles {
		b := packed[i/2]
		if i&1 == 0 {
			b >>= 4
		} else {
			b &= 0x0f
		}
		if b != nib {
			return false
		}
	}
	return true
}

func unpackPath(packed []byte, count int, dst []byte) []byte {
	dst = slices.Grow(dst[:0], count)[:count]
	nibbles.Expand(slices.Clip(packed)[:count/2], dst)
	if count&1 == 1 {
		dst[count-1] = packed[count/2] >> 4
	}
	return dst
}
