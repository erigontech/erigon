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

// Package ripemd160 computes RIPEMD-160 without allocations, with the block function of
// golang.org/x/crypto/ripemd160 (ripemd160block.go, copied unchanged).
package ripemd160

import "encoding/binary"

const (
	Size      = 20
	BlockSize = 64
)

type digest struct {
	s [5]uint32
}

// Sum returns the RIPEMD-160 digest of data.
func Sum(data []byte) (out [Size]byte) {
	md := digest{s: [5]uint32{0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0}}
	n := _Block(&md, data)
	var tail [2 * BlockSize]byte
	k := copy(tail[:], data[n:])
	tail[k] = 0x80
	end := BlockSize
	if k >= BlockSize-8 {
		end = 2 * BlockSize
	}
	binary.LittleEndian.PutUint64(tail[end-8:], uint64(len(data))<<3)
	_Block(&md, tail[:end])
	for i, v := range md.s {
		binary.LittleEndian.PutUint32(out[4*i:], v)
	}
	return out
}
