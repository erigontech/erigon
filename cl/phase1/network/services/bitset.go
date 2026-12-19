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

package services

type bitset []uint64

func (b bitset) contains(index uint64) bool {
	word := index / 64
	return word < uint64(len(b)) && b[word]&(1<<(index%64)) != 0
}

func (b *bitset) claim(index uint64) bool {
	word, mask := index/64, uint64(1)<<(index%64)
	if word >= uint64(len(*b)) {
		*b = append(*b, make([]uint64, word+1-uint64(len(*b)))...)
	}
	if (*b)[word]&mask != 0 {
		return false
	}
	(*b)[word] |= mask
	return true
}
