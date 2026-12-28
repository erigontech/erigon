// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package nibbles

import (
	"strconv"
	"testing"
)

func BenchmarkHexToCompact(b *testing.B) {
	testBytes := []byte{0, 15, 1, 12, 11, 8, Terminator /*term*/}
	for b.Loop() {
		HexToCompact(testBytes)
	}
}

func BenchmarkCompactToHex(b *testing.B) {
	testBytes := []byte{0, 15, 1, 12, 11, 8, Terminator /*term*/}
	for b.Loop() {
		CompactToHex(testBytes)
	}
}

func BenchmarkKeybytesToHex(b *testing.B) {
	testBytes := []byte{7, 6, 6, 5, 7, 2, 6, 2, Terminator}
	for b.Loop() {
		KeybytesToHex(testBytes)
	}
}

func BenchmarkHexToKeybytes(b *testing.B) {
	testBytes := []byte{7, 6, 6, 5, 7, 2, 6, 2, Terminator}
	for b.Loop() {
		HexToKeybytes(testBytes)
	}
}

func BenchmarkHexToCompactInto(b *testing.B) {
	for _, n := range []int{16, 66} {
		hex := make([]byte, n)
		for i := range hex {
			hex[i] = byte(i) & 0x0f
		}
		dst := make([]byte, 64)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			for b.Loop() {
				HexToCompactInto(dst, hex)
			}
		})
	}
}

func BenchmarkCommonPrefixLen(b *testing.B) {
	key := make([]byte, 64)
	for i := range key {
		key[i] = byte(i*7) & 0x0f
	}
	for _, diff := range []int{1, 5, 30, 64} {
		other := append([]byte(nil), key...)
		if diff < len(other) {
			other[diff] ^= 1
		}
		b.Run("prefix="+strconv.Itoa(diff), func(b *testing.B) {
			for b.Loop() {
				CommonPrefixLen(key, other)
			}
		})
	}
	short := append([]byte(nil), key[:3]...)
	b.Run("len=3", func(b *testing.B) {
		for b.Loop() {
			CommonPrefixLen(key[:3], short)
		}
	})
}
