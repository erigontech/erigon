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

import "testing"

func BenchmarkPackPath(b *testing.B) {
	path := make([]byte, 63)
	for i := range path {
		path[i] = byte(i*7) & 0x0f
	}
	var packed [32]byte
	var unpacked [64]byte
	b.Run("pack", func(b *testing.B) {
		for b.Loop() {
			PackPath(path, packed[:])
		}
	})
	PackPath(path, packed[:])
	b.Run("unpack", func(b *testing.B) {
		for b.Loop() {
			unpackPath(packed[:], len(path), unpacked[:])
		}
	})
}
