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

package ripemd160

import (
	"fmt"
	"testing"

	"golang.org/x/crypto/ripemd160"
)

func BenchmarkSum(b *testing.B) {
	for _, n := range []int{0, 64, 1024} {
		data := make([]byte, n)
		b.Run(fmt.Sprintf("xcrypto/%d", n), func(b *testing.B) {
			for b.Loop() {
				h := ripemd160.New()
				h.Write(data)
				_ = h.Sum(make([]byte, 12, 32))
			}
		})
		b.Run(fmt.Sprintf("unrolled/%d", n), func(b *testing.B) {
			for b.Loop() {
				_ = Sum(data)
			}
		})
	}
}
