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

package bn254

import (
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bn254/fp"
)

func BenchmarkInverse(b *testing.B) {
	xs := make([]fp.Element, 1024)
	for i := range xs {
		_, _ = xs[i].SetRandom()
	}
	var z fp.Element
	b.Run("gnark", func(b *testing.B) {
		i := 0
		for b.Loop() {
			z.Inverse(&xs[i%len(xs)])
			i++
		}
	})
	b.Run("safegcd", func(b *testing.B) {
		i := 0
		for b.Loop() {
			inverse(&z, &xs[i%len(xs)])
			i++
		}
	})
}
