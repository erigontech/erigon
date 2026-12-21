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

package pq

import (
	"fmt"
	"testing"
)

// BenchmarkProveAggregates proves one signature per statement from a single key: key generation takes
// seconds per key, and the prove cost depends on the signature count.
func BenchmarkProveAggregates(b *testing.B) {
	key := newSigner(b, 1)
	for _, count := range []int{1, 32, 128} {
		statements := make([]Statement, count)
		signatures := make([][][]byte, count)
		for i := range statements {
			signatures[i] = signStatement(b, []signer{key}, &statements[i], [MessageSize]byte{byte(i), byte(i >> 8)})
		}
		b.Run(fmt.Sprintf("signatures=%d", count), func(b *testing.B) {
			for b.Loop() {
				if _, err := ProveAggregates(statements, signatures); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
