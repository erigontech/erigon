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

package solid

import (
	"testing"
)

func balancePassIndices() []uint64 {
	idx := make([]uint64, mainnetBalances)
	for i := range idx {
		idx[i] = uint64(i)
	}
	return idx
}

func balancePassValues(shift uint64) []uint64 {
	values := make([]uint64, mainnetBalances)
	for i := range values {
		values[i] = 32_000_000_000 + shift + uint64(i)%1_000_000_000
	}
	return values
}

func benchmarkBalancePass(b *testing.B, shared bool, write func(list Uint64ListSSZ, indices, values []uint64)) {
	src := newMainnetBalances(b)
	list := src
	if shared {
		list = NewUint64ListSSZ(1 << 40)
	}
	indices := balancePassIndices()
	values := [2][]uint64{balancePassValues(1), balancePassValues(2)}
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		if shared {
			b.StopTimer()
			src.CopyTo(list)
			b.StartTimer()
		}
		write(list, indices, values[n%2])
	}
}

func setEach(list Uint64ListSSZ, indices, values []uint64) {
	for k, i := range indices {
		list.Set(int(i), values[k])
	}
}

func BenchmarkUint64ListBalancePass(b *testing.B) {
	for _, shared := range []bool{false, true} {
		name := "owned"
		if shared {
			name = "copy"
		}
		b.Run(name+"/set", func(b *testing.B) { benchmarkBalancePass(b, shared, setEach) })
		b.Run(name+"/setAscending", func(b *testing.B) {
			benchmarkBalancePass(b, shared, func(list Uint64ListSSZ, indices, values []uint64) {
				list.SetAscending(indices, values)
			})
		})
	}
}
