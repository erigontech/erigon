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

package solid_test

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

var benchmarkUint64JSONSink []byte

func benchZeroHeavyValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := 0; i < n; i += 100 {
		values[i] = uint64(i%7) + 1
	}
	return values
}

func benchBalanceValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = 32_000_000_000 + uint64(i%10_000)*1_000
	}
	return values
}

func benchIndexValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = uint64(i*17_389) % 1_200_000
	}
	return values
}

func benchMaxValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = math.MaxUint64 - uint64(i)
	}
	return values
}

func BenchmarkUint64SliceMarshalJSON(b *testing.B) {
	cases := []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "indices_64", values: benchIndexValues(64)},
		{name: "balances_128", values: benchBalanceValues(128)},
		{name: "zeros_8192", values: make([]uint64, 8192)},
		{name: "max_8192", values: benchMaxValues(8192)},
		{name: "zero_heavy_131072", values: benchZeroHeavyValues(131_072)},
		{name: "balances_131072", values: benchBalanceValues(131_072)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			slice := solid.NewUint64Slice(max(len(tc.values), 16))
			for _, v := range tc.values {
				slice.Append(v)
			}
			out, err := slice.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(out)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err = slice.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUint64JSONSink = out
			}
		})
	}
}

func BenchmarkUint64ListJSONMarshal(b *testing.B) {
	cases := []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "balances_128", values: benchBalanceValues(128)},
		{name: "zero_heavy_131072", values: benchZeroHeavyValues(131_072)},
		{name: "balances_131072", values: benchBalanceValues(131_072)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			list := solid.NewUint64ListSSZFromSlice(max(len(tc.values), 16), tc.values)
			out, err := json.Marshal(list)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(out)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err = json.Marshal(list)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUint64JSONSink = out
			}
		})
	}
}

func BenchmarkUint64VectorJSONMarshal(b *testing.B) {
	cases := []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "lookahead_64", values: benchIndexValues(64)},
		{name: "slashings_8192", values: make([]uint64, 8192)},
		{name: "max_8192", values: benchMaxValues(8192)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			vec := solid.NewUint64VectorSSZ(len(tc.values))
			for i, v := range tc.values {
				vec.Set(i, v)
			}
			out, err := json.Marshal(vec)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(out)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err = json.Marshal(vec)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUint64JSONSink = out
			}
		})
	}
}

func BenchmarkUint64WrapperDirectMarshalJSON(b *testing.B) {
	b.Run("list_balances_131072", func(b *testing.B) {
		list := solid.NewUint64ListSSZFromSlice(131_072, benchBalanceValues(131_072))
		out, err := list.MarshalJSON()
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err = list.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			benchmarkUint64JSONSink = out
		}
	})
	b.Run("vector_slashings_8192", func(b *testing.B) {
		vec := solid.NewUint64VectorSSZ(8192)
		out, err := vec.MarshalJSON()
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err = vec.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			benchmarkUint64JSONSink = out
		}
	})
}
