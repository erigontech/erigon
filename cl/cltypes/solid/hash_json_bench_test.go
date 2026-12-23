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
	"encoding/json"
	"fmt"
	"testing"

	"github.com/erigontech/erigon/common"
)

var hashJSONBenchSink []byte

func benchHashes(n int) []common.Hash {
	hashes := make([]common.Hash, n)
	for i := range hashes {
		for j := range hashes[i] {
			hashes[i][j] = byte(i*31 + j*17 + 1)
		}
	}
	return hashes
}

func benchHashVector(n int) HashVectorSSZ {
	vec := NewHashVector(n)
	for i, h := range benchHashes(n) {
		vec.Set(i, h)
	}
	return vec
}

func benchHashList(n int) HashListSSZ {
	list := NewHashList(max(n, 16))
	for _, h := range benchHashes(n) {
		list.Append(h)
	}
	return list
}

func BenchmarkHashVectorMarshalJSON(b *testing.B) {
	for _, n := range []int{17, 64, 8192, 65536} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			vec := benchHashVector(n)
			b.ReportAllocs()
			for b.Loop() {
				out, err := vec.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
				hashJSONBenchSink = out
			}
		})
	}
}

func BenchmarkHashVectorJSONMarshal(b *testing.B) {
	for _, n := range []int{17, 64, 8192, 65536} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			vec := benchHashVector(n)
			b.ReportAllocs()
			for b.Loop() {
				out, err := json.Marshal(vec)
				if err != nil {
					b.Fatal(err)
				}
				hashJSONBenchSink = out
			}
		})
	}
}

func BenchmarkHashListMarshalJSON(b *testing.B) {
	for _, n := range []int{0, 64, 8192} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			list := benchHashList(n)
			b.ReportAllocs()
			for b.Loop() {
				out, err := list.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
				hashJSONBenchSink = out
			}
		})
	}
}

func BenchmarkHashListJSONMarshal(b *testing.B) {
	for _, n := range []int{64, 8192} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			list := benchHashList(n)
			b.ReportAllocs()
			for b.Loop() {
				out, err := json.Marshal(list)
				if err != nil {
					b.Fatal(err)
				}
				hashJSONBenchSink = out
			}
		})
	}
}
