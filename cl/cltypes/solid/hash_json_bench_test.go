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
)

func BenchmarkHashJSON(b *testing.B) {
	for _, n := range []int{0, 17, 64, 8192, 65536} {
		hashes := makeTestHashes(n, 1)
		for _, tc := range []struct {
			name string
			item json.Marshaler
		}{
			{"list", makeTestHashList(max(n, 16), hashes)},
			{"vector", makeTestHashVector(hashes)},
		} {
			b.Run(fmt.Sprintf("%s/MarshalJSON/%d", tc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := tc.item.MarshalJSON(); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(fmt.Sprintf("%s/json.Marshal/%d", tc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := json.Marshal(tc.item); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
