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

package state

import (
	"fmt"
	"testing"

	"github.com/erigontech/erigon/common"
)

func BenchmarkTxIndexesWrite(b *testing.B) {
	for _, n := range []int{1, 4, 47} {
		logs := transferLogs(common.Address{19: 1}, common.Hash{0: 0xff}, n, n)
		b.Run(fmt.Sprintf("logs=%d", n), func(b *testing.B) {
			var x TxIndexes
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if err := x.Write(discardIndexAdder{}, uint64(i), logs, nil, nil, AllTxIndexTables); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
