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

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkNotifyAccumulatorEmptyWriteSets(b *testing.B) {
	rs := &StateV3{}
	accumulator := notifications.NewAccumulator()
	// Empty views isolate per-transaction notification overhead without database reads.
	writes := make([]WriteSetView, 1000)
	for i := range writes {
		writes[i] = NewVersionMapWriteView(&WriteSet{}, nil, i)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := rs.NotifyAccumulator(accumulator, nil, writes); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkApplyWritesAccounts(b *testing.B) {
	for _, n := range []int{1, 8, 32, 1024, 1025} {
		b.Run(fmt.Sprintf("accounts%d", n), func(b *testing.B) {
			_, tx, domains := NewTestRwTx(b)
			var views [2]WriteSetView
			for j := range views {
				ws := &WriteSet{}
				for i := range n {
					addr := accounts.InternAddress(common.Address{18: byte(i >> 8), 19: byte(i)})
					ws.SetBalance(addr, &VersionedWrite[uint256.Int]{
						WriteHeader: WriteHeader{Address: addr, Path: BalancePath},
						Val:         *uint256.NewInt(uint64(i + j + 1)),
					})
				}
				views[j] = NewVersionMapWriteView(ws, NewVersionMap(nil), 0)
			}
			b.ReportAllocs()
			var txNum uint64
			for b.Loop() {
				txNum++
				if err := ApplyWrites(views[txNum%2], domains, tx, 1, txNum, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
