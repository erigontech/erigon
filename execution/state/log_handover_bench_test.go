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
	"github.com/erigontech/erigon/execution/types"
)

// One transaction's logs from emission to the block aggregate, as the serial path runs it.
func BenchmarkTxLogsHandover(b *testing.B) {
	for _, n := range []int{1, 4, 64} {
		b.Run(fmt.Sprintf("logs=%d", n), func(b *testing.B) {
			ts := New(nil)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if i%200 == 0 {
					ts.ResetLogs()
				}
				ts.WithTxContext(1, i%200)
				for range n {
					lp := ts.AllocLog(common.Address{1}, 3, 64)
					lp.Topics[0] = common.Hash{2}
				}
				r := &types.Receipt{}
				r.SetLogs(ts.GetLogs(i%200, common.Hash{3}, 1, common.Hash{4}))
				ts.StampReceipt(r)
				ts.EndTransaction()
				ts.Reset()
			}
		})
	}
}

// One transaction's logs as a parallel worker hands them to its result.
func BenchmarkTxLogsWorker(b *testing.B) {
	for _, n := range []int{1, 4, 64} {
		b.Run(fmt.Sprintf("logs=%d", n), func(b *testing.B) {
			ts := New(nil)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				ts.WithTxContext(1, i%200)
				for range n {
					lp := ts.AllocLog(common.Address{1}, 3, 64)
					lp.Topics[0] = common.Hash{2}
				}
				_ = ts.GetLogs(i%200, common.Hash{3}, 1, common.Hash{4})
				ts.Reset()
			}
		})
	}
}
