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
	"runtime"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

// BenchmarkLogsAcrossTxs runs one tx per op on a state a parallel exec worker
// keeps: Reset, K logs of LOG0..LOG4 with 0 or 32 data bytes, then a revert or
// the receipt copy a committed tx takes.
func BenchmarkLogsAcrossTxs(b *testing.B) {
	var logs [10]types.Log
	for i := range logs {
		logs[i] = types.Log{
			Address: common.Address{byte(i)},
			Topics:  make([]common.Hash, i%5),
			Data:    make([]byte, 32*(i/5)),
		}
	}
	for _, k := range []int{maxLogsPerTxn, 50} {
		for _, revert := range []bool{true, false} {
			name := "commit"
			if revert {
				name = "revert"
			}
			b.Run(fmt.Sprintf("K=%d/%s", k, name), func(b *testing.B) {
				ibs := New(nil)
				defer ibs.Close()
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				gcBefore := ms.NumGC
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					ibs.Reset()
					ibs.SetTxContext(1, i)
					snap := ibs.PushSnapshot()
					for j := 0; j < k; j++ {
						ibs.AddLog(&logs[j%len(logs)])
					}
					if revert {
						ibs.RevertToSnapshot(snap, nil)
					} else {
						ibs.PopSnapshot(snap)
					}
					_ = ibs.GetLogs(i, common.Hash{}, 1, common.Hash{})
				}
				b.StopTimer()
				runtime.ReadMemStats(&ms)
				b.ReportMetric(float64(ms.NumGC-gcBefore)/float64(b.N), "gc/op")
			})
		}
	}
}
