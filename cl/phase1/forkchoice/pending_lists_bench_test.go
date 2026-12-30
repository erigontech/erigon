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

package forkchoice

import (
	"testing"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func BenchmarkAddPendingDepositsUnchanged(b *testing.B) {
	blockRoot := common.Hash{0x01}
	parentRoot := common.Hash{0x02}
	store := newPendingListsTestStore(b, map[common.Hash]*cltypes.BeaconBlockHeader{
		blockRoot: {ParentRoot: parentRoot},
	})
	deposits := solid.NewPendingDepositList(store.beaconCfg)
	for i := range 16_532 {
		deposits.Append(&solid.PendingDeposit{Amount: uint64(i), Slot: uint64(i)})
	}
	store.pendingDeposits.Add(parentRoot, deposits.ShallowCopy())
	b.ReportAllocs()
	for b.Loop() {
		// A Gloas post-state holds only the progressive root, so its copy has no cached HashSSZ root.
		b.StopTimer()
		source := deposits.ShallowCopy()
		b.StartTimer()
		store.addPendingDeposits(blockRoot, source)
		if _, ok := store.GetPendingDeposits(blockRoot); !ok {
			b.Fatal("pending deposits were not stored")
		}
	}
}
