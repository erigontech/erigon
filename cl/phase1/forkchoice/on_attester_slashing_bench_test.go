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
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func BenchmarkOnBlockAttesterSlashingJustifiedState(b *testing.B) {
	fixture := blockSlashingFixtures[2]
	for _, tc := range []struct {
		name               string
		publishBlockAsHead bool
	}{
		{"cold-replay", true},
		{"head-copy", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				b.StopTimer()
				blocks, anchor, _ := fixture.load()
				block := blocks[0]
				test := newOverlapTestStoreOnFs(b, anchor, newReturningEngine(b, execution_client.PayloadStatusValidated, nil), true, afero.NewBasePathFs(afero.NewOsFs(), b.TempDir()))
				tickOverlapStore(test, block)
				require.NoError(b, test.store.OnBlock(b.Context(), block, true, false, false))
				if tc.publishBlockAsHead {
					root, err := block.Block.HashSSZ()
					require.NoError(b, err)
					publishOverlapHead(b, test, root)
				}
				store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
				justifiedRoot := store.justifiedCheckpoint.Load().(solid.Checkpoint).Root
				require.Nil(b, test.graph.CurrentStateLocked(justifiedRoot))
				require.Equal(b, !tc.publishBlockAsHead, test.manager.HeadRoot() == justifiedRoot)
				store.equivocatingIndicies = nil
				store.seenAttesterSlashingIndices = nil
				store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
				b.StartTimer()

				store.mu.Lock()
				err := store.onBlockAttesterSlashingLocked(slashing, block.Version(), block.Block.Slot)
				store.mu.Unlock()

				b.StopTimer()
				require.NoError(b, err)
				require.Equal(b, 1, store.operationsPool.AttesterSlashingsPool.Len())
				b.StartTimer()
			}
		})
	}
}
