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
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/common"
)

// One VALID head verdict over a chain of forward-synced inline payloads.
func BenchmarkGloasHeadVerdictForwardSynced(b *testing.B) {
	const txPerBlock, txSize = 200, 200
	cfg := &clparams.MainnetBeaconConfig
	for _, n := range []int{1024, 4096} {
		b.Run(fmt.Sprintf("blocks=%d", n), func(b *testing.B) {
			graph := &getFinalizedExecutionHashForkGraph{blocks: map[common.Hash]*cltypes.SignedBeaconBlock{}}
			roots := make([]common.Hash, n)
			var parentRoot, parentHash common.Hash
			for i := range n {
				binary.BigEndian.PutUint64(roots[i][:], uint64(i+1))
				block := cltypes.NewSignedBeaconBlock(cfg, clparams.BellatrixVersion)
				block.Block.Slot, block.Block.ParentRoot = uint64(i+1), parentRoot
				txs := make([][]byte, txPerBlock)
				for j := range txs {
					txs[j] = make([]byte, txSize)
					txs[j][0] = 2
					binary.BigEndian.PutUint64(txs[j][1:], uint64(i*txPerBlock+j))
				}
				payload := block.Block.Body.ExecutionPayload
				payload.ParentHash, payload.BlockNumber = parentHash, uint64(i+1)
				payload.Transactions = solid.NewTransactionsSSZFromTransactions(txs)
				payload.Extra = solid.NewExtraData()
				hash, err := payload.ComputeBlockHash(&parentRoot, common.Hash{}, nil)
				require.NoError(b, err)
				payload.BlockHash = hash
				graph.blocks[roots[i]] = block
				parentRoot, parentHash = roots[i], hash
			}
			for b.Loop() {
				b.StopTimer()
				store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, optimisticStore: optimistic.NewOptimisticStore()}
				for _, root := range roots {
					store.trackInlinePayloadLocked(root, graph.blocks[root].Block.Body.ExecutionPayload)
				}
				b.StartTimer()
				store.ApplyGloasHeadVerdict(parentHash, true, nil)
				b.StopTimer()
				_, pending := store.optimisticPayloads.Load(graph.blocks[roots[0]].Block.Body.ExecutionPayload.BlockHash)
				require.False(b, pending, "the verdict must reach the first block")
				b.StartTimer()
			}
		})
	}
}
