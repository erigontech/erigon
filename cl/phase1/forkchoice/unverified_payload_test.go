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
	"fmt"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common"
)

type missingBlockGraph struct {
	fork_graph.ForkGraph
	missing common.Hash
}

func (g missingBlockGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == g.missing {
		return nil, false
	}
	return g.ForkGraph.GetBlock(root)
}

func importUnverifiedBlocks(t *testing.T, store *ForkChoiceStore, blocks []*cltypes.SignedBeaconBlock) []common.Hash {
	t.Helper()
	roots := make([]common.Hash, len(blocks))
	for i, block := range blocks {
		store.OnTick(slotStartTimeMs(store, block.Block.Slot))
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
		roots[i] = mustRoot(t, block)
	}
	return roots
}

func requireOptimistic(t *testing.T, store *ForkChoiceStore, want bool, roots ...common.Hash) {
	t.Helper()
	for i, root := range roots {
		require.Equal(t, want, store.IsRootOptimistic(root), "block %d", i)
	}
}

func TestBlockWithoutEngineVerdictIsOptimistic(t *testing.T) {
	for _, tc := range []struct {
		name       string
		withEngine bool
		newPayload bool
	}{
		{name: "without engine", newPayload: true},
		{name: "without engine, forward sync"},
		{name: "forward sync", withEngine: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			block := blocks[0]
			store := newBlockTestStore(t, anchor)
			if tc.withEngine {
				store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
			}
			events := make(chan *beaconevents.EventStream, 8)
			sub := store.emitters.State().Subscribe(events)
			defer sub.Unsubscribe()

			store.OnTick(slotStartTimeMs(store, block.Block.Slot))
			require.NoError(t, store.OnBlock(t.Context(), block, tc.newPayload, true, false))

			root := mustRoot(t, block)
			require.True(t, store.IsRootOptimistic(root))
			var blockEvents []*beaconevents.BlockData
			for len(events) > 0 {
				if event := <-events; event.Event == beaconevents.StateBlock {
					blockEvents = append(blockEvents, event.Data.(*beaconevents.BlockData))
				}
			}
			require.Len(t, blockEvents, 1)
			require.True(t, blockEvents[0].ExecutionOptimistic)

			headState, err := store.GetStateAtBlockRoot(root)
			require.NoError(t, err)
			require.NoError(t, store.syncedDataManager.OnHeadState(headState))
			require.True(t, store.IsHeadOptimistic())
		})
	}
}

func TestBlockWithoutExecutionPayloadIsNotOptimistic(t *testing.T) {
	t.Run("phase0", func(t *testing.T) {
		blocks, anchor, _ := tests.GetPhase0Random()
		store := newBlockTestStore(t, anchor)
		requireOptimistic(t, store, false, importUnverifiedBlocks(t, store, blocks[:1])...)
	})
	t.Run("before the merge", func(t *testing.T) {
		store, graph := invalidAncestorsFixture(t)
		root := common.Hash{4}
		block := newInvalidAncestorsBlock(store.beaconCfg, 4)
		addInvalidAncestorsBlock(graph, root, block)
		require.True(t, store.IsRootOptimistic(root))
		block.Block.Body.ExecutionPayload = cltypes.NewEth1Block(clparams.BellatrixVersion, store.beaconCfg)
		require.False(t, store.IsRootOptimistic(root))
	})
}

func TestInvalidatedBlockIsNotOptimistic(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	roots := importUnverifiedBlocks(t, store, blocks[:1])
	requireOptimistic(t, store, true, roots...)
	store.MarkPayloadInvalid(roots[0], blocks[0].Block.Body.ExecutionPayload.BlockHash)
	requireOptimistic(t, store, false, roots...)
}

func TestValidVerdictCoversUnverifiedAncestors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		validate func(*testing.T, *ForkChoiceStore, *cltypes.SignedBeaconBlock)
	}{
		{"new payload", func(t *testing.T, store *ForkChoiceStore, head *cltypes.SignedBeaconBlock) {
			store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
			require.NoError(t, store.OnBlock(t.Context(), head, true, true, false))
		}},
		{"forkchoice update", func(t *testing.T, store *ForkChoiceStore, head *cltypes.SignedBeaconBlock) {
			require.NoError(t, store.OnBlock(t.Context(), head, false, true, false))
			store.OnHeadPayloadValidated(mustRoot(t, head), head.Block.Body.ExecutionPayload.BlockHash)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store := newBlockTestStore(t, anchor)
			roots := importUnverifiedBlocks(t, store, blocks[:3])
			requireOptimistic(t, store, true, roots...)

			head := blocks[3]
			store.OnTick(slotStartTimeMs(store, head.Block.Slot))
			tc.validate(t, store, head)

			requireOptimistic(t, store, false, append(roots, mustRoot(t, head))...)
		})
	}
}

func TestValidHeadCoversFinalizedAndOlderBlocks(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	roots := importUnverifiedBlocks(t, store, blocks[:4])
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: state.Epoch(anchor), Root: roots[2]})

	store.OnHeadPayloadValidated(roots[3], blocks[3].Block.Body.ExecutionPayload.BlockHash)

	requireOptimistic(t, store, false, roots...)
	require.Equal(t, roots[3], store.validatedHead)
}

func TestValidHeadWithMissingUnfinalizedAncestorIsRetried(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	roots := importUnverifiedBlocks(t, store, blocks[:4])
	head, headHash := roots[3], blocks[3].Block.Body.ExecutionPayload.BlockHash

	graph := store.forkGraph
	store.forkGraph = missingBlockGraph{ForkGraph: graph, missing: roots[1]}
	store.OnHeadPayloadValidated(head, headHash)
	require.Empty(t, store.validatedHead)

	store.forkGraph = graph
	requireOptimistic(t, store, true, roots[:2]...)
	store.OnHeadPayloadValidated(head, headHash)
	requireOptimistic(t, store, false, roots...)
}

func TestValidHeadKeepsExecutionHashesCached(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	var err error
	store.eth2Roots, err = lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	roots := importUnverifiedBlocks(t, store, blocks[:4])
	headHash := blocks[3].Block.Body.ExecutionPayload.BlockHash
	require.Equal(t, headHash, store.GetEth1Hash(roots[3]))

	store.OnHeadPayloadValidated(roots[3], headHash)

	requireOptimistic(t, store, false, roots...)
	require.Equal(t, headHash, store.GetEth1Hash(roots[3]))
}

func TestFinalizedEventReportsUnverifiedBlock(t *testing.T) {
	for _, verified := range []bool{false, true} {
		t.Run(fmt.Sprintf("verified=%t", verified), func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store := newBlockTestStore(t, anchor)
			roots := importUnverifiedBlocks(t, store, blocks[:1])
			if verified {
				store.OnHeadPayloadValidated(roots[0], blocks[0].Block.Body.ExecutionPayload.BlockHash)
			}
			events := make(chan *beaconevents.EventStream, 8)
			sub := store.emitters.State().Subscribe(events)
			defer sub.Unsubscribe()

			store.mu.Lock()
			current := store.finalizedCheckpoint.Load().(solid.Checkpoint)
			store.updateCheckpoints(store.justifiedCheckpoint.Load().(solid.Checkpoint), solid.Checkpoint{Epoch: current.Epoch + 1, Root: roots[0]})
			store.mu.Unlock()
			store.drainQueuedWork()

			require.Len(t, events, 1)
			event := <-events
			require.Equal(t, beaconevents.StateFinalizedCheckpoint, event.Event)
			require.Equal(t, !verified, event.Data.(*beaconevents.FinalizedCheckpointData).ExecutionOptimistic)
		})
	}
}
