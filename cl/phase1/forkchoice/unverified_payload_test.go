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

type pruneAfterVerdictGraph struct {
	fork_graph.ForkGraph
	retainedBlockGuard
	root common.Hash
	slot uint64
}

func (g pruneAfterVerdictGraph) PayloadAccepted(root common.Hash) (verified, ok bool) {
	verified, ok = g.ForkGraph.PayloadAccepted(root)
	if root == g.root {
		if err := g.ForkGraph.Prune(g.slot + 1); err != nil {
			panic(err)
		}
	}
	return verified, ok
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

func addNotValidatedBlock(t *testing.T, store *ForkChoiceStore, graph *optimisticTestGraph, root common.Hash, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	graph.blocks[root] = block
	payload := block.Block.Body.ExecutionPayload
	store.MarkPayloadStatus(root, payload.BlockHash, execution_client.PayloadStatusNotValidated)
	store.trackOptimisticPayloadLocked(root, payload, payloadInBeaconBlock)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(root, block.Block))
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

func TestValidPayloadCoversUnverifiedAncestors(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	notValidated, head := blocks[0], blocks[3]
	store.engine = newReturningEngine(t, execution_client.PayloadStatusNotValidated, nil)
	store.OnTick(slotStartTimeMs(store, notValidated.Block.Slot))
	require.NoError(t, store.OnBlock(t.Context(), notValidated, true, true, false))
	roots := append(importUnverifiedBlocks(t, store, blocks[1:3]), mustRoot(t, notValidated))
	requireOptimistic(t, store, true, roots...)

	store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
	store.OnTick(slotStartTimeMs(store, head.Block.Slot))
	require.NoError(t, store.OnBlock(t.Context(), head, true, true, false))

	requireOptimistic(t, store, false, append(roots, mustRoot(t, head))...)
}

func TestValidGloasVerdictCoversPreGloasAncestors(t *testing.T) {
	notValidatedRoot, siblingRoot, unverifiedRoot, gloasRoot, headRoot, twinRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}, common.Hash{6}
	gloasHash, headHash := common.Hash{0xe, 4}, common.Hash{0xe, 5}
	head := &cltypes.Eth1Block{BlockHash: headHash, ParentHash: gloasHash, SlotNumber: 5}
	for _, tc := range []struct {
		name       string
		optimistic bool
		validate   func(*testing.T, *ForkChoiceStore)
	}{
		{"new payload", false, func(t *testing.T, store *ForkChoiceStore) {
			_, recorded := store.RecordGloasPayloadResult(headRoot, head, execution_client.PayloadStatusValidated, nil)
			require.True(t, recorded)
		}},
		{"forkchoice update of a FULL head", false, func(_ *testing.T, store *ForkChoiceStore) {
			store.OnHeadPayloadValidated(headRoot, headHash)
		}},
		{"forkchoice update of an EMPTY head", false, func(_ *testing.T, store *ForkChoiceStore) {
			store.OnHeadPayloadValidated(headRoot, gloasHash)
		}},
		{"forkchoice update with another hash", true, func(_ *testing.T, store *ForkChoiceStore) {
			store.OnHeadPayloadValidated(headRoot, common.Hash{0xff})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newGloasPayloadTestStore(t)
			graph := newOptimisticTestGraph(store)
			notValidated, unverified := newInvalidAncestorsBlock(store.beaconCfg, 1), newInvalidAncestorsBlock(store.beaconCfg, 3)
			unverified.Block.ParentRoot = notValidatedRoot
			twin := newInvalidAncestorsBlock(store.beaconCfg, 3)
			twin.Block.ParentRoot, twin.Block.ProposerIndex = notValidatedRoot, 1
			graph.blocks[unverifiedRoot] = unverified
			addNotValidatedBlock(t, store, graph, notValidatedRoot, notValidated)
			addNotValidatedBlock(t, store, graph, twinRoot, twin)
			graph.addBlock(siblingRoot, &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 2}, ParentHash: notValidated.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 2}).Block.ParentRoot = notValidatedRoot
			graph.addBlock(gloasRoot, &cltypes.Eth1Block{BlockHash: gloasHash, ParentHash: common.Hash{0xe, 3}, SlotNumber: 4}).Block.ParentRoot = unverifiedRoot
			graph.addBlock(headRoot, head).Block.ParentRoot = gloasRoot
			requireOptimistic(t, store, true, notValidatedRoot, siblingRoot, unverifiedRoot, gloasRoot, twinRoot)

			tc.validate(t, store)
			store.payloadStatusByRoot.Purge()

			requireOptimistic(t, store, tc.optimistic, notValidatedRoot, siblingRoot, unverifiedRoot, gloasRoot, twinRoot)
		})
	}
}

func TestValidHeadLeavesNoVerdictForPrunedBlock(t *testing.T) {
	for _, status := range []execution_client.PayloadStatus{execution_client.PayloadStatusNone, execution_client.PayloadStatusNotValidated} {
		t.Run(fmt.Sprintf("status %d", status), func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store := newBlockTestStore(t, anchor)
			roots := importUnverifiedBlocks(t, store, blocks[:3])
			if status != execution_client.PayloadStatusNone {
				store.MarkPayloadStatus(roots[0], blocks[0].Block.Body.ExecutionPayload.BlockHash, status)
			}
			headState, err := store.GetStateAtBlockRoot(roots[2])
			require.NoError(t, err)
			graph := store.forkGraph
			require.NoError(t, graph.DumpBeaconStateOnDisk(roots[2], headState, true))
			store.forkGraph = pruneAfterVerdictGraph{ForkGraph: graph, retainedBlockGuard: graph.(retainedBlockGuard), root: roots[0], slot: blocks[0].Block.Slot}
			// Without the execution parent links, only the walk over beacon ancestors reaches the pruned block.
			store.optimisticPayloads.Clear()

			store.OnHeadPayloadValidated(roots[2], blocks[2].Block.Body.ExecutionPayload.BlockHash)

			_, retained := graph.GetHeader(roots[0])
			require.False(t, retained)
			_, accepted := graph.PayloadAccepted(roots[0])
			require.False(t, accepted)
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

func TestPrunedBlockStaysOptimisticUntilValidDescendant(t *testing.T) {
	for _, tc := range []struct {
		name    string
		verdict func(*ForkChoiceStore, common.Hash, common.Hash)
	}{
		{"new payload", (*ForkChoiceStore).MarkPayloadVerified},
		{"forkchoice update", (*ForkChoiceStore).OnHeadPayloadValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store := newBlockTestStore(t, anchor)
			blocks = blocks[:40]
			verifiedRoots := importUnverifiedBlocks(t, store, blocks[:1])
			store.OnHeadPayloadValidated(verifiedRoots[0], blocks[0].Block.Body.ExecutionPayload.BlockHash)
			roots := importUnverifiedBlocks(t, store, blocks[1:])
			head := roots[len(roots)-1]
			headState, err := store.GetStateAtBlockRoot(head)
			require.NoError(t, err)
			require.NoError(t, store.forkGraph.DumpBeaconStateOnDisk(head, headState, true))

			store.mu.Lock()
			store.updateCheckpoints(store.justifiedCheckpoint.Load().(solid.Checkpoint), solid.Checkpoint{Epoch: 6, Root: head})
			store.mu.Unlock()
			tc.verdict(store, roots[0], blocks[1].Block.Body.ExecutionPayload.BlockHash)
			store.drainQueuedWork()
			store.payloadStatusByRoot.Purge()

			_, retained := store.forkGraph.GetHeader(roots[1])
			require.False(t, retained)
			requireOptimistic(t, store, true, roots[1:]...)
			requireOptimistic(t, store, false, roots[0], verifiedRoots[0], store.AnchorRoot())

			store.OnHeadPayloadValidated(head, blocks[len(blocks)-1].Block.Body.ExecutionPayload.BlockHash)
			requireOptimistic(t, store, false, roots...)
		})
	}
}

func TestValidHeadCoversPrunedBlocksOnlyOnFinalizedChain(t *testing.T) {
	notValidatedRoot, unverifiedRoot, finalizedRoot, sideRoot, headRoot, retainedRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}, common.Hash{6}
	for _, pruneDuringWalk := range []bool{false, true} {
		t.Run(fmt.Sprintf("prune during the walk=%t", pruneDuringWalk), func(t *testing.T) {
			store := newGloasPayloadTestStore(t)
			store.anchorExecutionPayloadBid = nil
			graph := newOptimisticTestGraph(store)
			unverified, retained := newInvalidAncestorsBlock(store.beaconCfg, 2), newInvalidAncestorsBlock(store.beaconCfg, 6)
			addNotValidatedBlock(t, store, graph, notValidatedRoot, newInvalidAncestorsBlock(store.beaconCfg, 1))
			graph.blocks[unverifiedRoot], graph.blocks[retainedRoot] = unverified, retained
			side := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 4}, ParentHash: common.Hash{0xf}, SlotNumber: 4}
			head := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 5}, ParentHash: common.Hash{0xe, 3}, SlotNumber: 5}
			graph.addBlock(finalizedRoot, &cltypes.Eth1Block{BlockHash: head.ParentHash, ParentHash: unverified.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 3}).Block.ParentRoot = unverifiedRoot
			graph.addBlock(sideRoot, side).Block.ParentRoot = common.Hash{0xff}
			graph.addBlock(headRoot, head).Block.ParentRoot = finalizedRoot
			finalized := solid.Checkpoint{Epoch: 1, Root: finalizedRoot}
			store.finalizedCheckpoint.Store(finalized)
			store.onNewFinalized(finalized)
			require.NoError(t, store.optimisticStore.AddOptimisticCandidate(retainedRoot, retained.Block))
			if !pruneDuringWalk {
				require.NoError(t, graph.Prune(3))
				store.pruneOptimisticPayloads()
			}

			store.RecordGloasPayloadResult(sideRoot, side, execution_client.PayloadStatusValidated, nil)
			requireOptimistic(t, store, true, notValidatedRoot, unverifiedRoot)

			if pruneDuringWalk {
				store.forkGraph = pruneAfterVerdictGraph{ForkGraph: graph, retainedBlockGuard: graph, root: unverifiedRoot, slot: 2}
			}
			store.RecordGloasPayloadResult(headRoot, head, execution_client.PayloadStatusValidated, nil)
			require.NotContains(t, graph.blocks, notValidatedRoot)
			requireOptimistic(t, store, false, notValidatedRoot, unverifiedRoot)
			require.True(t, store.optimisticStore.IsOptimistic(retainedRoot))
		})
	}
}

func TestValidPayloadCoversPrunedParentPayload(t *testing.T) {
	notValidatedRoot, finalizedRoot, sideRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	store := newGloasPayloadTestStore(t)
	store.anchorExecutionPayloadBid = nil
	graph := newOptimisticTestGraph(store)
	notValidated := newInvalidAncestorsBlock(store.beaconCfg, 1)
	addNotValidatedBlock(t, store, graph, notValidatedRoot, notValidated)
	side := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 3}, ParentHash: notValidated.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 3}
	graph.addBlock(finalizedRoot, &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 2}, ParentHash: side.ParentHash, SlotNumber: 2}).Block.ParentRoot = notValidatedRoot
	graph.addBlock(sideRoot, side).Block.ParentRoot = common.Hash{0xff}
	finalized := solid.Checkpoint{Epoch: 1, Root: finalizedRoot}
	store.finalizedCheckpoint.Store(finalized)
	store.onNewFinalized(finalized)
	require.NoError(t, graph.Prune(2))
	requireOptimistic(t, store, true, notValidatedRoot)

	store.RecordGloasPayloadResult(sideRoot, side, execution_client.PayloadStatusValidated, nil)

	requireOptimistic(t, store, false, notValidatedRoot)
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
