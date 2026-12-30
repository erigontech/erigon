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
	"errors"
	"fmt"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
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

type failingPruneGraph struct{ *optimisticTestGraph }

func (g failingPruneGraph) Prune(slot uint64) error {
	return errors.Join(g.optimisticTestGraph.Prune(slot), errors.New("remove pruned file"))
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

func writeBlockSlots(t *testing.T, store *ForkChoiceStore, slots map[common.Hash]uint64) {
	t.Helper()
	if store.db == nil {
		store.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	}
	require.NoError(t, store.db.Update(t.Context(), func(tx kv.RwTx) error {
		for root, slot := range slots {
			require.NoError(t, beacon_indicies.WriteHeaderSlot(tx, root, slot))
			require.NoError(t, beacon_indicies.WriteExecutionBlockHash(tx, root, common.Hash{0xe}))
		}
		return nil
	}))
}

func writeExecutionHash(t *testing.T, store *ForkChoiceStore, root, hash common.Hash) {
	t.Helper()
	require.NoError(t, store.db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteExecutionBlockHash(tx, root, hash)
	}))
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
			selfConsistentPayload(t, notValidated)
			unverified.Block.ParentRoot = notValidatedRoot
			unverified.Block.Body.ExecutionPayload.ParentHash = notValidated.Block.Body.ExecutionPayload.BlockHash
			selfConsistentPayload(t, unverified)
			twin := newInvalidAncestorsBlock(store.beaconCfg, 3)
			twin.Block.ParentRoot, twin.Block.ProposerIndex = notValidatedRoot, 1
			twin.Block.Body.ExecutionPayload = unverified.Block.Body.ExecutionPayload
			graph.blocks[unverifiedRoot] = unverified
			addNotValidatedBlock(t, store, graph, notValidatedRoot, notValidated)
			addNotValidatedBlock(t, store, graph, twinRoot, twin)
			graph.addBlock(siblingRoot, &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 2}, ParentHash: notValidated.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 2}).Block.ParentRoot = notValidatedRoot
			graph.addBlock(gloasRoot, &cltypes.Eth1Block{BlockHash: gloasHash, ParentHash: unverified.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 4}).Block.ParentRoot = unverifiedRoot
			graph.addBlock(headRoot, head).Block.ParentRoot = gloasRoot
			requireOptimistic(t, store, true, notValidatedRoot, siblingRoot, unverifiedRoot, gloasRoot, twinRoot)

			tc.validate(t, store)
			store.payloadStatusByRoot.Purge()

			requireOptimistic(t, store, tc.optimistic, notValidatedRoot, siblingRoot, unverifiedRoot, gloasRoot, twinRoot)
		})
	}
}

func TestGloasHeadValidationResolvesOptimisticChain(t *testing.T) {
	parentRoot, headRoot, siblingRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	parent := &cltypes.Eth1Block{BlockHash: common.Hash{11}, SlotNumber: 1}
	head := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash, SlotNumber: 2}
	sibling := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: parent.BlockHash, SlotNumber: 2}
	full := ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusFull}
	empty := ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}
	for _, tc := range []struct {
		name       string
		emptyFirst bool
	}{
		{"FULL", false},
		{"EMPTY then FULL", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newGloasPayloadTestStore(t)
			graph := newOptimisticTestGraph(store)
			graph.addBlock(parentRoot, parent)
			graph.addBlock(headRoot, head).Block.ParentRoot = parentRoot
			graph.addBlock(siblingRoot, sibling).Block.ParentRoot = parentRoot
			store.RecordGloasPayloadResult(parentRoot, parent, execution_client.PayloadStatusNotValidated, nil)
			store.RecordGloasPayloadResult(headRoot, head, execution_client.PayloadStatusNotValidated, nil)
			store.RecordGloasPayloadResult(siblingRoot, sibling, execution_client.PayloadStatusNotValidated, nil)

			store.OnHeadPayloadValidated(headRoot, sibling.BlockHash)
			require.True(t, store.IsNodeOptimistic(full))
			require.True(t, store.IsNodeOptimistic(empty))
			if tc.emptyFirst {
				store.OnHeadPayloadValidated(headRoot, parent.BlockHash)
				require.False(t, store.IsNodeOptimistic(empty))
				require.True(t, store.IsNodeOptimistic(full))
				require.False(t, store.IsPayloadVerified(headRoot))
			}
			store.OnHeadPayloadValidated(headRoot, head.BlockHash)
			require.False(t, store.IsNodeOptimistic(full))
			require.False(t, store.IsRootOptimistic(headRoot))
			require.True(t, store.IsPayloadVerified(headRoot))
			require.True(t, store.IsPayloadVerified(parentRoot))
			require.True(t, store.IsNodeOptimistic(ForkChoiceNode{Root: siblingRoot, PayloadStatus: cltypes.PayloadStatusFull}))
		})
	}
}

func TestGloasHeadValidationIgnoresInvalidHash(t *testing.T) {
	store := newGloasPayloadTestStore(t)
	graph := newOptimisticTestGraph(store)
	parentRoot, headRoot := common.Hash{1}, common.Hash{2}
	parent := newInvalidAncestorsBlock(store.beaconCfg, 1)
	graph.blocks[parentRoot] = parent
	head := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 2}
	graph.addBlock(headRoot, head).Block.ParentRoot = parentRoot
	store.RecordGloasPayloadResult(headRoot, head, execution_client.PayloadStatusInvalidated, nil)
	store.OnHeadPayloadValidated(headRoot, head.BlockHash)
	require.True(t, store.ExecutionPayloadInvalidated(headRoot, head.BlockHash))
	require.True(t, store.IsRootOptimistic(parentRoot))
}

func TestGloasNodeOptimismAfterFuluForwardSync(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prune uint64
	}{
		{"retained", 0},
		{"pruned Fulu", 1},
		{"pruned EMPTY", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testGloasNodeOptimismAfterFuluForwardSync(t, tc.prune)
		})
	}
}

func newForwardSyncBlock(t *testing.T, version clparams.StateVersion) (*ForkChoiceStore, *cltypes.SignedBeaconBlock) {
	t.Helper()
	store, parent := newStoreWithBlobBlock(t, version)
	store.beaconCfg.GloasForkEpoch = store.beaconCfg.FuluForkEpoch + 1
	store.beaconCfg.InitializeForkSchedule()
	parent.Block.Slot = store.beaconCfg.SlotsPerEpoch - 1
	post := state.New(store.beaconCfg)
	post.SetVersion(version)
	require.NoError(t, post.SetSlot(parent.Block.Slot))
	store.forkGraph = &embeddedPtcVoteForkGraph{getFinalizedExecutionHashForkGraph: store.forkGraph.(*getFinalizedExecutionHashForkGraph), postState: post}
	payload := parent.Block.Body.ExecutionPayload
	_, err := payload.HashSSZ()
	require.NoError(t, err)
	requestsHash := cltypes.ComputeExecutionRequestHash(parent.Block.Body.GetExecutionRequestsList())
	hash, err := payload.ComputeBlockHash(&parent.Block.ParentRoot, requestsHash, nil)
	require.NoError(t, err)
	payload.BlockHash = hash
	return store, parent
}

func testGloasNodeOptimismAfterFuluForwardSync(t *testing.T, prune uint64) {
	store, parent := newForwardSyncBlock(t, clparams.FuluVersion)
	hash := parent.Block.Body.ExecutionPayload.BlockHash
	parentRoot := importUnverifiedBlocks(t, store, []*cltypes.SignedBeaconBlock{parent})[0]
	require.True(t, store.IsRootOptimistic(parentRoot))
	_, tracked := store.optimisticPayloads.Load(hash)
	require.False(t, tracked)

	graph := newOptimisticTestGraph(store)
	graph.blocks[parentRoot] = parent
	addBlock := func(root, parentRoot, blockHash, parentHash common.Hash) *cltypes.SignedBeaconBlock {
		slot := graph.blocks[parentRoot].Block.Slot + 1
		block := graph.addBlock(root, &cltypes.Eth1Block{BlockHash: blockHash, ParentHash: parentHash, SlotNumber: slot})
		block.Block.ParentRoot = parentRoot
		bid := block.Block.Body.SignedExecutionPayloadBid.Message
		bid.Slot, bid.ParentBlockRoot = slot, parentRoot
		return block
	}
	root, mismatch, grandchild, fullParent := common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
	childHash := common.Hash{12}
	child := addBlock(root, parentRoot, childHash, hash)
	addBlock(mismatch, parentRoot, common.Hash{13}, common.Hash{0xff})
	emptyChild := addBlock(grandchild, root, common.Hash{14}, hash)
	fullChild := addBlock(fullParent, root, common.Hash{15}, childHash)
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(child, emptyChild.Block))
	require.Equal(t, cltypes.PayloadStatusFull, ParentPayloadStatusFromBids(child, fullChild.Block))
	requireOptimistic(t, store, false, mismatch, fullParent)
	for _, r := range []common.Hash{root, grandchild} {
		require.False(t, store.IsNodeOptimistic(ForkChoiceNode{Root: r, PayloadStatus: cltypes.PayloadStatusFull}))
	}
	roots := []common.Hash{root, grandchild}
	if prune > 0 {
		store.queuePrune(parent.Block.Slot + prune)
		store.drainQueuedWork()
		require.False(t, graph.IsBlockRetained(parentRoot))
		require.Equal(t, prune == 1, graph.IsBlockRetained(root))
		require.True(t, graph.IsBlockRetained(grandchild))
		if !graph.IsBlockRetained(root) {
			roots = roots[1:]
		}
		store.payloadStatusByRoot.Purge()
		store.executionPayloadStatus.Purge()
	}
	requireOptimistic(t, store, false, fullParent)
	store.OnHeadPayloadValidated(grandchild, common.Hash{0xff})
	t.Run("PENDING", func(t *testing.T) {
		requireOptimistic(t, store, true, roots...)
	})
	t.Run("EMPTY", func(t *testing.T) {
		for _, r := range roots {
			got := store.IsNodeOptimistic(ForkChoiceNode{Root: r, PayloadStatus: cltypes.PayloadStatusEmpty})
			require.True(t, got, "optimistic=%t", got)
		}
	})
	store.OnHeadPayloadValidated(grandchild, hash)
	for _, r := range roots {
		require.False(t, store.IsRootOptimistic(r))
		require.False(t, store.IsNodeOptimistic(ForkChoiceNode{Root: r, PayloadStatus: cltypes.PayloadStatusEmpty}))
		require.False(t, store.IsPayloadVerified(r))
	}
}

func TestGloasCarriedHashAfterFuluPrune(t *testing.T) {
	for _, tc := range []struct {
		name      string
		validated bool
		mismatch  bool
	}{
		{"verified", true, false},
		{"claims a verified hash", true, true},
		{"no verdict", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, parent := newForwardSyncBlock(t, clparams.FuluVersion)
			payload := parent.Block.Body.ExecutionPayload
			hash := payload.BlockHash
			if tc.validated {
				store.MarkPayloadVerified(common.Hash{8}, hash)
			}
			if tc.mismatch {
				payload.FeeRecipient[0] ^= 1
			}
			parentRoot := importUnverifiedBlocks(t, store, []*cltypes.SignedBeaconBlock{parent})[0]
			graph := newOptimisticTestGraph(store)
			graph.blocks[parentRoot] = parent
			root := common.Hash{2}
			slot := parent.Block.Slot + 1
			child := graph.addBlock(root, &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: hash, SlotNumber: slot})
			child.Block.ParentRoot = parentRoot
			optimistic := !tc.validated || tc.mismatch
			requireOptimistic(t, store, optimistic, parentRoot, root)
			store.queuePrune(slot)
			store.drainQueuedWork()
			require.False(t, graph.IsBlockRetained(parentRoot))
			requireOptimistic(t, store, optimistic, root)
			if !tc.validated {
				store.MarkPayloadInvalid(parentRoot, hash)
				store.OnHeadPayloadValidated(root, hash)
				require.True(t, store.ExecutionPayloadInvalidated(parentRoot, hash))
				requireOptimistic(t, store, false, root)
			}
			store.queuePrune(slot + 1)
			store.drainQueuedWork()
			require.False(t, graph.IsBlockRetained(root))
			graph.blocks[root] = child
			requireOptimistic(t, store, false, root)
		})
	}
}

func importEmptyGloasBlock(t *testing.T, store *ForkChoiceStore, parent, hash common.Hash, slot uint64) common.Hash {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	block.Block.ParentRoot, block.Block.Slot = parent, slot
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.ParentBlockRoot, bid.Slot = parent, slot
	bid.BlockHash, bid.ParentBlockHash = common.Hash{byte(slot)}, hash
	require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
	return mustRoot(t, block)
}

func TestGloasNodeOptimismAfterSkippedFulu(t *testing.T) {
	store, parent := newForwardSyncBlock(t, clparams.ElectraVersion)
	hash := parent.Block.Body.ExecutionPayload.BlockHash
	parentRoot := importUnverifiedBlocks(t, store, []*cltypes.SignedBeaconBlock{parent})[0]
	slot := store.beaconCfg.GloasForkEpoch * store.beaconCfg.SlotsPerEpoch
	store.OnTick(slotStartTimeMs(store, slot+2))
	first := importEmptyGloasBlock(t, store, parentRoot, hash, slot)
	second := importEmptyGloasBlock(t, store, first, hash, slot+1)
	blocks := store.forkGraph.(*embeddedPtcVoteForkGraph).blocks
	graph := newOptimisticTestGraph(store)
	graph.blocks = blocks
	requireOptimistic(t, store, true, parentRoot, first, second)

	check := func(name string, root common.Hash, want bool) {
		t.Run(name+"/PENDING", func(t *testing.T) {
			requireOptimistic(t, store, want, root)
		})
		t.Run(name+"/EMPTY", func(t *testing.T) {
			require.Equal(t, want, store.IsNodeOptimistic(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}))
		})
	}
	store.queuePrune(slot)
	store.drainQueuedWork()
	require.False(t, graph.IsBlockRetained(parentRoot))
	require.True(t, graph.IsBlockRetained(first))
	check("pruned Electra", first, true)
	store.queuePrune(slot + 1)
	store.drainQueuedWork()
	require.False(t, graph.IsBlockRetained(first))
	require.True(t, graph.IsBlockRetained(second))
	check("pruned EMPTY", second, true)
	store.OnHeadPayloadValidated(second, hash)
	check("VALID", second, false)
}

func TestGloasValidHashAfterMismatchedFuluImport(t *testing.T) {
	for _, verdict := range []string{"before prune", "after Fulu prune", "after EMPTY prune"} {
		t.Run(verdict, func(t *testing.T) {
			store, good := newForwardSyncBlock(t, clparams.FuluVersion)
			_, bad := newForwardSyncBlock(t, clparams.FuluVersion)
			hash := good.Block.Body.ExecutionPayload.BlockHash
			require.Equal(t, hash, bad.Block.Body.ExecutionPayload.BlockHash)
			bad.Block.Body.ExecutionPayload.FeeRecipient[0] ^= 1
			roots := importUnverifiedBlocks(t, store, []*cltypes.SignedBeaconBlock{bad, good})
			require.NotEqual(t, roots[0], roots[1])
			slot := good.Block.Slot + 1
			store.OnTick(slotStartTimeMs(store, slot+2))
			first := importEmptyGloasBlock(t, store, roots[0], hash, slot)
			second := importEmptyGloasBlock(t, store, first, hash, slot+1)
			other := importEmptyGloasBlock(t, store, roots[1], hash, slot+1)
			blocks := store.forkGraph.(*embeddedPtcVoteForkGraph).blocks
			graph := newOptimisticTestGraph(store)
			graph.blocks = blocks
			requireOptimistic(t, store, true, first, second, other)
			if verdict == "before prune" {
				store.MarkPayloadVerified(roots[1], hash)
				requireOptimistic(t, store, true, first, second)
				requireOptimistic(t, store, false, other)
			}
			if verdict == "after Fulu prune" {
				store.queuePrune(slot)
				store.drainQueuedWork()
				require.False(t, graph.IsBlockRetained(roots[0]))
				require.True(t, graph.IsBlockRetained(first))
				store.OnHeadPayloadValidated(first, hash)
			}
			store.queuePrune(slot + 1)
			store.drainQueuedWork()
			require.False(t, graph.IsBlockRetained(roots[0]))
			require.False(t, graph.IsBlockRetained(roots[1]))
			require.False(t, graph.IsBlockRetained(first))
			require.True(t, graph.IsBlockRetained(second))
			require.True(t, graph.IsBlockRetained(other))
			store.inlinePayloadHashes.Purge()
			store.executionPayloadStatus.Purge()
			store.payloadStatusByRoot.Purge()
			if verdict == "after EMPTY prune" {
				store.OnHeadPayloadValidated(other, hash)
			}
			t.Run("PENDING", func(t *testing.T) {
				requireOptimistic(t, store, true, second)
			})
			t.Run("EMPTY", func(t *testing.T) {
				require.Equal(t, true, store.IsNodeOptimistic(ForkChoiceNode{Root: second, PayloadStatus: cltypes.PayloadStatusEmpty}))
			})
			require.False(t, store.IsNodeOptimistic(ForkChoiceNode{Root: second, PayloadStatus: cltypes.PayloadStatusFull}))
			store.OnHeadPayloadValidated(other, hash)
			require.Equal(t, other, store.validatedHead)
			requireOptimistic(t, store, false, other)
			store.OnHeadPayloadValidated(second, hash)
			require.Equal(t, other, store.validatedHead)
			requireOptimistic(t, store, true, second)
			store.MarkPayloadInvalid(roots[0], hash)
			requireOptimistic(t, store, false, second)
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
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: state.Epoch(anchor) + 1, Root: roots[2]})

	store.OnHeadPayloadValidated(roots[3], blocks[3].Block.Body.ExecutionPayload.BlockHash)

	requireOptimistic(t, store, false, roots...)
	require.Equal(t, roots[3], store.validatedHead)
	require.Equal(t, blocks[2].Block.Slot, store.verifiedFinalizedSlot.Load())
}

func TestHeadValidationStopsAtMismatchedInlinePayload(t *testing.T) {
	for _, bad := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("mismatch at block %d", bad), func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store := newBlockTestStore(t, anchor)
			roots := make([]common.Hash, 3)
			payload := blocks[bad].Block.Body.ExecutionPayload
			payload.FeeRecipient[0] ^= 1
			for i, block := range blocks[:len(roots)] {
				if i > 0 {
					block.Block.ParentRoot = roots[i-1]
				}
				store.OnTick(slotStartTimeMs(store, block.Block.Slot))
				require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
				roots[i] = mustRoot(t, block)
			}
			verified := store.verifiedFinalizedSlot.Load()
			checked, err := payload.ComputeBlockHash(&blocks[bad].Block.ParentRoot, common.Hash{}, nil)
			require.NoError(t, err)
			require.NotEqual(t, payload.BlockHash, checked)
			requireOptimistic(t, store, true, roots...)

			child := blocks[3]
			child.Block.ParentRoot = roots[2]
			store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
			store.OnTick(slotStartTimeMs(store, child.Block.Slot))
			require.NoError(t, store.OnBlock(t.Context(), child, true, false, false))
			childRoot := mustRoot(t, child)
			status, _ := store.GetRecentExecutionPayloadStatusByRoot(childRoot)
			require.EqualValues(t, execution_client.PayloadStatusValidated, status)
			require.Zero(t, store.validatedHead)

			next := blocks[4]
			next.Block.ParentRoot = childRoot
			store.OnTick(slotStartTimeMs(store, next.Block.Slot))
			require.NoError(t, store.OnBlock(t.Context(), next, false, false, false))
			nextRoot := mustRoot(t, next)
			nextState, err := store.GetStateAtBlockRoot(nextRoot)
			require.NoError(t, err)
			require.NotNil(t, nextState)
			require.NoError(t, store.forkGraph.DumpBeaconStateOnDisk(nextRoot, nextState, true))

			store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: state.Epoch(anchor) + 1, Root: roots[1]})
			store.OnHeadPayloadValidated(roots[2], blocks[2].Block.Body.ExecutionPayload.BlockHash)
			require.Equal(t, verified, store.verifiedFinalizedSlot.Load())
			require.Zero(t, store.validatedHead)
			requireOptimistic(t, store, true, roots...)
			_, accepted := store.forkGraph.PayloadAccepted(roots[bad])
			require.False(t, accepted)

			finalized := solid.Checkpoint{Epoch: state.Epoch(anchor) + 2, Root: childRoot}
			store.finalizedCheckpoint.Store(finalized)
			store.onNewFinalized(finalized)
			require.Equal(t, verified, store.verifiedFinalizedSlot.Load())
			require.Zero(t, store.validatedHead)
			requireOptimistic(t, store, true, roots[bad])

			writeBlockSlots(t, store, map[common.Hash]uint64{roots[bad]: blocks[bad].Block.Slot})
			writeExecutionHash(t, store, roots[bad], payload.BlockHash)
			store.queuePrune(child.Block.Slot)
			store.drainQueuedWork()
			_, retained := store.forkGraph.GetBlock(roots[bad])
			require.False(t, retained)
			_, retained = store.forkGraph.GetBlock(childRoot)
			require.True(t, retained)
			store.inlinePayloadHashes.Purge()
			store.payloadStatusByRoot.Purge()
			requireOptimistic(t, store, true, roots[bad])
			store.OnHeadPayloadValidated(childRoot, child.Block.Body.ExecutionPayload.BlockHash)
			t.Run("verified slot", func(t *testing.T) {
				require.Equal(t, verified, store.verifiedFinalizedSlot.Load())
			})
			t.Run("DB fallback", func(t *testing.T) {
				requireOptimistic(t, store, true, roots[bad])
			})
			require.Zero(t, store.validatedHead)
		})
	}
}

func TestHeadValidationChecksPayloadWhenPrunedDuringVerdict(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	graph := newOptimisticTestGraph(store)
	head := blocks[0]
	head.Block.Body.ExecutionPayload.GasUsed++
	root := mustRoot(t, head)
	graph.blocks[root] = head
	store.forkGraph = pruneAfterVerdictGraph{ForkGraph: graph, retainedBlockGuard: graph, root: root, slot: head.Block.Slot}

	store.OnHeadPayloadValidated(root, head.Block.Body.ExecutionPayload.BlockHash)

	require.NotContains(t, graph.blocks, root)
	require.Zero(t, store.validatedHead)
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

func TestHeadValidationPreservesInvalidExecutionHash(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	root := importUnverifiedBlocks(t, store, blocks[:1])[0]
	hash := blocks[0].Block.Body.ExecutionPayload.BlockHash
	store.executionPayloadStatus.Add(hash, execution_client.PayloadStatusInvalidated)

	store.OnHeadPayloadValidated(root, hash)

	status, ok := store.GetRecentExecutionPayloadStatus(hash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

func TestPrunedBlockStaysOptimisticUntilValidDescendant(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	blocks = blocks[:40]
	validate := func(block *cltypes.SignedBeaconBlock) {
		store.OnHeadPayloadValidated(mustRoot(t, block), block.Block.Body.ExecutionPayload.BlockHash)
	}
	slots := map[common.Hash]uint64{store.AnchorRoot(): anchor.Slot()}
	for _, block := range blocks {
		slots[mustRoot(t, block)] = block.Block.Slot
	}
	writeBlockSlots(t, store, slots)
	verifiedRoots := importUnverifiedBlocks(t, store, blocks[:1])
	validate(blocks[0])
	roots := importUnverifiedBlocks(t, store, blocks[1:])
	head := roots[len(roots)-1]
	headState, err := store.GetStateAtBlockRoot(head)
	require.NoError(t, err)
	require.NoError(t, store.forkGraph.DumpBeaconStateOnDisk(head, headState, true))

	store.mu.Lock()
	store.updateCheckpoints(store.justifiedCheckpoint.Load().(solid.Checkpoint), solid.Checkpoint{Epoch: 6, Root: head})
	store.mu.Unlock()
	requireOptimistic(t, store, false, verifiedRoots[0], store.AnchorRoot())
	requireOptimistic(t, store, true, roots...)
	validate(blocks[1])
	store.drainQueuedWork()
	store.payloadStatusByRoot.Purge()

	_, retained := store.forkGraph.GetHeader(roots[1])
	require.False(t, retained)
	requireOptimistic(t, store, true, roots[1:]...)
	requireOptimistic(t, store, false, roots[0], verifiedRoots[0], store.AnchorRoot(), common.Hash{0xff})

	validate(blocks[len(blocks)-1])
	requireOptimistic(t, store, false, roots...)
}

func TestPruneDropsOptimisticRootsWithoutValidAnswer(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	store.engine = newReturningEngine(t, execution_client.PayloadStatusNotValidated, nil)
	blocks = blocks[:40]
	slots := map[common.Hash]uint64{store.AnchorRoot(): anchor.Slot()}
	roots := make([]common.Hash, len(blocks))
	for i, block := range blocks {
		roots[i] = mustRoot(t, block)
		slots[roots[i]] = block.Block.Slot
	}
	writeBlockSlots(t, store, slots)
	for _, block := range blocks {
		store.OnTick(slotStartTimeMs(store, block.Block.Slot))
		require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	}
	head := roots[len(roots)-1]
	finalizeAndPrune(t, store, head, head)

	var pruned []common.Hash
	for _, root := range roots {
		if _, retained := store.forkGraph.GetHeader(root); !retained {
			pruned = append(pruned, root)
		}
	}
	require.NotEmpty(t, pruned)

	outsideForkGraph := 0
	store.optimisticStore.PruneRoots(func(root common.Hash) bool {
		if _, retained := store.forkGraph.GetHeader(root); !retained {
			outsideForkGraph++
		}
		return false
	})
	require.Zero(t, outsideForkGraph)

	requireOptimistic(t, store, true, pruned...)

	store.OnHeadPayloadValidated(head, blocks[len(blocks)-1].Block.Body.ExecutionPayload.BlockHash)
	requireOptimistic(t, store, false, pruned...)
	for _, block := range blocks {
		_, tracked := store.optimisticPayloads.Load(block.Block.Body.ExecutionPayload.BlockHash)
		require.False(t, tracked, "slot %d", block.Block.Slot)
	}
}

func TestFailedFileRemovalStillDropsPrunedOptimisticRoots(t *testing.T) {
	prunedRoot, retainedRoot := common.Hash{2}, common.Hash{35}
	store := newGloasPayloadTestStore(t)
	store.beaconCfg.GloasForkEpoch = 1
	graph := newOptimisticTestGraph(store)
	addNotValidatedBlock(t, store, graph, prunedRoot, newInvalidAncestorsBlock(store.beaconCfg, 2))
	addNotValidatedBlock(t, store, graph, retainedRoot, newInvalidAncestorsBlock(store.beaconCfg, 35))
	store.forkGraph = failingPruneGraph{graph}

	store.queuePrune(32)
	store.drainQueuedWork()

	require.NotContains(t, graph.blocks, prunedRoot)
	require.False(t, store.optimisticStore.IsOptimistic(prunedRoot))
	require.True(t, store.optimisticStore.IsOptimistic(retainedRoot))
}

func finalizeAndPrune(t *testing.T, store *ForkChoiceStore, finalizedRoot, headRoot common.Hash) {
	t.Helper()
	headState, err := store.GetStateAtBlockRoot(headRoot)
	require.NoError(t, err)
	require.NoError(t, store.forkGraph.DumpBeaconStateOnDisk(headRoot, headState, true))
	store.mu.Lock()
	store.updateCheckpoints(store.justifiedCheckpoint.Load().(solid.Checkpoint), solid.Checkpoint{Epoch: 6, Root: finalizedRoot})
	store.mu.Unlock()
	store.drainQueuedWork()
	store.payloadStatusByRoot.Purge()
}

func TestPrunedBlockAfterVerifiedFinalizedBlockIsOptimistic(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	roots := importUnverifiedBlocks(t, store, blocks[:40])
	writeBlockSlots(t, store, map[common.Hash]uint64{roots[3]: blocks[3].Block.Slot, roots[4]: blocks[4].Block.Slot})
	store.OnHeadPayloadValidated(roots[3], blocks[3].Block.Body.ExecutionPayload.BlockHash)
	finalizeAndPrune(t, store, roots[3], roots[39])
	require.NoError(t, store.forkGraph.Prune(blocks[5].Block.Slot))
	_, retained := store.forkGraph.GetHeader(roots[4])
	require.False(t, retained)

	requireOptimistic(t, store, false, roots[3])
	requireOptimistic(t, store, true, roots[4])
}

func TestElectraInlinePayloadAfterCacheEviction(t *testing.T) {
	blocks, anchor, _ := tests.GetElectraRandom()
	store := newBlockTestStore(t, anchor)
	graph := newOptimisticTestGraph(store)
	block := blocks[0]
	payload := block.Block.Body.ExecutionPayload
	requests := cltypes.ComputeExecutionRequestHash(block.Block.Body.GetExecutionRequestsList())
	hash, err := payload.ComputeBlockHash(&block.Block.ParentRoot, requests, nil)
	require.NoError(t, err)
	payload.BlockHash = hash
	root := mustRoot(t, block)
	graph.blocks[root] = block
	writeBlockSlots(t, store, map[common.Hash]uint64{root: block.Block.Slot})
	writeExecutionHash(t, store, root, hash)
	store.MarkPayloadVerified(common.Hash{8}, hash)

	requireOptimistic(t, store, false, root)
	require.True(t, store.inlinePayloadHashes.Remove(root))
	requireOptimistic(t, store, false, root)
	require.NoError(t, graph.Prune(block.Block.Slot+1))
	requireOptimistic(t, store, false, root)
	require.True(t, store.inlinePayloadHashes.Remove(root))
	requireOptimistic(t, store, true, root)
}

func TestStoredBlockOutsideForkGraphIsOptimistic(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	storedRoot := common.Hash{0xaf}
	writeBlockSlots(t, store, map[common.Hash]uint64{storedRoot: anchor.Slot() + 1})
	requireOptimistic(t, store, true, storedRoot)
	store.MarkPayloadVerified(common.Hash{8}, common.Hash{0xe})
	requireOptimistic(t, store, true, storedRoot)

	roots := importUnverifiedBlocks(t, store, blocks[:40])
	store.OnHeadPayloadValidated(roots[39], blocks[39].Block.Body.ExecutionPayload.BlockHash)
	finalizeAndPrune(t, store, roots[39], roots[39])
	requireOptimistic(t, store, false, storedRoot)
}

func TestBlocksOutsideForkGraphWhenDatabaseHasNoFreeReader(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	store.db = mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).RoTxsLimiter(semaphore.NewWeighted(1)).MustOpen()
	t.Cleanup(store.db.Close)
	belowAnchorRoot, aboveAnchorRoot := common.Hash{0xbe}, common.Hash{0xaf}
	writeBlockSlots(t, store, map[common.Hash]uint64{belowAnchorRoot: anchor.Slot() - 1, aboveAnchorRoot: anchor.Slot() + 1})
	requireOptimistic(t, store, false, belowAnchorRoot)

	tx, err := store.db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	requireOptimistic(t, store, true, aboveAnchorRoot, belowAnchorRoot)
	requireOptimistic(t, store, false, store.AnchorRoot())
}

func TestValidHeadCoversPrunedBlocksOnlyOnFinalizedChain(t *testing.T) {
	notValidatedRoot, unverifiedRoot, finalizedRoot, sideRoot, headRoot, retainedRoot, prunedGloasRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}, common.Hash{6}, common.Hash{7}
	for _, pruneDuringWalk := range []bool{false, true} {
		t.Run(fmt.Sprintf("prune during the walk=%t", pruneDuringWalk), func(t *testing.T) {
			store := newGloasPayloadTestStore(t)
			store.beaconCfg.GloasForkEpoch = 1
			graph := newOptimisticTestGraph(store)
			notValidated, unverified, retained := newInvalidAncestorsBlock(store.beaconCfg, 2), newInvalidAncestorsBlock(store.beaconCfg, 3), newInvalidAncestorsBlock(store.beaconCfg, 35)
			notValidated.Block.ParentRoot, unverified.Block.ParentRoot = common.Hash{}, notValidatedRoot
			selfConsistentPayload(t, notValidated)
			unverified.Block.Body.ExecutionPayload.ParentHash = notValidated.Block.Body.ExecutionPayload.BlockHash
			selfConsistentPayload(t, unverified)
			addNotValidatedBlock(t, store, graph, notValidatedRoot, notValidated)
			graph.blocks[unverifiedRoot], graph.blocks[retainedRoot] = unverified, retained
			side := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 4}, ParentHash: common.Hash{0xf}, SlotNumber: 33}
			head := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 5}, ParentHash: common.Hash{0xf, 3}, SlotNumber: 34}
			graph.addBlock(finalizedRoot, &cltypes.Eth1Block{BlockHash: head.ParentHash, ParentHash: unverified.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 32}).Block.ParentRoot = unverifiedRoot
			graph.addBlock(sideRoot, side).Block.ParentRoot = common.Hash{0xff}
			graph.addBlock(headRoot, head).Block.ParentRoot = finalizedRoot
			writeBlockSlots(t, store, map[common.Hash]uint64{notValidatedRoot: 2, unverifiedRoot: 3, prunedGloasRoot: 32})
			finalized := solid.Checkpoint{Epoch: 1, Root: finalizedRoot}
			store.finalizedCheckpoint.Store(finalized)
			store.onNewFinalized(finalized)
			require.NoError(t, store.optimisticStore.AddOptimisticCandidate(retainedRoot, retained.Block))
			if !pruneDuringWalk {
				require.NoError(t, graph.Prune(32))
				store.pruneOptimisticPayloads()
			}

			store.RecordGloasPayloadResult(sideRoot, side, execution_client.PayloadStatusValidated, nil)
			requireOptimistic(t, store, true, notValidatedRoot, unverifiedRoot)
			requireOptimistic(t, store, false, prunedGloasRoot)

			if pruneDuringWalk {
				store.forkGraph = pruneAfterVerdictGraph{ForkGraph: graph, retainedBlockGuard: graph, root: unverifiedRoot, slot: 3}
			}
			store.RecordGloasPayloadResult(headRoot, head, execution_client.PayloadStatusValidated, nil)
			store.pruneOptimisticPayloads()
			require.NotContains(t, graph.blocks, notValidatedRoot)
			requireOptimistic(t, store, false, notValidatedRoot, unverifiedRoot)
			require.True(t, store.optimisticStore.IsOptimistic(retainedRoot))
		})
	}
}

func TestValidPayloadCoversPrunedParentPayload(t *testing.T) {
	notValidatedRoot, finalizedRoot, sideRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	store := newGloasPayloadTestStore(t)
	store.beaconCfg.GloasForkEpoch = 1
	store.anchorExecutionPayloadBid = nil
	graph := newOptimisticTestGraph(store)
	notValidated := newInvalidAncestorsBlock(store.beaconCfg, 2)
	notValidated.Block.ParentRoot = common.Hash{}
	addNotValidatedBlock(t, store, graph, notValidatedRoot, notValidated)
	side := &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 4}, ParentHash: notValidated.Block.Body.ExecutionPayload.BlockHash, SlotNumber: 33}
	graph.addBlock(finalizedRoot, &cltypes.Eth1Block{BlockHash: common.Hash{0xe, 3}, ParentHash: side.ParentHash, SlotNumber: 32}).Block.ParentRoot = notValidatedRoot
	graph.addBlock(sideRoot, side).Block.ParentRoot = common.Hash{0xff}
	writeBlockSlots(t, store, map[common.Hash]uint64{notValidatedRoot: notValidated.Block.Slot})
	writeExecutionHash(t, store, notValidatedRoot, notValidated.Block.Body.ExecutionPayload.BlockHash)
	finalized := solid.Checkpoint{Epoch: 1, Root: finalizedRoot}
	store.finalizedCheckpoint.Store(finalized)
	store.onNewFinalized(finalized)
	require.NoError(t, graph.Prune(32))
	store.pruneOptimisticPayloads()
	require.NotContains(t, graph.blocks, notValidatedRoot)
	require.Less(t, store.verifiedFinalizedSlot.Load(), notValidated.Block.Slot)
	requireOptimistic(t, store, true, notValidatedRoot)

	store.RecordGloasPayloadResult(sideRoot, side, execution_client.PayloadStatusValidated, nil)
	store.payloadStatusByRoot.Purge()

	requireOptimistic(t, store, false, notValidatedRoot)
}

func TestSideForkBlockFlagBeforeAndAfterPrune(t *testing.T) {
	sideRoot, finalizedRoot := common.Hash{9}, common.Hash{3}
	for _, tc := range []struct {
		name                 string
		sideSlot             uint64
		optimistic           bool
		optimisticAfterPrune bool
		prepare              func(*ForkChoiceStore, *optimisticTestGraph)
	}{
		{"unverified", 2, true, true, func(*ForkChoiceStore, *optimisticTestGraph) {}},
		{"finalized block verified, side block loses the flag with the prune", 2, true, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.OnHeadPayloadValidated(finalizedRoot, graph.blocks[finalizedRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"finalized chain verified up to its slot, side block loses the flag with the prune", 2, true, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.OnHeadPayloadValidated(common.Hash{2}, graph.blocks[common.Hash{2}].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"verified below its slot, finalized block after skipped slots", 2, true, true, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			graph.blocks[common.Hash{2}].Block.Slot, graph.blocks[finalizedRoot].Block.Slot = 4, 5
			store.OnHeadPayloadValidated(common.Hash{1}, graph.blocks[common.Hash{1}].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"verified below its slot, checkpoint after skipped slots", 32, true, true, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.OnHeadPayloadValidated(finalizedRoot, graph.blocks[finalizedRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"before the merge", 2, false, false, func(_ *ForkChoiceStore, graph *optimisticTestGraph) {
			for _, block := range graph.blocks {
				block.Block.Body.ExecutionPayload.BlockHash = common.Hash{}
			}
		}},
		{"side fork before the merge", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			for _, root := range []common.Hash{{1}, sideRoot} {
				graph.blocks[root].Block.Body.ExecutionPayload.BlockHash = common.Hash{}
			}
			writeExecutionHash(t, store, sideRoot, common.Hash{})
		}},
		{"side block with a NOT_VALIDATED answer, finalized block verified, loses the flag with the prune", 2, true, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			addNotValidatedBlock(t, store, graph, sideRoot, graph.blocks[sideRoot])
			store.OnHeadPayloadValidated(finalizedRoot, graph.blocks[finalizedRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"side block with a NOT_VALIDATED answer, nothing verified", 2, true, true, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			addNotValidatedBlock(t, store, graph, sideRoot, graph.blocks[sideRoot])
		}},
		{"side block verified", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.MarkPayloadStatus(sideRoot, graph.blocks[sideRoot].Block.Body.ExecutionPayload.BlockHash, execution_client.PayloadStatusValidated)
		}},
		{"side block invalidated", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.MarkPayloadInvalid(sideRoot, graph.blocks[sideRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"side block validated as head", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.OnHeadPayloadValidated(sideRoot, graph.blocks[sideRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"side block validated as head after no status", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			hash := graph.blocks[sideRoot].Block.Body.ExecutionPayload.BlockHash
			store.MarkPayloadStatus(sideRoot, hash, execution_client.PayloadStatusNone)
			store.OnHeadPayloadValidated(sideRoot, hash)
		}},
		{"side payload validated under another root", 2, false, false, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			store.MarkPayloadVerified(common.Hash{8}, graph.blocks[sideRoot].Block.Body.ExecutionPayload.BlockHash)
		}},
		{"side payload claims another payload's validated hash", 2, true, true, func(store *ForkChoiceStore, graph *optimisticTestGraph) {
			payload := graph.blocks[sideRoot].Block.Body.ExecutionPayload
			payload.GasUsed++
			store.MarkPayloadVerified(common.Hash{8}, payload.BlockHash)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newGloasPayloadTestStore(t)
			store.beaconCfg.GloasForkEpoch = 2
			graph := newOptimisticTestGraph(store)
			for n := byte(1); n <= 3; n++ {
				block := newInvalidAncestorsBlock(store.beaconCfg, n)
				if n > 1 {
					block.Block.Body.ExecutionPayload.ParentHash = graph.blocks[block.Block.ParentRoot].Block.Body.ExecutionPayload.BlockHash
				}
				selfConsistentPayload(t, block)
				graph.blocks[common.Hash{n}] = block
			}
			side := newInvalidAncestorsBlock(store.beaconCfg, 9)
			side.Block.Slot, side.Block.ParentRoot = tc.sideSlot, common.Hash{1}
			side.Block.Body.ExecutionPayload.ParentHash = graph.blocks[side.Block.ParentRoot].Block.Body.ExecutionPayload.BlockHash
			selfConsistentPayload(t, side)
			graph.blocks[sideRoot] = side
			writeBlockSlots(t, store, map[common.Hash]uint64{sideRoot: tc.sideSlot})
			writeExecutionHash(t, store, sideRoot, side.Block.Body.ExecutionPayload.BlockHash)
			tc.prepare(store, graph)
			finalized := solid.Checkpoint{Epoch: 1, Root: finalizedRoot}
			store.finalizedCheckpoint.Store(finalized)
			store.onNewFinalized(finalized)

			requireOptimistic(t, store, tc.optimistic, sideRoot)
			require.NoError(t, graph.Prune(max(3, tc.sideSlot+1)))
			require.NotContains(t, graph.blocks, sideRoot)
			requireOptimistic(t, store, tc.optimisticAfterPrune, sideRoot)

			store.verifiedExecutionPayloadHashes.Remove(sideRoot)
			store.eth2Roots.Remove(sideRoot)
			store.payloadStatusByRoot.Remove(sideRoot)
			requireOptimistic(t, store, tc.optimisticAfterPrune, sideRoot)
		})
	}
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
