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
	"bytes"
	"errors"
	"slices"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/common"
)

type invalidTrackingGraph struct {
	*getFinalizedExecutionHashForkGraph
	invalid  map[common.Hash]bool
	accepted map[common.Hash]bool
	scans    int
	// descending reverses the visit order, which is ascending by root.
	descending bool
}

func (g *invalidTrackingGraph) RangeRetainedBlocks(visit func(common.Hash, *cltypes.BeaconBlock)) {
	g.scans++
	roots := make([]common.Hash, 0, len(g.blocks))
	for root := range g.blocks {
		roots = append(roots, root)
	}
	slices.SortFunc(roots, func(a, b common.Hash) int { return bytes.Compare(a[:], b[:]) })
	if g.descending {
		slices.Reverse(roots)
	}
	for _, root := range roots {
		visit(root, g.blocks[root].Block)
	}
}

func (g *invalidTrackingGraph) MarkHeaderAsInvalid(root common.Hash) { g.invalid[root] = true }
func (g *invalidTrackingGraph) IsBlockInvalid(root common.Hash) bool { return g.invalid[root] }
func (g *invalidTrackingGraph) PayloadAccepted(root common.Hash) (bool, bool) {
	verified, ok := g.accepted[root]
	return verified, ok
}

// chain: unstored(0) <- valid(1) <- optimistic(2) <- optimistic(3); root n carries payload {0xe, n}.
func invalidAncestorsFixture(t *testing.T) (*ForkChoiceStore, *invalidTrackingGraph) {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	graph := &invalidTrackingGraph{
		getFinalizedExecutionHashForkGraph: &getFinalizedExecutionHashForkGraph{
			blocks:  map[common.Hash]*cltypes.SignedBeaconBlock{},
			headers: map[common.Hash]*cltypes.BeaconBlockHeader{},
		},
		invalid:  map[common.Hash]bool{},
		accepted: map[common.Hash]bool{},
	}
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, optimisticStore: optimistic.NewOptimisticStore()}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	store.justifiedCheckpoint.Store(solid.Checkpoint{})
	for n := byte(1); n <= 3; n++ {
		block := newInvalidAncestorsBlock(cfg, n)
		addInvalidAncestorsBlock(graph, common.Hash{n}, block)
		if n > 1 {
			require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{n}, block.Block))
		}
	}
	return store, graph
}

func newInvalidAncestorsBlock(cfg *clparams.BeaconChainConfig, n byte) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.BellatrixVersion)
	block.Block.Slot = uint64(n)
	block.Block.ParentRoot = common.Hash{n - 1}
	block.Block.Body.ExecutionPayload.ParentHash = common.Hash{0xe, n - 1}
	block.Block.Body.ExecutionPayload.BlockHash = common.Hash{0xe, n}
	block.Block.Body.ExecutionPayload.BlockNumber = uint64(n)
	return block
}

func addInvalidAncestorsBlock(graph *invalidTrackingGraph, root common.Hash, block *cltypes.SignedBeaconBlock) {
	graph.blocks[root] = block
	graph.headers[root] = &cltypes.BeaconBlockHeader{Slot: block.Block.Slot, ParentRoot: block.Block.ParentRoot}
}

func invalidChildOf3(store *ForkChoiceStore) *cltypes.BeaconBlock {
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion).Block
	block.Slot = 4
	block.ParentRoot = common.Hash{3}
	block.Body.ExecutionPayload.ParentHash = common.Hash{0xe, 3}
	block.Body.ExecutionPayload.BlockHash = common.Hash{0xe, 4}
	return block
}

func TestInvalidPayloadInvalidatesOptimisticAncestorsAfterLatestValidHash(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}, Err: errors.New("bad")}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{2}])
	require.True(t, graph.invalid[common.Hash{3}])
	require.False(t, graph.invalid[common.Hash{1}])
	require.False(t, store.optimisticStore.IsOptimistic(common.Hash{2}))
	require.False(t, store.optimisticStore.IsOptimistic(common.Hash{3}))
}

func addJustifiedTwinOfBlock2(store *ForkChoiceStore, graph *invalidTrackingGraph, root common.Hash) {
	addInvalidAncestorsBlock(graph, root, graph.blocks[common.Hash{2}])
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: root})
}

func TestRetainedScanKeepsJustifiedBlockValid(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	justified := common.Hash{0x20}
	addJustifiedTwinOfBlock2(store, graph, justified)

	store.MarkPayloadInvalid(common.Hash{2}, common.Hash{0xe, 2})

	require.True(t, graph.invalid[common.Hash{2}])
	require.False(t, graph.invalid[justified], "the justified block stays valid")
}

func TestRetainedScanKeepsAncestorOfJustifiedBlockValid(t *testing.T) {
	for _, descending := range []bool{false, true} {
		t.Run(map[bool]string{false: "ascending", true: "descending"}[descending], func(t *testing.T) {
			testRetainedScanKeepsAncestorOfJustifiedBlockValid(t, descending)
		})
	}
}

func testRetainedScanKeepsAncestorOfJustifiedBlockValid(t *testing.T, descending bool) {
	store, graph := invalidAncestorsFixture(t)
	graph.descending = descending
	ancestor, justified := common.Hash{0x20}, common.Hash{0x21}
	addJustifiedTwinOfBlock2(store, graph, ancestor)
	child := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	child.Block.Slot = 3
	child.Block.ParentRoot = ancestor
	addInvalidAncestorsBlock(graph, justified, child)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: justified})
	for n := range byte(16) {
		twin := *graph.blocks[common.Hash{2}]
		block := *twin.Block
		block.Slot = 4 + uint64(n)
		twin.Block = &block
		addInvalidAncestorsBlock(graph, common.Hash{0x30, n}, &twin)
	}

	store.MarkPayloadInvalid(common.Hash{2}, common.Hash{0xe, 2})

	require.True(t, graph.invalid[common.Hash{0x30}])
	require.False(t, graph.invalid[ancestor])
}

func TestInvalidAncestorKeepsSelectedHeadValid(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	justified := common.Hash{0x20}
	addJustifiedTwinOfBlock2(store, graph, justified)
	verdict := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}
	require.NoError(t, store.invalidatePreGloasPayloadLocked(verdict, invalidChildOf3(store)))
	require.True(t, graph.invalid[common.Hash{2}])

	head, _, _, err := store.selectHeadLocked(store.JustifiedCheckpoint(), nil, 3)

	require.NoError(t, err)
	require.Equal(t, justified, head)
	require.False(t, store.IsBlockInvalid(head))
}

func TestInvalidPayloadChainScansRetainedBlocksOnce(t *testing.T) {
	for _, tc := range []struct {
		name       string
		invalidate func(*testing.T, *ForkChoiceStore)
	}{
		{"ancestors", func(t *testing.T, store *ForkChoiceStore) {
			verdict := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}
			require.NoError(t, store.invalidatePreGloasPayloadLocked(verdict, invalidChildOf3(store)))
		}},
		{"descendants", func(_ *testing.T, store *ForkChoiceStore) {
			store.invalidateOptimisticPayloadsLocked([]common.Hash{{0xe, 2}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, graph := invalidAncestorsFixture(t)
			for n := byte(2); n <= 3; n++ {
				block := graph.blocks[common.Hash{n}]
				store.trackOptimisticPayloadLocked(common.Hash{n}, block.Block.Body.ExecutionPayload, payloadInBeaconBlock)
				addInvalidAncestorsBlock(graph, common.Hash{0x10, n}, block)
			}

			tc.invalidate(t, store)

			for n := byte(2); n <= 3; n++ {
				require.True(t, graph.invalid[common.Hash{n}])
				require.True(t, graph.invalid[common.Hash{0x10, n}], "another block with the same payload")
			}
			require.False(t, graph.invalid[common.Hash{1}])
			require.Equal(t, 1, graph.scans)
		})
	}
}

func TestInvalidPayloadChainWithFullHashCacheScansRetainedBlocksOnce(t *testing.T) {
	const lastRoot = 6
	store, graph := invalidAncestorsFixture(t)
	for n := byte(4); n <= lastRoot; n++ {
		addInvalidAncestorsBlock(graph, common.Hash{n}, newInvalidAncestorsBlock(store.beaconCfg, n))
	}
	var err error
	store.verifiedExecutionPayload, err = lru.New[common.Hash, struct{}](lastRoot)
	require.NoError(t, err)
	store.verifiedExecutionPayloadHashes, err = store.newVerifiedExecutionPayloadHashes(lastRoot - 2)
	require.NoError(t, err)
	for n := byte(2); n <= lastRoot; n++ {
		store.trackOptimisticPayloadLocked(common.Hash{n}, graph.blocks[common.Hash{n}].Block.Body.ExecutionPayload, payloadInBeaconBlock)
	}
	// The cache holds the roots of the descendants only, so resolving the first payload evicts the second root.
	for n := byte(3); n <= lastRoot; n++ {
		store.trackExecutionPayloadRootLocked(common.Hash{n}, common.Hash{0xe, n})
	}
	graph.scans = 0

	store.invalidateOptimisticPayloadsLocked([]common.Hash{{0xe, 2}})

	for n := byte(2); n <= lastRoot; n++ {
		require.True(t, graph.invalid[common.Hash{n}])
	}
	require.Equal(t, 1, graph.scans)
}

func TestLaterVerdictOnAncestorsClearsCachedHead(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	var err error
	store.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](64)
	require.NoError(t, err)
	for n := byte(2); n <= 3; n++ {
		store.trackOptimisticPayloadLocked(common.Hash{n}, graph.blocks[common.Hash{n}].Block.Body.ExecutionPayload, payloadInBeaconBlock)
	}
	root, parentRoot := common.Hash{5}, common.Hash{3}
	payload := &cltypes.Eth1Block{SlotNumber: 5, BlockHash: common.Hash{0xe, 5}, ParentHash: common.Hash{0xe, 3}}
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	block.Block.Slot, block.Block.ParentRoot = payload.SlotNumber, parentRoot
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.BlockHash, bid.ParentBlockHash = payload.BlockHash, payload.ParentHash
	addInvalidAncestorsBlock(graph, root, block)
	store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)
	store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0x99}})
	require.False(t, graph.invalid[parentRoot], "an unknown latestValidHash keeps the ancestors")
	store.headHash = parentRoot
	store.selectedHead.Store(&publishedHead{})

	store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}})

	require.True(t, graph.invalid[parentRoot])
	require.Zero(t, store.headHash)
	require.Nil(t, store.selectedHead.Load())
}

func TestPreGloasInvalidationReachesGloasDescendant(t *testing.T) {
	for _, tc := range []struct {
		name          string
		directVerdict bool
	}{
		{"verdict on the parent", true},
		{"verdict on a sibling with an earlier latestValidHash", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, graph := invalidAncestorsFixture(t)
			justified, parentRoot, childRoot := common.Hash{2}, common.Hash{3}, common.Hash{5}
			store.justifiedCheckpoint.Store(solid.Checkpoint{Root: justified})
			parent := graph.blocks[parentRoot].Block
			for _, root := range []common.Hash{justified, parentRoot} {
				store.trackOptimisticPayloadLocked(root, graph.blocks[root].Block.Body.ExecutionPayload, payloadInBeaconBlock)
			}
			child := &cltypes.Eth1Block{SlotNumber: 5, BlockHash: common.Hash{0xe, 5}, ParentHash: parent.Body.ExecutionPayload.BlockHash}
			block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
			block.Block.Slot, block.Block.ParentRoot = child.SlotNumber, parentRoot
			bid := block.Block.Body.SignedExecutionPayloadBid.Message
			bid.BlockHash, bid.ParentBlockHash = child.BlockHash, child.ParentHash
			addInvalidAncestorsBlock(graph, childRoot, block)
			store.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusNotValidated, nil)
			full := ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusFull}
			require.True(t, store.IsNodeOptimistic(full))

			if tc.directVerdict {
				require.NoError(t, store.invalidatePreGloasPayloadLocked(nil, parent))
			} else {
				verdict := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}
				require.NoError(t, store.invalidatePreGloasPayloadLocked(verdict, invalidChildOf3(store)))
			}

			require.True(t, store.executionHashMarkedInvalid(child.BlockHash))
			require.False(t, store.IsNodeOptimistic(full))
			require.False(t, graph.IsBlockInvalid(childRoot), "the Gloas verdict applies to its payload")
			require.False(t, store.executionHashMarkedInvalid(graph.blocks[justified].Block.Body.ExecutionPayload.BlockHash))
			require.True(t, store.optimisticStore.IsOptimistic(justified))
		})
	}
}

func TestInvalidPayloadInvalidatesBackToUnstoredLatestValidBlock(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 0}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{1}])
	require.True(t, graph.invalid[common.Hash{2}])
	require.True(t, graph.invalid[common.Hash{3}])
}

func TestInvalidPayloadKeepsAncestorsOfAnotherExecutionParent(t *testing.T) {
	for name, parentHash := range map[string]common.Hash{
		"parent hash is the latest valid hash": {0xe, 1},
		"parent hash is unknown":               {0xe, 9},
	} {
		t.Run(name, func(t *testing.T) {
			store, graph := invalidAncestorsFixture(t)
			invalid := invalidChildOf3(store)
			invalid.Body.ExecutionPayload.ParentHash = parentHash
			newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

			require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalid))

			require.Empty(t, graph.invalid)
		})
	}
}

func TestInvalidPayloadInvalidatesAncestorsDroppedFromOptimisticStore(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	// The optimistic store is in memory, so after a restart it does not hold 2 and 3.
	store.optimisticStore = optimistic.NewOptimisticStore()
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{2}])
	require.True(t, graph.invalid[common.Hash{3}])
	require.False(t, graph.invalid[common.Hash{1}])
}

func optimisticAncestorsTestBlock(store *ForkChoiceStore, slot uint64, parent common.Hash) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = parent
	block.Block.Body.ExecutionPayload.BlockHash = common.Hash{0xe, byte(slot)}
	block.Block.Body.ExecutionPayload.BlockNumber = slot
	return block
}

func TestLinkImportedDescendantsSkipsGloasBlocks(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	cfg := *store.beaconCfg
	cfg.GloasForkEpoch = 1
	store.beaconCfg = &cfg
	// 3 (optimistic) <- 11 (pre-Gloas) <- 13 (pre-Gloas), 3 <- 12 (Gloas)
	for _, b := range []struct {
		root, parent common.Hash
		slot         uint64
	}{{common.Hash{11}, common.Hash{3}, 4}, {common.Hash{13}, common.Hash{11}, 5}, {common.Hash{12}, common.Hash{3}, cfg.SlotsPerEpoch}} {
		graph.headers[b.root] = &cltypes.BeaconBlockHeader{Slot: b.slot, ParentRoot: b.parent}
		store.updateChildren(b.slot-1, b.parent, b.root)
	}

	store.linkImportedDescendantsLocked(common.Hash{3})

	store.optimisticStore.ValidateChain(common.Hash{12})
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{3}))
	store.optimisticStore.ValidateChain(common.Hash{13})
	require.False(t, store.optimisticStore.IsOptimistic(common.Hash{3}))
}

func TestOnNewFinalizedKeepsOptimisticRoots(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	// 1 <- 2 (optimistic) <- 3 (optimistic) <- 4 (pruned from the fork graph) <- 5 (optimistic, finalized)
	// The ancestor walk stops at the missing header 4, so finality keeps 2 and 3.
	finalized := optimisticAncestorsTestBlock(store, 5, common.Hash{4})
	addInvalidAncestorsBlock(graph, common.Hash{5}, finalized)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{5}, finalized.Block))

	store.onNewFinalized(solid.Checkpoint{Epoch: 1, Root: common.Hash{5}})

	var optimisticRoots []common.Hash
	for _, root := range []common.Hash{{2}, {3}, {5}} {
		if store.optimisticStore.IsOptimistic(root) {
			optimisticRoots = append(optimisticRoots, root)
		}
	}
	require.Equal(t, []common.Hash{{2}, {3}, {5}}, optimisticRoots)
}

func TestOnNewFinalizedDropsOptimisticRootsOfConflictingForks(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	// 1 <- 2 (optimistic) <- 3 (optimistic) <- 4 <- 5 (finalized)
	//   <- side 9 (optimistic, slot 2) <- 10 (optimistic, slot 33)
	parent := common.Hash{3}
	for n := byte(4); n <= 5; n++ {
		addInvalidAncestorsBlock(graph, common.Hash{n}, optimisticAncestorsTestBlock(store, uint64(n), parent))
		parent = common.Hash{n}
	}
	side := optimisticAncestorsTestBlock(store, 2, common.Hash{1})
	addInvalidAncestorsBlock(graph, common.Hash{9}, side)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{9}, side.Block))
	sideChild := optimisticAncestorsTestBlock(store, 33, common.Hash{9})
	addInvalidAncestorsBlock(graph, common.Hash{10}, sideChild)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{10}, sideChild.Block))

	store.onNewFinalized(solid.Checkpoint{Epoch: 1, Root: common.Hash{5}})

	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{2}))
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{3}))
	require.False(t, store.optimisticStore.IsOptimistic(common.Hash{9}))
	// Above the finalized slot: dropped at a later finality.
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{10}))
}

func TestOnNewFinalizedReadsHeadersInLinearTime(t *testing.T) {
	const n = 90
	store, graph := invalidAncestorsFixture(t)
	parent := common.Hash{3}
	roots := []common.Hash{{2}, {3}}
	for slot := uint64(4); slot <= n; slot++ {
		root := common.Hash{byte(slot)}
		block := optimisticAncestorsTestBlock(store, slot, parent)
		addInvalidAncestorsBlock(graph, root, block)
		require.NoError(t, store.optimisticStore.AddOptimisticCandidate(root, block.Block))
		roots, parent = append(roots, root), root
	}
	graph.getHeaderCalls = 0

	store.onNewFinalized(solid.Checkpoint{Epoch: 3, Root: parent})

	require.LessOrEqual(t, graph.getHeaderCalls, 4*n)
	for _, root := range roots {
		require.True(t, store.optimisticStore.IsOptimistic(root), "root %x", root)
	}
}

func TestInvalidPayloadStopsAtValidatedAncestor(t *testing.T) {
	for name, markValidated := range map[string]func(*ForkChoiceStore, *invalidTrackingGraph){
		"status cache": func(store *ForkChoiceStore, _ *invalidTrackingGraph) {
			var err error
			store.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](8)
			require.NoError(t, err)
			store.payloadStatusByRoot.Add(common.Hash{2}, execution_client.PayloadStatusValidated)
		},
		"fork graph": func(_ *ForkChoiceStore, graph *invalidTrackingGraph) {
			graph.accepted[common.Hash{2}] = true
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, graph := invalidAncestorsFixture(t)
			markValidated(store, graph)
			newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

			require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

			require.Empty(t, graph.invalid)
		})
	}
}

func TestInvalidPayloadStopsAtFinalizedSlot(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1})
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.Empty(t, graph.invalid)
}

func TestInvalidPayloadKeepsJustifiedRootAndItsAncestors(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.Hash{2}})
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 0}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{3}])
	require.False(t, graph.invalid[common.Hash{2}])
	require.False(t, graph.invalid[common.Hash{1}])
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{2}))
}

func TestInvalidPayloadKeepsAncestorsOfJustifiedRootOnAnotherBranch(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	justified := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	justified.Block.Slot = 3
	justified.Block.ParentRoot = common.Hash{2}
	addInvalidAncestorsBlock(graph, common.Hash{0x32}, justified)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{0x32}, justified.Block))
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.Hash{0x32}})
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{3}])
	require.False(t, graph.invalid[common.Hash{2}])
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{0x32}))
}

func TestInvalidPayloadInvalidatesBranchBelowJustifiedSlotOfAnotherBranch(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	justified := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	justified.Block.Slot = 32
	justified.Block.ParentRoot = common.Hash{1}
	addInvalidAncestorsBlock(graph, common.Hash{0x77}, justified)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: common.Hash{0x77}})
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{2}])
	require.True(t, graph.invalid[common.Hash{3}])
}

func TestInvalidPayloadChecksJustifiedChainInLinearTime(t *testing.T) {
	const n = 64
	store, graph := invalidAncestorsFixture(t)
	justifiedRoot := common.Hash{1}
	for i := range n {
		block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
		block.Block.Slot = uint64(2 + i)
		block.Block.ParentRoot = justifiedRoot
		justifiedRoot = common.Hash{0x40, byte(i)}
		addInvalidAncestorsBlock(graph, justifiedRoot, block)
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: justifiedRoot})
	tipRoot, tipHash := common.Hash{3}, common.Hash{0xe, 3}
	for i := range n {
		block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
		block.Block.Slot = uint64(4 + i)
		block.Block.ParentRoot = tipRoot
		block.Block.Body.ExecutionPayload.ParentHash = tipHash
		tipRoot, tipHash = common.Hash{0x50, byte(i)}, common.Hash{0x5e, byte(i)}
		block.Block.Body.ExecutionPayload.BlockHash = tipHash
		addInvalidAncestorsBlock(graph, tipRoot, block)
	}
	invalid := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion).Block
	invalid.Slot = n + 4
	invalid.ParentRoot = tipRoot
	invalid.Body.ExecutionPayload.ParentHash = tipHash
	graph.getBlockCalls, graph.getHeaderCalls = 0, 0

	require.NoError(t, store.invalidatePreGloasPayloadLocked(&execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 1}}, invalid))

	require.True(t, graph.invalid[tipRoot])
	require.Less(t, graph.getBlockCalls+graph.getHeaderCalls, 8*n)
}

func TestInvalidPayloadKeepsAncestorsUpToOptimisticLatestValidHash(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	newPayloadErr := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xe, 2}}

	require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

	require.True(t, graph.invalid[common.Hash{3}])
	require.False(t, graph.invalid[common.Hash{2}])
}

func TestInvalidPayloadWithoutKnownLatestValidHashKeepsAncestors(t *testing.T) {
	for name, newPayloadErr := range map[string]error{
		"plain error":      errors.New("bad"),
		"unknown ancestor": &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0xff}},
	} {
		t.Run(name, func(t *testing.T) {
			store, graph := invalidAncestorsFixture(t)

			require.NoError(t, store.invalidatePreGloasPayloadLocked(newPayloadErr, invalidChildOf3(store)))

			require.Empty(t, graph.invalid)
			require.True(t, store.optimisticStore.IsOptimistic(common.Hash{2}))
			require.True(t, store.optimisticStore.IsOptimistic(common.Hash{3}))
		})
	}
}

// justified <- a <- a1; justified <- b <- invalid <- c. Votes for invalid and its descendants must not reach b.
func TestPreGloasHeadIgnoresVotesForInvalidatedBlocks(t *testing.T) {
	f, graph, justified := newPreGloasHeadTestStore()
	a, a1, b, invalid, c := common.Hash{0x0a}, common.Hash{0x0e}, common.Hash{0x0b}, common.Hash{0x0c}, common.Hash{0x0f}
	for _, n := range []struct {
		root, parent common.Hash
		slot         uint64
	}{{a, justified.Root, 321}, {a1, a, 322}, {b, justified.Root, 321}, {invalid, b, 322}, {c, invalid, 323}} {
		block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.BellatrixVersion)
		block.Block.Slot = n.slot
		block.Block.ParentRoot = n.parent
		graph.blocks[n.root] = block
		graph.headers[n.root] = &cltypes.BeaconBlockHeader{Slot: n.slot, ParentRoot: n.parent}
		f.updateChildren(graph.headers[n.parent].Slot, n.parent, n.root)
	}
	graph.invalid = map[common.Hash]bool{invalid: true}
	f.headSet = map[common.Hash]struct{}{a1: {}, c: {}}
	f.setTimeWithSlotStartsRun(324 * f.beaconCfg.SecondsPerSlot * 1000)
	f.checkpointStates.Store(justified, &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 5,
		balances: []uint64{32, 32, 32, 32, 32}, actives: []byte{0b11111}, slasheds: []byte{0},
	})
	for i, root := range []common.Hash{a1, a1, b, c, c} {
		f.setLatestMessage(uint64(i), LatestMessage{Epoch: 10, Root: root})
	}

	head, _, err := f.getHead(nil, false)

	require.NoError(t, err)
	require.Equal(t, a1, head.Root)
	require.Equal(t, uint64(64), f.weights[a])
	require.Equal(t, uint64(32), f.weights[b])
}

// The resolution of a payload chain does not walk the fork graph, also with a side root that never gets a verdict.
func TestValidPayloadChainResolutionDoesNotWalkForkGraph(t *testing.T) {
	store, graph := invalidAncestorsFixture(t)
	// side 9 (optimistic, slot 1, no verdict) and 1 <- 2 <- 3 <- 16 <- ... <- 16+n-1, all optimistic and tracked
	side := optimisticAncestorsTestBlock(store, 1, common.Hash{})
	addInvalidAncestorsBlock(graph, common.Hash{9}, side)
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(common.Hash{9}, side.Block))
	const n = 64
	parent := common.Hash{3}
	var payload *cltypes.Eth1Block
	for i := range n {
		root := common.Hash{byte(16 + i)}
		block := optimisticAncestorsTestBlock(store, uint64(4+i), parent)
		block.Block.Body.ExecutionPayload.BlockHash = common.Hash{0xf, byte(i)}
		block.Block.Body.ExecutionPayload.ParentHash = common.Hash{0xf, byte(i - 1)}
		addInvalidAncestorsBlock(graph, root, block)
		require.NoError(t, store.optimisticStore.AddOptimisticCandidate(root, block.Block))
		store.trackOptimisticPayloadLocked(root, block.Block.Body.ExecutionPayload, payloadInBeaconBlock)
		parent, payload = root, block.Block.Body.ExecutionPayload
	}

	graph.getHeaderCalls = 0
	store.validateOptimisticPayloadChainLocked(payload)

	require.Zero(t, graph.getHeaderCalls)
	require.False(t, store.optimisticStore.IsOptimistic(common.Hash{2}))
	require.False(t, store.optimisticStore.IsOptimistic(parent))
	require.True(t, store.optimisticStore.IsOptimistic(common.Hash{9}))
}
