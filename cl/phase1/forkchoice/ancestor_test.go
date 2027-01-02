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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

// ancestorChain stores a chain of blocks at slots 10, 11, ... and returns their roots. Each Gloas block's bid builds
// on its parent's payload unless its index is in skipsParentPayload.
func ancestorChain(version clparams.StateVersion, n int, skipsParentPayload ...int) (*ForkChoiceStore, *getFinalizedExecutionHashForkGraph, []common.Hash) {
	cfg := clparams.MainnetBeaconConfig
	graph := &getFinalizedExecutionHashForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{},
		blocks:  map[common.Hash]*cltypes.SignedBeaconBlock{},
	}
	store := &ForkChoiceStore{beaconCfg: &cfg, forkGraph: graph}
	roots := make([]common.Hash, n)
	var parentRoot, parentBlockHash common.Hash
	for i := range n {
		block := cltypes.NewSignedBeaconBlock(&cfg, version)
		block.Block.Slot = 10 + uint64(i)
		block.Block.ParentRoot = parentRoot
		blockHash := common.Hash{byte(i + 1), 0xee}
		if version >= clparams.GloasVersion {
			bidParent := parentBlockHash
			if slices.Contains(skipsParentPayload, i) {
				bidParent = common.Hash{0xbe, 0xef}
			}
			block.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
				ParentBlockHash: bidParent,
				BlockHash:       blockHash,
			}}
		}
		roots[i] = common.Hash{byte(i + 1), 0x01}
		graph.headers[roots[i]] = block.SignedBeaconBlockHeader().Header
		graph.blocks[roots[i]] = block
		parentRoot, parentBlockHash = roots[i], blockHash
	}
	return store, graph, roots
}

func TestAncestorReturnsTheParentPayloadStatusOfTheAncestor(t *testing.T) {
	store, _, roots := ancestorChain(clparams.GloasVersion, 6, 3) // block 3 skips the payload of block 2
	tip := ForkChoiceNode{Root: roots[5], PayloadStatus: cltypes.PayloadStatusFull}

	require.Equal(t, ForkChoiceNode{Root: roots[2], PayloadStatus: cltypes.PayloadStatusEmpty}, store.Ancestor(roots[5], 12))
	require.Equal(t, ForkChoiceNode{Root: roots[1], PayloadStatus: cltypes.PayloadStatusFull}, store.Ancestor(roots[5], 11))
	require.Equal(t, ForkChoiceNode{Root: roots[3], PayloadStatus: cltypes.PayloadStatusFull}, store.getAncestor(tip, 13))
}

func TestAncestorOfANodeAtOrBelowTheSlotIsTheNode(t *testing.T) {
	store, _, roots := ancestorChain(clparams.GloasVersion, 6)
	tip := ForkChoiceNode{Root: roots[5], PayloadStatus: cltypes.PayloadStatusFull}
	require.Equal(t, tip, store.getAncestor(tip, 15))
}

func TestAncestorBeforeTheFirstStoredBlockIsUnknown(t *testing.T) {
	store, _, roots := ancestorChain(clparams.GloasVersion, 6)
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[5], 9))
}

func TestAncestorOfAnUnknownRootIsUnknown(t *testing.T) {
	store, _, _ := ancestorChain(clparams.GloasVersion, 6)
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(common.Hash{0x99}, 9))
}

func TestAncestorBeforeGloasHasAnEmptyPayloadStatus(t *testing.T) {
	store, _, roots := ancestorChain(clparams.FuluVersion, 4)
	require.Equal(t, ForkChoiceNode{Root: roots[1], PayloadStatus: cltypes.PayloadStatusEmpty}, store.Ancestor(roots[3], 11))
}

func TestAncestorReadsTwoBlocksWhateverTheDistance(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 33)
	require.Equal(t, ForkChoiceNode{Root: roots[0], PayloadStatus: cltypes.PayloadStatusFull}, store.Ancestor(roots[32], 10))
	require.Equal(t, 2, graph.getBlockCalls, "only the returned ancestor and its child are read as blocks")
}

func TestAncestorReturnsTheCheckpointAnchor(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 3)
	store.beaconCfg.GloasForkEpoch = 0
	anchorBid := graph.blocks[roots[0]].Block.Body.GetSignedExecutionPayloadBid().Message.Copy()
	anchorBid.Slot = 10
	store.anchorExecutionPayloadBid = anchorBid
	delete(graph.blocks, roots[0])
	graph.anchorRoot = roots[0]

	require.Equal(t, ForkChoiceNode{Root: roots[0], PayloadStatus: cltypes.PayloadStatusFull}, store.Ancestor(roots[2], 10))
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[2], 9))
}

func TestAncestorWithoutTheChildBlockIsUnknown(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 6)
	delete(graph.blocks, roots[3])
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[5], 12))
}

// pruningForkGraph prunes a block and its header when that block is read, as a concurrent Prune can.
type pruningForkGraph struct {
	*getFinalizedExecutionHashForkGraph
	prune common.Hash
}

func (g *pruningForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == g.prune {
		delete(g.blocks, root)
		delete(g.headers, root)
	}
	return g.getFinalizedExecutionHashForkGraph.GetBlock(root)
}

// A prune while the ancestor's bid is read gives the result after the prune, not the ancestor with a wrong status.
func TestAncestorIsNotMixedByAConcurrentPrune(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 4)
	store.forkGraph = &pruningForkGraph{getFinalizedExecutionHashForkGraph: graph, prune: roots[1]}

	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[3], 11))
}

// Every gossip attestation looks up the same ancestor of the head, so a repeated lookup must not walk again.
func TestAncestorReusesTheWalkForTheSameRootAndSlot(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 33)
	store.ancestors = newAncestorCache()
	first := store.Ancestor(roots[32], 10)
	headers, blocks := graph.getHeaderCalls, graph.getBlockCalls

	require.Equal(t, first, store.Ancestor(roots[32], 10))
	require.LessOrEqual(t, graph.getHeaderCalls-headers, 1, "a cached ancestor is only checked to still be stored")
	require.Zero(t, graph.getBlockCalls-blocks)
}

func TestAncestorDoesNotKeepAnUnknownResult(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.FuluVersion, 4)
	store.ancestors = newAncestorCache()
	child := graph.headers[roots[3]]
	delete(graph.headers, roots[3])
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[3], 11))

	graph.headers[roots[3]] = child
	require.Equal(t, roots[1], store.Ancestor(roots[3], 11).Root, "the block arrived, so the walk runs again")
}

// Pruning removes the headers of old blocks; a cached ancestor that is no longer stored gives the walk's result.
func TestAncestorDropsACachedAncestorThatIsNoLongerStored(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.FuluVersion, 4)
	store.ancestors = newAncestorCache()
	require.Equal(t, roots[1], store.Ancestor(roots[3], 11).Root)

	delete(graph.headers, roots[1])
	delete(graph.blocks, roots[1])
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[3], 11))
}

// The anchor has a header but no block, so pruning keeps its header while it removes the blocks after it.
func TestAncestorDoesNotKeepTheCheckpointAnchor(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.FuluVersion, 4)
	store.ancestors = newAncestorCache()
	delete(graph.blocks, roots[0])
	graph.anchorRoot = roots[0]
	require.Equal(t, roots[0], store.Ancestor(roots[3], 10).Root)

	delete(graph.headers, roots[1])
	delete(graph.blocks, roots[1])
	require.Equal(t, ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}, store.Ancestor(roots[3], 10))
}

func TestFinalizedPayloadEmptyRequiresFinalizedChildAndBothBids(t *testing.T) {
	store, graph, roots := ancestorChain(clparams.GloasVersion, 6, 3)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: roots[2]})
	require.False(t, store.IsFinalizedPayloadEmpty(roots[2], 12), "a skipped epoch boundary does not settle the checkpoint's payload")
	require.Zero(t, graph.getHeaderCalls, "the checkpoint itself has no finalized child to look up")
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: roots[5]})
	// Skip a slot before the child. Its bid still decides the parent's payload.
	for _, root := range roots[3:] {
		graph.headers[root].Slot++
		graph.blocks[root].Block.Slot++
	}
	require.True(t, store.IsFinalizedPayloadEmpty(roots[2], 12))
	require.False(t, store.IsFinalizedPayloadEmpty(roots[2], 13), "skipped slot")
	require.False(t, store.IsFinalizedPayloadEmpty(roots[1], 11), "FULL")
	sibling := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	sibling.Block.Slot, sibling.Block.ParentRoot = 12, roots[1]
	siblingRoot := common.Hash{9}
	graph.headers[siblingRoot] = sibling.SignedBeaconBlockHeader().Header
	graph.blocks[siblingRoot] = sibling
	require.False(t, store.IsFinalizedPayloadEmpty(siblingRoot, 12), "different root at the same slot")
	for _, i := range []int{2, 3} {
		block := graph.blocks[roots[i]]
		delete(graph.blocks, roots[i])
		require.False(t, store.IsFinalizedPayloadEmpty(roots[2], 12))
		graph.blocks[roots[i]] = block
	}
	pre, _, earlier := ancestorChain(clparams.FuluVersion, 6)
	pre.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: earlier[5]})
	require.False(t, pre.IsFinalizedPayloadEmpty(earlier[2], 12))
}
