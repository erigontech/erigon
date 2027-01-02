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

package fork_graph

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

// A block rejected below the anchor slot is recorded in badBlocks but never
// reaches f.blocks, so the block-keyed prune loop cannot reach it. OnBlock caps
// finalizedSlot at the anchor, so this store site is out of a peer's reach; the
// reachable one is the invalid-block path below.
func TestForkGraphPrunesBelowAnchorBadBlocks(t *testing.T) {
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	disk := graph.(*forkGraphDisk)

	const rejected = 64
	for i := range uint64(rejected) {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
		block.Block.Slot = anchorState.Slot()
		block.Block.ProposerIndex = i
		_, status, err := graph.AddChainSegment(block, false)
		require.NoError(t, err)
		require.Equal(t, BelowAnchor, status)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		require.True(t, graph.IsBlockInvalid(root))
		require.False(t, graph.FailedStateTransition(root))
	}
	require.Equal(t, rejected, countSyncMap(&disk.badBlocks))

	require.NoError(t, graph.Prune(anchorState.Slot()+clparams.MainnetBeaconConfig.SlotsPerEpoch))
	require.Zero(t, countSyncMap(&disk.badBlocks),
		"below-anchor bad blocks must not survive a prune past their slot")
}

func TestForkGraphKeepsMarkedInvalidRootWithUnknownSlot(t *testing.T) {
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	disk := graph.(*forkGraphDisk)

	root := common.Hash{0xaa}
	graph.MarkHeaderAsInvalid(root)
	require.Equal(t, 1, countSyncMap(&disk.badBlocks))

	require.NoError(t, graph.Prune(anchorState.Slot()+clparams.MainnetBeaconConfig.SlotsPerEpoch))
	require.Equal(t, 1, countSyncMap(&disk.badBlocks),
		"a header with no known slot must not be dropped by an unrelated prune")
}

// An invalid block is deleted from f.blocks before its root reaches badBlocks,
// so the block-keyed prune loop never sees it. This is the site a peer can
// drive, with many distinct invalid blocks off one known parent.
func TestForkGraphPrunesInvalidBlockBadBlocks(t *testing.T) {
	blockA := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	blockC := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(blockA, block1, int(clparams.Phase0Version)))
	require.NoError(t, utils.DecodeSSZSnappy(blockC, block2, int(clparams.Phase0Version)))
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	disk := graph.(*forkGraphDisk)

	_, status, err := graph.AddChainSegment(blockA, true)
	require.NoError(t, err)
	require.Equal(t, Success, status)

	blockC.Block.ProposerIndex = 81214459 // fails the transition, so the block is invalid
	_, status, _ = graph.AddChainSegment(blockC, true)
	require.Equal(t, InvalidBlock, status)
	require.Equal(t, 1, countSyncMap(&disk.badBlocks))
	rootC, err := blockC.Block.HashSSZ()
	require.NoError(t, err)
	require.False(t, graph.IsPayloadProcessed(rootC), "a failed state transition is not a verdict on the payload")
	require.True(t, graph.FailedStateTransition(rootC))

	graph.MarkHeaderAsInvalid(rootC)
	require.True(t, graph.IsPayloadProcessed(rootC))
	require.True(t, graph.FailedStateTransition(rootC), "a verdict on the payload does not undo a failed state transition")
	_, status, _ = graph.AddChainSegment(blockC, true)
	require.Equal(t, InvalidBlock, status)
	graph.MarkHeaderAsInvalid(rootC)

	require.NoError(t, graph.Prune(blockC.Block.Slot))
	require.Equal(t, 1, countSyncMap(&disk.badBlocks),
		"a prune at the block's own slot must not drop it")

	require.NoError(t, graph.Prune(blockC.Block.Slot+1))
	require.Zero(t, countSyncMap(&disk.badBlocks),
		"an invalid block must not survive a prune past its slot")
}

// A root marked through MarkHeaderAsInvalid whose header is stored carries that
// header's slot, so it expires by slot rather than living for the process.
func TestForkGraphPrunesMarkedInvalidHeaderBySlot(t *testing.T) {
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	disk := graph.(*forkGraphDisk)

	anchorRoot, err := anchorState.BlockRoot()
	require.NoError(t, err)
	header, ok := graph.GetHeader(anchorRoot)
	require.True(t, ok)

	graph.MarkBlobHashMismatch(anchorRoot, header.Slot)
	require.False(t, graph.IsBlockInvalid(anchorRoot), "a stored block passed its state transition")

	graph.MarkHeaderAsInvalid(anchorRoot)
	require.True(t, graph.IsBlockInvalid(anchorRoot))
	require.False(t, graph.FailedStateTransition(anchorRoot), "a stored block passed its state transition")
	require.Equal(t, 1, countSyncMap(&disk.badBlocks))

	require.NoError(t, graph.Prune(header.Slot))
	require.Equal(t, 1, countSyncMap(&disk.badBlocks),
		"a prune at the header's own slot must not drop it")

	require.NoError(t, graph.Prune(header.Slot+1))
	require.Zero(t, countSyncMap(&disk.badBlocks),
		"a marked root with a known slot must not survive a prune past it")
}

func countSyncMap(m *sync.Map) int {
	count := 0
	m.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

// The block root does not cover the proposer signature, so a copy of a valid block with a bad
// signature must not mark that root invalid.
func TestForkGraphDoesNotMarkRootInvalidForBadProposerSignature(t *testing.T) {
	decode := func(data []byte) *cltypes.SignedBeaconBlock {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		require.NoError(t, utils.DecodeSSZSnappy(block, data, int(clparams.Phase0Version)))
		return block
	}
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	blockA := decode(block1)
	_, status, err := graph.AddChainSegment(blockA, true)
	require.NoError(t, err)
	require.Equal(t, Success, status)

	blockB := decode(block2)
	root, err := blockB.Block.HashSSZ()
	require.NoError(t, err)
	otherSignature := decode(block2)
	otherSignature.Signature = blockA.Signature
	undecodableSignature := decode(block2)
	undecodableSignature.Signature = common.Bytes96{0xff}
	for _, forged := range []*cltypes.SignedBeaconBlock{otherSignature, undecodableSignature} {
		_, status, err = graph.AddChainSegment(forged, true)
		require.Error(t, err)
		require.Equal(t, InvalidBlock, status)
		require.False(t, graph.IsBlockInvalid(root))
		_, stored := graph.GetBlock(common.Hash(root))
		require.False(t, stored)
	}

	_, status, err = graph.AddChainSegment(blockB, true)
	require.NoError(t, err)
	require.Equal(t, Success, status)
}

func TestForkGraphImportClearsAnOldFailedMark(t *testing.T) {
	for _, verdict := range []string{"none", "before the failure", "after the failure"} {
		t.Run("payload verdict "+verdict, func(t *testing.T) {
			blockA := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
			blockC := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
			anchorState := state.New(&clparams.MainnetBeaconConfig)
			require.NoError(t, utils.DecodeSSZSnappy(blockA, block1, int(clparams.Phase0Version)))
			require.NoError(t, utils.DecodeSSZSnappy(blockC, block2, int(clparams.Phase0Version)))
			require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
			graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			disk := graph.(*forkGraphDisk)
			_, status, err := graph.AddChainSegment(blockA, true)
			require.NoError(t, err)
			require.Equal(t, Success, status)
			rootC, err := blockC.Block.HashSSZ()
			require.NoError(t, err)

			if verdict == "before the failure" {
				graph.MarkHeaderAsInvalid(rootC)
			}
			disk.currentState.SetEth1DepositIndex(disk.currentState.Eth1DepositIndex() + 1)
			_, status, err = graph.AddChainSegment(blockC, true)
			require.Error(t, err)
			require.Equal(t, InvalidBlock, status)
			require.True(t, graph.FailedStateTransition(rootC))
			if verdict == "after the failure" {
				graph.MarkHeaderAsInvalid(rootC)
			}

			_, status, err = graph.AddChainSegment(blockC, true)
			require.NoError(t, err)
			require.Equal(t, Success, status)
			require.False(t, graph.FailedStateTransition(rootC))
			require.Equal(t, verdict != "none", graph.IsBlockInvalid(rootC))
			require.Equal(t, verdict != "none", graph.IsPayloadProcessed(rootC))
		})
	}
}

func TestForkGraphBelowAnchorKeepsOldMarks(t *testing.T) {
	for _, reason := range []string{"at the anchor slot", "below the pruned boundary", "pruned during a transition", "pruned during a failed transition"} {
		for _, old := range []badBlock{
			{slot: slotUnknown, failedTransition: true},
			{slot: slotUnknown, payloadInvalidated: true},
			{slot: slotUnknown, failedTransition: true, payloadInvalidated: true},
		} {
			t.Run(fmt.Sprintf("%s, failed %v, invalidated %v", reason, old.failedTransition, old.payloadInvalidated), func(t *testing.T) {
				g, blocks := newLightClientGraph(t)
				block := blocks[0]
				slot := block.Block.Slot
				if reason == "pruned during a failed transition" {
					block.Block.ProposerIndex = unknownProposerIndex
				}
				root := common.Hash(mustBlockRoot(t, block))
				g.badBlocks.Store(root, old)
				want := badBlock{slot: slot, failedTransition: old.failedTransition, payloadInvalidated: old.payloadInvalidated}

				var result ChainSegmentInsertionResult
				var err error
				switch reason {
				case "at the anchor slot":
					g.anchorSlot = slot
					_, result, err = g.AddChainSegment(block, true)
				case "below the pruned boundary":
					g.lowestAvailableBlock.Store(slot + 2)
					_, result, err = g.AddChainSegment(block, true)
				default:
					seg := beginStartedSegment(t, g, block)
					seg.Transition()
					failed := reason == "pruned during a failed transition"
					require.Equal(t, failed, seg.transitionErr != nil)
					want.failedTransition = failed && old.failedTransition
					g.lowestAvailableBlock.Store(slot + 2)
					_, result, err = g.CommitChainSegment(seg)
				}
				require.NoError(t, err)
				require.Equal(t, BelowAnchor, result)
				bad, _ := g.badBlocks.Load(root)
				require.Equal(t, want, bad)
			})
		}
	}
}

func TestForkGraphBelowBoundaryCommitKeepsBlockInvalid(t *testing.T) {
	g, blocks := newLightClientGraph(t)
	block := blocks[0]
	root := common.Hash(mustBlockRoot(t, block))
	seg := beginStartedSegment(t, g, block)
	seg.Transition()
	g.badBlocks.Store(root, badBlock{slot: slotUnknown, failedTransition: true})
	g.lowestAvailableBlock.Store(block.Block.Slot + 2)

	var stop, sawValid atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		for !stop.Load() && !sawValid.Load() {
			sawValid.Store(!g.IsBlockInvalid(root))
		}
	})
	for range 200_000 {
		_, result, err := g.CommitChainSegment(seg)
		require.NoError(t, err)
		require.Equal(t, BelowAnchor, result)
	}
	stop.Store(true)
	wg.Wait()
	require.False(t, sawValid.Load())
}

func TestForkGraphBlobHashMismatchAndPayloadVerdictInAnyOrder(t *testing.T) {
	const slot = 10
	root := common.Hash{1}
	for _, mismatchFirst := range []bool{false, true} {
		graph := &forkGraphDisk{}
		if mismatchFirst {
			graph.MarkBlobHashMismatch(root, slot)
			graph.MarkHeaderAsInvalid(root)
		} else {
			graph.MarkHeaderAsInvalid(root)
			graph.MarkBlobHashMismatch(root, slot)
		}
		require.True(t, graph.FailedStateTransition(root))
		require.True(t, graph.IsPayloadProcessed(root))

		require.NoError(t, graph.Prune(slot))
		require.True(t, graph.IsBlockInvalid(root))
		require.NoError(t, graph.Prune(slot+1))
		require.False(t, graph.IsBlockInvalid(root), "the entry must keep the slot of the block")
	}
}

func TestForkGraphConcurrentBadBlockUpdatesAreNotLost(t *testing.T) {
	disk := &forkGraphDisk{}
	root := common.Hash{1}
	markFailed := func() { disk.markFailedTransition(root, 1) }
	clearFailed := func() { disk.clearFailedTransition(root, 1) }
	belowAnchor := func() { disk.markBelowAnchor(root, 1, false) }
	withVerdict := func(update func()) {
		var wg sync.WaitGroup
		wg.Go(update)
		wg.Go(func() { disk.MarkHeaderAsInvalid(root) })
		wg.Wait()
	}
	for range 10_000 {
		withVerdict(markFailed)
		require.True(t, disk.FailedStateTransition(root))
		require.True(t, disk.IsPayloadProcessed(root))
		disk.badBlocks.Delete(root)

		withVerdict(func() { disk.MarkBlobHashMismatch(root, 1) })
		require.True(t, disk.FailedStateTransition(root))
		require.True(t, disk.IsPayloadProcessed(root))
		disk.badBlocks.Delete(root)

		markFailed()
		withVerdict(clearFailed)
		require.False(t, disk.FailedStateTransition(root))
		require.True(t, disk.IsPayloadProcessed(root))
		disk.badBlocks.Delete(root)

		withVerdict(belowAnchor)
		require.True(t, disk.IsPayloadProcessed(root))
		disk.badBlocks.Delete(root)
	}
}

func TestForkGraphIsPayloadProcessed(t *testing.T) {
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)

	unknown, invalidated, verified, notVerified := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	withHeader, err := anchorState.BlockRoot()
	require.NoError(t, err)
	graph.MarkHeaderAsInvalid(invalidated)
	graph.MarkHeaderAsInvalid(withHeader)
	graph.MarkPayloadAccepted(verified, true)
	graph.MarkPayloadAccepted(notVerified, false)

	require.False(t, graph.IsPayloadProcessed(unknown))
	require.True(t, graph.IsPayloadProcessed(invalidated))
	require.True(t, graph.IsPayloadProcessed(withHeader))
	require.True(t, graph.IsBlockInvalid(invalidated))
	require.False(t, graph.FailedStateTransition(invalidated), "a verdict on the payload is not a failed state transition")
	require.True(t, graph.IsPayloadProcessed(verified))
	require.False(t, graph.IsPayloadProcessed(notVerified))

	require.NoError(t, graph.Prune(anchorState.Slot()+clparams.MainnetBeaconConfig.SlotsPerEpoch))
	require.True(t, graph.IsPayloadProcessed(invalidated))
}
