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

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/common"
)

func importEmptyBlock(t *testing.T, store *ForkChoiceStore, parentRoot common.Hash, slot uint64) common.Hash {
	t.Helper()
	blockState, err := store.GetStateAtBlockRoot(parentRoot)
	require.NoError(t, err)
	parentHash := blockState.LatestExecutionPayloadHeader().BlockHash
	require.NoError(t, transition.DefaultMachine.ProcessSlots(blockState, slot))

	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	block.Block.Slot, block.Block.ParentRoot = slot, parentRoot
	block.Block.ProposerIndex, err = blockState.GetBeaconProposerIndex()
	require.NoError(t, err)
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	payload := block.Block.Body.ExecutionPayload
	payload.ParentHash, payload.BlockHash = parentHash, common.Hash{0xe, byte(slot)}
	payload.PrevRandao = blockState.GetRandaoMixes(state.Epoch(blockState))
	payload.Time = state.ComputeTimestampAtSlot(blockState, slot)
	require.NoError(t, machine.ProcessBlock(transition.DefaultMachine, blockState, block.Block))
	block.Block.StateRoot, err = blockState.HashSSZ()
	require.NoError(t, err)

	store.OnTick(slotStartTimeMs(store, slot))
	require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
	return mustRoot(t, block)
}

func TestFinalityOverLongGapKeepsFinalizedBlockAndState(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	roots := importUnverifiedBlocks(t, store, blocks[:6])
	prunedRoot, storedRoot, finalizedRoot := roots[2], roots[3], roots[5]
	finalized := solid.Checkpoint{Epoch: state.Epoch(anchor) + 4, Root: finalizedRoot}
	finalizedSlot := store.computeStartSlotAtEpoch(finalized.Epoch)
	headRoot := importEmptyBlock(t, store, finalizedRoot, finalizedSlot+4)
	for _, root := range []common.Hash{storedRoot, headRoot} {
		blockState, err := store.GetStateAtBlockRoot(root)
		require.NoError(t, err)
		require.NoError(t, store.DumpBeaconStateOnDisk(blockState))
		require.True(t, store.HasBeaconStateOnDisk(root))
	}

	store.mu.Lock()
	store.updateCheckpoints(finalized, finalized)
	store.mu.Unlock()
	store.drainQueuedWork()

	_, retained := store.forkGraph.GetHeader(prunedRoot)
	require.False(t, retained)
	importEmptyBlock(t, store, headRoot, finalizedSlot+5)
	finalizedState, err := store.GetStateAtBlockRoot(finalizedRoot)
	require.NoError(t, err)
	require.NotNil(t, finalizedState)
	_, _, err = store.GetHead(nil)
	require.NoError(t, err)
}

func TestFinalityOverLongGapKeepsFinalizedStateStoredAsPatch(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	fs := afero.NewMemMapFs()
	store := newBlockTestStoreOnFs(t, anchor, fs)
	roots := importUnverifiedBlocks(t, store, blocks[:6])
	baseRoot, finalizedRoot := roots[4], roots[5]
	finalized := solid.Checkpoint{Epoch: state.Epoch(anchor) + 4, Root: finalizedRoot}
	finalizedSlot := store.computeStartSlotAtEpoch(finalized.Epoch)
	headRoot := importEmptyBlock(t, store, finalizedRoot, finalizedSlot+4)
	var want common.Hash
	for _, root := range []common.Hash{baseRoot, finalizedRoot, headRoot} {
		blockState, err := store.GetStateAtBlockRoot(root)
		require.NoError(t, err)
		require.NoError(t, store.DumpBeaconStateOnDisk(blockState))
		if root == finalizedRoot {
			want, err = blockState.HashSSZ()
			require.NoError(t, err)
		}
	}
	requireFile := func(name string) {
		t.Helper()
		exists, err := afero.Exists(fs, name)
		require.NoError(t, err)
		require.True(t, exists, name)
	}
	requireFile(fmt.Sprintf("%x.patch.snappy", finalizedRoot))
	header, ok := store.forkGraph.GetHeader(finalizedRoot)
	require.True(t, ok)
	require.NotZero(t, header.Slot%store.beaconCfg.SlotsPerEpoch)

	store.mu.Lock()
	store.updateCheckpoints(finalized, finalized)
	store.mu.Unlock()
	store.drainQueuedWork()

	_, retained := store.forkGraph.GetHeader(baseRoot)
	require.False(t, retained)
	requireFile(fmt.Sprintf("%x.snappy_ssz", baseRoot))
	finalizedState, err := store.GetStateAtBlockRoot(finalizedRoot)
	require.NoError(t, err)
	require.NotNil(t, finalizedState)
	got, err := finalizedState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, common.Hash(got))
}
