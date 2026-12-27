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

func TestBlockImportAfterFinalityOverLongGap(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	finalizedRoot := importUnverifiedBlocks(t, store, blocks[:4])[3]
	finalized := solid.Checkpoint{Epoch: state.Epoch(anchor) + 4, Root: finalizedRoot}
	finalizedSlot := store.computeStartSlotAtEpoch(finalized.Epoch)
	headRoot := importEmptyBlock(t, store, finalizedRoot, finalizedSlot+1)
	headState, err := store.GetStateAtBlockRoot(headRoot)
	require.NoError(t, err)
	require.NoError(t, store.forkGraph.DumpBeaconStateOnDisk(headRoot, headState, true))

	store.mu.Lock()
	store.updateCheckpoints(finalized, finalized)
	store.mu.Unlock()
	store.drainQueuedWork()

	importEmptyBlock(t, store, headRoot, finalizedSlot+2)
}
