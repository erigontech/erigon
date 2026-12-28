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

package handler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func TestGetDutiesProposerHistoricalEpochFirstSlotMissed(t *testing.T) {
	_, blocks, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	cfg := handler.beaconChainCfg

	epoch := state.Epoch(postState)
	firstSlot := epoch * cfg.SlotsPerEpoch
	for _, block := range blocks {
		require.NotEqual(t, firstSlot, block.Block.Slot)
	}
	require.Greater(t, postState.Slot(), firstSlot)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = postState.Slot()
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: epoch, Root: headRoot}
	fcu.FinalizedSlotVal = (epoch+1)*cfg.SlotsPerEpoch - 1
	fcu.LowestAvailableSlotVal = &firstSlot

	expected, err := postState.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	head, err := postState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, (epoch+1)*cfg.SlotsPerEpoch))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.Len(t, response.Data, int(cfg.SlotsPerEpoch))
	for i, duty := range response.Data {
		require.Equal(t, firstSlot+uint64(i), duty.Slot)
		require.Equal(t, expected[i], duty.ValidatorIndex, "slot %d", duty.Slot)
	}
}

func TestGetDutiesProposerHistoricalThreeMissedEpochs(t *testing.T) {
	db, blocks, _, preState, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	const (
		lastBlockSlot = uint64(127)
		epoch         = uint64(6)
	)
	expectedSlot := epoch * cfg.SlotsPerEpoch
	require.Equal(t, uint64(64), preState.Slot())
	require.Equal(t, expectedSlot-cfg.SlotsPerEpoch, postState.Slot())

	var (
		lastRoot common.Hash
		err      error
	)
	for _, block := range blocks {
		if block.Block.Slot != lastBlockSlot {
			continue
		}
		lastRoot, err = block.Block.HashSSZ()
		require.NoError(t, err)
		break
	}
	require.NotEqual(t, common.Hash{}, lastRoot)

	var expectedState *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		expectedState, err = handler.stateReader.ReadHistoricalState(t.Context(), tx, lastBlockSlot)
		return err
	}))
	require.NotNil(t, expectedState)
	require.Equal(t, lastBlockSlot, expectedState.Slot())
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, expectedSlot))
	expected := make([]proposerDuties, cfg.SlotsPerEpoch)
	require.NoError(t, fillProposerDutiesFromState(expected, expectedState, epoch, expectedSlot))

	head, err := postState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, expectedSlot+cfg.SlotsPerEpoch))
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))
	fcu.FinalizedSlotVal = expectedSlot + cfg.SlotsPerEpoch - 1

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.MarkRootCanonical(tx, lastBlockSlot, lastRoot); err != nil {
			return err
		}
		if err := state_accessors.SetStateProcessingProgress(tx, expectedSlot+cfg.SlotsPerEpoch); err != nil {
			return err
		}
		for slot := lastBlockSlot + 1; slot < expectedSlot+cfg.SlotsPerEpoch; slot++ {
			key := base_encoding.Encode64ToBytes4(slot)
			if err := tx.Delete(kv.SlotData, key); err != nil {
				return err
			}
			if err := tx.Delete(kv.CanonicalBlockRoots, key); err != nil {
				return err
			}
			if err := tx.Put(kv.BlockRoot, key, lastRoot[:]); err != nil {
				return err
			}
		}
		return nil
	}))
	mockBlocks := handler.blockReader.(*tests.MockBlockReader)
	for slot := lastBlockSlot + 1; slot < expectedSlot+cfg.SlotsPerEpoch; slot++ {
		delete(mockBlocks.U, slot)
	}
	table := loadHistoricalDutiesTable(t, db, true, true)
	require.GreaterOrEqual(t, table.Slot(), expectedSlot)
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, handler.blockReader, table, preState, nil, handler.syncedData)

	assertDuties := func(t *testing.T) {
		for _, version := range []string{"v1", "v2"} {
			t.Run(version, func(t *testing.T) {
				path := "/eth/" + version + "/validator/duties/proposer/6"
				response := getProposerDutiesForPath(t, handler, path)
				require.Equal(t, expected, response.Data)
			})
		}
	}
	t.Run("root index", assertDuties)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.BlockRootToSlot, lastRoot[:])
	}))
	t.Run("header fallback", assertDuties)
}
