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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestGetDutiesProposerHistoricalEpochIgnoresHeadEffectiveBalance(t *testing.T) {
	_, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = postState.Slot()

	epoch := uint64(3)
	expectedSlot := epoch * handler.beaconChainCfg.SlotsPerEpoch
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: epoch, Root: headRoot}
	fcu.FinalizedSlotVal = (epoch+1)*handler.beaconChainCfg.SlotsPerEpoch - 1
	fcu.LowestAvailableSlotVal = &expectedSlot

	before := getProposerDutiesForEpoch(t, handler, epoch)
	require.True(t, before.Finalized)
	require.NotEmpty(t, before.DependentRoot)

	headWithChangedBalances, err := postState.Copy()
	require.NoError(t, err)
	activeIndices := headWithChangedBalances.GetActiveValidatorsIndices(epoch)
	require.NotEmpty(t, activeIndices)
	chosenIndex := activeIndices[0]
	for _, validatorIndex := range activeIndices {
		require.NoError(t, headWithChangedBalances.SetEffectiveBalanceForValidatorAtIndex(int(validatorIndex), 0))
	}
	require.NoError(t, headWithChangedBalances.SetEffectiveBalanceForValidatorAtIndex(int(chosenIndex), handler.beaconChainCfg.MaxEffectiveBalanceForVersion(headWithChangedBalances.Version())))

	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(headWithChangedBalances, headRoot))

	after := getProposerDutiesForEpoch(t, handler, epoch)
	require.Equal(t, before, after)
}

func TestGetDutiesProposerHistoricalFuluForkEpochUsesRecomputed(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := uint64(3)
	slot := epoch * cfg.SlotsPerEpoch
	fcu.FinalizedSlotVal = slot

	var archivedState *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		archivedState, err = handler.stateReader.ReadHistoricalState(t.Context(), tx, slot)
		return err
	}))
	require.NotNil(t, archivedState)
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = epoch, epoch, epoch, epoch
	cfg.InitializeForkSchedule()
	archivedState.SetVersion(clparams.ElectraVersion)
	var encoded bytes.Buffer
	require.NoError(t, state_accessors.EpochDataFromBeaconState(archivedState).Serialize(&encoded))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), encoded.Bytes())
	}))
	require.NoError(t, archivedState.UpgradeToFulu())
	expected := firstEpochProposers(archivedState)
	recomputed, err := archivedState.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	require.Equal(t, recomputed, expected)

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, archivedState, slot, expected)
}

func TestGetDutiesProposerHistoricalFuluAndGloasForkEpochUsesRecomputed(t *testing.T) {
	db, _, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := uint64(3)
	slot := epoch * cfg.SlotsPerEpoch
	fcu.FinalizedSlotVal = slot

	var archivedState *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		archivedState, err = handler.stateReader.ReadHistoricalState(t.Context(), tx, slot)
		return err
	}))
	require.NotNil(t, archivedState)
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = epoch, epoch, epoch, epoch, epoch
	cfg.InitializeForkSchedule()
	archivedState.SetVersion(clparams.FuluVersion)
	recomputed, err := archivedState.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	slashed := recomputed[0]
	require.True(t, archivedState.ValidatorSet().Get(int(slashed)).Active(epoch))
	require.NoError(t, archivedState.SetValidatorSlashed(int(slashed), true))
	archivedState.SetVersion(clparams.ElectraVersion)
	var encoded bytes.Buffer
	require.NoError(t, state_accessors.EpochDataFromBeaconState(archivedState).Serialize(&encoded))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), encoded.Bytes())
	}))
	validators := state_accessors.NewStaticValidatorTable()
	archivedState.ValidatorSet().Range(func(index int, validator solid.ValidatorView, _ int) bool {
		require.NoError(t, validators.AddValidator(validator, uint64(index), 0))
		return true
	})
	validators.SetSlot(slot)
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, nil, validators, preState, nil, handler.syncedData)
	require.NoError(t, archivedState.UpgradeToFulu())
	expected := firstEpochProposers(archivedState)
	require.Equal(t, slashed, expected[0])
	require.NoError(t, archivedState.UpgradeToGloas())
	require.Equal(t, expected, firstEpochProposers(archivedState))
	gloasRecomputed, err := archivedState.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	require.NotEqual(t, expected, gloasRecomputed)

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.Equal(t, clparams.GloasVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, archivedState, slot, expected)
}

func TestGetDutiesProposerHistoricalFuluMissingEpochData(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := uint64(3)
	slot := epoch * cfg.SlotsPerEpoch
	fcu.FinalizedSlotVal = slot
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = epoch-1, epoch-1, epoch-1, epoch-1
	cfg.InitializeForkSchedule()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.EpochData, base_encoding.Encode64ToBytes4(slot))
	}))
	path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "epoch data not found")
}

func TestGetDutiesProposerHistoricalFuluUsesArchivedLookahead(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := uint64(3)
	slot := epoch * cfg.SlotsPerEpoch
	fcu.FinalizedSlotVal = slot

	var archivedState *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		archivedState, err = handler.stateReader.ReadHistoricalState(t.Context(), tx, slot)
		return err
	}))
	require.NotNil(t, archivedState)

	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = epoch-1, epoch-1, epoch-1, epoch-1
	cfg.InitializeForkSchedule()
	archivedState.SetVersion(clparams.FuluVersion)
	recomputed, err := archivedState.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	active := archivedState.GetActiveValidatorsIndices(epoch)
	require.Greater(t, len(active), 1)
	require.NoError(t, archivedState.SetEffectiveBalanceForValidatorAtIndex(int(active[0]), cfg.MaxEffectiveBalanceElectra))
	require.NoError(t, archivedState.UpgradeToFulu())
	expected := firstEpochProposers(archivedState)
	require.NotEqual(t, recomputed, expected)

	var encoded bytes.Buffer
	require.NoError(t, state_accessors.EpochDataFromBeaconState(archivedState).Serialize(&encoded))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), encoded.Bytes()); err != nil {
			return err
		}
		return tx.Delete(kv.SlotData, base_encoding.Encode64ToBytes4(slot))
	}))

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.True(t, response.Finalized)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, archivedState, slot, expected)
}

func TestGetDutiesProposerMissingRandaoMixReturns500(t *testing.T) {
	db, _, _, _, post, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	epoch := uint64(2)
	fcu.FinalizedSlotVal = (epoch+1)*handler.beaconChainCfg.SlotsPerEpoch - 1
	handler.beaconChainCfg.MinSeedLookahead = handler.beaconChainCfg.EpochsPerHistoricalVector - 1
	key := base_encoding.Encode64ToBytes4(epoch * handler.beaconChainCfg.SlotsPerEpoch)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		root, err := post.GetBlockRootAtSlot(epoch*handler.beaconChainCfg.SlotsPerEpoch - 1)
		if err != nil {
			return err
		}
		if err := beacon_indicies.MarkRootCanonical(tx, epoch*handler.beaconChainCfg.SlotsPerEpoch-1, root); err != nil {
			return err
		}
		return tx.Delete(kv.IntraRandaoMixes, key)
	}))
	recorder := httptest.NewRecorder()
	path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
	handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "randao mix")
}

func TestGetAttesterDutiesMissingRandaoMixReturns500(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	epoch := uint64(1)
	handler.beaconChainCfg.MinSeedLookahead = handler.beaconChainCfg.EpochsPerHistoricalVector - 1
	epochSlot := epoch * handler.beaconChainCfg.SlotsPerEpoch
	lowestAvailableSlot := epochSlot + 1
	fcu.LowestAvailableSlotVal = &lowestAvailableSlot
	key := base_encoding.Encode64ToBytes4(epochSlot)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		root, err := blocks[0].Block.HashSSZ()
		if err != nil {
			return err
		}
		if err := beacon_indicies.MarkRootCanonical(tx, 0, root); err != nil {
			return err
		}
		return tx.Delete(kv.IntraRandaoMixes, key)
	}))
	path := "/eth/v1/validator/duties/attester/1"
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
}

func TestGetHistoricalDependentRoot(t *testing.T) {
	db, _, _, preState, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	spe := handler.beaconChainCfg.SlotsPerEpoch
	farEpoch := uint64(1000)
	require.Less(t, handler.beaconChainCfg.GetCurrentStateVersion(farEpoch), clparams.FuluVersion)
	genesisRoot, err := preState.GetBlockRootAtSlot(0)
	require.NoError(t, err)
	lastEpochZeroRoot, farProposerRoot, farAttesterRoot := common.Hash{0x63}, common.Hash{0x61}, common.Hash{0x62}
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 0, genesisRoot))
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, spe-1, lastEpochZeroRoot))
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, farEpoch*spe-1, farProposerRoot))
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, (farEpoch-1)*spe-1, farAttesterRoot))
	require.NoError(t, tx.Commit())

	roTx, err := db.BeginRo(context.Background())
	require.NoError(t, err)
	defer roTx.Rollback()
	stateGetter := state_accessors.GetValFnTxAndSnapshot(roTx, nil)
	missingWord := func(string, []byte) ([]byte, error) { return nil, fmt.Errorf("read: %w", snapshotsync.ErrMissingWord) }
	for _, tc := range []struct {
		epoch                uint64
		usePreviousEpochRule bool
		expected             common.Hash
	}{
		{0, false, genesisRoot},
		{0, true, genesisRoot},
		{1, false, lastEpochZeroRoot},
		{1, true, genesisRoot},
		{farEpoch, false, farProposerRoot},
		{farEpoch, true, farAttesterRoot},
	} {
		for _, getter := range []state_accessors.GetValFn{stateGetter, missingWord} {
			dependentRoot, err := handler.getHistoricalDependentRoot(roTx, getter, tc.epoch, tc.usePreviousEpochRule)
			require.NoError(t, err)
			require.Equal(t, tc.expected, dependentRoot, "epoch %d usePreviousEpochRule=%t", tc.epoch, tc.usePreviousEpochRule)
		}
	}
}

func TestGetDutiesProposerEpochZeroReturnsGenesisRootAndDuties(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(handler.beaconChainCfg, nil, state_accessors.NewStaticValidatorTable(), genesisState, nil, handler.syncedData)

	genesisRoot := common.Hash{1, 2, 3}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 0, genesisRoot))
	require.NoError(t, tx.Commit())

	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 0, Root: genesisRoot}
	fcu.FinalizedSlotVal = handler.beaconChainCfg.SlotsPerEpoch - 1

	expectedProposers, err := genesisState.GetBeaconProposerIndices(0)
	require.NoError(t, err)

	response := getProposerDutiesForEpoch(t, handler, 0)
	require.True(t, response.Finalized)
	require.Equal(t, genesisRoot.String(), response.DependentRoot)
	require.Len(t, response.Data, int(handler.beaconChainCfg.SlotsPerEpoch))
	for i, duty := range response.Data {
		require.Equal(t, uint64(i), duty.Slot)
		require.Equal(t, expectedProposers[i], duty.ValidatorIndex)
	}
}

func TestGetDutiesProposerRecentFuluUsesEpochLookahead(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := state.Epoch(postState)
	slot := epoch * cfg.SlotsPerEpoch
	cfg.FuluForkEpoch = epoch
	cfg.InitializeForkSchedule()

	epochState, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	target := increaseProposerTestBalance(t, epochState)
	require.NoError(t, epochState.UpgradeToFulu())
	expected := firstEpochProposers(epochState)
	balanceBefore, err := epochState.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)

	head, err := epochState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, slot+cfg.SlotsPerEpoch))
	balanceAfter, err := head.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)
	require.Greater(t, balanceAfter, balanceBefore)
	recomputed, err := head.GetBeaconProposerIndices(epoch)
	require.NoError(t, err)
	require.NotEqual(t, recomputed, expected)

	epochRoot, err := head.GetBlockRootAtSlot(head.Slot() - 1)
	require.NoError(t, err)
	require.NotEmpty(t, epochRoot)
	fcu.StateAtBlockRootVal[epochRoot] = epochState
	fcu.FinalizedSlotVal = slot - 1
	fcu.LowestAvailableSlotVal = &slot
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, common.Hash{1}))

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.False(t, response.Finalized)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, epochState, slot, expected)

	newEpochState, err := epochState.Copy()
	require.NoError(t, err)
	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch) {
		lookahead.Set(i, epochState.GetProposerLookahead().Get(i))
	}
	active := epochState.GetActiveValidatorsIndices(epoch)
	require.Greater(t, len(active), 1)
	replacementIndex := uint64(active[0])
	if replacementIndex == lookahead.Get(0) {
		replacementIndex = uint64(active[1])
	}
	lookahead.Set(0, replacementIndex)
	newEpochState.SetProposerLookahead(lookahead)

	oldHead, err := head.Copy()
	require.NoError(t, err)
	newHead, err := head.Copy()
	require.NoError(t, err)
	oldRoot, newRoot := common.Hash{0x51}, common.Hash{0x52}
	newEpochRoot := common.Hash{0x53}
	oldDependentRoot, newDependentRoot := common.Hash{0x54}, common.Hash{0x55}
	require.NoError(t, oldHead.SetBlockRootAt(int((slot-1)%cfg.SlotsPerHistoricalRoot), oldDependentRoot))
	require.NoError(t, newHead.SetBlockRootAt(int((slot-1)%cfg.SlotsPerHistoricalRoot), newDependentRoot))
	require.NoError(t, newHead.SetBlockRootAt(int((slot+cfg.SlotsPerEpoch-1)%cfg.SlotsPerHistoricalRoot), newEpochRoot))
	fcu.StateAtBlockRootVal[newEpochRoot] = newEpochState
	handler.forkchoiceStore = dutyOptimisticStore{ForkChoiceStorage: fcu, head: manager, optimisticRoot: oldRoot}

	require.NoError(t, manager.OnHeadStateWithBlockRoot(oldHead, oldRoot))
	before := getProposerDutiesForEpoch(t, handler, epoch)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(newHead, newRoot))
	after := getProposerDutiesForEpoch(t, handler, epoch)
	require.NotEqual(t, before.Data, after.Data)
	require.Equal(t, oldDependentRoot.String(), before.DependentRoot)
	require.Equal(t, newDependentRoot.String(), after.DependentRoot)
	require.NotNil(t, before.Optimistic)
	require.True(t, *before.Optimistic)
	require.NotNil(t, after.Optimistic)
	require.False(t, *after.Optimistic)

	require.NoError(t, manager.OnHeadStateWithBlockRoot(oldHead, oldRoot))
	handler.syncedData = &dutyViewHooks{SyncedData: manager, afterView: func() {
		require.NoError(t, manager.OnHeadStateWithBlockRoot(newHead, newRoot))
	}}
	during := getProposerDutiesForEpoch(t, handler, epoch)
	require.Equal(t, before, during)
}

func TestGetDutiesProposerRecentFuluStateEpochsBehindTarget(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	blockEpoch := state.Epoch(postState)
	cfg.FuluForkEpoch = blockEpoch
	cfg.InitializeForkSchedule()

	blockState, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	increaseProposerTestBalance(t, blockState)
	require.NoError(t, blockState.UpgradeToFulu())
	requested := blockEpoch + 3
	requestedSlot := requested * cfg.SlotsPerEpoch

	expectedState, err := blockState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, requestedSlot))
	head, err := expectedState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, requestedSlot+cfg.SlotsPerEpoch))

	blockRoot, err := head.GetBlockRootAtSlot(requestedSlot + cfg.SlotsPerEpoch - 1)
	require.NoError(t, err)
	require.NotEmpty(t, blockRoot)
	fcu.StateAtBlockRootVal[blockRoot] = blockState
	fcu.FinalizedSlotVal = blockState.Slot()
	fcu.LowestAvailableSlotVal = &requestedSlot
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, common.Hash{1}))

	response := getProposerDutiesForEpoch(t, handler, requested)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, expectedState, requestedSlot, firstEpochProposers(expectedState))
}

func TestGetDutiesProposerRecentPreFuluUsesEpochState(t *testing.T) {
	for _, lastBlockInEpoch := range []bool{true, false} {
		t.Run(strconv.FormatBool(lastBlockInEpoch), func(t *testing.T) {
			_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			epoch := state.Epoch(postState) + 1
			slot := epoch * cfg.SlotsPerEpoch

			previousState, err := handler.copyHeadStateForDuties(postState)
			require.NoError(t, err)
			increaseProposerTestBalance(t, previousState)
			active := previousState.GetActiveValidatorsIndices(epoch)
			require.Greater(t, len(active), 3)
			source, target := uint64(active[2]), uint64(active[3])
			require.NoError(t, previousState.SetExitEpochForValidatorAtIndex(int(source), epoch))
			require.NoError(t, previousState.SetWithdrawableEpochForValidatorAtIndex(int(source), epoch+1))
			for _, index := range []uint64{source, target} {
				require.NoError(t, previousState.SetWithdrawalCredentialForValidatorAtIndex(int(index), common.Hash{byte(cfg.CompoundingWithdrawalPrefix)}))
			}
			require.NoError(t, previousState.SetValidatorBalance(int(source), cfg.MaxEffectiveBalanceElectra))
			require.NoError(t, previousState.SetEffectiveBalanceForValidatorAtIndex(int(source), cfg.MaxEffectiveBalanceElectra))
			previousState.AppendPendingConsolidation(&solid.PendingConsolidation{SourceIndex: source, TargetIndex: target})

			epochState, err := previousState.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(epochState, slot))
			expected, err := epochState.GetBeaconProposerIndices(epoch)
			require.NoError(t, err)
			if !lastBlockInEpoch {
				previousProposers, err := previousState.GetBeaconProposerIndices(epoch)
				require.NoError(t, err)
				require.NotEqual(t, expected, previousProposers)
			}

			blockState := previousState
			if lastBlockInEpoch {
				blockState = epochState
			}
			header := blockState.LatestBlockHeader()
			header.Slot = blockState.Slot()
			header.Root = common.Hash{}
			blockState.SetLatestBlockHeader(&header)
			head, err := blockState.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(head, slot+cfg.SlotsPerEpoch))
			balanceBefore, err := epochState.ValidatorEffectiveBalance(int(target))
			require.NoError(t, err)
			balanceAfter, err := head.ValidatorEffectiveBalance(int(target))
			require.NoError(t, err)
			require.Greater(t, balanceAfter, balanceBefore)
			recomputed, err := head.GetBeaconProposerIndices(epoch)
			require.NoError(t, err)
			require.NotEqual(t, expected, recomputed)

			epochRoot, err := head.GetBlockRootAtSlot(slot + cfg.SlotsPerEpoch - 1)
			require.NoError(t, err)
			require.NotEmpty(t, epochRoot)
			fcu.StateAtBlockRootVal[epochRoot] = blockState
			fcu.FinalizedSlotVal = slot - 1
			fcu.LowestAvailableSlotVal = &slot
			require.NoError(t, manager.OnHeadStateWithBlockRoot(head, common.Hash{1}))

			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
					response := getProposerDutiesForPath(t, handler, path)
					require.False(t, response.Finalized)
					requireProposerDuties(t, response.Data, epochState, slot, expected)
				})
			}
		})
	}
}

func TestGetDutiesProposerPreFuluHeadUsesEpochState(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	targetEpoch := headEpoch + 1
	targetSlot := targetEpoch * cfg.SlotsPerEpoch

	head, err := postState.Copy()
	require.NoError(t, err)
	target := increaseProposerTestBalance(t, head)
	unadvanced, err := head.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)

	expectedState, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, targetSlot))
	expected, err := expectedState.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	require.NotEqual(t, unadvanced, expected)
	balanceBefore, err := head.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)
	balanceAfter, err := expectedState.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)
	require.Greater(t, balanceAfter, balanceBefore)

	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, manager.HeadRoot()))
	setDutiesClockEpoch(handler, targetEpoch)
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(targetEpoch, 10)
			response := getProposerDutiesForPath(t, handler, path)
			require.Equal(t, clparams.ElectraVersion.String(), response.Version)
			requireProposerDuties(t, response.Data, expectedState, targetSlot, expected)
		})
	}
}

func TestGetDutiesProposerAdvancesHeadCopyAcrossTargetFork(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	targetEpoch := headEpoch + 1
	cfg.FuluForkEpoch = targetEpoch
	cfg.InitializeForkSchedule()

	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.Equal(t, clparams.ElectraVersion, head.Version())
	target := increaseProposerTestBalance(t, head)
	balanceBefore, err := head.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)
	recomputed, err := head.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, manager.HeadRoot()))
	fcu.StallObservedVal = true

	expectedState, err := head.Copy()
	require.NoError(t, err)
	expectedSlot := targetEpoch * cfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, expectedSlot))
	require.Equal(t, clparams.FuluVersion, expectedState.Version())
	balanceAfter, err := expectedState.ValidatorEffectiveBalance(int(target))
	require.NoError(t, err)
	require.Greater(t, balanceAfter, balanceBefore)
	expected := firstEpochProposers(expectedState)
	require.NotEqual(t, recomputed, expected)

	response := getProposerDutiesForEpoch(t, handler, targetEpoch)
	require.False(t, response.Finalized)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, clparams.ElectraVersion, headState.Version())
		return nil
	}))
	requireProposerDuties(t, response.Data, expectedState, expectedSlot, expected)
	farEpoch := headEpoch + 3
	farSlot := farEpoch * cfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, farSlot))
	farProposers := firstEpochProposers(expectedState)
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(farEpoch, 10)
			response := getProposerDutiesForPath(t, handler, path)
			requireProposerDuties(t, response.Data, expectedState, farSlot, farProposers)
		})
	}
	setDutiesClockEpoch(handler, farEpoch)
	fcu.StallObservedVal = false
	for _, version := range []string{"v1", "v2"} {
		t.Run("closed_"+version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(farEpoch, 10)
			code, body := getProposerDutiesStatus(t, handler, path)
			require.Equal(t, http.StatusServiceUnavailable, code, body)
			require.Contains(t, body, "proposer duties for epoch")
		})
	}
}

func TestGetDutiesProposerAdvancesPreFuluHeadCopyToFuluTargetEpoch(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	targetEpoch := headEpoch + 2
	cfg.FuluForkEpoch = targetEpoch
	cfg.InitializeForkSchedule()

	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.Equal(t, clparams.ElectraVersion, head.Version())
	active := head.GetActiveValidatorsIndices(headEpoch + 2)
	require.Greater(t, len(active), 100)
	target := uint64(active[0])
	require.NoError(t, head.SetWithdrawalCredentialForValidatorAtIndex(int(target), common.Hash{byte(cfg.CompoundingWithdrawalPrefix)}))
	for _, source := range active[1:] {
		require.NoError(t, head.SetWithdrawableEpochForValidatorAtIndex(int(source), targetEpoch))
		head.GetPendingConsolidations().Append(&solid.PendingConsolidation{SourceIndex: uint64(source), TargetIndex: target})
	}
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, manager.HeadRoot()))

	expectedSlot := targetEpoch * cfg.SlotsPerEpoch
	expectedState, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, expectedSlot))
	require.Equal(t, clparams.FuluVersion, expectedState.Version())
	expected := firstEpochProposers(expectedState)

	intermediate, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(intermediate, (headEpoch+1)*cfg.SlotsPerEpoch))
	stale, err := intermediate.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	require.NotEqual(t, stale, expected)

	setDutiesClockEpoch(handler, headEpoch+1)
	response := getProposerDutiesForEpoch(t, handler, targetEpoch)
	require.Equal(t, clparams.FuluVersion.String(), response.Version)
	requireProposerDuties(t, response.Data, expectedState, expectedSlot, expected)
}

func TestGetDutiesProposerAdvancesFuluHeadCopyAcrossTargetFork(t *testing.T) {
	_, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	headEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	targetEpoch := headEpoch + 1
	handler.beaconChainCfg.FuluForkEpoch = headEpoch
	handler.beaconChainCfg.GloasForkEpoch = targetEpoch
	handler.beaconChainCfg.InitializeForkSchedule()

	stateCfg := *postState.BeaconConfig()
	stateCfg.FuluForkEpoch = headEpoch
	stateCfg.GloasForkEpoch = targetEpoch
	stateCfg.InitializeForkSchedule()
	encodedPostState, err := postState.EncodeSSZ(nil)
	require.NoError(t, err)
	isolatedPostState := state.New(&stateCfg)
	require.NoError(t, isolatedPostState.DecodeSSZ(encodedPostState, int(clparams.ElectraVersion)))

	fuluHead, err := isolatedPostState.Copy()
	require.NoError(t, err)
	require.NoError(t, fuluHead.UpgradeToFulu())
	require.Equal(t, clparams.FuluVersion, fuluHead.Version())

	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = fuluHead.Slot()

	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(fuluHead, headRoot))
	seedEpoch := headEpoch + 2
	setDutiesClockEpoch(handler, seedEpoch)
	fcu.StallObservedVal = false
	for _, version := range []string{"v1", "v2"} {
		t.Run("seed_horizon_closed_"+version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(seedEpoch, 10)
			code, body := getProposerDutiesStatus(t, handler, path)
			require.Equal(t, http.StatusOK, code, body)
		})
	}
	fcu.StallObservedVal = true

	expectedState, err := fuluHead.Copy()
	require.NoError(t, err)
	expectedSlot := targetEpoch * handler.beaconChainCfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, expectedSlot))
	require.Equal(t, clparams.GloasVersion, expectedState.Version())
	expectedProposers := firstEpochProposers(expectedState)

	response := getProposerDutiesForEpoch(t, handler, targetEpoch)
	require.False(t, response.Finalized)
	require.Equal(t, clparams.GloasVersion.String(), response.Version)
	require.NoError(t, handler.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, clparams.FuluVersion, headState.Version())
		return nil
	}))
	for i, duty := range response.Data {
		require.Equal(t, expectedSlot+uint64(i), duty.Slot)
		require.Equal(t, expectedProposers[i], duty.ValidatorIndex)
	}
	farEpoch := headEpoch + 3
	farSlot := farEpoch * handler.beaconChainCfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, farSlot))
	farProposers := firstEpochProposers(expectedState)
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(farEpoch, 10)
			response := getProposerDutiesForPath(t, handler, path)
			requireProposerDuties(t, response.Data, expectedState, farSlot, farProposers)
		})
	}
	setDutiesClockEpoch(handler, farEpoch)
	fcu.StallObservedVal = false
	for _, version := range []string{"v1", "v2"} {
		t.Run("closed_"+version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(farEpoch, 10)
			code, body := getProposerDutiesStatus(t, handler, path)
			require.Equal(t, http.StatusServiceUnavailable, code, body)
		})
	}
}

func increaseProposerTestBalance(t *testing.T, s *state.CachingBeaconState) uint64 {
	t.Helper()
	cfg := s.BeaconConfig()
	active := s.GetActiveValidatorsIndices(state.Epoch(s) + 1)
	require.Greater(t, len(active), 1)
	target := uint64(active[1])
	require.NoError(t, s.SetWithdrawalCredentialForValidatorAtIndex(int(target), common.Hash{byte(cfg.CompoundingWithdrawalPrefix)}))
	require.NoError(t, s.SetValidatorBalance(int(target), cfg.MaxEffectiveBalanceElectra))
	return target
}

func firstEpochProposers(s *state.CachingBeaconState) []uint64 {
	proposers := make([]uint64, s.BeaconConfig().SlotsPerEpoch)
	lookahead := s.GetProposerLookahead()
	for i := range proposers {
		proposers[i] = lookahead.Get(i)
	}
	return proposers
}

func requireProposerDuties(t *testing.T, duties []proposerDuties, s *state.CachingBeaconState, startSlot uint64, expected []uint64) {
	t.Helper()
	require.Len(t, duties, len(expected))
	for i, duty := range duties {
		slot := startSlot + uint64(i)
		require.Equal(t, slot, duty.Slot)
		require.Equal(t, expected[i], duty.ValidatorIndex, "slot %d", slot)
		pubkey, err := s.ValidatorPublicKey(int(expected[i]))
		require.NoError(t, err)
		require.Equal(t, common.Bytes48(pubkey), duty.Pubkey, "slot %d", slot)
	}
}

func TestGetDutiesProposerFuluEpochBounds(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	headRoot := manager.HeadRoot()
	cfg := handler.beaconChainCfg
	headEpoch := postState.Slot() / cfg.SlotsPerEpoch
	targetEpoch := headEpoch + 2
	cfg.FuluForkEpoch = headEpoch
	cfg.InitializeForkSchedule()

	fuluHead, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	activeIndices := fuluHead.GetActiveValidatorsIndices(targetEpoch)
	require.Greater(t, len(activeIndices), 2)
	source, target := uint64(activeIndices[0]), uint64(activeIndices[1])
	require.NoError(t, fuluHead.SetExitEpochForValidatorAtIndex(int(source), headEpoch))
	require.NoError(t, fuluHead.SetWithdrawableEpochForValidatorAtIndex(int(source), targetEpoch))
	for _, index := range []uint64{source, target} {
		require.NoError(t, fuluHead.SetWithdrawalCredentialForValidatorAtIndex(int(index), common.Hash{byte(cfg.CompoundingWithdrawalPrefix)}))
	}
	require.NoError(t, fuluHead.SetValidatorBalance(int(source), cfg.MaxEffectiveBalanceElectra))
	require.NoError(t, fuluHead.SetEffectiveBalanceForValidatorAtIndex(int(source), cfg.MaxEffectiveBalanceElectra))
	fuluHead.AppendPendingConsolidation(&solid.PendingConsolidation{SourceIndex: source, TargetIndex: target})
	require.NoError(t, fuluHead.UpgradeToFulu())
	require.NoError(t, manager.OnHeadStateWithBlockRoot(fuluHead, headRoot))
	fcu.StallObservedVal = true

	t.Run("beyond_seed", func(t *testing.T) {
		for _, offset := range []uint64{3, 4} {
			epoch := headEpoch + offset
			t.Run(strconv.FormatUint(epoch, 10), func(t *testing.T) {
				setDutiesClockEpoch(handler, epoch)
				targetSlot := epoch * cfg.SlotsPerEpoch
				advancedState, err := fuluHead.Copy()
				require.NoError(t, err)
				require.NoError(t, transition.DefaultMachine.ProcessSlots(advancedState, targetSlot))
				expected := firstEpochProposers(advancedState)
				for _, version := range []string{"v1", "v2"} {
					t.Run(version, func(t *testing.T) {
						path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
						response := getProposerDutiesForPath(t, handler, path)
						require.Len(t, response.Data, len(expected))
						for i, duty := range response.Data {
							require.Equal(t, targetSlot+uint64(i), duty.Slot)
							require.Equal(t, expected[i], duty.ValidatorIndex)
							pubkey, err := advancedState.ValidatorPublicKey(int(expected[i]))
							require.NoError(t, err)
							require.Equal(t, common.Bytes48(pubkey), duty.Pubkey)
						}
					})
				}
			})
		}
	})
	t.Run("at_seed_boundary", func(t *testing.T) {
		getProposerDutiesForEpoch(t, handler, targetEpoch)
	})
	t.Run("advance_uses_state_epoch", func(t *testing.T) {
		targetSlot := targetEpoch * cfg.SlotsPerEpoch
		handler.syncedData = proposerHeadSlotOverride{SyncedData: manager, slot: targetSlot}

		advancedState, err := fuluHead.Copy()
		require.NoError(t, err)
		require.NoError(t, transition.DefaultMachine.ProcessSlots(advancedState, targetSlot-cfg.SlotsPerEpoch))
		balanceBefore, err := advancedState.ValidatorEffectiveBalance(int(target))
		require.NoError(t, err)
		require.NoError(t, transition.DefaultMachine.ProcessSlots(advancedState, targetSlot))
		balanceAfter, err := advancedState.ValidatorEffectiveBalance(int(target))
		require.NoError(t, err)
		require.Greater(t, balanceAfter, balanceBefore)
		recomputed, err := advancedState.GetBeaconProposerIndices(targetEpoch)
		require.NoError(t, err)
		expected := firstEpochProposers(advancedState)
		require.NotEqual(t, expected, recomputed)
		response := getProposerDutiesForEpoch(t, handler, targetEpoch)
		requireProposerDuties(t, response.Data, advancedState, targetSlot, expected)
	})
}

func TestGetDutiesProposerRequiresStallGateForFuluAdvance(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	cfg.FuluForkEpoch = headEpoch
	cfg.InitializeForkSchedule()
	headRoot := manager.HeadRoot()
	fuluHead, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.NoError(t, fuluHead.UpgradeToFulu())
	require.NoError(t, manager.OnHeadStateWithBlockRoot(fuluHead, headRoot))
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = fuluHead.Slot()
	targetEpoch := headEpoch + 3
	setDutiesClockEpoch(handler, targetEpoch)

	for _, test := range []struct {
		name          string
		stallObserved bool
		selectedRoot  common.Hash
		code          int
	}{
		{name: "no stall signal", stallObserved: false, selectedRoot: headRoot, code: http.StatusServiceUnavailable},
		{name: "selected head moved", stallObserved: true, selectedRoot: common.Hash{0xaa}, code: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			fcu.StallObservedVal = test.stallObserved
			manager.OnSelectedHead(test.selectedRoot, fuluHead.Slot())
			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(targetEpoch, 10)
					code, body := getProposerDutiesStatus(t, handler, path)
					require.Equal(t, test.code, code, body)
					if test.code != http.StatusOK {
						require.Contains(t, body, "proposer duties for epoch")
					}
				})
			}
		})
	}
}

type proposerHeadSlotOverride struct {
	synced_data.SyncedData
	slot uint64
}

func (s proposerHeadSlotOverride) HeadSlot() uint64 {
	return s.slot
}

func TestGetDutiesProposerUsesTargetForkBeforeHeadFork(t *testing.T) {
	_, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	headEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	targetEpoch := headEpoch - 1
	handler.beaconChainCfg.ElectraForkEpoch = headEpoch
	handler.beaconChainCfg.FuluForkEpoch = headEpoch
	handler.beaconChainCfg.GloasForkEpoch = headEpoch
	handler.beaconChainCfg.InitializeForkSchedule()

	stateCfg := *postState.BeaconConfig()
	stateCfg.ElectraForkEpoch = headEpoch
	stateCfg.FuluForkEpoch = headEpoch
	stateCfg.GloasForkEpoch = headEpoch
	stateCfg.InitializeForkSchedule()
	encodedPostState, err := postState.EncodeSSZ(nil)
	require.NoError(t, err)
	isolatedPostState := state.New(&stateCfg)
	require.NoError(t, isolatedPostState.DecodeSSZ(encodedPostState, int(clparams.ElectraVersion)))

	gloasHead, err := isolatedPostState.Copy()
	require.NoError(t, err)
	require.NoError(t, gloasHead.UpgradeToFulu())
	require.NoError(t, gloasHead.UpgradeToGloas())
	require.Equal(t, clparams.GloasVersion, gloasHead.Version())

	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = gloasHead.Slot()
	fcu.FinalizedSlotVal = targetEpoch*handler.beaconChainCfg.SlotsPerEpoch - 1

	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(gloasHead, headRoot))

	expectedState, err := gloasHead.Copy()
	require.NoError(t, err)
	expectedState.SetVersion(clparams.DenebVersion)
	expectedSlot := targetEpoch * handler.beaconChainCfg.SlotsPerEpoch
	require.NoError(t, expectedState.SetSlot(expectedSlot+handler.beaconChainCfg.SlotsPerEpoch-1))
	epochRoot, err := gloasHead.GetBlockRootAtSlot(expectedState.Slot())
	require.NoError(t, err)
	fcu.StateAtBlockRootVal[epochRoot] = expectedState
	expectedProposers, err := expectedState.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	gloasProposers, err := gloasHead.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	require.NotEqual(t, gloasProposers, expectedProposers)

	response := getProposerDutiesForEpoch(t, handler, targetEpoch)
	require.False(t, response.Finalized)
	require.Equal(t, clparams.DenebVersion.String(), response.Version)
	require.NoError(t, handler.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, clparams.GloasVersion, headState.Version())
		return nil
	}))
	for i, duty := range response.Data {
		require.Equal(t, expectedSlot+uint64(i), duty.Slot)
		require.Equal(t, expectedProposers[i], duty.ValidatorIndex)
	}
}

func TestGetDutiesProposerUsesHeadStateWhenFinalizedSlotIsStillAvailable(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = postState.Slot()

	epoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	expectedSlot := epoch * handler.beaconChainCfg.SlotsPerEpoch
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: epoch, Root: headRoot}
	fcu.FinalizedSlotVal = expectedSlot + handler.beaconChainCfg.SlotsPerEpoch - 1
	fcu.LowestAvailableSlotVal = &expectedSlot

	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, state_accessors.SetStateProcessingProgress(tx, expectedSlot-1))
	require.NoError(t, tx.Commit())

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.True(t, response.Finalized)
	require.Equal(t, handler.beaconChainCfg.GetCurrentStateVersion(epoch).String(), response.Version)
	for i, duty := range response.Data {
		require.Equal(t, expectedSlot+uint64(i), duty.Slot)
	}
}

func TestGetDutiesProposerFutureEpochUsesHeadStateBeforeLowestAvailableSlot(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = postState.Slot()

	headEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	epoch := headEpoch + 1
	expectedSlot := epoch * handler.beaconChainCfg.SlotsPerEpoch
	lowestAvailableSlot := expectedSlot + handler.beaconChainCfg.SlotsPerEpoch
	fcu.LowestAvailableSlotVal = &lowestAvailableSlot

	response := getProposerDutiesForEpoch(t, handler, epoch)
	require.False(t, response.Finalized)
	require.Equal(t, handler.beaconChainCfg.GetCurrentStateVersion(epoch).String(), response.Version)
	for i, duty := range response.Data {
		require.Equal(t, expectedSlot+uint64(i), duty.Slot)
	}
}

func TestGetDutiesProposerPreFuluThroughStall(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	targetEpoch := headEpoch + 3
	targetSlot := targetEpoch * cfg.SlotsPerEpoch
	expectedState, err := postState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, targetSlot))
	expectedProposers, err := expectedState.GetBeaconProposerIndices(targetEpoch)
	require.NoError(t, err)
	setDutiesClockEpoch(handler, targetEpoch)
	fcu.StallObservedVal = true
	for _, version := range []string{"v1", "v2"} {
		t.Run("open_"+version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(targetEpoch, 10)
			response := getProposerDutiesForPath(t, handler, path)
			require.Equal(t, clparams.BellatrixVersion.String(), response.Version)
			requireProposerDuties(t, response.Data, expectedState, targetSlot, expectedProposers)
		})
	}
	fcu.StallObservedVal = false
	for _, version := range []string{"v1", "v2"} {
		t.Run("closed_"+version, func(t *testing.T) {
			path := "/eth/" + version + "/validator/duties/proposer/" + strconv.FormatUint(targetEpoch, 10)
			code, body := getProposerDutiesStatus(t, handler, path)
			require.Equal(t, http.StatusServiceUnavailable, code, body)
		})
	}
}

func TestGetDutiesProposerFutureEpochBounds(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	headEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	for _, tc := range []struct {
		name       string
		clockEpoch uint64
		epoch      uint64
		code       int
		stall      bool
	}{
		{"within_seed_bound", headEpoch + 1, headEpoch + 2, http.StatusOK, false},
		{"within_clock_bound_beyond_seed_bound", headEpoch + 2, headEpoch + 3, http.StatusServiceUnavailable, false},
		{"within_clock_bound_beyond_seed_bound_with_stall", headEpoch + 2, headEpoch + 3, http.StatusOK, true},
		{"within_clock_bound_beyond_head_lookahead", headEpoch + maxEpochsLookaheadForDuties, headEpoch + maxEpochsLookaheadForDuties + 1, http.StatusServiceUnavailable, true},
		{"beyond_clock_bound", headEpoch + maxEpochsLookaheadForDuties, headEpoch + maxEpochsLookaheadForDuties + 2, http.StatusBadRequest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setDutiesClockEpoch(handler, tc.clockEpoch)
			fcu.StallObservedVal = tc.stall
			code, body := getProposerDutiesStatus(t, handler, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(tc.epoch, 10))
			require.Equal(t, tc.code, code, body)
		})
	}
}

func TestGetDutiesProposerClockBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
	}{
		{"electra", clparams.ElectraVersion},
		{"fulu", clparams.FuluVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, blocks, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			headEpoch := state.Epoch(postState)
			headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
			require.NoError(t, err)
			if tc.version == clparams.FuluVersion {
				cfg.FuluForkEpoch = headEpoch
				cfg.InitializeForkSchedule()
				stateCfg := *postState.BeaconConfig()
				stateCfg.FuluForkEpoch = headEpoch
				stateCfg.InitializeForkSchedule()
				encoded, err := postState.EncodeSSZ(nil)
				require.NoError(t, err)
				isolated := state.New(&stateCfg)
				require.NoError(t, isolated.DecodeSSZ(encoded, int(clparams.ElectraVersion)))
				postState, err = isolated.Copy()
				require.NoError(t, err)
				require.NoError(t, postState.UpgradeToFulu())
			}
			manager, ok := syncedData.(*synced_data.SyncedDataManager)
			require.True(t, ok)
			require.NoError(t, manager.OnHeadStateWithBlockRoot(postState, headRoot))

			for _, request := range []struct {
				name        string
				clockOffset uint64
				epochOffset uint64
				status      int
			}{
				{"current_epoch", 33, 33, http.StatusServiceUnavailable},
				{"clock_plus_two", 33, 35, http.StatusBadRequest},
			} {
				t.Run(request.name, func(t *testing.T) {
					setDutiesClockEpoch(handler, headEpoch+request.clockOffset)
					path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(headEpoch+request.epochOffset, 10)
					recorder := httptest.NewRecorder()
					handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
					require.Equal(t, request.status, recorder.Code, recorder.Body.String())
				})
			}
		})
	}
}

type dutyViewHooks struct {
	synced_data.SyncedData
	beforeView, afterView func()
}

func (s *dutyViewHooks) ViewHeadState(fn synced_data.ViewHeadStateFn) error {
	return s.ViewHeadStateWithIdentity(func(head *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		return fn(head)
	})
}

func (s *dutyViewHooks) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	if beforeView := s.beforeView; beforeView != nil {
		s.beforeView = nil
		beforeView()
	}
	if err := s.SyncedData.ViewHeadStateWithIdentity(fn); err != nil {
		return err
	}
	if afterView := s.afterView; afterView != nil {
		s.afterView = nil
		afterView()
	}
	return nil
}

type dutyOptimisticStore struct {
	forkchoice.ForkChoiceStorage
	head           synced_data.SyncedData
	optimisticRoot common.Hash
}

func (f dutyOptimisticStore) IsRootOptimistic(root common.Hash) bool {
	return root == f.optimisticRoot
}

func (f dutyOptimisticStore) IsHeadOptimistic() bool {
	return f.IsRootOptimistic(f.head.HeadRoot())
}

func TestDutiesUseSameHeadAsDependentRoot(t *testing.T) {
	_, _, _, _, head, h, _, manager, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	epoch := state.Epoch(head) + 2
	setDutiesClockEpoch(h, epoch-1)
	newHead, err := head.Copy()
	require.NoError(t, err)
	cfg := head.BeaconConfig()
	mixIndex := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	require.NoError(t, newHead.SetRandaoMixAt(int(mixIndex), common.Hash{1}))
	oldRoot, newRoot := common.Hash{2}, common.Hash{3}
	h.forkchoiceStore = dutyOptimisticStore{ForkChoiceStorage: h.forkchoiceStore, head: manager, optimisticRoot: oldRoot}

	for _, tc := range []struct{ name, method, body string }{
		{"attester", http.MethodPost, `["0","1","2"]`},
		{"proposer", http.MethodGet, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type response struct {
				Data          json.RawMessage `json:"data"`
				DependentRoot common.Hash     `json:"dependent_root"`
				Optimistic    *bool           `json:"execution_optimistic"`
			}
			getDuties := func() response {
				path := "/eth/v1/validator/duties/" + tc.name + "/" + strconv.FormatUint(epoch, 10)
				req := httptest.NewRequestWithContext(t.Context(), tc.method, path, strings.NewReader(tc.body))
				recorder := httptest.NewRecorder()
				h.mux.ServeHTTP(recorder, req)
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
				var body response
				require.NoError(t, json.NewDecoder(recorder.Body).Decode(&body))
				return body
			}

			require.NoError(t, manager.OnHeadStateWithBlockRoot(head, oldRoot))
			before := getDuties()
			require.Equal(t, oldRoot, before.DependentRoot)
			h.syncedData = &dutyViewHooks{SyncedData: manager, afterView: func() {
				require.NoError(t, manager.OnHeadStateWithBlockRoot(newHead, newRoot))
			}}
			during := getDuties()
			h.syncedData = manager
			after := getDuties()
			require.Equal(t, newRoot, after.DependentRoot)
			require.NotEqual(t, before.Data, after.Data)
			require.NotNil(t, before.Optimistic)
			require.True(t, *before.Optimistic)
			require.NotNil(t, after.Optimistic)
			require.False(t, *after.Optimistic)
			require.Equal(t, oldRoot, during.DependentRoot)
			require.Equal(t, string(before.Data), string(during.Data), "duties must match the head that supplied dependent_root")
			require.NotNil(t, during.Optimistic)
			require.True(t, *during.Optimistic, "execution_optimistic must match the pinned head")
		})
	}
}

func TestGetDutiesProposerUsesReplacementHeadBeforeView(t *testing.T) {
	db, _, _, _, replacement, h, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, 0)
	}))

	cfg := h.beaconChainCfg
	epoch := state.Epoch(replacement)
	epochSlot := epoch * cfg.SlotsPerEpoch
	oldHead, err := replacement.Copy()
	require.NoError(t, err)
	require.NoError(t, oldHead.SetSlot(epochSlot+cfg.SlotsPerEpoch))
	recentState, err := replacement.Copy()
	require.NoError(t, err)
	require.NoError(t, recentState.SetSlot(oldHead.Slot()-1))
	recentRoot := common.Hash{0x45}
	require.NoError(t, oldHead.SetBlockRootAt(int((oldHead.Slot()-1)%cfg.SlotsPerHistoricalRoot), recentRoot))
	fcu.StateAtBlockRootVal[recentRoot] = recentState
	require.NoError(t, manager.OnHeadStateWithBlockRoot(oldHead, common.Hash{0x44}))
	oldDuties := getProposerDutiesForEpoch(t, h, epoch)
	lowestAvailableSlot := oldHead.Slot()
	fcu.LowestAvailableSlotVal = &lowestAvailableSlot

	require.NoError(t, replacement.SetSlot(oldHead.Slot()-1))
	mixIndex := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	require.NoError(t, replacement.SetRandaoMixAt(int(mixIndex), common.Hash{0x41}))
	dependentRoot := common.Hash{0x42}
	require.NoError(t, replacement.SetBlockRootAt(int((epochSlot-1)%cfg.SlotsPerHistoricalRoot), dependentRoot))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(replacement, common.Hash{0x43}))
	expected := getProposerDutiesForEpoch(t, h, epoch)
	require.Equal(t, dependentRoot.String(), expected.DependentRoot)
	require.NotEqual(t, oldDuties.Data, expected.Data)

	require.NoError(t, manager.OnHeadStateWithBlockRoot(oldHead, common.Hash{0x44}))
	h.syncedData = &dutyViewHooks{SyncedData: manager, beforeView: func() {
		require.NoError(t, manager.OnHeadStateWithBlockRoot(replacement, common.Hash{0x43}))
	}}
	actual := getProposerDutiesForEpoch(t, h, epoch)
	require.Equal(t, expected.DependentRoot, actual.DependentRoot)
	require.Equal(t, expected.Data, actual.Data)
}

func TestGetDutiesProposerLogsAdvanceFailureAfterView(t *testing.T) {
	_, _, _, _, head, h, _, manager, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	epoch := state.Epoch(head)
	h.beaconChainCfg.FuluForkEpoch = epoch
	h.beaconChainCfg.InitializeForkSchedule()

	var released, warned, warnedAfterView atomic.Bool
	h.syncedData = &dutyViewHooks{SyncedData: manager, afterView: func() {
		released.Store(true)
	}}
	logger := log.Root()
	previous := logger.GetHandler()
	t.Cleanup(func() { logger.SetHandler(previous) })
	logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "getDutiesProposer: failed to advance state" {
			warnedAfterView.Store(released.Load())
			warned.Store(true)
		}
		return true
	}, previous))

	path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "not greater than current slot")
	require.True(t, warned.Load())
	require.True(t, warnedAfterView.Load(), "the slot advance warning must follow the head view")
}

func TestGetDependentRootUsesHeadRootForSlotsAfterHead(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	require.NoError(t, syncedData.ViewHeadStateWithIdentity(func(head *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
		headEpoch := headSlot / handler.beaconChainCfg.SlotsPerEpoch
		for _, usePreviousEpochRule := range []bool{false, true} {
			root, err := handler.getDependentRoot(head.GetBlockRootAtSlot, headRoot, headSlot, headEpoch+2, usePreviousEpochRule)
			require.NoError(t, err)
			require.Equal(t, headRoot, root)
		}
		return nil
	}))
}

func TestGetDependentRootChecksOutOfWindowSlotOnce(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	h := &ApiHandler{beaconChainCfg: &cfg}
	slot := cfg.SlotsPerEpoch - 1
	headSlot := slot + cfg.SlotsPerHistoricalRoot + 1
	head := state.New(&cfg)
	require.NoError(t, head.SetSlot(headSlot))

	var rootLookups []uint64
	_, err := h.getDependentRoot(func(slot uint64) (common.Hash, error) {
		rootLookups = append(rootLookups, slot)
		return head.GetBlockRootAtSlot(slot)
	}, common.Hash{}, headSlot, 2, true)
	require.Equal(t, http.StatusInternalServerError, beaconhttp.WrapEndpointError(err).Code)
	require.Equal(t, []uint64{slot}, rootLookups)
}

type proposerDutiesResponse struct {
	Data          []proposerDuties `json:"data"`
	Finalized     bool             `json:"finalized"`
	Optimistic    *bool            `json:"execution_optimistic"`
	DependentRoot string           `json:"dependent_root"`
	Version       string           `json:"version"`
}

func TestEpochSlotOverflows(t *testing.T) {
	require.False(t, epochSlotOverflows(0, 32))
	require.False(t, epochSlotOverflows(1000, 32))
	require.False(t, epochSlotOverflows(math.MaxUint64/32-1, 32))
	require.True(t, epochSlotOverflows(math.MaxUint64/32, 32))
	require.True(t, epochSlotOverflows(math.MaxUint64, 32))
	require.False(t, epochSlotOverflows(0, 0))
}

func TestGetDutiesProposerEpochOverflowReturnsBadRequest(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	epoch := uint64(math.MaxUint64)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(epoch, 10), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "overflows")
}

func TestGetDutiesProposerV2UsesFuluDependentRoot(t *testing.T) {
	_, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	headEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	require.Greater(t, headEpoch, uint64(1))
	targetEpoch := headEpoch
	handler.beaconChainCfg.FuluForkEpoch = headEpoch
	handler.beaconChainCfg.InitializeForkSchedule()

	stateCfg := *postState.BeaconConfig()
	stateCfg.FuluForkEpoch = headEpoch
	stateCfg.InitializeForkSchedule()
	encodedPostState, err := postState.EncodeSSZ(nil)
	require.NoError(t, err)
	isolatedPostState := state.New(&stateCfg)
	require.NoError(t, isolatedPostState.DecodeSSZ(encodedPostState, int(clparams.ElectraVersion)))

	fuluHead, err := isolatedPostState.Copy()
	require.NoError(t, err)
	require.NoError(t, fuluHead.UpgradeToFulu())
	require.Equal(t, clparams.FuluVersion, fuluHead.Version())

	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = fuluHead.Slot()
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(fuluHead, headRoot))

	v1 := getProposerDutiesForPath(t, handler, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(targetEpoch, 10))
	v2 := getProposerDutiesForPath(t, handler, "/eth/v2/validator/duties/proposer/"+strconv.FormatUint(targetEpoch, 10))
	expectedV2Root, err := fuluHead.GetBlockRootAtSlot((targetEpoch-1)*handler.beaconChainCfg.SlotsPerEpoch - 1)
	require.NoError(t, err)

	require.NotEqual(t, v1.DependentRoot, v2.DependentRoot)
	require.Equal(t, expectedV2Root.String(), v2.DependentRoot)
	require.Equal(t, v1.Data, v2.Data)
}

func TestGetDutiesProposerV2UsesPreviousEpochDependentRootBeforeFulu(t *testing.T) {
	_, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	spe := handler.beaconChainCfg.SlotsPerEpoch
	headEpoch := postState.Slot() / spe
	require.Greater(t, headEpoch, uint64(1))
	require.Less(t, handler.beaconChainCfg.GetCurrentStateVersion(headEpoch), clparams.FuluVersion)

	head, err := postState.Copy()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = head.Slot()
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))

	v1 := getProposerDutiesForPath(t, handler, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(headEpoch, 10))
	v2 := getProposerDutiesForPath(t, handler, "/eth/v2/validator/duties/proposer/"+strconv.FormatUint(headEpoch, 10))
	expectedV1Root, err := head.GetBlockRootAtSlot(headEpoch*spe - 1)
	require.NoError(t, err)
	expectedV2Root, err := head.GetBlockRootAtSlot((headEpoch-1)*spe - 1)
	require.NoError(t, err)
	require.NotEqual(t, expectedV1Root, expectedV2Root)

	require.Equal(t, expectedV1Root.String(), v1.DependentRoot)
	require.Equal(t, expectedV2Root.String(), v2.DependentRoot)
	require.Equal(t, v1.Data, v2.Data)
}

func TestHistoricalDutiesDependentRootRule(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = postState.Slot()
	epoch := uint64(4)
	lowestAvailableSlot := epoch*handler.beaconChainCfg.SlotsPerEpoch + 1
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: epoch, Root: headRoot}
	fcu.FinalizedSlotVal = (epoch+1)*handler.beaconChainCfg.SlotsPerEpoch - 1
	fcu.LowestAvailableSlotVal = &lowestAvailableSlot

	var proposerRoot, attesterRoot common.Hash
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var view *snapshotsync.CaplinStateView
		if handler.caplinStateSnapshots != nil {
			view = handler.caplinStateSnapshots.View()
			defer view.Close()
		}
		stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, view)
		if proposerRoot, err = handler.getHistoricalDependentRoot(tx, stateGetter, epoch, false); err != nil {
			return err
		}
		attesterRoot, err = handler.getHistoricalDependentRoot(tx, stateGetter, epoch, true)
		return err
	}))
	require.NotEqual(t, proposerRoot, attesterRoot)

	v1 := getProposerDutiesForPath(t, handler, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(epoch, 10))
	v2 := getProposerDutiesForPath(t, handler, "/eth/v2/validator/duties/proposer/"+strconv.FormatUint(epoch, 10))
	require.True(t, v1.Finalized)
	require.Equal(t, proposerRoot.String(), v1.DependentRoot)
	require.Equal(t, attesterRoot.String(), v2.DependentRoot)
	require.Equal(t, v1.Data, v2.Data)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/attester/"+strconv.FormatUint(epoch, 10), strings.NewReader(`["0"]`))
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var attester struct {
		DependentRoot common.Hash `json:"dependent_root"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&attester))
	require.Equal(t, attesterRoot, attester.DependentRoot)
}

func TestComputeDependentRootSlotNoUnderflow(t *testing.T) {
	slotsPerEpoch := uint64(32)
	tests := []struct {
		name                 string
		epoch                uint64
		usePreviousEpochRule bool
		wantSlot             uint64
	}{
		{"proposer_epoch0", 0, false, 0},
		{"attester_epoch0", 0, true, 0},
		{"attester_epoch1", 1, true, 0},
		{"proposer_epoch1", 1, false, 31},
		{"attester_epoch2", 2, true, 31},
		{"proposer_epoch2", 2, false, 63},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			slot := computeDependentRootSlot(tc.epoch, slotsPerEpoch, tc.usePreviousEpochRule)
			require.Equal(t, tc.wantSlot, slot)
		})
	}
}

func TestGetAttesterDutiesEpochOverflowReturnsBadRequest(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	epoch := uint64(math.MaxUint64)
	body := strings.NewReader(`["0"]`)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/attester/"+strconv.FormatUint(epoch, 10), body)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "overflows")
}

func TestPostPtcDutiesEpochOverflowReturnsBadRequest(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	epoch := uint64(math.MaxUint64)
	body := strings.NewReader(`["0"]`)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/ptc/"+strconv.FormatUint(epoch, 10), body)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "overflows")
}

func TestProposerStallAfterLastValidatorExit(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	var lastExit uint64
	for i := range head.ValidatorLength() {
		require.NoError(t, head.InitiateValidatorExit(uint64(i)))
		exitEpoch, err := head.ValidatorExitEpoch(i)
		require.NoError(t, err)
		lastExit = max(lastExit, exitEpoch)
	}
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, (lastExit-3)*head.BeaconConfig().SlotsPerEpoch))
	proposer, err := head.GetBeaconProposerIndex()
	require.NoError(t, err)
	require.True(t, head.ValidatorSet().Get(int(proposer)).Active(state.Epoch(head)))
	parentRoot, err := head.BlockRoot()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessBlockHeader(head, head.Slot(), proposer, parentRoot, [32]byte{}))
	require.Empty(t, head.GetActiveValidatorsIndices(lastExit))
	require.NoError(t, manager.OnHeadState(head))
	selectCurrentHead(manager)
	fcu.StallObservedVal = true
	setDutiesClockEpoch(handler, lastExit)

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			code, body := getProposerDutiesStatus(t, handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(lastExit, 10))
			require.Equal(t, http.StatusServiceUnavailable, code, body)
		})
	}
}

func TestProposerStallAfterLastValidatorExitAcrossSyncCommitteeRollover(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.EpochsPerSyncCommitteePeriod = 8 // a short period puts the rollover a few epochs after the fixture head
	rolloverEpoch := (state.Epoch(postState)/cfg.EpochsPerSyncCommitteePeriod + 2) * cfg.EpochsPerSyncCommitteePeriod
	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(head, (rolloverEpoch-1-cfg.MaxSeedLookahead)*cfg.SlotsPerEpoch))
	for i := range head.ValidatorLength() {
		require.NoError(t, head.SetExitEpochForValidatorAtIndex(i, rolloverEpoch))
	}
	require.Empty(t, head.GetActiveValidatorsIndices(rolloverEpoch))
	proposer, err := head.GetBeaconProposerIndex()
	require.NoError(t, err)
	require.True(t, head.ValidatorSet().Get(int(proposer)).Active(state.Epoch(head)))
	parentRoot, err := head.BlockRoot()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessBlockHeader(head, head.Slot(), proposer, parentRoot, [32]byte{}))
	require.NoError(t, manager.OnHeadState(head))
	selectCurrentHead(manager)
	fcu.StallObservedVal = true
	setDutiesClockEpoch(handler, rolloverEpoch)

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			code, body := getProposerDutiesStatus(t, handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(rolloverEpoch, 10))
			require.Equal(t, http.StatusServiceUnavailable, code, body)
		})
	}
}

// Computing the proposers of an epoch without active validators fails, so neither the upgrade
// to Fulu nor the lookahead update can reach one. A Fulu head sets every exit only after its
// lookahead was filled. In the upgrade case the head is still Electra and has no lookahead when
// the exits are set.
func TestProposerFuluLookaheadWithoutActiveValidators(t *testing.T) {
	for _, tc := range []struct {
		name    string
		upgrade bool
		offset  uint64 // requested epoch past the head, beyond MinSeedLookahead
		exit    uint64 // exit epoch past the head, beyond MinSeedLookahead
	}{
		{"cached lookahead", false, 0, 0},
		{"advanced state", false, 2, 0},
		{"upgrade to Fulu", true, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			headEpoch := state.Epoch(postState)
			targetEpoch := headEpoch + cfg.MinSeedLookahead + tc.offset
			exitEpoch := headEpoch + cfg.MinSeedLookahead + tc.exit
			cfg.FuluForkEpoch = headEpoch
			if tc.upgrade {
				cfg.FuluForkEpoch = targetEpoch
			}
			cfg.InitializeForkSchedule()
			head, err := handler.copyHeadStateForDuties(postState)
			require.NoError(t, err)
			if !tc.upgrade {
				require.NoError(t, head.UpgradeToFulu())
			}
			for i := range head.ValidatorLength() {
				require.NoError(t, head.SetExitEpochForValidatorAtIndex(i, exitEpoch))
			}
			// Drop the active sets the upgrade cached before the exits.
			head, err = head.Copy()
			require.NoError(t, err)
			require.NotEmpty(t, head.GetActiveValidatorsIndices(exitEpoch-1))
			require.Empty(t, head.GetActiveValidatorsIndices(targetEpoch))
			require.NoError(t, manager.OnHeadState(head))
			selectCurrentHead(manager)
			fcu.StallObservedVal = true
			setDutiesClockEpoch(handler, targetEpoch)

			if targetEpoch > headEpoch+cfg.MinSeedLookahead {
				advanced, err := head.Copy()
				require.NoError(t, err)
				require.ErrorIs(t, transition.DefaultMachine.ProcessSlots(advanced, targetEpoch*cfg.SlotsPerEpoch), shuffling.ErrEmptyProposerIndices)
			}

			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					code, body := getProposerDutiesStatus(t, handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(targetEpoch, 10))
					require.Equal(t, http.StatusServiceUnavailable, code, body)
				})
			}
		})
	}
}

func TestProposerGloasLookaheadWithoutActiveValidators(t *testing.T) {
	for _, tc := range []struct {
		name       string
		upgrade    bool
		transition error
	}{
		{"on Gloas", false, shuffling.ErrNoUnslashedProposers},
		{"Fulu lookahead before Gloas", true, shuffling.ErrEmptyProposerIndices},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			headEpoch := state.Epoch(postState)
			targetEpoch := headEpoch + cfg.MinSeedLookahead + 2
			cfg.FuluForkEpoch = headEpoch
			cfg.GloasForkEpoch = headEpoch
			if tc.upgrade {
				cfg.GloasForkEpoch = targetEpoch
			}
			cfg.InitializeForkSchedule()
			head, err := handler.copyHeadStateForDuties(postState)
			require.NoError(t, err)
			require.NoError(t, head.UpgradeToFulu())
			if !tc.upgrade {
				require.NoError(t, head.UpgradeToGloas())
			}
			for i := range head.ValidatorLength() {
				require.NoError(t, head.SetExitEpochForValidatorAtIndex(i, targetEpoch))
			}
			require.NotEmpty(t, head.GetActiveValidatorsIndices(targetEpoch-1))
			require.Empty(t, head.GetActiveValidatorsIndices(targetEpoch))
			require.NoError(t, manager.OnHeadState(head))
			selectCurrentHead(manager)
			fcu.StallObservedVal = true
			setDutiesClockEpoch(handler, targetEpoch)

			advanced, err := head.Copy()
			require.NoError(t, err)
			require.ErrorIs(t, transition.DefaultMachine.ProcessSlots(advanced, targetEpoch*cfg.SlotsPerEpoch), tc.transition)

			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					code, body := getProposerDutiesStatus(t, handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(targetEpoch, 10))
					require.Equal(t, http.StatusServiceUnavailable, code, body)
				})
			}
		})
	}
}

func TestProposerGloasSyncCommitteeRolloverWithoutActiveValidators(t *testing.T) {
	_, _, _, _, postState, handler, _, manager, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	rolloverEpoch := headEpoch + 1
	targetEpoch := headEpoch + cfg.MinSeedLookahead + 2
	cfg.EpochsPerSyncCommitteePeriod = 1
	cfg.FuluForkEpoch = headEpoch
	cfg.GloasForkEpoch = headEpoch
	cfg.InitializeForkSchedule()

	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.NoError(t, head.UpgradeToFulu())
	require.NoError(t, head.UpgradeToGloas())
	require.Equal(t, clparams.GloasVersion, head.Version())
	for i := range head.ValidatorLength() {
		require.NoError(t, head.SetExitEpochForValidatorAtIndex(i, rolloverEpoch))
	}
	cleanHead, err := head.Copy()
	require.NoError(t, err)
	require.NotEmpty(t, cleanHead.GetActiveValidatorsIndices(headEpoch))
	require.Empty(t, cleanHead.GetActiveValidatorsIndices(rolloverEpoch))
	require.NoError(t, manager.OnHeadState(head))
	selectCurrentHead(manager)
	fcu.StallObservedVal = true
	setDutiesClockEpoch(handler, targetEpoch)

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			code, body := getProposerDutiesStatus(t, handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(targetEpoch, 10))
			require.Equal(t, http.StatusServiceUnavailable, code, body)
		})
	}

	advanced, err := head.Copy()
	require.NoError(t, err)
	err = transition.DefaultMachine.ProcessSlots(advanced, targetEpoch*cfg.SlotsPerEpoch)
	require.ErrorContains(t, err, "cannot compute next sync committee")
	require.ErrorIs(t, err, state.ErrNoActiveValidators)
}

func getProposerDutiesForEpoch(t *testing.T, handler *ApiHandler, epoch uint64) proposerDutiesResponse {
	t.Helper()

	return getProposerDutiesForPath(t, handler, "/eth/v1/validator/duties/proposer/"+strconv.FormatUint(epoch, 10))
}

func getProposerDutiesStatus(t *testing.T, handler *ApiHandler, path string) (int, string) {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String()
}

func getProposerDutiesForPath(t *testing.T, handler *ApiHandler, path string) proposerDutiesResponse {
	t.Helper()

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var body proposerDutiesResponse
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&body))
	require.NotEmpty(t, body.Data)
	return body
}

func TestHistoricalFuluLookaheadCoveredWithoutValidatorReplay(t *testing.T) {
	db, _, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	const slot = uint64(96)
	fcu.FinalizedSlotVal = 127
	var archivedState *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		archivedState, err = handler.stateReader.ReadHistoricalState(t.Context(), tx, slot)
		return err
	}))
	require.NotNil(t, archivedState)
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 2, 2, 2, 2
	cfg.InitializeForkSchedule()
	archivedState.SetVersion(clparams.FuluVersion)
	require.NoError(t, archivedState.UpgradeToFulu())
	expected := firstEpochProposers(archivedState)
	var encoded bytes.Buffer
	require.NoError(t, state_accessors.EpochDataFromBeaconState(archivedState).Serialize(&encoded))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), encoded.Bytes()); err != nil {
			return err
		}
		for _, rootSlot := range []uint64{63, 95, 96} {
			if err := beacon_indicies.MarkRootCanonical(tx, rootSlot, common.Hash{1}); err != nil {
				return err
			}
		}
		return state_accessors.SetStateProcessingProgress(tx, 95)
	}))
	dirs := datadir.New(t.TempDir())
	types := snapshotsync.MakeCaplinStateSnapshotsTypes(db, cfg)
	types.KeyValueGetters = map[string]snapshotsync.KeyValueGetter{kv.EpochData: types.KeyValueGetters[kv.EpochData]}
	snapshots := dumpDutiesSnapshots(t, dirs, types, 1000, 1000, log.New())
	handler.caplinStateSnapshots = snapshots
	view := snapshots.View()
	_, covered := view.VisibleSegment(slot, kv.EpochData)
	view.Close()
	require.True(t, covered)
	// The lookahead answers the epoch without waiting for the validator table replay.
	table := state_accessors.NewStaticValidatorTable()
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, nil, table, preState, snapshots, handler.syncedData)
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			response := getProposerDutiesForPath(t, handler, "/eth/"+version+"/validator/duties/proposer/3")
			requireProposerDuties(t, response.Data, archivedState, slot, expected)
		})
	}
}

type proposerGateSelectedHeadStore struct {
	forkchoice.ForkChoiceStorage
	onStallObserved func()
}

func (s *proposerGateSelectedHeadStore) StallObserved(slot uint64) bool {
	s.onStallObserved()
	return s.ForkChoiceStorage.StallObserved(slot)
}

func TestProposerGateReadsTheSelectedHeadAfterTheStallSignal(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	fcu.StallObservedVal = true
	epoch := state.Epoch(postState) + 3
	setDutiesClockEpoch(handler, epoch)
	handler.forkchoiceStore = &proposerGateSelectedHeadStore{fcu, func() {
		manager.OnSelectedHead(common.Hash{0xaa}, postState.Slot())
	}}
	path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(epoch, 10)
	code, body := getProposerDutiesStatus(t, handler, path)
	require.Equal(t, http.StatusServiceUnavailable, code, body)
}

func TestGetDutiesProposerStallAdvanceIsCachedPerHeadRootAndEpoch(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	targetEpoch := state.Epoch(postState) + 3
	setDutiesClockEpoch(handler, targetEpoch)
	fcu.StallObservedVal = true
	path := "/eth/v1/validator/duties/proposer/" + strconv.FormatUint(targetEpoch, 10)
	headRoot := manager.HeadRoot()
	key := stallDutiesKey{headRoot: headRoot, epoch: targetEpoch}
	require.Zero(t, handler.stallProposerDuties.Len())

	first := getProposerDutiesForPath(t, handler, path)
	require.Equal(t, 1, handler.stallProposerDuties.Len())
	cached, ok := handler.stallProposerDuties.Get(key)
	require.True(t, ok)
	require.Equal(t, first.Data, cached)

	poisoned := slices.Clone(cached)
	poisoned[0].ValidatorIndex = 1<<40 + 7
	handler.stallProposerDuties.Add(key, poisoned)
	second := getProposerDutiesForPath(t, handler, path)
	require.Equal(t, poisoned[0].ValidatorIndex, second.Data[0].ValidatorIndex, "a repeated request must read the cache instead of advancing the state")

	otherRoot := common.Hash{0xbb}
	require.NoError(t, manager.OnHeadStateWithBlockRoot(postState, otherRoot))
	manager.OnSelectedHead(otherRoot, postState.Slot())
	third := getProposerDutiesForPath(t, handler, path)
	require.Equal(t, cached, third.Data, "a new head root must advance the state again")
	require.Equal(t, 2, handler.stallProposerDuties.Len())
}
