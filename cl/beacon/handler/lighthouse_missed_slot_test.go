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
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// The only block of epoch 259 is at its third slot, so the first and the last slot were missed.
func TestLighthouseValidatorInclusionOfEpochWithMissedSlots(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	require.EqualValues(t, 259*32+2, blocks[len(blocks)-1].Block.Slot)
	fcu.LowestAvailableSlotVal = new(uint64(math.MaxUint64))
	get := func(path string, data any) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/259/"+path, nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body)
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &struct {
			Data any `json:"data"`
		}{data}))
	}
	voted := func(participation *solid.ParticipationBitList, idx int, flag uint8) bool {
		return participation.Get(idx)&(1<<flag) != 0
	}
	target, head := handler.beaconChainCfg.TimelyTargetFlagIndex, handler.beaconChainCfg.TimelyHeadFlagIndex
	// The votes in the starting state are not in any block, so take the participation from the blocks.
	var current, previous *solid.ParticipationBitList
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		current, previous, err = handler.stateReader.ReadParticipations(tx, tx.GetOne, 259*32+2)
		return err
	}))

	var want LighthouseValidatorInclusionGlobal
	for i, validator := range postState.ValidatorSet().All(0, postState.ValidatorLength()) {
		balance := validator.EffectiveBalance()
		if validator.Active(259) {
			want.CurrentEpochActiveGwei += balance
		}
		if validator.Slashed() {
			continue
		}
		if voted(current, i, target) {
			want.CurrentEpochTargetAttestingGwei += balance
		}
		if voted(previous, i, target) {
			want.PreviousEpochTargetAttestingGwei += balance
		}
		if voted(previous, i, head) {
			want.PreviousEpochHeadAttestingGwei += balance
		}
	}
	var global LighthouseValidatorInclusionGlobal
	get("global", &global)
	require.NotZero(t, global.PreviousEpochActiveGwei)
	want.PreviousEpochActiveGwei = global.PreviousEpochActiveGwei
	require.NotZero(t, global.PreviousEpochTargetAttestingGwei)
	require.Equal(t, want, global)

	voter := 0
	for !voted(previous, voter, target) {
		voter++
	}
	var local LighthouseValidatorInclusion
	get(strconv.Itoa(voter), &local)
	require.True(t, local.IsPreviousEpochTargetAttester)
	require.True(t, local.IsActiveUnslashedInCurrentEpoch)
}

func TestLighthouseValidatorInclusionOfEpochWithoutBlocks(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	// Remove the only block of epoch 259.
	key := base_encoding.Encode64ToBytes4(blocks[len(blocks)-1].Block.Slot)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Delete(kv.SlotData, key); err != nil {
			return err
		}
		return tx.Delete(kv.CanonicalBlockRoots, key)
	}))
	for source, lowestAvailableSlot := range map[string]uint64{"historical states": math.MaxUint64, "fork choice": 0} {
		fcu.LowestAvailableSlotVal = &lowestAvailableSlot
		for _, path := range []string{"global", "3"} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/259/"+path, nil))
			require.Equal(t, http.StatusNotFound, rec.Code, "%s: %s", source, path)
			require.Contains(t, rec.Body.String(), "no block found for epoch 259", "%s: %s", source, path)
		}
	}
	// The fork choice branch also reads the previous epoch. Epoch 258 has blocks and epoch 257 has none.
	fcu.LowestAvailableSlotVal = new(uint64(0))
	for _, path := range []string{"global", "3"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/258/"+path, nil))
		require.Equal(t, http.StatusNotFound, rec.Code, path)
		require.Contains(t, rec.Body.String(), "no block found for epoch 257", path)
	}
}

// Epoch 4 has a block in every slot of the test chain, so its last slot is 159.
func TestLighthouseValidatorInclusionReadsEndOfEpoch(t *testing.T) {
	const slashed, slashedAt = 3, 138
	for _, test := range []struct {
		name   string
		missed bool
	}{{"last slot has a block", false}, {"last slot missed", true}} {
		t.Run(test.name, func(t *testing.T) {
			db, _, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), true)
			fcu.LowestAvailableSlotVal = new(uint64(math.MaxUint64))
			if test.missed {
				key := base_encoding.Encode64ToBytes4(159)
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					if err := tx.Delete(kv.SlotData, key); err != nil {
						return err
					}
					return tx.Delete(kv.CanonicalBlockRoots, key)
				}))
			}
			getGlobal := func() LighthouseValidatorInclusionGlobal {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/global", nil))
				require.Equal(t, http.StatusOK, rec.Code, rec.Body)
				var response struct {
					Data LighthouseValidatorInclusionGlobal `json:"data"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
				return response.Data
			}
			want := getGlobal()
			handler.lighthouseInclusionCache.Clear()

			table := loadHistoricalDutiesTable(t, db, true, false)
			table.ForEach(func(idx uint64, validator *state_accessors.StaticValidator) bool {
				if idx == slashed {
					validator.AddSlashed(slashedAt, true)
				}
				return idx < slashed
			})
			handler.stateReader = historical_states_reader.NewHistoricalStatesReader(handler.beaconChainCfg, handler.blockReader, table, preState, nil, handler.syncedData)

			for idx, wantSlashed := range map[int]bool{slashed: true, slashed + 1: false} {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+strconv.Itoa(idx), nil))
				require.Equal(t, http.StatusOK, rec.Code, rec.Body)
				var response struct {
					Data LighthouseValidatorInclusion `json:"data"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
				require.Equal(t, wantSlashed, response.Data.IsSlashed)
				require.Equal(t, !wantSlashed, response.Data.IsActiveUnslashedInCurrentEpoch)
				require.Equal(t, !wantSlashed, response.Data.IsPreviousEpochTargetAttester)
			}
			// The slashed validator voted for the previous target. In this chain no vote has another flag.
			want.PreviousEpochTargetAttestingGwei -= preState.ValidatorSet().Get(slashed).EffectiveBalance()
			require.Equal(t, want, getGlobal())
		})
	}
}

func TestLighthouseValidatorInclusionExcludesSlashedVotes(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), false)
	fcu.LowestAvailableSlotVal = new(uint64)
	store := &participationForkChoice{fcu, solid.NewValidatorSet(3), solid.NewParticipationBitList(3, 3), solid.NewParticipationBitList(3, 3)}
	votes := byte(1<<handler.beaconChainCfg.TimelyTargetFlagIndex | 1<<handler.beaconChainCfg.TimelyHeadFlagIndex)
	for i, test := range []struct {
		balance           uint64
		slashed           bool
		current, previous byte
	}{{32, false, votes, votes}, {64, true, votes, votes}, {128, false, 0, votes}} {
		validator := solid.NewValidator()
		validator.SetEffectiveBalance(test.balance)
		validator.SetExitEpoch(math.MaxUint64)
		validator.SetSlashed(test.slashed)
		store.validators.Append(validator)
		store.current.Set(i, test.current)
		store.previous.Set(i, test.previous)
	}
	handler.forkchoiceStore = store

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/global", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body)
	require.JSONEq(t, `{"data":{
		"current_epoch_active_gwei":224,
		"previous_epoch_active_gwei":224,
		"current_epoch_target_attesting_gwei":32,
		"previous_epoch_target_attesting_gwei":160,
		"previous_epoch_head_attesting_gwei":160
	}}`, rec.Body.String())

	for idx, want := range []LighthouseValidatorInclusion{
		{
			IsActiveUnslashedInCurrentEpoch: true, IsActiveUnslashedInPreviousEpoch: true, CurrentEpochEffectiveBalanceGwei: 32,
			IsCurrentEpochTargetAttester: true, IsPreviousEpochTargetAttester: true, IsPreviousEpochHeadAttester: true,
		},
		{IsSlashed: true, CurrentEpochEffectiveBalanceGwei: 64},
		{
			IsActiveUnslashedInCurrentEpoch: true, IsActiveUnslashedInPreviousEpoch: true, CurrentEpochEffectiveBalanceGwei: 128,
			IsPreviousEpochTargetAttester: true, IsPreviousEpochHeadAttester: true,
		},
	} {
		want.IsWithdrawableInCurrentEpoch = true // the withdrawable epoch of the test validators is 0
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+strconv.Itoa(idx), nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body)
		var response struct {
			Data LighthouseValidatorInclusion `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
		require.Equal(t, want, response.Data, idx)
	}
}

func TestLighthouseValidatorInclusionReportsSlashedVotesInPhase0(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	handler := &ApiHandler{beaconChainCfg: &cfg}
	validators := solid.NewValidatorSet(1)
	validator := solid.NewValidator()
	validator.SetExitEpoch(math.MaxUint64)
	validator.SetSlashed(true)
	validators.Append(validator)
	votes := solid.ParticipationBitListFromBytes([]byte{1<<cfg.TimelyTargetFlagIndex | 1<<cfg.TimelyHeadFlagIndex}, 1)
	for epoch, want := range map[uint64]bool{cfg.AltairForkEpoch - 1: true, cfg.AltairForkEpoch: false} {
		inclusion, err := handler.computeLighthouseValidatorInclusion(0, epoch-1, epoch, validators, votes, votes)
		require.NoError(t, err)
		require.True(t, inclusion.IsSlashed)
		require.False(t, inclusion.IsActiveUnslashedInCurrentEpoch)
		require.False(t, inclusion.IsActiveUnslashedInPreviousEpoch)
		require.Equal(t, want, inclusion.IsCurrentEpochTargetAttester, epoch)
		require.Equal(t, want, inclusion.IsPreviousEpochTargetAttester, epoch)
		require.Equal(t, want, inclusion.IsPreviousEpochHeadAttester, epoch)
	}
}
