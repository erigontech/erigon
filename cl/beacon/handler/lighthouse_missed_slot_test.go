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
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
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
}

// The fork choice branch also reads the end of the previous epoch, so the error has to name the epoch that is empty.
func TestLighthouseValidatorInclusionNamesEmptyPreviousEpoch(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), true)
	fcu.LowestAvailableSlotVal = new(uint64(0))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot := uint64(96); slot < 128; slot++ {
			if err := tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(slot)); err != nil {
				return err
			}
		}
		return nil
	}))
	for _, path := range []string{"global", "3"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+path, nil))
		require.Equal(t, http.StatusNotFound, rec.Code, path)
		require.Contains(t, rec.Body.String(), "no block found for epoch 3", path)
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
			}
			// The slashed validator voted for the previous target. In this chain no vote has another flag.
			want.PreviousEpochTargetAttestingGwei -= preState.ValidatorSet().Get(slashed).EffectiveBalance()
			require.Equal(t, want, getGlobal())
		})
	}
}

type votedForkChoice struct {
	*mock_services.ForkChoiceStorageMock
	validators *solid.ValidatorSet
	votes      *solid.ParticipationBitList
}

func (f *votedForkChoice) TotalActiveBalance(common.Hash) (uint64, bool) {
	return 96, true
}

func (f *votedForkChoice) GetValidatorSet(common.Hash) (*solid.ValidatorSet, error) {
	return f.validators, nil
}

func (f *votedForkChoice) GetCurrentParticipationIndicies(common.Hash) (*solid.ParticipationBitList, error) {
	return f.votes, nil
}

func (f *votedForkChoice) GetPreviousParticipationIndicies(common.Hash) (*solid.ParticipationBitList, error) {
	return f.votes, nil
}

func TestLighthouseValidatorInclusionGlobalExcludesSlashedVotes(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), false)
	fcu.LowestAvailableSlotVal = new(uint64)
	store := &votedForkChoice{fcu, solid.NewValidatorSet(2), solid.NewParticipationBitList(2, 2)}
	for i, balance := range []uint64{32, 64} {
		validator := solid.NewValidator()
		validator.SetEffectiveBalance(balance)
		validator.SetSlashed(balance == 64)
		store.validators.Append(validator)
		store.votes.Set(i, 1<<handler.beaconChainCfg.TimelyTargetFlagIndex|1<<handler.beaconChainCfg.TimelyHeadFlagIndex)
	}
	handler.forkchoiceStore = store

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/global", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body)
	require.JSONEq(t, `{"data":{
		"current_epoch_active_gwei":96,
		"previous_epoch_active_gwei":96,
		"current_epoch_target_attesting_gwei":32,
		"previous_epoch_target_attesting_gwei":32,
		"previous_epoch_head_attesting_gwei":32
	}}`, rec.Body.String())
}
