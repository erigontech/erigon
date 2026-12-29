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
	fcu.LowestAvailableSlotVal = new(uint64(math.MaxUint64))
	// Remove the only block of epoch 259.
	key := base_encoding.Encode64ToBytes4(blocks[len(blocks)-1].Block.Slot)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Delete(kv.SlotData, key); err != nil {
			return err
		}
		return tx.Delete(kv.CanonicalBlockRoots, key)
	}))
	for _, path := range []string{"global", "3"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/259/"+path, nil))
		require.Equal(t, http.StatusNotFound, rec.Code, path)
		require.Contains(t, rec.Body.String(), "no block found for this epoch", path)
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
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/global", nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body)
		})
	}
}
