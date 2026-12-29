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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type participationForkChoice struct {
	*mock_services.ForkChoiceStorageMock
	validators        *solid.ValidatorSet
	current, previous *solid.ParticipationBitList
}

func (f *participationForkChoice) TotalActiveBalance(common.Hash) (uint64, bool) {
	return 224, true
}

// GetStateAtBlockRoot returns no state without validators, and a phase0 state without participation lists.
func (f *participationForkChoice) GetStateAtBlockRoot(common.Hash) (*state.CachingBeaconState, error) {
	if f.validators == nil {
		return nil, nil
	}
	st := state.New(&clparams.MainnetBeaconConfig)
	st.SetValidatorSet(f.validators)
	if f.current != nil {
		st.SetVersion(clparams.BellatrixVersion)
		st.SetCurrentEpochParticipation(f.current)
		st.SetPreviousEpochParticipation(f.previous)
	}
	return st, nil
}

func TestLighthouseValidatorInclusionGlobalCachesOnlyHistoricalStates(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	store := &participationForkChoice{ForkChoiceStorageMock: fcu, validators: solid.NewValidatorSet(1), previous: solid.NewParticipationBitList(1, 1)}
	validator := solid.NewValidator()
	validator.SetEffectiveBalance(32)
	store.validators.Append(validator)
	handler.forkchoiceStore = store
	get := func() (inclusion LighthouseValidatorInclusionGlobal) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/global", nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body)
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &struct {
			Data *LighthouseValidatorInclusionGlobal `json:"data"`
		}{&inclusion}))
		return inclusion
	}

	fcu.LowestAvailableSlotVal = new(uint64)
	store.current = solid.NewParticipationBitList(1, 1)
	require.Zero(t, get().CurrentEpochTargetAttestingGwei)
	store.current.Set(0, 1<<handler.beaconChainCfg.TimelyTargetFlagIndex)
	require.EqualValues(t, 32, get().CurrentEpochTargetAttestingGwei)

	fcu.LowestAvailableSlotVal = new(uint64(math.MaxUint64))
	historical := get()
	require.EqualValues(t, 8192000000000, historical.CurrentEpochActiveGwei)
	fcu.LowestAvailableSlotVal = new(uint64)
	require.Equal(t, historical, get(), "the historical answer must come from the cache")
}
