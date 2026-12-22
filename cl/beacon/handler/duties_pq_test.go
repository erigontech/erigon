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
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// xmssPubkey is the XMSS key of validator i in pqDutiesState.
func xmssPubkey(i int) common.Bytes40 {
	return common.Bytes40{byte(i + 1), 0xaa}
}

// pqDutiesState is a PQ head state at slot 0 with 256 validators (8 per committee, one committee per slot) and the
// aggregation committees of epochs 0 and 1.
func pqDutiesState(t *testing.T) *state.CachingBeaconState {
	t.Helper()
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: pqForkVersion, CurrentVersion: pqForkVersion})
	for i := range 256 {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(state.PadXMSSPubkey(xmssPubkey(i)))
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, cfg.MaxEffectiveBalance))
		s.AddCurrentEpochParticipationFlags(0)
		s.AddPreviousEpochParticipationFlags(0)
	}
	window := solid.NewAggregationCommitteeWindow(int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{}}})
	}
	for slot := range 2 * cfg.SlotsPerEpoch {
		committees, err := s.ComputeAggregationCommittees(slot)
		require.NoError(t, err)
		window.Set(int(cfg.SlotsPerEpoch+slot), committees)
	}
	s.SetAggregationCommitteeWindow(window)
	return s
}

func setupPQDutiesHandler(t *testing.T) (*ApiHandler, *state.CachingBeaconState) {
	t.Helper()
	_, _, _, _, _, h, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	h.beaconChainCfg = pqConfig()
	s := pqDutiesState(t)
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadStateWithBlockRoot(s, common.Hash{0x43}))
	setDutiesClockEpoch(h, 0)
	return h, s
}

func postDuties(t *testing.T, h *ApiHandler, path, body string) []byte {
	t.Helper()
	method := http.MethodPost
	if body == "" {
		method = http.MethodGet
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	return recorder.Body.Bytes()
}

// At PQ the validator client knows its validators by the 32-byte XMSS key, so the API takes it as a validator id.
func TestValidatorIdIsTheXMSSPubkeyAtPQ(t *testing.T) {
	h, _ := setupPQDutiesHandler(t)
	id := xmssPubkey(7).String()

	index, err := parseQueryValidatorIndex(h.syncedData, id)
	require.NoError(t, err)
	require.Equal(t, uint64(7), index)

	padded := state.PadXMSSPubkey(xmssPubkey(7))
	index, err = parseQueryValidatorIndex(h.syncedData, padded.String())
	require.NoError(t, err)
	require.Equal(t, uint64(7), index)

	filter, err := parseValidatorIdentityFilter([]string{id})
	require.NoError(t, err)
	require.Contains(t, filter.pubkeys, padded)
}

// requireAttesterDutiesAtPQ asks for the attester duties of every validator at epoch and checks the 32-byte keys and
// the aggregators against the aggregation committees of want.
func requireAttesterDutiesAtPQ(t *testing.T, h *ApiHandler, epoch uint64, want *state.CachingBeaconState) {
	t.Helper()
	var attester struct {
		Data []struct {
			Pubkey             string `json:"pubkey"`
			ValidatorIndex     uint64 `json:"validator_index,string"`
			Slot               uint64 `json:"slot,string"`
			CommitteeIndex     uint64 `json:"committee_index,string"`
			IsAggregator       *bool  `json:"is_aggregator"`
			AggregatorPosition string `json:"aggregator_position"`
		} `json:"data"`
	}
	ids := make([]string, 256)
	for i := range ids {
		ids[i] = strconv.Itoa(i)
	}
	body, err := json.Marshal(ids)
	require.NoError(t, err)
	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
	require.NoError(t, json.Unmarshal(postDuties(t, h, path, string(body)), &attester))
	require.Len(t, attester.Data, 256)
	aggregators := 0
	for _, duty := range attester.Data {
		require.Equal(t, xmssPubkey(int(duty.ValidatorIndex)).String(), duty.Pubkey)
		committee, err := state.GetAggregationCommittee(want, duty.Slot, duty.CommitteeIndex)
		require.NoError(t, err)
		position := slices.Index(committee, duty.ValidatorIndex)
		require.NotNil(t, duty.IsAggregator)
		require.Equal(t, position >= 0, *duty.IsAggregator, "validator %d", duty.ValidatorIndex)
		if position >= 0 {
			aggregators++
			require.Equal(t, strconv.Itoa(position), duty.AggregatorPosition)
		} else {
			require.Empty(t, duty.AggregatorPosition)
		}
	}
	require.Equal(t, 32*clparams.AggregatorsPerCommittee, aggregators)
}

// The aggregation committees of the epoch after next are not in the head state window yet: they come from a copy of
// the head state advanced to the next epoch, as the epoch transition will compute them.
func TestAttesterDutiesTwoEpochsAheadOfTheHeadAtPQ(t *testing.T) {
	h, s := setupPQDutiesHandler(t)
	setDutiesClockEpoch(h, 1)
	advanced, err := h.copyHeadStateForDuties(s)
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, h.beaconChainCfg.SlotsPerEpoch))
	requireAttesterDutiesAtPQ(t, h, 2, advanced)
}

// At PQ the duties give the 32-byte XMSS key, and attester duties tell which validators aggregate and at which
// position of their aggregation committee.
func TestDutiesAtPQ(t *testing.T) {
	h, s := setupPQDutiesHandler(t)
	requireAttesterDutiesAtPQ(t, h, 0, s)

	var proposer struct {
		Data []struct {
			Pubkey         string `json:"pubkey"`
			ValidatorIndex uint64 `json:"validator_index,string"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(postDuties(t, h, "/eth/v1/validator/duties/proposer/0", ""), &proposer))
	require.NotEmpty(t, proposer.Data)
	for _, duty := range proposer.Data {
		require.Equal(t, xmssPubkey(int(duty.ValidatorIndex)).String(), duty.Pubkey)
	}
}
