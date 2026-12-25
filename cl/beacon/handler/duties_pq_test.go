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
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// xmssPubkey is the XMSS key of validator i in pqDutiesState.
func xmssPubkey(i int) common.Bytes40 {
	return common.Bytes40{byte(i + 1), 0xaa}
}

// pqDutiesState is a PQ head state at slot 0 with 256 validators (8 per committee, one committee per slot).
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
	require.NoError(t, state.InitializeAttestingSets(s))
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

// requireAttesterDutiesAtPQ asks for the attester duties of every validator at epoch and checks the 32-byte keys.
// Validators do not aggregate, so no duty is an aggregator duty.
func requireAttesterDutiesAtPQ(t *testing.T, h *ApiHandler, epoch uint64) {
	t.Helper()
	var attester struct {
		Data []map[string]json.RawMessage `json:"data"`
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
	for _, duty := range attester.Data {
		var index string
		require.NoError(t, json.Unmarshal(duty["validator_index"], &index))
		validatorIndex, err := strconv.Atoi(index)
		require.NoError(t, err)
		require.JSONEq(t, strconv.Quote(xmssPubkey(validatorIndex).String()), string(duty["pubkey"]))
		require.NotContains(t, duty, "is_aggregator")
		require.NotContains(t, duty, "aggregator_position")
	}
}

// At PQ the duties give the 32-byte XMSS key.
func TestDutiesAtPQ(t *testing.T) {
	h, _ := setupPQDutiesHandler(t)
	requireAttesterDutiesAtPQ(t, h, 0)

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

func TestAttesterDutiesExcludeValidatorsOutsideAttestingSet(t *testing.T) {
	h, s := setupPQDutiesHandler(t)
	cfg := s.BeaconConfig()
	set, err := state.GetAttestingSet(s, 0)
	require.NoError(t, err)
	filtered := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	for _, idx := range set.Core.Values() {
		if idx != 0 {
			filtered.Append(idx)
		}
	}
	sets := s.GetAttestingSets()
	sets.Set(0, solid.NewAttestingSet(0, filtered, set.Orbit, set.OrbitCandidateCount))
	s.SetAttestingSets(sets)
	require.NoError(t, h.syncedData.(*synced_data.SyncedDataManager).OnHeadStateWithBlockRoot(s, common.Hash{0x44}))

	var attester struct {
		Data []struct {
			ValidatorIndex uint64 `json:"validator_index,string"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(postDuties(t, h, "/eth/v1/validator/duties/attester/0", `["0","1","2"]`), &attester))
	got := make([]uint64, 0, len(attester.Data))
	for _, duty := range attester.Data {
		got = append(got, duty.ValidatorIndex)
	}
	require.NotContains(t, got, uint64(0))
	require.Contains(t, got, uint64(1))
	require.Contains(t, got, uint64(2))

	lookahead := s.GetProposerLookahead()
	lookahead.Set(0, 0)
	s.SetProposerLookahead(lookahead)
	require.NoError(t, h.syncedData.(*synced_data.SyncedDataManager).OnHeadStateWithBlockRoot(s, common.Hash{0x45}))
	var proposer struct {
		Data []struct {
			ValidatorIndex uint64 `json:"validator_index,string"`
			Slot           uint64 `json:"slot,string"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(postDuties(t, h, "/eth/v1/validator/duties/proposer/0", ""), &proposer))
	require.Equal(t, uint64(0), proposer.Data[0].ValidatorIndex)
	require.Equal(t, uint64(0), proposer.Data[0].Slot)
}
