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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common/log/v3"
)

const referenceValidatorTemplate = `{"index":"%d","status":"%s","balance":"%d","validator":{"pubkey":"0x%x","withdrawal_credentials":"0x%x","effective_balance":"%d","slashed":%t,"activation_eligibility_epoch":"%d","activation_epoch":"%d","exit_epoch":"%d","withdrawable_epoch":"%d"}}`

func referenceEntryJSON(idx int, v solid.ValidatorView, balance uint64, status validatorStatus) string {
	return fmt.Sprintf(
		referenceValidatorTemplate,
		idx,
		status.String(),
		balance,
		v.PublicKey(),
		v.WithdrawalCredentials(),
		v.EffectiveBalance(),
		v.Slashed(),
		v.ActivationEligibilityEpoch(),
		v.ActivationEpoch(),
		v.ExitEpoch(),
		v.WithdrawableEpoch(),
	)
}

func referenceListResponseJSON(
	filterIndices []uint64,
	filterStatuses []validatorStatus,
	stateEpoch uint64,
	balances solid.Uint64ListSSZ,
	validators *solid.ValidatorSet,
	finalized bool,
	optimistic bool,
) string {
	var b strings.Builder
	b.WriteString(`{"execution_optimistic":`)
	b.WriteString(strconv.FormatBool(optimistic))
	b.WriteString(`,"finalized":`)
	b.WriteString(strconv.FormatBool(finalized))
	b.WriteString(`,"data":[`)
	first := true
	for e := range validatorEntries(filterIndices, balances, validators) {
		status := validatorStatusFromValidator(e.validator, stateEpoch, e.balance)
		if shouldStatusBeFiltered(status, filterStatuses) {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(referenceEntryJSON(e.index, e.validator, e.balance, status))
	}
	b.WriteString("]}\n")
	return b.String()
}

func buildMixedValidatorRegistry(n int, epoch uint64) (*solid.ValidatorSet, solid.Uint64ListSSZ) {
	validators := solid.NewValidatorSet(max(n, 16))
	balances := solid.NewUint64ListSSZ(max(n, 16))
	for i := range n {
		var pk [48]byte
		var wc [32]byte
		for j := range pk {
			pk[j] = byte(i*13 + j)
		}
		for j := range wc {
			wc[j] = byte(i*29 + j + 0x40)
		}
		binary.LittleEndian.PutUint32(pk[:4], uint32(i))

		var v solid.Validator
		var bal uint64
		switch i % 10 {
		case 0:
			v = solid.NewValidator()
			bal = 0
		case 1:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64)
			bal = 32_000_000_000
		case 2:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, epoch, epoch+5, math.MaxUint64, math.MaxUint64)
			bal = 32_000_000_001
		case 3:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)
			bal = 32_123_456_789
		case 4:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, 0, 0, epoch+10, epoch+266)
			bal = 31_999_999_999
		case 5:
			v = solid.NewValidatorFromParameters(pk, wc, 31_000_000_000, true, 0, 0, epoch+10, epoch+266)
			bal = 30_500_000_000
		case 6:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, 0, 0, epoch, epoch+100)
			bal = 32_000_000_000
		case 7:
			v = solid.NewValidatorFromParameters(pk, wc, 31_000_000_000, true, 0, 0, epoch, epoch+100)
			bal = 29_000_000_000
		case 8:
			v = solid.NewValidatorFromParameters(pk, wc, 32_000_000_000, false, 0, 0, 1, epoch)
			bal = 32_000_000_000
		default:
			var maxPK [48]byte
			var maxWC [32]byte
			for j := range maxPK {
				maxPK[j] = 0xff
			}
			for j := range maxWC {
				maxWC[j] = 0xfe
			}
			v = solid.NewValidatorFromParameters(maxPK, maxWC, math.MaxUint64, true, math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64)
			bal = math.MaxUint64
		}
		validators.Append(v)
		balances.Append(bal)
	}
	return validators, balances
}

func TestValidatorsResponseJSONEquivalence(t *testing.T) {
	const epoch = uint64(50)

	for _, count := range []int{0, 1, 2, 255, 256, 257, 300} {
		t.Run(fmt.Sprintf("count=%d", count), func(t *testing.T) {
			validators, balances := buildMixedValidatorRegistry(count, epoch)
			for _, flags := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
				rec := httptest.NewRecorder()
				responseValidators(rec, nil, nil, epoch, balances, validators, flags[0], flags[1])
				want := referenceListResponseJSON(nil, nil, epoch, balances, validators, flags[0], flags[1])
				require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
				require.Equal(t, want, rec.Body.String())
				require.True(t, json.Valid(rec.Body.Bytes()))
			}
		})
	}

	validators, balances := buildMixedValidatorRegistry(300, epoch)
	t.Run("filtered", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			ids      []uint64
			statuses []validatorStatus
		}{
			{name: "ids_cross_chunk", ids: []uint64{299, 0, 255, 256, 257, 9, 999999}},
			{name: "slashed_only", statuses: []validatorStatus{validatorActiveSlashed, validatorExitedSlashed}},
			{name: "empty_match", ids: []uint64{999999}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := httptest.NewRecorder()
				responseValidators(rec, tc.ids, tc.statuses, epoch, balances, validators, true, false)
				want := referenceListResponseJSON(tc.ids, tc.statuses, epoch, balances, validators, true, false)
				require.Equal(t, want, rec.Body.String())
				require.True(t, json.Valid(rec.Body.Bytes()))
			})
		}
	})

	t.Run("single_validator", func(t *testing.T) {
		for _, idx := range []uint64{0, 1, 5, 9, 255, 256, 257, 299} {
			resp, err := responseValidator(idx, epoch, balances, validators, true, false)
			require.NoError(t, err)
			gotBytes, err := json.Marshal(resp)
			require.NoError(t, err)

			v := validators.Get(int(idx))
			bal := balances.Get(int(idx))
			status := validatorStatusFromValidator(v, epoch, bal)
			wantResp := newBeaconResponse(json.RawMessage(referenceEntryJSON(int(idx), v, bal, status))).
				WithFinalized(true).
				WithOptimistic(false)
			wantBytes, err := json.Marshal(wantResp)
			require.NoError(t, err)
			require.Equal(t, string(wantBytes), string(gotBytes))
		}

		_, err := responseValidator(300, epoch, balances, validators, false, false)
		require.Error(t, err)
	})
}

func TestValidatorsHTTPGetPostStreamingEquivalence(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.IsRootOptimisticVal = false
	head, err := postState.Copy()
	require.NoError(t, err)
	epoch := state.Epoch(head)

	extra, extraBalances := buildMixedValidatorRegistry(300, epoch)
	for i := range extra.Length() {
		require.NoError(t, head.AddValidator(extra.Get(i).Clone(), extraBalances.Get(i)))
	}
	require.Greater(t, head.ValidatorLength(), 256)
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadState(head))

	lastIdx := head.ValidatorLength() - 1
	cases := []struct {
		name           string
		method         string
		url            string
		body           string
		filterIndices  []uint64
		filterStatuses []validatorStatus
	}{
		{
			name:   "get_all_multichunk",
			method: http.MethodGet,
			url:    "/eth/v1/beacon/states/head/validators",
		},
		{
			name:   "post_empty_body_multichunk",
			method: http.MethodPost,
			url:    "/eth/v1/beacon/states/head/validators",
			body:   `{}`,
		},
		{
			name:          "get_filtered_cross_chunk",
			method:        http.MethodGet,
			url:           fmt.Sprintf("/eth/v1/beacon/states/head/validators?id=%d,0,255,256,257", lastIdx),
			filterIndices: []uint64{uint64(lastIdx), 0, 255, 256, 257},
		},
		{
			name:           "post_filtered_slashed",
			method:         http.MethodPost,
			url:            "/eth/v1/beacon/states/head/validators",
			body:           fmt.Sprintf(`{"ids":["0","255","256","257","%d"],"statuses":["active_slashed","exited_slashed","pending_initialized","active_ongoing"]}`, lastIdx),
			filterIndices:  []uint64{0, 255, 256, 257, uint64(lastIdx)},
			filterStatuses: []validatorStatus{validatorActiveSlashed, validatorExitedSlashed, validatorPendingInitialized, validatorActiveOngoing},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.url, strings.NewReader(tc.body))
			handler.mux.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

			want := referenceListResponseJSON(tc.filterIndices, tc.filterStatuses, epoch, head.Balances(), head.Validators(), false, false)
			require.Equal(t, want, rec.Body.String())
			require.True(t, json.Valid(rec.Body.Bytes()))
		})
	}

	t.Run("get_single_validator_http", func(t *testing.T) {
		for _, idx := range []int{0, 256, lastIdx} {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/beacon/states/head/validators/%d", idx), http.NoBody)
			handler.mux.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)

			v := head.Validators().Get(idx)
			bal := head.Balances().Get(idx)
			status := validatorStatusFromValidator(v, epoch, bal)
			wantResp := newBeaconResponse(json.RawMessage(referenceEntryJSON(idx, v, bal, status))).
				WithFinalized(false).
				WithOptimistic(false)
			wantBytes, err := json.Marshal(wantResp)
			require.NoError(t, err)
			require.Equal(t, string(wantBytes)+"\n", rec.Body.String())
		}
	})
}
