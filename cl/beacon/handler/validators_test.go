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
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// Per the beacon-APIs spec, Uint64 fields in ValidatorIdentityResponse must be
// serialized as JSON strings. Regression test for erigon#20562.
func TestValidatorIdentityResponseJSONUint64AsString(t *testing.T) {
	v := &validatorIdentityResponse{Index: 1, ActivationEpoch: 1}
	got, err := json.Marshal(v)
	require.NoError(t, err)
	require.Contains(t, string(got), `"index":"1"`)
	require.Contains(t, string(got), `"activation_epoch":"1"`)
}

type validatorReplayCounter struct {
	fork_graph.ForkGraph
	replays int
}

func (g *validatorReplayCounter) ReplayState(root common.Hash) (*state.CachingBeaconState, error) {
	g.replays++
	return g.ForkGraph.ReplayState(root)
}

func TestValidatorsReplayStateOnce(t *testing.T) {
	_, blocks, _, anchor, _, h, pool, synced, _, params := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, transition.TransitionState(anchor, blocks[0], nil, false))
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	counter := &validatorReplayCounter{ForkGraph: graph}
	h.forkchoiceStore, err = forkchoice.NewForkChoiceStore(h.ethClock, anchor, nil, pool, counter, nil, synced.(*synced_data.SyncedDataManager), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), params, false, nil)
	require.NoError(t, err)
	_, result, err := graph.AddChainSegment(blocks[1], false)
	require.NoError(t, err)
	require.Equal(t, fork_graph.Success, result)

	slot := strconv.FormatUint(anchor.Slot(), 10)
	missing := strconv.FormatUint(blocks[2].Block.Slot, 10)
	for _, tc := range []struct {
		method, path, body string
		code               int
		message            string
	}{
		{http.MethodGet, "finalized/validators/0", "", http.StatusOK, ""},
		{http.MethodGet, slot + "/validators?id=0", "", http.StatusOK, ""},
		{http.MethodPost, slot + "/validators", `{"ids":["0"]}`, http.StatusOK, ""},
		{http.MethodGet, missing + "/validators/0", "", http.StatusNotFound, "could not find beacon state"},
		{http.MethodGet, missing + "/validators", "", http.StatusInternalServerError, "state not found"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			counter.replays = 0
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), tc.method, "/eth/v1/beacon/states/"+tc.path, strings.NewReader(tc.body))
			h.mux.ServeHTTP(rec, req)
			body := rec.Body.String()
			require.Equal(t, tc.code, rec.Code, body)
			if tc.code == http.StatusOK {
				require.Contains(t, body, fmt.Sprintf(`"balance":"%d"`, anchor.Balances().Get(0)))
				require.Contains(t, body, fmt.Sprintf(`"pubkey":"0x%x"`, anchor.Validators().Get(0).PublicKey()))
				require.Contains(t, body, `"finalized":true`)
				require.Contains(t, body, `"execution_optimistic":false`)
			} else {
				require.Contains(t, body, tc.message)
			}
			require.Equal(t, 1, counter.replays)
		})
	}
}

func TestHeadValidatorsSlowClientDoesNotBlockHeadStatePublish(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)

	w := newStalledStreamWriter()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validators", http.NoBody)
	handlerDone := make(chan struct{})
	go func() {
		defer close(handlerDone)
		handler.mux.ServeHTTP(w, request)
	}()
	defer func() {
		close(w.release)
		<-handlerDone
	}()
	waitDone(t, w.started, "validators handler never wrote its response")

	published := make(chan error, 1)
	go func() { published <- manager.OnHeadState(postState) }()
	select {
	case err := <-published:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled head validators response blocked the head-state writer")
	}
}

func TestHeadValidatorsResponseMatchesHeadState(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.IsRootOptimisticVal = true
	head, err := postState.Copy()
	require.NoError(t, err)
	epoch := state.Epoch(head)
	require.NoError(t, head.SetExitEpochForValidatorAtIndex(0, epoch+1))
	require.NoError(t, head.SetActivationEpochForValidatorAtIndex(1, epoch))
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadState(head))

	for _, tc := range []struct {
		query    string
		ids      []uint64
		statuses []validatorStatus
	}{
		{query: ""},
		{query: "?id=0,1,2&status=active", ids: []uint64{0, 1, 2}, statuses: []validatorStatus{validatorActive}},
		{query: "?id=2,0,2,1,999999&status=active", ids: []uint64{2, 0, 2, 1, 999999}, statuses: []validatorStatus{validatorActive}},
		{query: "?id=1,0&status=active_exiting", ids: []uint64{1, 0}, statuses: []validatorStatus{validatorActiveExiting}},
	} {
		expected := httptest.NewRecorder()
		require.NoError(t, syncedData.ViewHeadState(func(s *state.CachingBeaconState) error {
			registryOrder := func(yield func(validatorEntry) bool) {
				s.Validators().Range(func(i int, v solid.ValidatorView, _ int) bool {
					if len(tc.ids) > 0 && !slices.Contains(tc.ids, uint64(i)) {
						return true
					}
					return yield(validatorEntry{i, v, s.Balances().Get(i)})
				})
			}
			responseValidatorEntries(expected, registryOrder, tc.statuses, state.Epoch(s), false, true)
			return nil
		}))

		actual := httptest.NewRecorder()
		handler.mux.ServeHTTP(actual, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validators"+tc.query, http.NoBody))
		require.Equal(t, http.StatusOK, actual.Code)
		require.Equal(t, expected.Body.String(), actual.Body.String(), tc.query)
	}
}

func TestHeadValidatorsAreCopiedInsideTheView(t *testing.T) {
	for _, tc := range []struct {
		query string
		ids   []uint64
	}{
		{query: ""},
		{query: "?id=0", ids: []uint64{0}},
	} {
		_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
		expected := httptest.NewRecorder()
		require.NoError(t, syncedData.ViewHeadState(func(s *state.CachingBeaconState) error {
			responseValidators(expected, tc.ids, nil, state.Epoch(s), s.Balances(), s.Validators(), false, false)
			return nil
		}))

		next, err := postState.Copy()
		require.NoError(t, err)
		require.NoError(t, next.SetValidatorBalance(0, next.Balances().Get(0)+1))
		require.NoError(t, next.SetExitEpochForValidatorAtIndex(0, state.Epoch(next)+1))
		handler.syncedData = overwriteAfterViewSyncedData{SyncedData: syncedData, t: t, next: next}

		actual := httptest.NewRecorder()
		handler.mux.ServeHTTP(actual, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validators"+tc.query, http.NoBody))
		require.Equal(t, http.StatusOK, actual.Code)
		require.Equal(t, expected.Body.String(), actual.Body.String(), tc.query)
	}
}

type allocationInViewSyncedData struct {
	synced_data.SyncedData
	allocated *uint64
}

func (s allocationInViewSyncedData) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	return s.SyncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, slot uint64) error {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		defer func() {
			runtime.ReadMemStats(&after)
			*s.allocated = after.TotalAlloc - before.TotalAlloc
		}()
		return fn(headState, root, slot)
	})
}

func TestHeadValidatorsFilteredByIdCopyOnlyTheRequestedEntries(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	head, err := postState.Copy()
	require.NoError(t, err)
	for head.ValidatorLength() < 100_000 {
		require.NoError(t, head.AddValidator(solid.NewValidator(), 32_000_000_000))
	}
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadState(head))
	var allocated uint64
	handler.syncedData = allocationInViewSyncedData{SyncedData: syncedData, allocated: &allocated}

	var repeated []string
	mixed := []string{common.Bytes48(head.ValidatorSet().Get(1).PublicKey()).Hex()}
	for i := range 30_000 {
		repeated = append(repeated, strconv.Itoa(i%3), strconv.Itoa(head.ValidatorLength()+i))
		mixed = append(mixed, strconv.Itoa(head.ValidatorLength()+i))
	}
	for name, ids := range map[string][]string{"repeated indices": repeated, "indices and a public key": mixed} {
		t.Run(name, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.mux.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validators?id="+strings.Join(ids, ","), http.NoBody))
			require.Equal(t, http.StatusOK, response.Code)
			require.Contains(t, response.Body.String(), `"index":"1"`)
			require.Less(t, allocated, uint64(8*len(ids)), "bytes allocated under the head-state lock, against one copy of the requested ids")
		})
	}
}

func TestCopyValidatorEntriesByIdAllocatesOneBuffer(t *testing.T) {
	_, _, _, _, postState, _, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ids := make([]uint64, postState.ValidatorLength())
	for i := range ids {
		ids[i] = uint64(i)
	}
	allocs := testing.AllocsPerRun(5, func() {
		_, err := copyValidatorEntries(postState, ids)
		require.NoError(t, err)
	})
	require.Less(t, allocs, float64(10), "mallocs for %d ids", len(ids))
}

func TestResponseValidatorsGoldenBytes(t *testing.T) {
	const epoch = 10
	type params struct {
		slashed                                     bool
		balance, effective                          uint64
		eligibility, activation, exit, withdrawable uint64
	}
	rows := []params{
		{false, 31_999_999_999, 32_000_000_000, 5, 20, math.MaxUint64, math.MaxUint64},
		{false, 32_000_000_001, 32_000_000_000, 0, 0, math.MaxUint64, math.MaxUint64},
		{true, 31_000_000_000, 31_000_000_000, 0, 0, 5, 100},
		{false, 0, 0, math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64},
		{false, 17, 16_000_000_000, 0, 0, 3, 8},
	}
	validators := solid.NewValidatorSet(len(rows))
	balances := solid.NewUint64ListSSZ(len(rows))
	for i, r := range rows {
		var pubkey [48]byte
		var credentials [32]byte
		for j := range pubkey {
			pubkey[j] = byte(0xa0 + i*7 + j*5)
		}
		for j := range credentials {
			credentials[j] = byte(0x0f + i*11 + j*3)
		}
		validators.Append(solid.NewValidatorFromParameters(pubkey, credentials, r.effective, r.slashed, r.eligibility, r.activation, r.exit, r.withdrawable))
		balances.Append(r.balance)
	}

	cases := []struct {
		name                  string
		ids                   []uint64
		statuses              []validatorStatus
		finalized, optimistic bool
		want                  string
	}{
		{name: "all", want: "{\"execution_optimistic\":false,\"finalized\":false,\"data\":[{\"index\":\"0\",\"status\":\"pending_queued\",\"balance\":\"31999999999\",\"validator\":{\"pubkey\":\"0xa0a5aaafb4b9bec3c8cdd2d7dce1e6ebf0f5faff04090e13181d22272c31363b40454a4f54595e63686d72777c81868b\",\"withdrawal_credentials\":\"0x0f1215181b1e2124272a2d303336393c3f4245484b4e5154575a5d606366696c\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"5\",\"activation_epoch\":\"20\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"1\",\"status\":\"active_ongoing\",\"balance\":\"32000000001\",\"validator\":{\"pubkey\":\"0xa7acb1b6bbc0c5cacfd4d9dee3e8edf2f7fc01060b10151a1f24292e33383d42474c51565b60656a6f74797e83888d92\",\"withdrawal_credentials\":\"0x1a1d202326292c2f3235383b3e4144474a4d505356595c5f6265686b6e717477\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"2\",\"status\":\"exited_slashed\",\"balance\":\"31000000000\",\"validator\":{\"pubkey\":\"0xaeb3b8bdc2c7ccd1d6dbe0e5eaeff4f9fe03080d12171c21262b30353a3f44494e53585d62676c71767b80858a8f9499\",\"withdrawal_credentials\":\"0x25282b2e3134373a3d404346494c4f5255585b5e6164676a6d707376797c7f82\",\"effective_balance\":\"31000000000\",\"slashed\":true,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"5\",\"withdrawable_epoch\":\"100\"}},{\"index\":\"3\",\"status\":\"pending_initialized\",\"balance\":\"0\",\"validator\":{\"pubkey\":\"0xb5babfc4c9ced3d8dde2e7ecf1f6fb00050a0f14191e23282d32373c41464b50555a5f64696e73787d82878c91969ba0\",\"withdrawal_credentials\":\"0x303336393c3f4245484b4e5154575a5d606366696c6f7275787b7e8184878a8d\",\"effective_balance\":\"0\",\"slashed\":false,\"activation_eligibility_epoch\":\"18446744073709551615\",\"activation_epoch\":\"18446744073709551615\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"4\",\"status\":\"withdrawal_possible\",\"balance\":\"17\",\"validator\":{\"pubkey\":\"0xbcc1c6cbd0d5dadfe4e9eef3f8fd02070c11161b20252a2f34393e43484d52575c61666b70757a7f84898e93989da2a7\",\"withdrawal_credentials\":\"0x3b3e4144474a4d505356595c5f6265686b6e7174777a7d808386898c8f929598\",\"effective_balance\":\"16000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"3\",\"withdrawable_epoch\":\"8\"}}]}\n"},
		{name: "active", statuses: []validatorStatus{validatorActive}, want: "{\"execution_optimistic\":false,\"finalized\":false,\"data\":[{\"index\":\"1\",\"status\":\"active_ongoing\",\"balance\":\"32000000001\",\"validator\":{\"pubkey\":\"0xa7acb1b6bbc0c5cacfd4d9dee3e8edf2f7fc01060b10151a1f24292e33383d42474c51565b60656a6f74797e83888d92\",\"withdrawal_credentials\":\"0x1a1d202326292c2f3235383b3e4144474a4d505356595c5f6265686b6e717477\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}}]}\n"},
		{name: "exited slashed", statuses: []validatorStatus{validatorExitedSlashed}, want: "{\"execution_optimistic\":false,\"finalized\":false,\"data\":[{\"index\":\"2\",\"status\":\"exited_slashed\",\"balance\":\"31000000000\",\"validator\":{\"pubkey\":\"0xaeb3b8bdc2c7ccd1d6dbe0e5eaeff4f9fe03080d12171c21262b30353a3f44494e53585d62676c71767b80858a8f9499\",\"withdrawal_credentials\":\"0x25282b2e3134373a3d404346494c4f5255585b5e6164676a6d707376797c7f82\",\"effective_balance\":\"31000000000\",\"slashed\":true,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"5\",\"withdrawable_epoch\":\"100\"}}]}\n"},
		{name: "ids", ids: []uint64{4, 1, 4, 99, 0}, want: "{\"execution_optimistic\":false,\"finalized\":false,\"data\":[{\"index\":\"0\",\"status\":\"pending_queued\",\"balance\":\"31999999999\",\"validator\":{\"pubkey\":\"0xa0a5aaafb4b9bec3c8cdd2d7dce1e6ebf0f5faff04090e13181d22272c31363b40454a4f54595e63686d72777c81868b\",\"withdrawal_credentials\":\"0x0f1215181b1e2124272a2d303336393c3f4245484b4e5154575a5d606366696c\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"5\",\"activation_epoch\":\"20\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"1\",\"status\":\"active_ongoing\",\"balance\":\"32000000001\",\"validator\":{\"pubkey\":\"0xa7acb1b6bbc0c5cacfd4d9dee3e8edf2f7fc01060b10151a1f24292e33383d42474c51565b60656a6f74797e83888d92\",\"withdrawal_credentials\":\"0x1a1d202326292c2f3235383b3e4144474a4d505356595c5f6265686b6e717477\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"4\",\"status\":\"withdrawal_possible\",\"balance\":\"17\",\"validator\":{\"pubkey\":\"0xbcc1c6cbd0d5dadfe4e9eef3f8fd02070c11161b20252a2f34393e43484d52575c61666b70757a7f84898e93989da2a7\",\"withdrawal_credentials\":\"0x3b3e4144474a4d505356595c5f6265686b6e7174777a7d808386898c8f929598\",\"effective_balance\":\"16000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"3\",\"withdrawable_epoch\":\"8\"}}]}\n"},
		{name: "empty", statuses: []validatorStatus{validatorWithdrawalDone}, want: "{\"execution_optimistic\":false,\"finalized\":false,\"data\":[]}\n"},
		{name: "optimistic", optimistic: true, want: "{\"execution_optimistic\":true,\"finalized\":false,\"data\":[{\"index\":\"0\",\"status\":\"pending_queued\",\"balance\":\"31999999999\",\"validator\":{\"pubkey\":\"0xa0a5aaafb4b9bec3c8cdd2d7dce1e6ebf0f5faff04090e13181d22272c31363b40454a4f54595e63686d72777c81868b\",\"withdrawal_credentials\":\"0x0f1215181b1e2124272a2d303336393c3f4245484b4e5154575a5d606366696c\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"5\",\"activation_epoch\":\"20\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"1\",\"status\":\"active_ongoing\",\"balance\":\"32000000001\",\"validator\":{\"pubkey\":\"0xa7acb1b6bbc0c5cacfd4d9dee3e8edf2f7fc01060b10151a1f24292e33383d42474c51565b60656a6f74797e83888d92\",\"withdrawal_credentials\":\"0x1a1d202326292c2f3235383b3e4144474a4d505356595c5f6265686b6e717477\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"2\",\"status\":\"exited_slashed\",\"balance\":\"31000000000\",\"validator\":{\"pubkey\":\"0xaeb3b8bdc2c7ccd1d6dbe0e5eaeff4f9fe03080d12171c21262b30353a3f44494e53585d62676c71767b80858a8f9499\",\"withdrawal_credentials\":\"0x25282b2e3134373a3d404346494c4f5255585b5e6164676a6d707376797c7f82\",\"effective_balance\":\"31000000000\",\"slashed\":true,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"5\",\"withdrawable_epoch\":\"100\"}},{\"index\":\"3\",\"status\":\"pending_initialized\",\"balance\":\"0\",\"validator\":{\"pubkey\":\"0xb5babfc4c9ced3d8dde2e7ecf1f6fb00050a0f14191e23282d32373c41464b50555a5f64696e73787d82878c91969ba0\",\"withdrawal_credentials\":\"0x303336393c3f4245484b4e5154575a5d606366696c6f7275787b7e8184878a8d\",\"effective_balance\":\"0\",\"slashed\":false,\"activation_eligibility_epoch\":\"18446744073709551615\",\"activation_epoch\":\"18446744073709551615\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"4\",\"status\":\"withdrawal_possible\",\"balance\":\"17\",\"validator\":{\"pubkey\":\"0xbcc1c6cbd0d5dadfe4e9eef3f8fd02070c11161b20252a2f34393e43484d52575c61666b70757a7f84898e93989da2a7\",\"withdrawal_credentials\":\"0x3b3e4144474a4d505356595c5f6265686b6e7174777a7d808386898c8f929598\",\"effective_balance\":\"16000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"3\",\"withdrawable_epoch\":\"8\"}}]}\n"},
		{name: "finalized", finalized: true, statuses: []validatorStatus{validatorPending}, want: "{\"execution_optimistic\":false,\"finalized\":true,\"data\":[{\"index\":\"0\",\"status\":\"pending_queued\",\"balance\":\"31999999999\",\"validator\":{\"pubkey\":\"0xa0a5aaafb4b9bec3c8cdd2d7dce1e6ebf0f5faff04090e13181d22272c31363b40454a4f54595e63686d72777c81868b\",\"withdrawal_credentials\":\"0x0f1215181b1e2124272a2d303336393c3f4245484b4e5154575a5d606366696c\",\"effective_balance\":\"32000000000\",\"slashed\":false,\"activation_eligibility_epoch\":\"5\",\"activation_epoch\":\"20\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}},{\"index\":\"3\",\"status\":\"pending_initialized\",\"balance\":\"0\",\"validator\":{\"pubkey\":\"0xb5babfc4c9ced3d8dde2e7ecf1f6fb00050a0f14191e23282d32373c41464b50555a5f64696e73787d82878c91969ba0\",\"withdrawal_credentials\":\"0x303336393c3f4245484b4e5154575a5d606366696c6f7275787b7e8184878a8d\",\"effective_balance\":\"0\",\"slashed\":false,\"activation_eligibility_epoch\":\"18446744073709551615\",\"activation_epoch\":\"18446744073709551615\",\"exit_epoch\":\"18446744073709551615\",\"withdrawable_epoch\":\"18446744073709551615\"}}]}\n"},
		{name: "finalized optimistic", finalized: true, optimistic: true, ids: []uint64{2}, want: "{\"execution_optimistic\":true,\"finalized\":true,\"data\":[{\"index\":\"2\",\"status\":\"exited_slashed\",\"balance\":\"31000000000\",\"validator\":{\"pubkey\":\"0xaeb3b8bdc2c7ccd1d6dbe0e5eaeff4f9fe03080d12171c21262b30353a3f44494e53585d62676c71767b80858a8f9499\",\"withdrawal_credentials\":\"0x25282b2e3134373a3d404346494c4f5255585b5e6164676a6d707376797c7f82\",\"effective_balance\":\"31000000000\",\"slashed\":true,\"activation_eligibility_epoch\":\"0\",\"activation_epoch\":\"0\",\"exit_epoch\":\"5\",\"withdrawable_epoch\":\"100\"}}]}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			responseValidators(rec, tc.ids, tc.statuses, epoch, balances, validators, tc.finalized, tc.optimistic)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			require.Equal(t, tc.want, rec.Body.String())
		})
	}
}

type failingResponseWriter struct {
	discardResponseWriter
	onWrite func()
}

func (f failingResponseWriter) Write([]byte) (int, error) {
	f.onWrite()
	return 0, errors.New("connection closed")
}

func TestResponseValidatorsStopsAtFirstWriteError(t *testing.T) {
	const count = 1000
	validators := solid.NewValidatorSetWithLength(count, count, false)
	balances := solid.NewUint64ListSSZ(count)
	for range count {
		balances.Append(0)
	}
	var pulled, pulledAtFailure int
	entries := func(yield func(validatorEntry) bool) {
		for e := range validatorEntries(nil, balances, validators) {
			pulled++
			if !yield(e) {
				return
			}
		}
	}
	w := failingResponseWriter{discardResponseWriter{http.Header{}}, func() { pulledAtFailure = pulled }}

	responseValidatorEntries(w, entries, nil, 0, false, false)

	require.Less(t, pulledAtFailure, count, "the response fits in the write buffer")
	require.Equal(t, pulledAtFailure, pulled, "pulled entries after a failed write")
}

func TestValidatorListEndpointsLimitBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	for path, value := range map[string]string{
		"/eth/v1/beacon/rewards/attestations/1":          "[]",
		"/eth/v1/beacon/rewards/sync_committee/head":     "[]",
		"/eth/v1/beacon/states/head/validators":          "{}",
		"/eth/v1/beacon/states/head/validator_balances":  "[]",
		"/eth/v1/validator/liveness/0":                   "[]",
		"/eth/v1/validator/duties/attester/0":            `["0"]`,
		"/eth/v1/validator/duties/sync/0":                `["0"]`,
		"/eth/v1/validator/duties/sync/1":                `["0"]`,
		"/eth/v1/validator/sync_committee_subscriptions": "[]",
	} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			body := io.MultiReader(strings.NewReader(value), spaces(maxValidatorListRequestSize))
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, body)
			handler.mux.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "request body too large")
		})
	}
}

// A body of the literal limit size is accepted, so the test fails if the limit shrinks below a full mainnet index list.
func TestValidatorListEndpointsAcceptABodyAtTheLimit(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	const size = 32 << 20
	body := &readRecorder{r: io.MultiReader(strings.NewReader("[]"), spaces(size-2))}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/liveness/0", body)
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.LessOrEqual(t, body.largest, 1<<20, "a large body must be read in chunks")
}
