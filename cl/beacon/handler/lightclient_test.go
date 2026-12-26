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
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestGetLightClientUpdatesRange(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	for period := range uint64(300) {
		update := cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
		update.SignatureSlot = period
		fcu.LCUpdates[period] = update
	}

	cases := []struct {
		start, count uint64
		want         []uint64
	}{
		{start: 1, count: 1, want: []uint64{1}},
		{start: 1, count: 3, want: []uint64{1, 2, 3}},
		{start: 5, count: 0, want: []uint64{}},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("start=%d,count=%d", c.start, c.count), func(t *testing.T) {
			got := fetchLightClientUpdatePeriods(t, handler, c.start, c.count)
			require.Equal(t, c.want, got)
		})
	}

	t.Run("cap", func(t *testing.T) {
		want := make([]uint64, maxRequestLightClientUpdates)
		for i := range want {
			want[i] = uint64(i)
		}
		require.Equal(t, want, fetchLightClientUpdatePeriods(t, handler, 0, 1000))
	})

	t.Run("current period bound", func(t *testing.T) {
		cur := handler.beaconChainCfg.SyncCommitteePeriod(handler.ethClock.GetCurrentSlot())
		for _, period := range []uint64{cur, cur + 1} {
			update := cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
			update.SignatureSlot = period
			fcu.LCUpdates[period] = update
		}
		require.Equal(t, []uint64{cur}, fetchLightClientUpdatePeriods(t, handler, cur, 5))
	})
}

func TestGetLightClientUpdatesLeadingGap(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	for period := uint64(200); period < 300; period++ {
		update := cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
		update.SignatureSlot = period
		fcu.LCUpdates[period] = update
	}

	got := fetchLightClientUpdatePeriods(t, handler, 0, 1000)
	require.Len(t, got, 100)
	require.Equal(t, uint64(200), got[0])
	require.Equal(t, uint64(299), got[99])
}

// The response holds the earliest known update and the consecutive ones after it; a gap ends it.
func TestGetLightClientUpdatesStopsAtAnInteriorGap(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	for _, period := range []uint64{3, 4, 6, 7} {
		update := cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
		update.SignatureSlot = period
		fcu.LCUpdates[period] = update
	}

	require.Equal(t, []uint64{3, 4}, fetchLightClientUpdatePeriods(t, handler, 0, 10))
}

// Without an update that has finality, finality_update has nothing to serve, while optimistic_update serves the newest
// update.
func TestLightClientFinalityUpdateNeedsAnUpdateWithFinality(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	fcu.NewestLCUpdate = cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
	fcu.NewestLCFinalityUpdate = nil
	server := httptest.NewServer(handler.mux)
	defer server.Close()

	for path, want := range map[string]int{
		"/eth/v1/beacon/light_client/finality_update":   http.StatusNotFound,
		"/eth/v1/beacon/light_client/optimistic_update": http.StatusOK,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
		require.NoError(t, err)
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, want, resp.StatusCode, path)
	}
}

func fetchLightClientUpdatePeriods(t *testing.T, handler *ApiHandler, start, count uint64) []uint64 {
	t.Helper()
	server := httptest.NewServer(handler.mux)
	defer server.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("%s/eth/v1/beacon/light_client/updates?start_period=%d&count=%d", server.URL, start, count), nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var body []struct {
		Data struct {
			SignatureSlot uint64 `json:"signature_slot,string"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	periods := make([]uint64, 0, len(body))
	for _, u := range body {
		periods = append(periods, u.Data.SignatureSlot)
	}
	return periods
}

func TestLightClientHeaderJSONFields(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	root := common.Hash{1}

	preCapella := []string{"beacon"}
	capella := []string{"beacon", "execution", "execution_branch"}
	gloas := []string{"beacon", "execution_block_hash", "execution_branch"}
	for _, c := range []struct {
		version clparams.StateVersion
		fields  []string
	}{
		{clparams.AltairVersion, preCapella},
		{clparams.BellatrixVersion, preCapella},
		{clparams.CapellaVersion, capella},
		{clparams.DenebVersion, capella},
		{clparams.ElectraVersion, capella},
		{clparams.FuluVersion, capella},
		{clparams.GloasVersion, gloas},
	} {
		update := cltypes.NewLightClientUpdate(c.version, handler.beaconChainCfg)
		bootstrap := cltypes.NewLightClientBootstrap(c.version, handler.beaconChainCfg)
		for _, header := range []*cltypes.LightClientHeader{update.AttestedHeader, update.FinalizedHeader, bootstrap.Header} {
			if header.ExecutionPayloadHeader != nil {
				header.ExecutionPayloadHeader.BlockHash = common.Hash{2}
			}
		}
		fcu.NewestLCUpdate = update
		fcu.NewestLCFinalityUpdate = update
		fcu.LCUpdates[0] = update
		fcu.LightClientBootstraps[root] = bootstrap

		for _, route := range []struct {
			path    string
			headers []string
			list    bool
		}{
			{path: fmt.Sprintf("bootstrap/0x%x", root), headers: []string{"header"}},
			{path: "finality_update", headers: []string{"attested_header", "finalized_header"}},
			{path: "optimistic_update", headers: []string{"attested_header"}},
			{path: "updates?start_period=0&count=1", headers: []string{"attested_header", "finalized_header"}, list: true},
		} {
			t.Run(c.version.String()+"/"+route.path, func(t *testing.T) {
				rec := get(t, handler, "/eth/v1/beacon/light_client/"+route.path)
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

				type response struct {
					Data map[string]json.RawMessage `json:"data"`
				}
				var body response
				if route.list {
					var list []response
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&list))
					require.Len(t, list, 1)
					body = list[0]
				} else {
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
				}

				for _, name := range route.headers {
					var header map[string]any
					require.NoError(t, json.Unmarshal(body.Data[name], &header))
					require.Equal(t, c.fields, slices.Sorted(maps.Keys(header)), name)
					if slices.Contains(c.fields, "execution") {
						execution, ok := header["execution"].(map[string]any)
						require.True(t, ok, name)
						require.Equal(t, common.Hash{2}.Hex(), execution["block_hash"], name)
					}
				}
			})
		}
	}
}
