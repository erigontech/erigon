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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestLightClientUpdatesAcrossPQ(t *testing.T) {
	_, _, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := pqConfig()
	cfg.HezeForkEpoch, cfg.IzarForkEpoch = 1, 5
	cfg.InitializeForkSchedule()
	h.beaconChainCfg = cfg
	slot := cfg.IzarForkEpoch * cfg.SlotsPerEpoch
	period := cfg.SyncCommitteePeriod(slot - 1)
	require.Equal(t, period, cfg.SyncCommitteePeriod(slot))
	update := cltypes.NewLightClientUpdate(clparams.HezeVersion, cfg)
	update.SignatureSlot = slot - 1
	fcu.LCUpdates[period] = update
	fcu.NewestLCUpdate, fcu.NewestLCFinalityUpdate = update, update

	require.Equal(t, uint64(160), slot)
	for _, now := range []uint64{slot - 1, slot} {
		h.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time {
			return time.Unix(int64(now*cfg.SecondsPerSlot), 0)
		})
		require.Equal(t, now, h.ethClock.GetCurrentSlot())
		want, code := []uint64{slot - 1}, http.StatusOK
		if now == slot {
			want, code = []uint64{}, http.StatusNotFound
		}
		require.Equal(t, want, fetchLightClientUpdatePeriods(t, h, period, 1))
		for _, endpoint := range []string{"optimistic_update", "finality_update"} {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/light_client/"+endpoint, nil))
			require.Equal(t, code, rec.Code, endpoint)
		}
	}
}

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
