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
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/log/v3"
)

func getWithAccept(t *testing.T, handler http.Handler, path, accept string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	req.Header.Set("Accept", accept)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
	return rec
}

func TestJSONOnlyRoutesNegotiateMediaType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	setDutiesClockEpoch(handler, 1)

	for _, path := range []string{"/eth/v1/debug/fork_choice", "/eth/v1/beacon/light_client/updates?start_period=0&count=1"} {
		for accept, code := range map[string]int{
			"":                         http.StatusOK,
			"application/octet-stream": http.StatusBadRequest,
			"text/event-stream":        http.StatusNotAcceptable,
		} {
			t.Run(path+"/"+accept, func(t *testing.T) {
				rec := getWithAccept(t, handler.mux, path, accept)
				require.Equal(t, code, rec.Code, rec.Body.String())
				if code == http.StatusOK {
					return
				}
				var apiErr beaconhttp.EndpointError
				require.NoError(t, json.NewDecoder(rec.Body).Decode(&apiErr))
				require.Equal(t, code, apiErr.Code)
				require.NotEmpty(t, apiErr.Message)
			})
		}
	}
}

func TestGetDebugForkChoiceBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	rec := getWithAccept(t, handler.mux, "/eth/v1/debug/fork_choice", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body map[string]json.RawMessage
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.ElementsMatch(t, []string{"justified_checkpoint", "finalized_checkpoint", "fork_choice_nodes"}, slices.Collect(maps.Keys(body)))
}

func TestGetLightClientUpdatesList(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	fcu.LCUpdates[0] = cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())

	for _, state := range []struct {
		name    string
		query   string
		epoch   uint64
		updates int
	}{
		{name: "success", query: "start_period=0&count=1", epoch: 1, updates: 1},
		{name: "empty", query: "start_period=0&count=0", epoch: 1},
		{name: "disabled", query: "start_period=0&count=1"},
	} {
		t.Run(state.name, func(t *testing.T) {
			setDutiesClockEpoch(handler, state.epoch)
			rec := getWithAccept(t, handler.mux, "/eth/v1/beacon/light_client/updates?"+state.query, "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var list []any
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&list))
			require.NotNil(t, list)
			require.Len(t, list, state.updates)
		})
	}
}
