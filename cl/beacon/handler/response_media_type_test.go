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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestGetDebugForkChoiceMediaType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	rec := get(t, handler, "/eth/v1/debug/fork_choice")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
}

func TestGetLightClientUpdatesMediaType(t *testing.T) {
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
		for _, c := range []struct {
			accept string
			code   int
		}{
			{"", http.StatusOK},
			{"application/json", http.StatusOK},
			{"*/*", http.StatusOK},
			{"application/octet-stream;q=1.0,application/json;q=0.9", http.StatusOK},
			{"application/octet-stream, */*;q=0.1", http.StatusOK},
			{"application/octet-stream,application/json", http.StatusOK},
			{"application/octet-stream", http.StatusBadRequest},
			{"application/json;q=0", http.StatusNotAcceptable},
			{"text/csv", http.StatusNotAcceptable},
			{"text/event-stream", http.StatusNotAcceptable},
		} {
			t.Run(state.name+"/"+c.accept, func(t *testing.T) {
				setDutiesClockEpoch(handler, state.epoch)
				rec := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/light_client/updates?"+state.query, http.NoBody)
				req.Header.Set("Accept", c.accept)
				handler.mux.ServeHTTP(rec, req)

				require.Equal(t, c.code, rec.Code, rec.Body.String())
				require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
				if c.code == http.StatusOK {
					var list []any
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&list))
					require.NotNil(t, list)
					require.Len(t, list, state.updates)
					return
				}
				var apiErr beaconhttp.EndpointError
				require.NoError(t, json.NewDecoder(rec.Body).Decode(&apiErr))
				require.Equal(t, c.code, apiErr.Code)
				require.NotEmpty(t, apiErr.Message)
			})
		}
	}

	t.Run("bad parameter comes before media type", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/light_client/updates?count=1", http.NoBody)
		req.Header.Set("Accept", "text/csv")
		handler.mux.ServeHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	})
}
