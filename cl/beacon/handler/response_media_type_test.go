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
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestUnsupportedAcceptIsAJSONError(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root] = block
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header

	for _, c := range []struct {
		accept      string
		code        int
		contentType string
	}{
		{"", http.StatusOK, "application/json"},
		{"*/*", http.StatusOK, "application/json"},
		{"text/csv, application/json", http.StatusOK, "application/json"},
		{"application/octet-stream", http.StatusOK, "application/octet-stream"},
		{"text/csv", http.StatusNotAcceptable, "application/json"},
	} {
		t.Run(c.accept, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v2/beacon/blocks/0x%x", root), http.NoBody)
			req.Header.Set("Accept", c.accept)
			handler.mux.ServeHTTP(rec, req)

			require.Equal(t, c.code, rec.Code, rec.Body.String())
			require.Equal(t, c.contentType, rec.Result().Header.Get("Content-Type"))
			if c.code != http.StatusNotAcceptable {
				return
			}
			var apiErr struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&apiErr))
			require.Equal(t, c.code, apiErr.Code)
			require.NotEmpty(t, apiErr.Message)
		})
	}
}

func TestGetDebugForkChoiceMediaType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/debug/fork_choice", http.NoBody)
	handler.mux.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
	var body map[string]any
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.Equal(t, []string{"finalized_checkpoint", "fork_choice_nodes", "justified_checkpoint"}, slices.Sorted(maps.Keys(body)))
}

func TestGetLightClientUpdatesMediaType(t *testing.T) {
	_, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	fcu.LCUpdates[0] = cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())

	for _, state := range []struct {
		name     string
		query    string
		disabled bool
		updates  int
	}{
		{name: "success", query: "start_period=0&count=1", updates: 1},
		{name: "empty", query: "start_period=0&count=0"},
		{name: "disabled", query: "start_period=0&count=1", disabled: true},
	} {
		for _, c := range []struct {
			accept []string
			code   int
		}{
			{nil, http.StatusOK},
			{[]string{""}, http.StatusOK},
			{[]string{"application/json"}, http.StatusOK},
			{[]string{"*/*"}, http.StatusOK},
			{[]string{"application/*"}, http.StatusOK},
			{[]string{"application/octet-stream;q=1.0,application/json;q=0.9"}, http.StatusOK},
			{[]string{"application/octet-stream, */*;q=0.1"}, http.StatusOK},
			{[]string{"application/octet-stream,application/json"}, http.StatusOK},
			{[]string{"application/octet-stream", "application/json"}, http.StatusOK},
			{[]string{"application/octet-stream"}, http.StatusNotAcceptable},
			{[]string{"application/json;q=0"}, http.StatusNotAcceptable},
			{[]string{"application/json;q=0, */*"}, http.StatusNotAcceptable},
			{[]string{"application/json;q=0, application/*"}, http.StatusNotAcceptable},
			{[]string{"application/*;q=0, */*"}, http.StatusNotAcceptable},
			{[]string{"text/csv"}, http.StatusNotAcceptable},
		} {
			t.Run(state.name+"/"+strings.Join(c.accept, " + "), func(t *testing.T) {
				altairForkEpoch := handler.beaconChainCfg.AltairForkEpoch
				bellatrixForkEpoch := handler.beaconChainCfg.BellatrixForkEpoch
				if state.disabled {
					handler.beaconChainCfg.AltairForkEpoch = math.MaxUint64
					handler.beaconChainCfg.BellatrixForkEpoch = math.MaxUint64
					defer func() {
						handler.beaconChainCfg.AltairForkEpoch = altairForkEpoch
						handler.beaconChainCfg.BellatrixForkEpoch = bellatrixForkEpoch
					}()
				}
				rec := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/light_client/updates?"+state.query, http.NoBody)
				req.Header["Accept"] = c.accept
				handler.mux.ServeHTTP(rec, req)

				require.Equal(t, c.code, rec.Code, rec.Body.String())
				require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
				if c.code == http.StatusOK {
					var list []any
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&list))
					require.Len(t, list, state.updates)
					return
				}
				var apiErr struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				}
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
