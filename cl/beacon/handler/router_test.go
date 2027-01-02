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
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	builder_mock "github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

func TestBeaconRouterDefaultBodyLimit(t *testing.T) {
	const (
		defaultLimit = 32 << 20
		bodySize     = defaultLimit + 1
	)

	for _, tc := range []struct {
		name           string
		endpointLimit  int64
		outerLimit     int64
		wantBytes      int64
		wantLimitError bool
	}{
		{name: "default", wantBytes: defaultLimit, wantLimitError: true},
		{name: "larger endpoint limit", endpointLimit: bodySize, wantBytes: bodySize},
		{name: "outer server limit", endpointLimit: bodySize, outerLimit: 4, wantBytes: 4, wantLimitError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &ApiHandler{routerCfg: &beacon_router_configuration.RouterConfiguration{}}
			handler.o.Do(handler.init)
			var n int64
			var readErr error
			handler.mux.Post("/read", func(w http.ResponseWriter, r *http.Request) {
				src := r.Body
				if tc.endpointLimit > 0 {
					src = limitedRequestBody(w, r, tc.endpointLimit)
				}
				n, readErr = io.Copy(io.Discard, src)
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/read", io.LimitReader(publishingPadding{}, bodySize))
			if tc.outerLimit > 0 {
				req.Body = http.MaxBytesReader(nil, req.Body, tc.outerLimit)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
			require.Equal(t, tc.wantBytes, n)
			if !tc.wantLimitError {
				require.NoError(t, readErr)
				return
			}
			var tooLarge *http.MaxBytesError
			require.ErrorAs(t, readErr, &tooLarge)
			require.Equal(t, tc.wantBytes, tooLarge.Limit)
		})
	}
}

func TestBeaconRouterHonorsLargerEndpointLimits(t *testing.T) {
	handler := &ApiHandler{
		routerCfg:      &beacon_router_configuration.RouterConfiguration{Beacon: true},
		beaconChainCfg: &clparams.MainnetBeaconConfig,
	}
	post := func(path string, version clparams.StateVersion, value []byte) *httptest.ResponseRecorder {
		body := io.MultiReader(bytes.NewReader(value), io.LimitReader(publishingPadding{}, defaultRequestBodyLimit))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, body)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Eth-Consensus-Version", version.String())
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		return resp
	}

	t.Run("pool attestations", func(t *testing.T) {
		resp := post("/eth/v2/beacon/pool/attestations", clparams.ElectraVersion, []byte("[]"))
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	})
	t.Run("block publishing", func(t *testing.T) {
		block, err := json.Marshal(cltypes.NewDenebSignedBeaconBlock(handler.beaconChainCfg, clparams.FuluVersion))
		require.NoError(t, err)
		resp := post("/eth/v2/beacon/blocks", clparams.FuluVersion, block)
		// The handler reports the missing integration service only after the full body passes the size and decoding checks.
		require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
		require.Contains(t, resp.Body.String(), "block integration service unavailable")
	})
}

func TestBuilderRoutes(t *testing.T) {
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/eth/v1/builder/states/head/expected_withdrawals"},
		{http.MethodPost, "/eth/v1/beacon/blinded_blocks"},
		{http.MethodPost, "/eth/v2/beacon/blinded_blocks"},
		{http.MethodPost, "/eth/v1/validator/register_validator"},
	}
	for _, tc := range []struct {
		name            string
		builderEnabled  bool
		relayConfigured bool
		want            []bool
	}{
		{name: "builder namespace without relay", builderEnabled: true, want: []bool{true, false, false, false}},
		{name: "builder namespace with relay", builderEnabled: true, relayConfigured: true, want: []bool{true, true, true, true}},
		{name: "builder namespace disabled", relayConfigured: true, want: []bool{false, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := builder_mock.NewMockBuilderClient(gomock.NewController(t))
			client.EXPECT().RelayConfigured().Return(tc.relayConfigured).AnyTimes()
			handler := &ApiHandler{
				routerCfg: &beacon_router_configuration.RouterConfiguration{
					Beacon:    true,
					Builder:   tc.builderEnabled,
					Validator: true,
				},
				builderClient: client,
			}
			handler.o.Do(handler.init)
			for i, route := range routes {
				matched := handler.mux.Match(chi.NewRouteContext(), route.method, route.path)
				require.Equal(t, tc.want[i], matched, route.path)
			}
		})
	}
}
