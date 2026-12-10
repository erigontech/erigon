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
	"os"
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
	const limit = 32 << 20
	body, err := os.CreateTemp(t.TempDir(), "body")
	require.NoError(t, err)
	defer body.Close()
	require.NoError(t, body.Truncate(limit+1))

	for _, tc := range []struct {
		name     string
		explicit bool
		outer    int64
		want     int64
	}{
		{"default", false, 0, limit},
		{"larger endpoint limit", true, 0, limit + 1},
		{"outer server limit", true, 4, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &ApiHandler{routerCfg: &beacon_router_configuration.RouterConfiguration{}}
			handler.o.Do(handler.init)
			var n int64
			var readErr error
			handler.mux.Post("/read", func(w http.ResponseWriter, r *http.Request) {
				src := r.Body
				if tc.explicit {
					src = limitedRequestBody(w, r, limit+1)
				}
				n, readErr = io.Copy(io.Discard, src)
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/read", io.NewSectionReader(body, 0, limit+1))
			if tc.outer > 0 {
				req.Body = http.MaxBytesReader(nil, req.Body, tc.outer)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
			require.Equal(t, tc.want, n)
			if tc.want == limit+1 {
				require.NoError(t, readErr)
			} else {
				var tooLarge *http.MaxBytesError
				require.ErrorAs(t, readErr, &tooLarge)
				require.Equal(t, tc.want, tooLarge.Limit)
			}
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
