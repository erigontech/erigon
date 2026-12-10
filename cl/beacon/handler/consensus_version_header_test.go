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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

func TestHTTPHandlersRejectUnimplementedConsensusVersions(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	handler := &ApiHandler{beaconChainCfg: &cfg}
	for _, tc := range []struct {
		name        string
		serve       func(http.ResponseWriter, *http.Request)
		contentType string
		body        string
		wantMessage string
	}{
		{"attestations", handler.PostEthV2BeaconPoolAttestations, "application/json", "[]", "unsupported fork version"},
		{"aggregate and proofs", handler.PostEthV1ValidatorAggregatesAndProof, "application/octet-stream", "", "unsupported fork version"},
		{"execution payload bid", handler.PostEthV1BeaconExecutionPayloadBid, "application/json", "{}", "Eth-Consensus-Version"},
	} {
		for _, header := range []string{"eip8483", "pq"} {
			t.Run(tc.name+"/"+header, func(t *testing.T) {
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
				request.Header.Set("Content-Type", tc.contentType)
				request.Header.Set("Eth-Consensus-Version", header)
				response := httptest.NewRecorder()
				tc.serve(response, request)
				require.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
				require.Contains(t, response.Body.String(), tc.wantMessage)
			})
		}
	}
}

func TestParseEthConsensusVersionRejectsUnimplementedVersions(t *testing.T) {
	handler := &ApiHandler{}
	for _, apiVersion := range []int{1, 2} {
		version, err := handler.parseEthConsensusVersion("heze", apiVersion)
		require.NoError(t, err)
		require.Equal(t, clparams.HezeVersion, version)
		for _, header := range []string{"eip8483", "pq"} {
			_, err := handler.parseEthConsensusVersion(header, apiVersion)
			require.ErrorContains(t, err, "unsupported fork version")
		}
	}
}
