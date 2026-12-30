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

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestValidatorObjectListMediaType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	for name, serve := range map[string]http.HandlerFunc{
		"beacon_committee_subscriptions": handler.PostEthV1ValidatorBeaconCommitteeSubscription,
		"prepare_beacon_proposer":        handler.PostEthV1ValidatorPrepareBeaconProposal,
		"register_validator":             beaconhttp.HandleEndpointFunc(handler.PostEthV1BuilderRegisterValidator),
	} {
		t.Run(name+"/unsupported media", func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("[]"))
			r.Header.Set("Content-Type", "application/octet-stream")
			w := httptest.NewRecorder()
			serve(w, r)
			require.Equal(t, http.StatusUnsupportedMediaType, w.Code)
			require.JSONEq(t, `{"code":415,"message":"expected application/json"}`, w.Body.String())
		})
	}
}
