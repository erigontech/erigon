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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func testValidatorRegistration() *cltypes.ValidatorRegistration {
	return &cltypes.ValidatorRegistration{
		Message: cltypes.ValidatorRegistrationMessage{
			FeeRecipient: common.Address{1},
			GasLimit:     "30000000",
			Timestamp:    "1",
			PubKey:       common.Bytes48{2},
		},
		Signature: common.Bytes96{3},
	}
}

func registerValidatorRequest(t *testing.T, body any) *http.Request {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	return httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/register_validator", bytes.NewReader(encoded))
}

func TestPostBuilderRegisterValidatorForwardsRegistrations(t *testing.T) {
	registration := testValidatorRegistration()
	client := mock_services.NewMockBuilderClient(gomock.NewController(t))
	client.EXPECT().RegisterValidator(gomock.Any(), []*cltypes.ValidatorRegistration{registration}).Return(nil)
	handler := &ApiHandler{builderClient: client, logger: log.Root()}

	requireEmptyOK(t, handler.PostEthV1BuilderRegisterValidator, registerValidatorRequest(t, []*cltypes.ValidatorRegistration{registration}))
}

func TestPostBuilderRegisterValidatorRejectsMissingFields(t *testing.T) {
	registration := testValidatorRegistration()
	for _, tc := range []struct {
		name string
		body any
	}{
		{name: "empty element", body: []map[string]any{{}}},
		{name: "empty message", body: []map[string]any{{"message": map[string]any{}, "signature": registration.Signature}}},
		{name: "missing signature", body: []map[string]any{{"message": registration.Message}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &ApiHandler{builderClient: mock_services.NewMockBuilderClient(gomock.NewController(t)), logger: log.Root()}

			_, err := handler.PostEthV1BuilderRegisterValidator(httptest.NewRecorder(), registerValidatorRequest(t, tc.body))

			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
			require.ErrorContains(t, err, "missing a required field")
		})
	}
}
