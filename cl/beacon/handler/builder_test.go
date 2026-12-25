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

func postRegisterValidator(t *testing.T, handler *ApiHandler, body any) error {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/register_validator", bytes.NewReader(encoded))
	_, err = handler.PostEthV1BuilderRegisterValidator(httptest.NewRecorder(), request)
	return err
}

func TestPostBuilderRegisterValidatorForwardsRegistrations(t *testing.T) {
	registration := testValidatorRegistration()
	client := mock_services.NewMockBuilderClient(gomock.NewController(t))
	client.EXPECT().RegisterValidator(gomock.Any(), []*cltypes.ValidatorRegistration{registration}).Return(nil)
	handler := &ApiHandler{builderClient: client, logger: log.Root()}

	body, err := json.Marshal([]*cltypes.ValidatorRegistration{registration})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/register_validator", bytes.NewReader(body))
	requireEmptyOK(t, handler.PostEthV1BuilderRegisterValidator, req)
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

			err := postRegisterValidator(t, handler, tc.body)

			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
			require.ErrorContains(t, err, "missing a required field")
		})
	}
}
