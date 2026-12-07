// Copyright 2024 The Erigon Authors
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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestPostEthV1ValidatorPreparation(t *testing.T) {
	_, _, _, _, headState, handler, _, syncedData, _, vp := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	expectHeadState(syncedData, headState)
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req := []ValidatorPreparationPayload{
		{
			ValidatorIndex: 1,
			FeeRecipient:   common.Address{1},
		},
		{
			ValidatorIndex: 2,
			FeeRecipient:   common.Address{2},
		},
	}

	reqByte, err := json.Marshal(req)
	require.NoError(t, err)

	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/prepare_beacon_proposer", bytes.NewBuffer(reqByte))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)

	a1, _ := vp.GetFeeRecipient(1)
	a2, _ := vp.GetFeeRecipient(2)

	require.Equal(t, common.Address{1}, a1)
	require.Equal(t, common.Address{2}, a2)
}

func TestPostEthV1ValidatorPreparationAcceptsFieldNamesInAnyCase(t *testing.T) {
	_, _, _, _, headState, handler, _, syncedData, _, vp := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	expectHeadState(syncedData, headState)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/prepare_beacon_proposer",
		strings.NewReader(`[{"Validator_Index":"1","Fee_Recipient":"0x0100000000000000000000000000000000000000"}]`))

	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	feeRecipient, found := vp.GetFeeRecipient(1)
	require.True(t, found)
	require.Equal(t, common.Address{1}, feeRecipient)
}
