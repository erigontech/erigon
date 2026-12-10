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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func pqTestSignedExecutionPayloadEnvelope(cfg *clparams.BeaconChainConfig) *cltypes.SignedExecutionPayloadEnvelope {
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(cfg, clparams.PQVersion)
	payload := envelope.Message.Payload
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewProgressiveTransactionsSSZ()
	payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Message.ExecutionRequests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Hash{1}})
	envelope.XMSSSignature = pqXMSSSignature()
	return envelope
}

// At PQ the envelope contents JSON carries the XMSS signature and the PQ request lists, and needs the `pq` version.
func TestPostExecutionPayloadEnvelopeContentsPQ(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := pqConfig()
	handler.beaconChainCfg = cfg

	root := common.Hash{1}
	envelope := pqTestSignedExecutionPayloadEnvelope(cfg)
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
		root: {Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(cfg, clparams.PQVersion)}},
	}
	fcu.Blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	var validated *cltypes.SignedExecutionPayloadEnvelope
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		validated = envelope
		return nil
	}
	encoded, err := json.Marshal(envelope)
	require.NoError(t, err)
	post := func(version clparams.StateVersion) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"signed_execution_payload_envelope":%s,"kzg_proofs":[],"blobs":[]}`, encoded)
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=consensus", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Blob-Data-Included", "true")
		request.Header.Set("Eth-Consensus-Version", version.String())
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	recorder := post(clparams.GloasVersion)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Nil(t, validated)

	recorder = post(clparams.PQVersion)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.NotNil(t, validated)
	want, err := envelope.HashSSZ()
	require.NoError(t, err)
	got, err := validated.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// A published PQ block in SSZ carries the XMSS signature.
func TestParseRequestBeaconBlockSSZPQ(t *testing.T) {
	cfg := pqConfig()
	handler := &ApiHandler{beaconChainCfg: cfg}
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.PQVersion)
	block.Block.Slot = 3
	block.XMSSSignature = pqXMSSSignature()
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/octet-stream")
	parsed, err := handler.parseRequestBeaconBlock(clparams.PQVersion, request)
	require.NoError(t, err)
	require.Equal(t, block.XMSSSignature, parsed.SignedBlock.XMSSSignature)
	want, err := block.HashSSZ()
	require.NoError(t, err)
	got, err := parsed.SignedBlock.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}
