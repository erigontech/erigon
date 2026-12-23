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
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	mock_services "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
)

func pqTestSignedExecutionPayloadEnvelope(cfg *clparams.BeaconChainConfig) *cltypes.SignedExecutionPayloadEnvelope {
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(cfg, clparams.IzarVersion)
	payload := envelope.Message.Payload
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewProgressiveTransactionsSSZ()
	payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Message.ExecutionRequests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Bytes40{1}})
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
		root: {Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(cfg, clparams.IzarVersion)}},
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

	recorder = post(clparams.IzarVersion)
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
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	block.Block.Slot = 3
	block.XMSSSignature = pqXMSSSignature()
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/octet-stream")
	parsed, err := handler.parseRequestBeaconBlock(clparams.IzarVersion, request)
	require.NoError(t, err)
	require.Equal(t, block.XMSSSignature, parsed.SignedBlock.XMSSSignature)
	want, err := block.HashSSZ()
	require.NoError(t, err)
	got, err := parsed.SignedBlock.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// At PQ a payload attestation message carries an XMSS signature, in JSON and SSZ, and needs the `pq` version.
func TestPostPayloadAttestationsPQ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg = pqConfig()
	ctrl := gomock.NewController(t)
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	handler.payloadAttestationService = attestationService
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	handler.gossipManager = gossipManager

	data := &cltypes.PayloadAttestationData{BeaconBlockRoot: common.Hash{1}, Slot: 12, PayloadPresent: true, BlobDataAvailable: true}
	encodedData, err := data.EncodeSSZ(nil)
	require.NoError(t, err)
	wantSSZ := append(append(binary.LittleEndian.AppendUint64(nil, 5), encodedData...), pqXMSSSignature()...)
	jsonBody := fmt.Sprintf(`[{"validator_index":"5","data":{"beacon_block_root":"%s","slot":"12","payload_present":true,`+
		`"blob_data_available":true},"signature":"%s"}]`, common.Hash{1}.Hex(), hexutil.Encode(pqXMSSSignature()))

	var received []*cltypes.PayloadAttestationMessage
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, msg *cltypes.PayloadAttestationMessage, publish func() error) error {
			received = append(received, msg)
			return publish()
		},
	).Times(2)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNamePayloadAttestation, wantSSZ).Return(nil).Times(2)

	post := func(version clparams.StateVersion, contentType string, body []byte) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(body))
		request.Header.Set("Content-Type", contentType)
		request.Header.Set("Eth-Consensus-Version", version.String())
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)
		return recorder
	}
	recorder := post(clparams.GloasVersion, "application/json", []byte(jsonBody))
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	unsigned := fmt.Sprintf(`[{"validator_index":"5","data":{"beacon_block_root":%q,"slot":"12"}}]`, common.Hash{1}.Hex())
	recorder = post(clparams.IzarVersion, "application/json", []byte(unsigned))
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Empty(t, received)

	recorder = post(clparams.IzarVersion, "application/json", []byte(jsonBody))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	recorder = post(clparams.IzarVersion, "application/octet-stream", wantSSZ)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Len(t, received, 2)
	for _, msg := range received {
		require.Equal(t, uint64(5), msg.ValidatorIndex)
		require.Equal(t, data, msg.Data)
		require.Equal(t, pqXMSSSignature(), msg.XMSSSignature)
	}
}

func TestPostPayloadAttestationLimitPQ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := pqConfig()
	handler.beaconChainCfg = cfg
	ctrl := gomock.NewController(t)
	service := mock_services.NewMockPayloadAttestationService(ctrl)
	handler.payloadAttestationService = service
	count := 0
	service.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *cltypes.PayloadAttestationMessage, func() error) error {
			count++
			return nil
		},
	).AnyTimes()
	msg := &cltypes.PayloadAttestationMessage{Data: &cltypes.PayloadAttestationData{Slot: 12}, XMSSSignature: pqXMSSSignature()}
	msg.SetVersion(clparams.IzarVersion)
	ssz, err := msg.EncodeSSZ(nil)
	require.NoError(t, err)
	for _, size := range []int{32, 8} {
		if size == 8 {
			clparams.ApplyMinimalPreset(cfg)
		}
		for _, n := range []int{size, size + 1} {
			messages := make([]*cltypes.PayloadAttestationMessage, n)
			for i := range messages {
				messages[i] = msg
			}
			body, err := json.Marshal(messages)
			require.NoError(t, err)
			for contentType, payload := range map[string][]byte{"application/json": body, "application/octet-stream": bytes.Repeat(ssz, n)} {
				t.Run(fmt.Sprintf("%d/%s", n, contentType), func(t *testing.T) {
					count = 0
					request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(payload))
					request.Header.Set("Content-Type", contentType)
					request.Header.Set("Eth-Consensus-Version", "izar")
					recorder := httptest.NewRecorder()
					handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)
					if n == size {
						require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
						require.Equal(t, size, count)
					} else {
						require.Equal(t, http.StatusBadRequest, recorder.Code)
						require.Zero(t, count)
					}
				})
			}
		}
	}
}

// At PQ signed proposer preferences carry an XMSS signature and need the `pq` version.
func TestPostValidatorProposerPreferencesPQ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg = pqConfig()
	service := mock_services.NewMockProposerPreferencesService(gomock.NewController(t))
	handler.proposerPreferencesService = service

	message := &cltypes.ProposerPreferences{
		DependentRoot: common.Hash{2}, ProposalSlot: 40, ValidatorIndex: 1, FeeRecipient: common.Address{3}, TargetGasLimit: 30_000_000,
	}
	jsonBody := fmt.Sprintf(`[{"message":{"dependent_root":"%s","proposal_slot":"40","validator_index":"1","fee_recipient":"%s",`+
		`"target_gas_limit":"30000000"},"signature":"%s"}]`, common.Hash{2}.Hex(), common.Address{3}.Hex(), hexutil.Encode(pqXMSSSignature()))

	var received []*cltypes.SignedProposerPreferences
	service.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *cltypes.SignedProposerPreferences) error {
			received = append(received, msg)
			return nil
		},
	)

	const path = "/eth/v1/validator/proposer_preferences"
	recorder := postVersioned(t, handler.PostEthV1ValidatorProposerPreferences, path, clparams.GloasVersion, jsonBody)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Empty(t, received)

	recorder = postVersioned(t, handler.PostEthV1ValidatorProposerPreferences, path, clparams.IzarVersion, jsonBody)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Len(t, received, 1)
	require.Equal(t, message, received[0].Message)
	require.Equal(t, pqXMSSSignature(), received[0].XMSSSignature)
	encoded, err := received[0].EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, encoded, message.EncodingSizeSSZ()+clparams.XMSSSignatureSize)
}
