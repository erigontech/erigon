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

package cltypes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func newVersionedEnvelope(version clparams.StateVersion) *SignedExecutionPayloadEnvelope {
	cfg := &clparams.MainnetBeaconConfig
	envelope := &SignedExecutionPayloadEnvelope{Message: NewExecutionPayloadEnvelopeWithVersion(cfg, version), beaconCfg: cfg}
	envelope.Message.beaconCfg = cfg
	envelope.Message.Payload.Extra = solid.NewExtraData()
	envelope.Message.Payload.Withdrawals = solid.NewStaticListSSZ[*Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{0xc0}})
	envelope.Message.ExecutionRequests.BuilderExits.Append(&solid.BuilderExitRequest{})
	if version >= clparams.HezeVersion {
		pq := &solid.BuilderPQRegistrationRequest{}
		pq.PQData[0] = 1
		envelope.Message.ExecutionRequests.BuilderPQRegistrations.Append(pq)
	}
	return envelope
}

func TestEnvelopeDecodeFollowsTheFork(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := newVersionedEnvelope(clparams.HezeVersion)
	gloas := newVersionedEnvelope(clparams.GloasVersion)
	hezeEncoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, hezeEncoded, heze.EncodingSizeSSZ())

	decode := func(encoded []byte, version clparams.StateVersion) (*SignedExecutionPayloadEnvelope, error) {
		decoded := &SignedExecutionPayloadEnvelope{Message: NewExecutionPayloadEnvelopeWithVersion(cfg, version), beaconCfg: cfg}
		decoded.Message.beaconCfg = cfg
		err := decoded.DecodeSSZStrict(encoded, int(version))
		return decoded, err
	}

	decodedHeze, err := decode(hezeEncoded, clparams.HezeVersion)
	require.NoError(t, err)
	require.Equal(t, 1, decodedHeze.Message.ExecutionRequests.BuilderPQRegistrations.Len())
	require.NoError(t, decodedHeze.ValidateForConfig(cfg))
	wantRoot, err := heze.Message.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := decodedHeze.Message.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)

	decodedGloas, err := decode(gloasEncoded, clparams.GloasVersion)
	require.NoError(t, err)
	require.Nil(t, decodedGloas.Message.ExecutionRequests.BuilderPQRegistrations)
	require.NoError(t, decodedGloas.ValidateForConfig(cfg))

	_, err = decode(hezeEncoded, clparams.GloasVersion)
	require.Error(t, err)
	_, err = decode(gloasEncoded, clparams.HezeVersion)
	require.Error(t, err)

	reused := &SignedExecutionPayloadEnvelope{Message: NewExecutionPayloadEnvelopeWithVersion(cfg, clparams.GloasVersion), beaconCfg: cfg}
	reused.Message.beaconCfg = cfg
	require.NoError(t, reused.DecodeSSZStrict(hezeEncoded, int(clparams.HezeVersion)))
	require.Equal(t, 1, reused.Message.ExecutionRequests.BuilderPQRegistrations.Len())
}

func TestValidateExecutionPayloadEnvelopeCommitmentsRejectsOtherLayout(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := NewSignedBeaconBlock(cfg, clparams.HezeVersion)
	envelope := newVersionedEnvelope(clparams.GloasVersion)
	envelope.Message.Payload.SlotNumber = block.Block.Slot
	envelope.Message.ParentBeaconBlockRoot = block.Block.ParentRoot
	bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
	var err error
	bid.ExecutionRequestsRoot, err = envelope.Message.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot, err = block.Block.HashSSZ()
	require.NoError(t, err)

	err = ValidateExecutionPayloadEnvelopeBidCommitments(cfg, block, envelope)
	require.ErrorContains(t, err, "execution requests version")
}
