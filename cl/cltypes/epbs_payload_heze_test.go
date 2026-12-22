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
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func newVersionedEnvelope(cfg *clparams.BeaconChainConfig, version clparams.StateVersion) *SignedExecutionPayloadEnvelope {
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

func TestEnvelopeSignatureForPersistence(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	bls := make([]byte, solid.SignatureSize(clparams.HezeVersion))
	xmss := make([]byte, clparams.XMSSSignatureSize)
	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion, clparams.IzarVersion} {
		t.Run(version.String(), func(t *testing.T) {
			envelope := newVersionedEnvelope(cfg, version)
			want, wrong := bls, xmss
			if version == clparams.IzarVersion {
				want, wrong = xmss, bls
				signed := NewSignedExecutionPayloadEnvelope(cfg, version)
				signed.Message = envelope.Message
				signed.XMSSSignature = xmss
				require.NoError(t, signed.ValidateForPersistence(cfg))
			}
			require.NoError(t, envelope.SetSignatureBytes(want))
			require.NoError(t, envelope.ValidateForPersistence(cfg))
			require.NoError(t, envelope.Clone().(*SignedExecutionPayloadEnvelope).ValidateForPersistence(cfg))
			require.NoError(t, envelope.SetSignatureBytes(wrong))
			require.ErrorContains(t, envelope.ValidateForPersistence(cfg), "signature")
		})
	}
	for _, version := range []clparams.StateVersion{clparams.IzarVersion, clparams.HezeVersion} {
		t.Run(version.String()+"/short XMSS", func(t *testing.T) {
			pq := NewSignedExecutionPayloadEnvelope(cfg, clparams.IzarVersion)
			pq.Message = newVersionedEnvelope(cfg, version).Message
			pq.XMSSSignature = bls
			require.ErrorContains(t, pq.ValidateForPersistence(cfg), "signature")
		})
	}
}

func TestEnvelopeDecodeFollowsTheFork(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := newVersionedEnvelope(cfg, clparams.HezeVersion)
	gloas := newVersionedEnvelope(cfg, clparams.GloasVersion)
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
	envelope := newVersionedEnvelope(cfg, clparams.GloasVersion)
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

func TestPQRegistrationListsDecodeUpToTheConfigLimit(t *testing.T) {
	cfgCopy := clparams.MainnetBeaconConfig
	cfgCopy.MaxValidatorPQRegistrationRequestsPerPayload = 3
	cfgCopy.MaxBuilderPQRegistrationRequestsPerPayload = 5
	cfg := &cfgCopy
	version := clparams.HezeVersion
	for _, kind := range []struct {
		name  string
		limit int
		fill  func(r *ExecutionRequests, n int)
		count func(r *ExecutionRequests) int
	}{
		{"validator", int(cfg.MaxValidatorPQRegistrationRequestsPerPayload), func(r *ExecutionRequests, n int) {
			for range n {
				r.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
			}
		}, func(r *ExecutionRequests) int { return r.ValidatorPQRegistrations.Len() }},
		{"builder", int(cfg.MaxBuilderPQRegistrationRequestsPerPayload), func(r *ExecutionRequests, n int) {
			for range n {
				r.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{})
			}
		}, func(r *ExecutionRequests) int { return r.BuilderPQRegistrations.Len() }},
	} {
		for _, n := range []int{kind.limit, kind.limit + 1} {
			requests := NewExecutionRequestsWithVersion(cfg, version)
			kind.fill(requests, n)
			requestsSSZ, err := requests.EncodeSSZ(nil)
			require.NoError(t, err)
			requestsJSON, err := json.Marshal(requests)
			require.NoError(t, err)

			block := NewSignedBeaconBlock(cfg, version)
			kind.fill(block.Block.Body.ParentExecutionRequests, n)
			blockSSZ, err := block.EncodeSSZ(nil)
			require.NoError(t, err)

			envelope := newVersionedEnvelope(cfg, version)
			kind.fill(envelope.Message.ExecutionRequests, n-kind.count(envelope.Message.ExecutionRequests))
			envelopeSSZ, err := envelope.EncodeSSZ(nil)
			require.NoError(t, err)

			paths := map[string]func() (*ExecutionRequests, error){
				"engine list": func() (*ExecutionRequests, error) {
					return DecodeExecutionRequestsList(cfg, GetExecutionRequestsList(cfg, requests), version)
				},
				"requests DecodeSSZ": func() (*ExecutionRequests, error) {
					out := NewExecutionRequestsWithVersion(cfg, version)
					err := out.DecodeSSZ(requestsSSZ, int(version))
					return out, err
				},
				"requests DecodeSSZStrict": func() (*ExecutionRequests, error) {
					out := NewExecutionRequestsWithVersion(cfg, version)
					err := out.DecodeSSZStrict(requestsSSZ, int(version))
					return out, err
				},
				"block": func() (*ExecutionRequests, error) {
					out := NewSignedBeaconBlock(cfg, version)
					err := out.DecodeSSZ(blockSSZ, int(version))
					return out.Block.Body.ParentExecutionRequests, err
				},
				"envelope": func() (*ExecutionRequests, error) {
					out := &SignedExecutionPayloadEnvelope{Message: NewExecutionPayloadEnvelopeWithVersion(cfg, version), beaconCfg: cfg}
					out.Message.beaconCfg = cfg
					err := out.DecodeSSZ(envelopeSSZ, int(version))
					return out.Message.ExecutionRequests, err
				},
				"JSON": func() (*ExecutionRequests, error) {
					out := NewExecutionRequestsWithVersion(cfg, version)
					return out, json.Unmarshal(requestsJSON, out)
				},
			}
			for path, decode := range paths {
				t.Run(fmt.Sprintf("%s/%d/%s", kind.name, n, path), func(t *testing.T) {
					decoded, err := decode()
					if n > kind.limit {
						require.Error(t, err)
						return
					}
					require.NoError(t, err)
					require.Equal(t, n, kind.count(decoded))
				})
			}

			t.Run(fmt.Sprintf("%s/%d/persistence", kind.name, n), func(t *testing.T) {
				err := envelope.ValidateForPersistence(cfg)
				if n > kind.limit {
					require.ErrorContains(t, err, kind.name+" pq registrations exceed")
					return
				}
				require.NoError(t, err)
			})
		}
	}
}
