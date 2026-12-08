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

package eth2_test

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
)

func newPQState(t *testing.T, slot uint64) *state.CachingBeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(slot))
	return s
}

func TestProcessRandaoPQMixesVRFSecret(t *testing.T) {
	s := newPQState(t, 40)
	prevMix := common.Hash{0xaa}
	require.NoError(t, s.SetRandaoMixAt(1, prevMix))
	proof := bytes.Repeat([]byte{0x22}, clparams.VRFProofSize)
	copy(proof, bytes.Repeat([]byte{0x11}, 32))

	require.NoError(t, (&eth2.Impl{}).ProcessRandao(s, proof, 0))

	domain := s.BeaconConfig().DomainRandao
	want := sha256.Sum256(append(append(prevMix[:], proof[:32]...), domain[:]...))
	require.Equal(t, want, s.GetRandaoMixes(1))
	require.Error(t, (&eth2.Impl{}).ProcessRandao(s, proof[:96], 0))
}

func TestProcessExecutionPayloadBidPQSelfBuildSignature(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	newBlock := func() *cltypes.BeaconBlock {
		block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
		block.Slot = 1
		signedBid := block.Body.SignedExecutionPayloadBid
		signedBid.Message.Slot = 1
		signedBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
		signedBid.Message.BlockHash = common.Hash{1}
		signedBid.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
		return block
	}
	newState := func() *state.CachingBeaconState {
		s := newPQState(t, 1)
		s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{})
		return s
	}

	block := newBlock()
	s := newState()
	require.NoError(t, (&eth2.Impl{}).ProcessExecutionPayloadBid(s, block))
	require.Equal(t, common.Hash{1}, s.GetLatestExecutionPayloadBid().BlockHash)

	block = newBlock()
	block.Body.SignedExecutionPayloadBid.XMSSSignature[100] = 1
	require.ErrorContains(t, (&eth2.Impl{}).ProcessExecutionPayloadBid(newState(), block), "self-build bid must have zero signature")

	block = newBlock()
	block.Body.SignedExecutionPayloadBid.XMSSSignature = nil
	require.ErrorContains(t, (&eth2.Impl{}).ProcessExecutionPayloadBid(newState(), block), "self-build bid must have zero signature")
}

func TestIsAttestationApplicablePQInclusionDelay(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQState(t, 10)
	attestation := &solid.Attestation{
		Data:            &solid.AttestationData{Slot: 9},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ)),
		AggregationBits: solid.NewBitList(0, 1),
	}
	require.NoError(t, attestation.CommitteeBits.SetBitAt(0, true))

	require.ErrorContains(t, eth2.IsAttestationApplicable(s, attestation), "attestation slot not in range")
	attestation.Data.Slot = 8
	require.NoError(t, eth2.IsAttestationApplicable(s, attestation))
}

func TestProcessParentExecutionPayloadPQRejectsRequestsOfEmptyParent(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQState(t, 2)
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{1}})
	block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
	block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{2}
	block.Body.ParentExecutionRequests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{})

	err := (&eth2.Impl{}).ProcessParentExecutionPayload(s, block)

	require.ErrorContains(t, err, "parent was empty but parent_execution_requests is not empty")
}

func TestApplyParentExecutionPayloadPQRequestLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name   string
		limit  uint64
		append func(*cltypes.ExecutionRequests)
	}{
		{"validator preregistration", cfg.MaxValidatorPreregistrationRequestsPerPayload, func(r *cltypes.ExecutionRequests) {
			r.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{})
		}},
		{"builder preregistration", cfg.MaxBuilderPreregistrationRequestsPerPayload, func(r *cltypes.ExecutionRequests) {
			r.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{})
		}},
		{"voluntary exit", cfg.MaxVoluntaryExitRequestsPerPayload, func(r *cltypes.ExecutionRequests) {
			r.VoluntaryExits.Append(&solid.VoluntaryExitRequest{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQState(t, 2)
			s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{})
			requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.PQVersion)
			for range tc.limit + 1 {
				tc.append(requests)
			}

			err := (&eth2.Impl{}).ApplyParentExecutionPayload(s, requests)

			require.ErrorContains(t, err, "too many "+tc.name+" requests")
		})
	}
}
