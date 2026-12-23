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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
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
	copy(proof, bytes.Repeat([]byte{0x11}, clparams.VRFProofChunkSize))

	require.NoError(t, (&eth2.Impl{}).ProcessRandao(s, proof, 0))

	domain := s.BeaconConfig().DomainRandao
	want := sha256.Sum256(append(append(prevMix[:], proof[:clparams.VRFProofChunkSize]...), domain[:]...))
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

func TestProcessParentExecutionPayloadPQFork(t *testing.T) {
	base := clparams.MainnetBeaconConfig
	base.AltairForkEpoch, base.BellatrixForkEpoch, base.CapellaForkEpoch, base.DenebForkEpoch = 0, 0, 0, 0
	base.ElectraForkEpoch, base.FuluForkEpoch, base.GloasForkEpoch, base.HezeForkEpoch, base.PQForkEpoch = 0, 0, 0, 1, 5
	base.ShardCommitteePeriod = base.PQForkEpoch
	hezeRoot, err := cltypes.NewExecutionRequestsWithVersion(&base, clparams.HezeVersion).HashSSZ()
	require.NoError(t, err)
	hezeMismatch := fmt.Sprintf("root %v does not match", hezeRoot)
	forkSlot := base.PQForkEpoch * base.SlotsPerEpoch
	for _, tc := range []struct {
		name               string
		slot               uint64
		wantParent, commit clparams.StateVersion
		extra              string
		wantErr            string
	}{
		{"simultaneous Heze and PQ", forkSlot - 1, clparams.GloasVersion, clparams.GloasVersion, "", hezeMismatch},
		{"skipped Heze", base.SlotsPerEpoch - 1, clparams.GloasVersion, clparams.GloasVersion, "", hezeMismatch},
		{"Gloas parent with exit", base.SlotsPerEpoch - 1, clparams.GloasVersion, clparams.GloasVersion, "exit", "pre-PQ parent"},
		{"Heze parent", forkSlot - 1, clparams.HezeVersion, clparams.HezeVersion, "", ""},
		{"Heze parent with PQ root", forkSlot - 1, clparams.HezeVersion, clparams.PQVersion, "", "does not match"},
		{"validator preregistration", forkSlot - 1, clparams.HezeVersion, clparams.HezeVersion, "validator", "pre-PQ parent"},
		{"builder preregistration", forkSlot - 1, clparams.HezeVersion, clparams.HezeVersion, "builder", "pre-PQ parent"},
		{"voluntary exit", forkSlot - 1, clparams.HezeVersion, clparams.HezeVersion, "exit", "pre-PQ parent"},
		{"first PQ parent", forkSlot, clparams.PQVersion, clparams.PQVersion, "", ""},
		{"first PQ parent with preregistration", forkSlot, clparams.PQVersion, clparams.PQVersion, "validator", ""},
		{"first PQ parent with builder preregistration", forkSlot, clparams.PQVersion, clparams.PQVersion, "builder", ""},
		{"PQ parent with voluntary exit", pqParentBidSlot, clparams.PQVersion, clparams.PQVersion, "exit", ""},
		{"PQ parent with Heze root", forkSlot, clparams.PQVersion, clparams.HezeVersion, "", "does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			if tc.wantParent == clparams.GloasVersion {
				cfg.HezeForkEpoch = (tc.slot + 1) / cfg.SlotsPerEpoch
			}
			childSlot := max(forkSlot, tc.slot+1)
			require.Equal(t, tc.wantParent, cfg.GetCurrentStateVersion(tc.slot/cfg.SlotsPerEpoch))
			require.Equal(t, clparams.PQVersion, cfg.GetCurrentStateVersion(childSlot/cfg.SlotsPerEpoch))
			s := state.New(&cfg)
			s.SetVersion(clparams.PQVersion)
			require.NoError(t, s.SetSlot(childSlot))
			s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: tc.slot})
			block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
			block.Slot = childSlot
			block.Body.SignedExecutionPayloadBid.Message.Slot = childSlot
			block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{1}
			requests := block.Body.ParentExecutionRequests
			parent := cltypes.NewExecutionRequestsWithVersion(&cfg, tc.commit)
			var exiting uint64
			if tc.extra == "exit" {
				exiting = addPQValidator(t, s, pqKeyB)
				require.GreaterOrEqual(t, childSlot/cfg.SlotsPerEpoch, cfg.ShardCommitteePeriod)
			}
			for _, r := range []*cltypes.ExecutionRequests{parent, requests} {
				if tc.wantErr == "" {
					r.Deposits.Append(&solid.DepositRequest{PubKey: common.Bytes48{3}, Amount: cfg.MinDepositAmount})
				}
				if tc.wantParent == clparams.HezeVersion {
					r.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{ValidatorPubkey: common.Bytes48{1}})
					r.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{2}})
				}
				if r == parent && tc.commit != clparams.PQVersion {
					continue
				}
				switch tc.extra {
				case "validator":
					r.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: pqKeyA})
				case "builder":
					r.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{PubKey: pqKeyB})
				case "exit":
					r.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: pqKeyB})
				}
			}
			root, err := parent.HashSSZ()
			require.NoError(t, err)
			s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
				Slot: tc.slot, BuilderIndex: clparams.BuilderIndexSelfBuild, BlockHash: common.Hash{1}, ExecutionRequestsRoot: root,
			})
			err = (&eth2.Impl{}).ProcessParentExecutionPayload(s, block)
			available := s.GetExecutionPayloadAvailability().GetBitAt(int(tc.slot % cfg.SlotsPerHistoricalRoot))
			if tc.extra == "exit" {
				exitEpoch, exitErr := s.ValidatorExitEpoch(int(exiting))
				require.NoError(t, exitErr)
				require.Equal(t, tc.wantErr == "", exitEpoch != cfg.FarFutureEpoch)
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.False(t, available)
				require.Zero(t, s.GetLatestBlockHash())
				require.Zero(t, s.GetValidatorPreregistrations().Len())
				require.Zero(t, s.GetBuilderPreregistrations().Len())
				return
			}
			require.NoError(t, err)
			require.True(t, available)
			require.Equal(t, common.Hash{1}, s.GetLatestBlockHash())
			require.Equal(t, 1, s.GetPendingDeposits().Len())
			require.Equal(t, &solid.PendingDeposit{PubKey: common.Bytes48{3}, Amount: cfg.MinDepositAmount, Slot: childSlot}, s.GetPendingDeposits().Get(0))
			if tc.extra == "validator" {
				require.Equal(t, 1, s.GetValidatorPreregistrations().Len())
				require.Equal(t, pqKeyA, s.GetValidatorPreregistrations().Get(0).PubKey)
			} else if tc.extra == "builder" {
				require.Equal(t, 1, s.GetBuilderPreregistrations().Len())
				require.Equal(t, pqKeyB, s.GetBuilderPreregistrations().Get(0).PubKey)
			}
		})
	}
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

// newXMSSKey returns a seeded XMSS key and its public key in the padded 48-byte state form.
func newXMSSKey(t *testing.T, seed byte) (*leanpq.XmssSecretKey, common.Bytes48) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var padded common.Bytes48
	copy(padded[8:], pubkey[:])
	return key, padded
}

func signXMSS(t *testing.T, key *leanpq.XmssSecretKey, signingRoot [32]byte) []byte {
	t.Helper()
	sig, err := key.Sign(pq.SigningMessage(signingRoot), 0)
	require.NoError(t, err)
	return sig[:]
}

func TestProcessRandaoPQVerifiesVRFProof(t *testing.T) {
	const slot = 40
	key, err := leanpq.VrfKeyFromSeedPruned([32]byte{7}, 0, 64)
	require.NoError(t, err)
	defer key.Close()
	root, err := key.Root()
	require.NoError(t, err)
	proof, err := key.Proof(slot)
	require.NoError(t, err)
	newState := func() *state.CachingBeaconState {
		s := newPQState(t, slot)
		validator := solid.NewValidatorPQ()
		validator.SetVrfRoot(root)
		require.NoError(t, s.AddValidator(validator, 0))
		return s
	}
	validating := &eth2.Impl{FullValidation: true}

	require.NoError(t, validating.ProcessRandao(newState(), proof[:], 0))

	flipped := proof
	flipped[100] ^= 1
	require.ErrorIs(t, validating.ProcessRandao(newState(), flipped[:], 0), pq.ErrInvalidVRFProof)
	require.NoError(t, (&eth2.Impl{}).ProcessRandao(newState(), flipped[:], 0))
}

func TestProcessExecutionPayloadEnvelopePQVerifiesXMSSSignature(t *testing.T) {
	const slot = 3
	cfg := clparams.MainnetBeaconConfig
	key, pubkey := newXMSSKey(t, 1)
	s := newPQState(t, slot)
	validator := solid.NewValidatorPQ()
	validator.SetPublicKey(pubkey)
	require.NoError(t, s.AddValidator(validator, 0))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, cltypes.BuilderEncodingSize(clparams.PQVersion))
	builder := &cltypes.Builder{Pubkey: pubkey}
	builder.SetStateVersion(clparams.PQVersion)
	builders.Append(builder)
	s.SetBuilders(builders)
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: slot})
	domain, err := s.GetDomain(cfg.DomainBeaconBuilder, 0)
	require.NoError(t, err)

	for _, builderIndex := range []uint64{clparams.BuilderIndexSelfBuild, 0} {
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(&cfg, clparams.PQVersion)}
		envelope.Message.BuilderIndex = builderIndex
		envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(nil)
		signingRoot, err := fork.ComputeSigningRoot(envelope.Message, domain)
		require.NoError(t, err)
		envelope.XMSSSignature = signXMSS(t, key, signingRoot)

		err = transition.ValidatingMachine.ProcessExecutionPayloadEnvelope(s, envelope)
		require.ErrorContains(t, err, "beacon_block_root", "builder index %d", builderIndex)

		envelope.XMSSSignature[100] ^= 1
		err = transition.ValidatingMachine.ProcessExecutionPayloadEnvelope(s, envelope)
		require.EqualError(t, err, "ProcessExecutionPayloadEnvelope: invalid envelope signature", "builder index %d", builderIndex)
	}
}
