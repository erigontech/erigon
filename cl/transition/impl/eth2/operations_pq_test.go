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
	s.SetVersion(clparams.IzarVersion)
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
		block := cltypes.NewBeaconBlock(&cfg, clparams.IzarVersion)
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

func TestIsAttestationApplicableIzarInclusionDelay(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQState(t, 10)
	attestation := &solid.Attestation{
		Data:            &solid.AttestationData{Slot: 10},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
		AggregationBits: solid.NewBitList(0, 1),
	}
	require.NoError(t, attestation.CommitteeBits.SetBitAt(0, true))

	require.ErrorContains(t, eth2.IsAttestationApplicable(s, attestation), "attestation slot not in range")
	attestation.Data.Slot = 9
	require.NoError(t, eth2.IsAttestationApplicable(s, attestation))
}

func TestProcessParentExecutionPayloadPQRejectsRequestsOfEmptyParent(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQState(t, 2)
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{1}})
	block := cltypes.NewBeaconBlock(&cfg, clparams.IzarVersion)
	block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{2}
	block.Body.ParentExecutionRequests.Withdrawals.Append(&solid.WithdrawalRequest{})

	err := (&eth2.Impl{}).ProcessParentExecutionPayload(s, block)

	require.ErrorContains(t, err, "parent was empty but parent_execution_requests is not empty")
}

func TestProcessParentExecutionPayloadIzarChecksPreForkBid(t *testing.T) {
	root := func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash {
		h, err := r.HashSSZ()
		require.NoError(t, err)
		return h
	}
	hezeRoot := func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash { return root(t, r.ToHeze()) }
	gloasRoot := func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash { return root(t, r.ToGloas()) }
	for _, tt := range []struct {
		name          string
		hezeForkEpoch uint64
		parentEpoch   uint64
		withPQReg     bool
		committed     func(*testing.T, *cltypes.ExecutionRequests) common.Hash
		wantErrorMsg  string
	}{
		{"pre-fork Heze parent committed to Heze root", 0, 1, false, hezeRoot, ""},
		{"pre-fork Heze parent committed to Izar root", 0, 1, false, root, ""},
		{"post-fork Izar parent committed to Izar root", 0, 2, false, root, ""},
		{"post-fork Izar parent committed to mismatched root", 0, 2, false, gloasRoot, "does not match"},
		{"pre-Heze parent committed to Gloas root", 2, 1, false, gloasRoot, ""},
		{"pre-Heze parent with PQ registration requests", 2, 1, true, gloasRoot, "pre-fork parent cannot carry PQ registration requests"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.HezeForkEpoch = tt.hezeForkEpoch
			cfg.IzarForkEpoch = 2
			s := state.New(&cfg)
			s.SetVersion(clparams.IzarVersion)
			require.NoError(t, s.SetSlot(3*cfg.SlotsPerEpoch))
			parentSlot := tt.parentEpoch*cfg.SlotsPerEpoch + 1
			s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: parentSlot})
			requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.IzarVersion)
			requests.Withdrawals.Append(&solid.WithdrawalRequest{ValidatorPubKey: common.Bytes48{9}})
			if tt.withPQReg {
				requests.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
			}
			s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
				Slot:                  parentSlot,
				BlockHash:             common.Hash{1},
				ExecutionRequestsRoot: tt.committed(t, requests),
			})
			block := cltypes.NewBeaconBlock(&cfg, clparams.IzarVersion)
			block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{1}
			block.Body.ParentExecutionRequests = requests

			err := (&eth2.Impl{}).ProcessParentExecutionPayload(s, block)
			if tt.wantErrorMsg != "" {
				require.ErrorContains(t, err, tt.wantErrorMsg)
				return
			}
			require.NoError(t, err)
			require.True(t, s.GetExecutionPayloadAvailability().GetBitAt(int(parentSlot)))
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
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, cltypes.BuilderEncodingSize(clparams.IzarVersion))
	builder := &cltypes.Builder{Pubkey: pubkey}
	builder.SetStateVersion(clparams.IzarVersion)
	builders.Append(builder)
	s.SetBuilders(builders)
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: slot})
	domain, err := s.GetDomain(cfg.DomainBeaconBuilder, 0)
	require.NoError(t, err)

	for _, builderIndex := range []uint64{clparams.BuilderIndexSelfBuild, 0} {
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(&cfg, clparams.IzarVersion)}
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

func TestBlockVerificationObserverIsolation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	empty := solid.NewDynamicListSSZ[*solid.Attestation](int(cfg.MaxAttestationsIzar))
	var callsA, callsB []uint64
	implA := &eth2.Impl{
		FullValidation: true,
		BlockVerificationObserver: func(ev eth2.BlockVerificationEvent) {
			callsA = append(callsA, ev.Slot)
		},
	}
	implB := &eth2.Impl{
		FullValidation: true,
		BlockVerificationObserver: func(ev eth2.BlockVerificationEvent) {
			callsB = append(callsB, ev.Slot)
		},
	}
	implNone := &eth2.Impl{FullValidation: true}

	require.NoError(t, implA.ProcessAttestations(newPQState(t, 11), empty, 10))
	require.NoError(t, implB.ProcessAttestations(newPQState(t, 22), empty, 21))
	require.NoError(t, implNone.ProcessAttestations(newPQState(t, 33), empty, 32))

	require.Equal(t, []uint64{11}, callsA)
	require.Equal(t, []uint64{22}, callsB)
}

func TestProcessAttesterSlashingSkipsSignaturesWithoutFullValidation(t *testing.T) {
	s := newPQState(t, 64)
	cfg := s.BeaconConfig()
	v := solid.NewValidatorPQ()
	v.SetActivationEpoch(0)
	v.SetExitEpoch(cfg.FarFutureEpoch)
	v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
	v.SetEffectiveBalance(cfg.MinActivationBalance)
	require.NoError(t, s.AddValidator(v, cfg.MinActivationBalance))
	// ProcessAttesterSlashing calls SlashValidator which reads attesting set balance at current epoch.
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	epoch := state.Epoch(s)
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)

	makeIndexed := func(index uint64, targetRoot byte, sigCount int) *cltypes.IndexedAttestation {
		att := cltypes.NewIndexedAttestation(clparams.IzarVersion)
		att.AttestingIndices.Append(index)
		att.Data.Target.Epoch = 1
		att.Data.Target.Root = common.Hash{targetRoot}
		for range sigCount {
			att.XMSSSignatures.Append(&solid.XMSSSignature{0x11})
		}
		return att
	}

	// Out-of-range index and mismatched signature count are still rejected without FullValidation.
	bad := &cltypes.AttesterSlashing{
		Attestation_1: makeIndexed(1, 1, 1),
		Attestation_2: makeIndexed(1, 2, 1),
	}
	require.ErrorContains(t, transition.DefaultMachine.ProcessAttesterSlashing(s, bad), "out of range")
	badCount := &cltypes.AttesterSlashing{
		Attestation_1: makeIndexed(0, 1, 0),
		Attestation_2: makeIndexed(0, 2, 1),
	}
	require.ErrorContains(t, transition.DefaultMachine.ProcessAttesterSlashing(s, badCount), "signature count")

	// Dummy signatures fail with FullValidation and succeed without it.
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: makeIndexed(0, 1, 1),
		Attestation_2: makeIndexed(0, 2, 1),
	}
	require.ErrorContains(t, transition.ValidatingMachine.ProcessAttesterSlashing(s, slashing), "XMSS")
	require.NoError(t, transition.DefaultMachine.ProcessAttesterSlashing(s, slashing))
	require.True(t, s.ValidatorSet().Get(0).Slashed())
}
