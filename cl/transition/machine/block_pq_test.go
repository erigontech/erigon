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

package machine

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	corestate "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

// pqBlockProcessor fails on every operation that PQ removes from block processing.
type pqBlockProcessor struct {
	parentSlotProcessor
	randaoReveal []byte
}

var errRemovedInPQ = errors.New("removed in PQ")

func (p *pqBlockProcessor) ProcessRandao(_ abstract.BeaconState, reveal []byte, _ uint64) error {
	p.randaoReveal = reveal
	return nil
}

func (*pqBlockProcessor) ProcessSyncAggregate(abstract.BeaconState, *cltypes.SyncAggregate) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessVoluntaryExit(abstract.BeaconState, *cltypes.SignedVoluntaryExit) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessBlsToExecutionChange(abstract.BeaconState, *cltypes.SignedBLSToExecutionChange) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessPayloadAttestation(abstract.BeaconState, *cltypes.PayloadAttestation) error {
	return errRemovedInPQ
}

func TestProcessBlockPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(65))
	require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 63})
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{})
	block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
	block.Slot = 65
	block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	block.Body.VRFProof = (*cltypes.VRFProof)(bytes.Repeat([]byte{7}, clparams.VRFProofSize))
	block.Body.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
	block.Body.ExecutionChanges.Append(&cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}})
	block.Body.PayloadAttestations.Append(&cltypes.PayloadAttestation{})
	p := &pqBlockProcessor{}

	require.NoError(t, ProcessBlock(p, s, block))
	require.Equal(t, block.Body.VRFProof[:], p.randaoReveal)
	require.Equal(t, uint64(63), p.attestationParentSlot)
}

func TestProcessOperationsPQAttestationLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	body := cltypes.NewBeaconBody(&cfg, clparams.PQVersion)
	for range cfg.MaxAttestationsPQ {
		body.Attestations.Append(&solid.Attestation{})
	}
	_, _, _, err := ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.NoError(t, err)

	body.Attestations.Append(&solid.Attestation{})
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.ErrorContains(t, err, "too many attestations")
}

func TestProcessOperationsPQProposerSlashingSkipsBLSBatch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	body := cltypes.NewBeaconBody(&cfg, clparams.PQVersion)
	body.ProposerSlashings.Append(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{BodyRoot: common.Hash{1}}},
	})

	signatures, _, _, err := ProcessOperations(validatingOperationProcessor{}, s, body, 0)
	require.NoError(t, err)
	require.Empty(t, signatures)
}

func TestVerifyPQSignatures(t *testing.T) {
	const slot, builderBidLeaf = 40, 32_768 + 536_870_912 + 9
	cfg := clparams.MainnetBeaconConfig
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{1})
	require.NoError(t, err)
	defer key.Close()
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var statePubkey common.Bytes48
	copy(statePubkey[16:], pubkey[:])
	sign := func(leafIndex uint64, message [32]byte) []byte {
		sig, err := key.Sign(message, uint32(leafIndex))
		require.NoError(t, err)
		return sig[:]
	}

	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(slot))
	validator := solid.NewValidatorPQ()
	validator.SetPublicKey(statePubkey)
	require.NoError(t, s.AddValidator(validator, 0))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, cltypes.BuilderEncodingSize(clparams.PQVersion))
	builder := &cltypes.Builder{Pubkey: statePubkey}
	builder.SetStateVersion(clparams.PQVersion)
	builders.Append(builder)
	s.SetBuilders(builders)

	body := cltypes.NewBeaconBody(&cfg, clparams.PQVersion)
	signedBid := body.SignedExecutionPayloadBid
	signedBid.Message.BuilderIndex = 0
	domain, err := s.GetDomain(cfg.DomainBeaconBuilder, 1)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(signedBid.Message, domain)
	require.NoError(t, err)
	signedBid.XMSSSignature = sign(builderBidLeaf, signingRoot)
	slashing := &cltypes.ProposerSlashing{}
	domain, err = s.GetDomain(cfg.DomainBeaconProposer, 1)
	require.NoError(t, err)
	for i, header := range []**cltypes.SignedBeaconBlockHeader{&slashing.Header1, &slashing.Header2} {
		message := &cltypes.BeaconBlockHeader{Slot: slot - 1, BodyRoot: common.Hash{byte(i)}}
		signingRoot, err := fork.ComputeSigningRoot(message, domain)
		require.NoError(t, err)
		*header = &cltypes.SignedBeaconBlockHeader{Header: message, XMSSSignature: sign(pqcrypto.SlotLeafIndex(slot-1, pqcrypto.LeafOffsetBeaconProposer), signingRoot)}
	}
	body.ProposerSlashings.Append(slashing)

	require.NoError(t, verifyPQSignatures(s, body))

	signedBid.XMSSSignature[100] ^= 1
	err = verifyPQSignatures(s, body)
	require.ErrorIs(t, err, ErrInvalidExecutionPayloadBid)
	require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
	signedBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	require.NoError(t, verifyPQSignatures(s, body))

	slashing.Header2.XMSSSignature[100] ^= 1
	err = verifyPQSignatures(s, body)
	require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
	require.NotErrorIs(t, err, ErrInvalidExecutionPayloadBid)
}

func TestProcessBlockPQVerifiesXMSSSignaturesWithSignatureValidation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	newState := func() *corestate.CachingBeaconState {
		s := corestate.New(&cfg)
		s.SetVersion(clparams.PQVersion)
		require.NoError(t, s.SetSlot(65))
		require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
		return s
	}
	block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
	block.Slot = 65
	block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	block.Body.ProposerSlashings.Append(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{BodyRoot: common.Hash{1}}},
	})

	require.ErrorIs(t, ProcessBlock(&pqBlockProcessor{}, newState(), block), pqcrypto.ErrInvalidSignature)
	require.NoError(t, ProcessBlockWithSignatureValidation(&pqBlockProcessor{}, newState(), block, false))
}

type validatingOperationProcessor struct{ noopBlockOperationProcessor }

func (validatingOperationProcessor) FullValidate() bool { return true }

// newPQAttestationState returns a PQ state at slot 2 with 64 active validators, so each slot of epoch 0
// has one committee of 2 validators. The members of the slot 0 committee get XMSS keys.
func newPQAttestationState(t *testing.T) (*corestate.CachingBeaconState, []*leanpq.XmssSecretKey) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(2))
	newValidator := func() solid.Validator {
		v := solid.NewValidatorPQ()
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		return v
	}
	for range 64 {
		require.NoError(t, s.AddValidator(newValidator(), cfg.MaxEffectiveBalance))
	}
	committee, err := s.GetBeaconCommitee(0, 0)
	require.NoError(t, err)
	require.Len(t, committee, 2)
	keys := make([]*leanpq.XmssSecretKey, len(committee))
	for i, index := range committee {
		key, err := leanpq.XmssSecretKeyFromSeed([32]byte{byte(i + 1)})
		require.NoError(t, err)
		t.Cleanup(key.Close)
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[16:], pubkey[:])
		v := newValidator()
		v.SetPublicKey(padded)
		s.SetValidatorAtIndex(int(index), v)
		keys[i] = key
	}
	return s, keys
}

func TestProcessOperationsPQVerifiesProof(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s, keys := newPQAttestationState(t)
	attestation := &solid.Attestation{
		Data:          &solid.AttestationData{Slot: 0, Target: solid.Checkpoint{Epoch: 0}},
		CommitteeBits: solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ)),
		// both members of the committee, then the length bit
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(cfg.MaxValidatorsPerCommittee)),
	}
	require.NoError(t, attestation.CommitteeBits.SetBitAt(0, true))
	domain, err := s.GetDomain(cfg.DomainBeaconAttester, 0)
	require.NoError(t, err)
	message, err := fork.ComputeSigningRoot(attestation.Data, domain)
	require.NoError(t, err)
	signed := make([]leanpq.XmssSignedMessage, len(keys))
	for i, key := range keys {
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		sig, err := key.Sign(message, uint32(pqcrypto.AttestationLeafIndex(0)))
		require.NoError(t, err)
		signed[i] = leanpq.XmssSignedMessage{PublicKey: pubkey, Message: message, Signature: sig}
	}
	require.NoError(t, leanpq.Setup(0))
	aggregate, err := leanpq.AggregateSignatures(nil, signed, nil)
	require.NoError(t, err)
	defer aggregate.Close()
	proof, err := aggregate.Bytes()
	require.NoError(t, err)

	body := cltypes.NewBeaconBody(&cfg, clparams.PQVersion)
	body.Attestations.Append(attestation)
	require.NoError(t, body.Proof.SetBytes(proof))
	_, _, _, err = ProcessOperations(validatingOperationProcessor{}, s, body, 0)
	require.NoError(t, err)

	proof[len(proof)/2] ^= 1
	require.NoError(t, body.Proof.SetBytes(proof))
	_, _, _, err = ProcessOperations(validatingOperationProcessor{}, s, body, 0)
	require.ErrorIs(t, err, pqcrypto.ErrInvalidProof)
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.NoError(t, err)
}
