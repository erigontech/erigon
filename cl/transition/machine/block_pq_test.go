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
	block.Body.VRFProof = bytes.Repeat([]byte{7}, clparams.VRFProofSize)
	block.Body.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
	block.Body.ExecutionChanges.Append(&cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}})
	block.Body.PayloadAttestations.Append(&cltypes.PayloadAttestation{})
	p := &pqBlockProcessor{}

	require.NoError(t, ProcessBlock(p, s, block))
	require.Equal(t, block.Body.VRFProof, p.randaoReveal)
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
