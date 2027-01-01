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

package transition_test

import (
	"encoding/binary"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

// specKey is the private key of validator index in the consensus spec tests.
func specKey(t testing.TB, index uint64) *bls.PrivateKey {
	t.Helper()
	var b [32]byte
	binary.BigEndian.PutUint64(b[24:], index+1)
	key, err := bls.NewPrivateKeyFromBytes(b[:])
	require.NoError(t, err)
	return key
}

func wrongSignature(t testing.TB) (sig common.Bytes96) {
	copy(sig[:], specKey(t, 1000).Sign(make([]byte, 32)).Bytes())
	return sig
}

func signBlock(t testing.TB, pre *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	domain, err := pre.GetDomain(pre.BeaconConfig().DomainBeaconProposer, block.Block.Slot/pre.BeaconConfig().SlotsPerEpoch)
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	copy(block.Signature[:], specKey(t, block.Block.ProposerIndex).Sign(root[:]).Bytes())
}

// sealBlock gives a changed block the state root and the proposer signature that make it valid again.
func sealBlock(t testing.TB, pre *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	post, err := pre.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.TransitionStateForReplay(post, block, nil))
	block.Block.StateRoot, err = post.HashSSZ()
	require.NoError(t, err)
	signBlock(t, pre, block)
}

// gloasBlock returns a block with attestations, a sync aggregate and a payload attestation, and its parent state.
func gloasBlock(t testing.TB) (*state.CachingBeaconState, *cltypes.SignedBeaconBlock) {
	t.Helper()
	f := tests.GetGloasFixture("missed_slot_payload_availability", false, 0)
	pre := f.PreState
	require.NoError(t, transition.TransitionState(pre, f.Blocks[0], nil, true))
	block := f.Blocks[1]
	require.NotZero(t, block.Block.Body.Attestations.Len())
	advanced, err := pre.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, block.Block.Slot))
	addSyncAggregate(t, advanced, block.Block.Body)
	addPayloadAttestation(t, advanced, block.Block)
	sealBlock(t, pre, block)
	return pre, block
}

func addSyncAggregate(t testing.TB, s *state.CachingBeaconState, body *cltypes.BeaconBody) {
	t.Helper()
	indices, err := s.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	previousSlot := s.Slot() - 1
	domain, err := fork.Domain(s.Fork(), previousSlot/s.BeaconConfig().SlotsPerEpoch, s.BeaconConfig().DomainSyncCommittee, s.GenesisValidatorsRoot())
	require.NoError(t, err)
	blockRoot, err := s.GetBlockRootAtSlot(previousSlot)
	require.NoError(t, err)
	msg := crypto.Sha256(blockRoot[:], domain)
	var signatures [][]byte
	body.SyncAggregate.SyncCommiteeBits[0] = 0b111
	for _, index := range indices[:3] {
		signatures = append(signatures, specKey(t, index).Sign(msg[:]).Bytes())
	}
	aggregate, err := bls.AggregateSignatures(signatures)
	require.NoError(t, err)
	copy(body.SyncAggregate.SyncCommiteeSignature[:], aggregate)
}

func addPayloadAttestation(t testing.TB, s *state.CachingBeaconState, block *cltypes.BeaconBlock) {
	t.Helper()
	cfg := s.BeaconConfig()
	attestation := &cltypes.PayloadAttestation{
		AggregationBits: solid.NewBitVector(int(cfg.PtcSize)),
		Data:            &cltypes.PayloadAttestationData{BeaconBlockRoot: block.ParentRoot, Slot: block.Slot - 1},
	}
	require.NoError(t, attestation.AggregationBits.SetBitAt(0, true))
	indexed, err := s.GetIndexedPayloadAttestation(attestation)
	require.NoError(t, err)
	domain, err := s.GetDomain(cfg.DomainPtcAttester, attestation.Data.Slot/cfg.SlotsPerEpoch)
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(attestation.Data, domain)
	require.NoError(t, err)
	var signatures [][]byte
	for i := range indexed.AttestingIndices.Length() {
		signatures = append(signatures, specKey(t, indexed.AttestingIndices.Get(i)).Sign(root[:]).Bytes())
	}
	aggregate, err := bls.AggregateSignatures(signatures)
	require.NoError(t, err)
	copy(attestation.Signature[:], aggregate)
	block.Body.PayloadAttestations.Append(attestation)
}

// addExitAndExecutionChange adds the two operations whose processing writes validator records.
func addExitAndExecutionChange(t testing.TB, pre *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg := pre.BeaconConfig()
	cfg.ShardCommitteePeriod = 0

	exit := &cltypes.VoluntaryExit{ValidatorIndex: 200}
	domain, err := fork.ComputeDomain(cfg.DomainVoluntaryExit[:], utils.Uint32ToBytes4(uint32(cfg.CapellaForkVersion)), pre.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(exit, domain)
	require.NoError(t, err)
	signedExit := &cltypes.SignedVoluntaryExit{VoluntaryExit: exit}
	copy(signedExit.Signature[:], specKey(t, 200).Sign(root[:]).Bytes())
	block.Block.Body.VoluntaryExits.Append(signedExit)

	from := specKey(t, 2000)
	change := &cltypes.BLSToExecutionChange{ValidatorIndex: 201}
	copy(change.From[:], bls.CompressPublicKey(from.PublicKey()))
	credentials := common.Hash(crypto.Sha256(change.From[:]))
	credentials[0] = byte(cfg.BLSWithdrawalPrefixByte)
	require.NoError(t, pre.SetWithdrawalCredentialForValidatorAtIndex(201, credentials))
	domain, err = fork.ComputeDomain(cfg.DomainBLSToExecutionChange[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), pre.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err = fork.ComputeSigningRoot(change, domain)
	require.NoError(t, err)
	signedChange := &cltypes.SignedBLSToExecutionChange{Message: change}
	copy(signedChange.Signature[:], from.Sign(root[:]).Bytes())
	block.Block.Body.ExecutionChanges.Append(signedChange)
	sealBlock(t, pre, block)
}

func transitionCopy(t testing.TB, pre *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) (*state.CachingBeaconState, error) {
	t.Helper()
	s, err := pre.Copy()
	require.NoError(t, err)
	return s, transition.TransitionState(s, block, nil, true)
}

func requireNoSignatureCheckRunning(t testing.TB) {
	t.Helper()
	buf := make([]byte, 1<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	require.NotContains(t, stacks, "cl/utils/bls.")
	require.NotContains(t, stacks, "IsValidUniqueIndexedAttestation")
}

func TestGloasSignatureChecksAcceptValidBlock(t *testing.T) {
	for _, test := range []struct {
		name string
		add  func(testing.TB, *state.CachingBeaconState, *cltypes.SignedBeaconBlock)
	}{
		{name: "background"},
		{name: "with voluntary exit and execution change", add: addExitAndExecutionChange},
	} {
		t.Run(test.name, func(t *testing.T) {
			pre, block := gloasBlock(t)
			if test.add != nil {
				test.add(t, pre, block)
			}
			reference, err := pre.Copy()
			require.NoError(t, err)
			require.NoError(t, machine.TransitionState(transition.ValidatingMachine, reference, block))
			want, err := reference.HashSSZ()
			require.NoError(t, err)

			post, err := transitionCopy(t, pre, block)
			require.NoError(t, err)
			requireNoSignatureCheckRunning(t)
			got, err := post.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestGloasSignatureChecksRejectBadSignatures(t *testing.T) {
	badAttestation := func(t testing.TB, b *cltypes.BeaconBody) {
		b.Attestations.Get(0).Signature = wrongSignature(t)
	}
	for _, test := range []struct {
		name    string
		corrupt func(testing.TB, *cltypes.BeaconBody)
		errText string
	}{
		{"attestation", badAttestation, "invalid aggregate signature"},
		{"randao", func(t testing.TB, b *cltypes.BeaconBody) { b.RandaoReveal = wrongSignature(t) }, "block signature validation failed"},
		{"payload attestation", func(t testing.TB, b *cltypes.BeaconBody) {
			b.PayloadAttestations.Get(0).Signature = wrongSignature(t)
		}, "block signature validation failed"},
		{"sync aggregate", func(t testing.TB, b *cltypes.BeaconBody) {
			b.SyncAggregate.SyncCommiteeSignature = wrongSignature(t)
		}, "cannot validate sync committee signature"},
		{"attestation before a failing operation", func(t testing.TB, b *cltypes.BeaconBody) {
			badAttestation(t, b)
			b.PayloadAttestations.Get(0).Data.Slot--
		}, "invalid aggregate signature"},
	} {
		t.Run(test.name, func(t *testing.T) {
			pre, block := gloasBlock(t)
			test.corrupt(t, block.Block.Body)
			if block.Block.Body.PayloadAttestations.Get(0).Data.Slot == block.Block.Slot-1 {
				sealBlock(t, pre, block)
			} else {
				signBlock(t, pre, block)
			}
			_, err := transitionCopy(t, pre, block)
			require.ErrorContains(t, err, test.errText)
			require.NotErrorIs(t, err, eth2.ErrInvalidBlockSignature)
			requireNoSignatureCheckRunning(t)
		})
	}

	t.Run("bid", func(t *testing.T) {
		f := tests.GetGloasFixture("builder_payment_after_missed_epochs", false, 0)
		pre, block := f.PreState, f.Blocks[0]
		block.Block.Body.SignedExecutionPayloadBid.Signature = wrongSignature(t)
		sealBlock(t, pre, block)
		_, err := transitionCopy(t, pre, block)
		require.ErrorIs(t, err, machine.ErrInvalidExecutionPayloadBid)
		requireNoSignatureCheckRunning(t)
	})
}

func TestGloasBadBlockSignatureStopsBeforeTheBlockIsProcessed(t *testing.T) {
	pre, block := gloasBlock(t)
	block.Signature = wrongSignature(t)
	post, err := transitionCopy(t, pre, block)
	require.ErrorIs(t, err, eth2.ErrInvalidBlockSignature)
	require.NotEqual(t, block.Block.Slot, post.LatestBlockHeader().Slot)
}

func TestValidatingMachineIsSharedSafely(t *testing.T) {
	pre, block := gloasBlock(t)
	var wg sync.WaitGroup
	for range 2 {
		s, err := pre.Copy()
		require.NoError(t, err)
		wg.Go(func() {
			if err := machine.TransitionState(transition.ValidatingMachine, s, block); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

func TestGloasFailingAttestationWaitsForStartedChecks(t *testing.T) {
	pre, block := gloasBlock(t)
	attestations := block.Block.Body.Attestations
	require.Greater(t, attestations.Len(), 1)
	attestations.Get(attestations.Len() - 1).Data.Slot = block.Block.Slot
	signBlock(t, pre, block)
	for range 20 {
		_, err := transitionCopy(t, pre, block)
		require.ErrorContains(t, err, "ProcessAttestation")
		requireNoSignatureCheckRunning(t)
	}
}
