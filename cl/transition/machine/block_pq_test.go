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
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	corestate "github.com/erigontech/erigon/cl/phase1/core/state"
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
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(65))
	require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 63})
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{})
	block := cltypes.NewBeaconBlock(&cfg, clparams.IzarVersion)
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
	s.SetVersion(clparams.IzarVersion)
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(0, &solid.AttestingSet{
		Epoch: 0,
		Core:  solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		Orbit: solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
	})
	s.SetAttestingSets(sets)
	body := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	for range cfg.MaxAttestationsIzar {
		att := &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes([]byte{0x01}, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
			Data:            &solid.AttestationData{},
			CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
		}
		att.SetVersion(clparams.IzarVersion)
		body.Attestations.Append(att)
	}
	_, _, _, err := ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.NoError(t, err)

	body.Attestations.Append(&solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0x01}, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
	})
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.ErrorContains(t, err, "too many attestations")
}

func makeBitlistWithSetBits(t *testing.T, setBits, totalBits, limit int) *solid.BitList {
	t.Helper()
	require.LessOrEqual(t, setBits, totalBits)
	buf := make([]byte, totalBits/8+1)
	for i := range setBits {
		buf[i/8] |= 1 << (i % 8)
	}
	buf[totalBits/8] |= 1 << (totalBits % 8)
	return solid.BitlistFromBytes(buf, limit)
}

func TestProcessOperationsPQSignatureCounts(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	s := corestate.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	nOrbit := int(cfg.MaxOrbitAttestationSignaturesPerBlock) + 1
	nValidators := int(cfg.MaxAttestationSignaturesPerBlock) + 1
	for range nValidators {
		v := solid.NewValidatorPQ()
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, cfg.MinActivationBalance))
	}
	coreIndices := make([]uint64, nValidators-nOrbit)
	for i := range coreIndices {
		coreIndices[i] = uint64(i)
	}
	orbitIndices := make([]uint64, nOrbit)
	for i := range orbitIndices {
		orbitIndices[i] = uint64(len(coreIndices) + i)
	}
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(0, &solid.AttestingSet{
		Epoch: 0,
		Core:  solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), coreIndices...),
		Orbit: solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), orbitIndices...),
	})
	s.SetAttestingSets(sets)
	limit := int(cfg.MaxCommitteesPerSlot * cfg.MaxValidatorsPerCommittee)

	// Attester slashing signature limit: exact limit passes, +1 fails.
	slashingBody := func(sigCount int) *cltypes.BeaconBody {
		body := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
		sl := cltypes.NewAttesterSlashing(clparams.IzarVersion)
		first := sigCount / 2
		second := sigCount - first
		for i := range first {
			sl.Attestation_1.AttestingIndices.Append(uint64(i))
		}
		for i := range second {
			sl.Attestation_2.AttestingIndices.Append(uint64(i))
		}
		body.AttesterSlashings.Append(sl)
		return body
	}
	atLimitSlashings := slashingBody(int(cfg.MaxAttesterSlashingSignaturesPerBlock))
	require.Equal(t, cfg.MaxAttesterSlashingSignaturesPerBlock, corestate.GetAttesterSlashingSignatureCount(atLimitSlashings))
	require.True(t, corestate.HasValidSignatureCounts(&cfg, atLimitSlashings))
	_, _, _, err := ProcessOperations(noopBlockOperationProcessor{}, s, atLimitSlashings, 0)
	require.NoError(t, err)

	overLimitSlashings := slashingBody(int(cfg.MaxAttesterSlashingSignaturesPerBlock) + 1)
	require.False(t, corestate.HasValidSignatureCounts(&cfg, overLimitSlashings))
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, overLimitSlashings, 0)
	require.ErrorContains(t, err, "signature count")

	// Attestation + slashing combined signature limit: exact limit passes, +1 fails.
	makeAttForSlot := func(slot uint64, setBits int, targetMember func(uint64) bool) *solid.Attestation {
		committeeCount := s.CommitteeCount(0)
		committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
		bitsSlice := solid.NewBitSlice()
		remaining := setBits
		for ci := range committeeCount {
			committee, err := s.GetBeaconCommitee(slot, ci)
			require.NoError(t, err)
			require.NoError(t, committeeBits.SetBitAt(int(ci), true))
			for _, vIdx := range committee {
				set := remaining > 0 && (targetMember == nil || targetMember(uint64(vIdx)))
				if set {
					remaining--
				}
				bitsSlice.AppendBit(set)
			}
		}
		require.Zero(t, remaining)
		bitsSlice.AppendBit(true)
		att := &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes(bitsSlice.Bytes(), limit),
			Data:            &solid.AttestationData{Slot: slot, Target: solid.Checkpoint{Epoch: 0}},
			CommitteeBits:   committeeBits,
		}
		att.SetVersion(clparams.IzarVersion)
		return att
	}
	isCore := func(v uint64) bool { return int(v) < len(coreIndices) }
	isOrbit := func(v uint64) bool { return int(v) >= len(coreIndices) }

	// Build a body with exactly MaxAttestationSignaturesPerBlock (128) core signatures across slots.
	atLimitAtts := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	rem := int(cfg.MaxAttestationSignaturesPerBlock)
	for slot := uint64(0); slot < cfg.SlotsPerEpoch && rem > 0; slot++ {
		avail := 0
		for ci := range s.CommitteeCount(0) {
			committee, err := s.GetBeaconCommitee(slot, ci)
			require.NoError(t, err)
			for _, vIdx := range committee {
				if isCore(uint64(vIdx)) {
					avail++
				}
			}
		}
		take := min(rem, avail)
		if take > 0 {
			atLimitAtts.Attestations.Append(makeAttForSlot(slot, take, isCore))
			rem -= take
		}
	}
	// If core had fewer than 128 across epoch 0 slots, duplicate slot 0's attestation until we reach exactly 128.
	for rem > 0 {
		avail := 0
		for ci := range s.CommitteeCount(0) {
			committee, err := s.GetBeaconCommitee(0, ci)
			require.NoError(t, err)
			for _, vIdx := range committee {
				if isCore(uint64(vIdx)) {
					avail++
				}
			}
		}
		take := min(rem, avail)
		atLimitAtts.Attestations.Append(makeAttForSlot(0, take, isCore))
		rem -= take
	}
	require.Equal(t, cfg.MaxAttestationSignaturesPerBlock, corestate.GetAttestationSignatureCount(atLimitAtts))
	require.True(t, corestate.HasValidSignatureCounts(&cfg, atLimitAtts))
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, atLimitAtts, 0)
	require.NoError(t, err)

	overLimitAtts := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	overLimitAtts.Attestations.Append(&solid.Attestation{
		AggregationBits: makeBitlistWithSetBits(t, int(cfg.MaxAttestationSignaturesPerBlock)+1, int(cfg.MaxAttestationSignaturesPerBlock)+1, limit),
		Data:            &solid.AttestationData{},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
	})
	require.False(t, corestate.HasValidSignatureCounts(&cfg, overLimitAtts))
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, overLimitAtts, 0)
	require.ErrorContains(t, err, "signature count")

	// Orbit signature limit: exact limit passes, +1 fails.
	buildOrbitBody := func(target int) *cltypes.BeaconBody {
		body := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
		left := target
		for slot := uint64(0); slot < cfg.SlotsPerEpoch && left > 0; slot++ {
			avail := 0
			for ci := range s.CommitteeCount(0) {
				committee, err := s.GetBeaconCommitee(slot, ci)
				require.NoError(t, err)
				for _, vIdx := range committee {
					if isOrbit(uint64(vIdx)) {
						avail++
					}
				}
			}
			take := min(left, avail)
			if take > 0 {
				body.Attestations.Append(makeAttForSlot(slot, take, isOrbit))
				left -= take
			}
		}
		require.Zero(t, left)
		return body
	}
	exactOrbit := buildOrbitBody(int(cfg.MaxOrbitAttestationSignaturesPerBlock))
	gotOrbit, err := corestate.GetOrbitAttestationSignatureCount(s, exactOrbit)
	require.NoError(t, err)
	require.Equal(t, cfg.MaxOrbitAttestationSignaturesPerBlock, gotOrbit)
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, exactOrbit, 0)
	require.NoError(t, err)

	overOrbit := buildOrbitBody(nOrbit)
	gotOrbit, err = corestate.GetOrbitAttestationSignatureCount(s, overOrbit)
	require.NoError(t, err)
	require.Equal(t, uint64(nOrbit), gotOrbit)
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, overOrbit, 0)
	require.ErrorContains(t, err, "orbit attestation signatures")
}

func TestProcessOperationsPQProposerSlashingSkipsBLSBatch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	body := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	body.ProposerSlashings.Append(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{BodyRoot: common.Hash{1}}},
	})

	signatures, _, _, err := ProcessOperations(validatingOperationProcessor{}, s, body, 0)
	require.NoError(t, err)
	require.Empty(t, signatures)
}

func TestVerifyPQSignatures(t *testing.T) {
	const slot = 40
	cfg := clparams.MainnetBeaconConfig
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{1}, 0, 0)
	require.NoError(t, err)
	defer key.Close()
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var statePubkey common.Bytes48
	copy(statePubkey[8:], pubkey[:])
	sign := func(message [32]byte) []byte {
		sig, err := key.Sign(pq.SigningMessage(message), 0)
		require.NoError(t, err)
		return sig[:]
	}

	s := corestate.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(slot))
	validator := solid.NewValidatorPQ()
	validator.SetPublicKey(statePubkey)
	require.NoError(t, s.AddValidator(validator, 0))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, cltypes.BuilderEncodingSize(clparams.IzarVersion))
	builder := &cltypes.Builder{Pubkey: statePubkey}
	builder.SetStateVersion(clparams.IzarVersion)
	builders.Append(builder)
	s.SetBuilders(builders)

	body := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	signedBid := body.SignedExecutionPayloadBid
	signedBid.Message.BuilderIndex = 0
	domain, err := s.GetDomain(cfg.DomainBeaconBuilder, 1)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(signedBid.Message, domain)
	require.NoError(t, err)
	signedBid.XMSSSignature = sign(signingRoot)
	slashing := &cltypes.ProposerSlashing{}
	domain, err = s.GetDomain(cfg.DomainBeaconProposer, 1)
	require.NoError(t, err)
	for i, header := range []**cltypes.SignedBeaconBlockHeader{&slashing.Header1, &slashing.Header2} {
		message := &cltypes.BeaconBlockHeader{Slot: slot - 1, BodyRoot: common.Hash{byte(i)}}
		signingRoot, err := fork.ComputeSigningRoot(message, domain)
		require.NoError(t, err)
		*header = &cltypes.SignedBeaconBlockHeader{Header: message, XMSSSignature: sign(signingRoot)}
	}
	body.ProposerSlashings.Append(slashing)

	require.NoError(t, verifyPQSignatures(s, body))

	signedBid.XMSSSignature[100] ^= 1
	err = verifyPQSignatures(s, body)
	require.ErrorIs(t, err, ErrInvalidExecutionPayloadBid)
	require.ErrorIs(t, err, pq.ErrInvalidSignature)
	signedBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	require.NoError(t, verifyPQSignatures(s, body))

	slashing.Header2.XMSSSignature[100] ^= 1
	err = verifyPQSignatures(s, body)
	require.ErrorIs(t, err, pq.ErrInvalidSignature)
	require.NotErrorIs(t, err, ErrInvalidExecutionPayloadBid)
}

func TestProcessBlockPQVerifiesXMSSSignaturesWithSignatureValidation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	newState := func() *corestate.CachingBeaconState {
		s := corestate.New(&cfg)
		s.SetVersion(clparams.IzarVersion)
		require.NoError(t, s.SetSlot(65))
		require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
		return s
	}
	block := cltypes.NewBeaconBlock(&cfg, clparams.IzarVersion)
	block.Slot = 65
	block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	block.Body.ProposerSlashings.Append(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{BodyRoot: common.Hash{1}}},
	})

	require.ErrorIs(t, ProcessBlock(&pqBlockProcessor{}, newState(), block), pq.ErrInvalidSignature)
	require.NoError(t, ProcessBlockWithSignatureValidation(&pqBlockProcessor{}, newState(), block, false))

	signedBlock := &cltypes.SignedBeaconBlock{Block: block}
	require.ErrorIs(t, TransitionState(&pqMachine{validatesSignatures: true}, newState(), signedBlock), pq.ErrInvalidSignature)
	require.NoError(t, TransitionState(&pqMachine{}, newState(), signedBlock))
}

type pqMachine struct {
	pqBlockProcessor
	validatesSignatures bool
}

func (m *pqMachine) ValidatesSignatures() bool { return m.validatesSignatures }

func (*pqMachine) ProcessSlots(abstract.BeaconState, uint64) error { return nil }

func (*pqMachine) VerifyBlockSignature(abstract.BeaconState, *cltypes.SignedBeaconBlock) error {
	return nil
}

func (*pqMachine) VerifyTransition(abstract.BeaconState, *cltypes.BeaconBlock) error { return nil }

type validatingOperationProcessor struct{ noopBlockOperationProcessor }

func (validatingOperationProcessor) FullValidate() bool { return true }
