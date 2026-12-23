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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/common"
)

// newPQStateWithBlockRoots returns a PQ state at slot 10 where slots 5 to 7 hold block root 5 (slots 6 and 7 are
// empty), and each other slot i holds block root i.
func newPQStateWithBlockRoots(t *testing.T, cfg *clparams.BeaconChainConfig) *CachingBeaconState {
	t.Helper()
	s := New(cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(10))
	for slot := range 10 {
		root := common.Hash{byte(slot)}
		if slot == 6 || slot == 7 {
			root = common.Hash{5}
		}
		require.NoError(t, s.SetBlockRootAt(slot, root))
	}
	return s
}

func TestGetLatestBlockSlot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQStateWithBlockRoots(t, &cfg)

	for _, tc := range []struct {
		name             string
		slot, parentSlot uint64
		want             uint64
	}{
		{"parent at slot", 7, 7, 7},
		{"parent before slot", 7, 5, 5},
		{"empty slots walk back to the block", 7, 8, 5},
		{"slot with a block", 5, 8, 5},
		{"walk stops at slot 0", 0, 8, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := GetLatestBlockSlot(s, tc.slot, tc.parentSlot)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestAttestationParticipationFlagsPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQStateWithBlockRoots(t, &cfg)
	// The voted block at slot 5 has its payload; the parent block at slot 8 does not.
	s.SetExecutionPayloadAvailability(5, true)
	data := &solid.AttestationData{
		Slot:            7,
		CommitteeIndex:  1,
		BeaconBlockRoot: common.Hash{5},
		Target:          solid.Checkpoint{Epoch: 0, Root: common.Hash{0}},
	}
	parentSlot := uint64(8)
	source, target, head := cfg.TimelySourceFlagIndex, cfg.TimelyTargetFlagIndex, cfg.TimelyHeadFlagIndex

	flags, err := s.GetAttestationParticipationFlagIndicies(data, 2, parentSlot, false)
	require.NoError(t, err)
	require.Equal(t, []uint8{source, target, head}, flags)

	flags, err = s.GetAttestationParticipationFlagIndicies(data, 3, parentSlot, false)
	require.NoError(t, err)
	require.Equal(t, []uint8{source, target}, flags)

	data.CommitteeIndex = 0
	flags, err = s.GetAttestationParticipationFlagIndicies(data, 2, parentSlot, false)
	require.NoError(t, err)
	require.Equal(t, []uint8{source, target}, flags)
}

func TestPQPayloadCommittee(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	s := New(&cfg)
	s.SetVersion(clparams.PQVersion)
	for i := range cfg.SlotsPerEpoch {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(PadXMSSPubkey(common.Bytes40{byte(i + 1)}))
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, cfg.MaxEffectiveBalance))
	}
	require.NoError(t, s.InitializePtcWindow())
	require.Equal(t, 32, s.GetPtcWindow().Get(0).Length())
	for slot := range cfg.SlotsPerEpoch {
		committee, err := s.GetBeaconCommitee(slot, 0)
		require.NoError(t, err)
		require.Len(t, committee, 1)
		ptc, err := s.GetPTC(slot)
		require.NoError(t, err)
		require.Len(t, ptc, 32)
		for i, index := range ptc {
			require.Equal(t, uint64(committee[0]), index, "slot %d, position %d", slot, i)
		}
	}
	att := &cltypes.PayloadAttestation{AggregationBits: solid.NewBitVector(32), Data: &cltypes.PayloadAttestationData{}}
	require.NoError(t, att.AggregationBits.SetBitAt(31, true))
	indexed, err := s.GetIndexedPayloadAttestation(att)
	require.NoError(t, err)
	require.Equal(t, 32, indexed.AttestingIndices.Cap())
	committee, err := s.GetBeaconCommitee(0, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(committee[0]), indexed.AttestingIndices.Get(0))
}

func TestCommitteeCountPQCap(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.TargetCommitteeSize = 1
	cfg.XMaxCommitteeCountPerSlot = 3
	s := New(&cfg)
	s.SetVersion(clparams.PQVersion)
	for range 4 * cfg.SlotsPerEpoch {
		v := solid.NewValidatorPQ()
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, 0))
	}

	require.Equal(t, uint64(3), s.CommitteeCount(0))
}

func TestCommitteeCountPQRotation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.XCommitteeCounts = []uint64{4, 1}
	s := New(&cfg)
	s.SetVersion(clparams.PQVersion)

	for _, tc := range []struct{ epoch, want uint64 }{{0, 4}, {7, 4}, {8, 1}, {15, 1}, {16, 4}} {
		require.Equal(t, tc.want, s.CommitteeCount(tc.epoch), "epoch %d", tc.epoch)
	}
}

func TestMinAttestationInclusionDelay(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.GloasVersion)
	require.Equal(t, uint64(1), MinAttestationInclusionDelay(s))
	s.SetVersion(clparams.PQVersion)
	require.Equal(t, uint64(2), MinAttestationInclusionDelay(s))
}

func TestMaxIndexedAttestationIndicesPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	electraLimit := cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlot
	pqLimit := cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlotPQ
	require.Equal(t, electraLimit, MaxIndexedAttestationIndices(&cfg, clparams.HezeVersion))
	require.Equal(t, electraLimit, MaxIndexedAttestationIndices(&cfg, clparams.GloasVersion))
	require.Equal(t, pqLimit, MaxIndexedAttestationIndices(&cfg, clparams.PQVersion))
}

func TestIsValidIndexedAttestationPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PQForkEpoch = 0
	s := New(&cfg)
	s.SetVersion(clparams.PQVersion)
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{1}, 0, 0)
	require.NoError(t, err)
	defer key.Close()
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var statePubkey common.Bytes48
	copy(statePubkey[8:], pubkey[:])
	validator := solid.NewValidatorPQ()
	validator.SetPublicKey(statePubkey)
	require.NoError(t, s.AddValidator(validator, 0))

	attestation := cltypes.NewIndexedAttestationWithConfig(clparams.PQVersion, &cfg)
	attestation.AttestingIndices.Append(0)
	attestation.Data.Target.Epoch = 3
	domain, err := s.GetDomain(cfg.DomainBeaconAttester, 3)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(attestation.Data, domain)
	require.NoError(t, err)
	sig, err := key.Sign(pq.SigningMessage(signingRoot), 0)
	require.NoError(t, err)
	require.NoError(t, leanpq.Setup(0))
	aggregate, err := leanpq.AggregateSignatures(nil, []leanpq.XmssSignedMessage{{PublicKey: pubkey, Message: pq.SigningMessage(signingRoot), Signature: sig}}, nil)
	require.NoError(t, err)
	defer aggregate.Close()
	proof, err := aggregate.Bytes()
	require.NoError(t, err)
	require.NoError(t, attestation.Proof.SetBytes(proof))

	valid, err := IsValidIndexedAttestation(s, attestation)
	require.NoError(t, err)
	require.True(t, valid)

	proof[len(proof)/2] ^= 1
	require.NoError(t, attestation.Proof.SetBytes(proof))
	valid, err = IsValidIndexedAttestation(s, attestation)
	require.ErrorIs(t, err, pq.ErrInvalidProof)
	require.False(t, valid)

	tooMany := make([]uint64, cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlotPQ+1)
	for i := range tooMany {
		tooMany[i] = uint64(i)
	}
	attestation.AttestingIndices = solid.NewRawUint64List(len(tooMany), tooMany)
	valid, err = IsValidIndexedAttestation(s, attestation)
	require.ErrorContains(t, err, "too many attesting indices")
	require.False(t, valid)
}

func TestGetAggregationCommittee(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	const stateEpoch = 5
	s := New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(stateEpoch*cfg.SlotsPerEpoch+3))
	window := solid.NewAggregationCommitteeWindow(int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{uint64(i)}, {uint64(i), 1000}}})
	}
	s.SetAggregationCommitteeWindow(window)

	for _, tc := range []struct {
		name         string
		epoch, index uint64
		want         []uint64
	}{
		{"previous epoch", stateEpoch - 1, 0, []uint64{7}},
		{"current epoch", stateEpoch, 1, []uint64{32 + 7, 1000}},
		{"lookahead epoch", stateEpoch + 1, 0, []uint64{64 + 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := GetAggregationCommittee(s, tc.epoch*cfg.SlotsPerEpoch+7, tc.index)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, tc := range []struct {
		name         string
		epoch, index uint64
	}{
		{"before previous epoch", stateEpoch - 2, 0},
		{"after lookahead epoch", stateEpoch + 2, 0},
		{"committee index out of range", stateEpoch, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := GetAggregationCommittee(s, tc.epoch*cfg.SlotsPerEpoch, tc.index)
			require.Error(t, err)
		})
	}
}
