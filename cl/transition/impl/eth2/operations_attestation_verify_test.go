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

package eth2

import (
	"encoding/binary"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

func testBLSKey(t testing.TB, i int) *bls.PrivateKey {
	t.Helper()
	ikm := make([]byte, 32)
	binary.LittleEndian.PutUint64(ikm, uint64(i)+1)
	key, err := bls.NewPrivateKeyFromIKM(ikm)
	require.NoError(t, err)
	return key
}

func attestationTestState(t testing.TB, cfg *clparams.BeaconChainConfig, keys []*bls.PrivateKey) *state.CachingBeaconState {
	t.Helper()
	vals := make([]solid.Validator, len(keys))
	for i, key := range keys {
		var pubkey [48]byte
		copy(pubkey[:], bls.CompressPublicKey(key.PublicKey()))
		vals[i] = solid.NewValidatorFromParameters(pubkey, common.Hash{}, 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	}
	return electraStateWith(t, cfg, vals...)
}

func attestationSigningRoot(t testing.TB, s *state.CachingBeaconState, data *solid.AttestationData) [32]byte {
	t.Helper()
	domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, data.Target.Epoch)
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)
	return root
}

func signAttestation(t testing.TB, s *state.CachingBeaconState, data *solid.AttestationData, keys []*bls.PrivateKey, signers []uint64) common.Bytes96 {
	t.Helper()
	root := attestationSigningRoot(t, s, data)
	var agg bls.SignatureAggregator
	sigs := make(map[*bls.PrivateKey]*bls.Signature)
	for _, i := range signers {
		sig, ok := sigs[keys[i]]
		if !ok {
			sig = keys[i].Sign(root[:])
			sigs[keys[i]] = sig
		}
		agg.Add(sig)
	}
	return agg.Compressed()
}

func sortedVerification(s *state.CachingBeaconState, att *solid.Attestation, indices []uint64) (bool, error) {
	return state.IsValidIndexedAttestation(s, state.GetIndexedAttestation(att, slices.Clone(indices)))
}

func attestationList(att *solid.Attestation) *solid.ListSSZ[*solid.Attestation] {
	list := solid.NewDynamicListSSZ[*solid.Attestation](1)
	list.Append(att)
	return list
}

func attestationTestKeys(t testing.TB, n int) []*bls.PrivateKey {
	t.Helper()
	keys := make([]*bls.PrivateKey, n)
	for i := range keys {
		keys[i] = testBLSKey(t, i)
	}
	return keys
}

func TestVerifyAttestationsMatchesSortedVerification(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxValidatorsPerCommittee, cfg.MaxCommitteesPerSlot = 3, 2
	keys := attestationTestKeys(t, 8)
	s := attestationTestState(t, &cfg, keys)
	indices := []uint64{5, 1, 7, 0, 3}
	oversized := []uint64{5, 1, 7, 0, 3, 2, 6}
	require.Len(t, oversized, int(state.MaxIndexedAttestationIndices(&cfg, s.Version()))+1)

	for _, tc := range []struct {
		name    string
		indices []uint64
		signers []uint64
		valid   bool
		errText string
	}{
		{name: "valid unsorted", indices: indices, signers: indices, valid: true},
		{name: "missing signer", indices: indices, signers: indices[1:]},
		{name: "extra signer", indices: indices, signers: []uint64{5, 1, 7, 0, 3, 2}},
		{name: "empty", indices: []uint64{}, signers: indices, errText: "attesting indices are empty"},
		{name: "too many indices", indices: oversized, signers: oversized, errText: "too many attesting indices"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			att := &solid.Attestation{Data: &solid.AttestationData{}}
			att.Signature = signAttestation(t, s, att.Data, keys, tc.signers)
			wantValid, wantErr := sortedVerification(s, att, tc.indices)
			require.Equal(t, tc.valid, wantValid)

			got := slices.Clone(tc.indices)
			valid, err := verifyAttestations(s, attestationList(att), [][]uint64{got})
			require.Equal(t, wantValid, valid)
			require.Equal(t, wantErr, err)
			require.Equal(t, tc.indices, got)
			if tc.errText != "" {
				require.ErrorContains(t, err, tc.errText)
			}
		})
	}
}

// allAttested returns aggregation bits with all size attesters set.
func allAttested(cfg *clparams.BeaconChainConfig, size int) *solid.BitList {
	bits := make([]byte, size/8+1)
	for i := range size + 1 { // the last one is the bitlist length marker
		bits[i/8] |= 1 << (i % 8)
	}
	return solid.BitlistFromBytes(bits, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee))
}

func TestProcessAttestationsElectraMultiCommitteeSignature(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.TargetCommitteeSize = 2
	keys := attestationTestKeys(t, 256)
	s := attestationTestState(t, &cfg, keys)
	epochStart := s.Slot()
	require.NoError(t, s.SetSlot(epochStart+2))
	data := &solid.AttestationData{
		Slot:   epochStart + 1,
		Source: s.CurrentJustifiedCheckpoint(),
		Target: solid.Checkpoint{Epoch: state.Epoch(s)},
	}
	require.GreaterOrEqual(t, s.CommitteeCount(data.Target.Epoch), uint64(2))

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	size := 0
	for i := range 2 {
		require.NoError(t, committeeBits.SetBitAt(i, true))
		committee, err := s.GetBeaconCommitee(data.Slot, uint64(i))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(committee), 2)
		size += len(committee)
	}
	att := &solid.Attestation{
		AggregationBits: allAttested(&cfg, size),
		Data:            data,
		CommitteeBits:   committeeBits,
	}
	indices, err := s.GetAttestingIndicies(att, true)
	require.NoError(t, err)
	require.Len(t, indices, size)
	require.False(t, slices.IsSorted(indices))

	for _, tc := range []struct {
		name    string
		signers []uint64
		valid   bool
	}{
		{name: "valid aggregate", signers: indices, valid: true},
		{name: "bad signature", signers: indices[1:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			att.Signature = signAttestation(t, s, data, keys, tc.signers)
			wantValid, wantErr := sortedVerification(s, att, indices)
			require.Equal(t, tc.valid, wantValid)

			post, err := s.Copy()
			require.NoError(t, err)
			err = (&impl{FullValidation: true}).ProcessAttestations(post, attestationList(att), data.Slot)
			require.Equal(t, wantErr, err)
		})
	}
}

func TestBeaconCommitteesOfOneSlotAreDisjoint(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.TargetCommitteeSize = 2
	vals := make([]solid.Validator, 256)
	for i := range vals {
		vals[i] = solid.NewValidatorFromParameters([48]byte{byte(i), 1}, common.Hash{}, 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	}
	s := electraStateWith(t, &cfg, vals...)
	slot := s.Slot()
	count := s.CommitteeCount(state.Epoch(s))
	require.GreaterOrEqual(t, count, uint64(2))

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	seen := make(map[uint64]bool)
	size := 0
	for i := range count {
		require.NoError(t, committeeBits.SetBitAt(int(i), true))
		committee, err := s.GetBeaconCommitee(slot, i)
		require.NoError(t, err)
		for _, member := range committee {
			require.False(t, seen[uint64(member)], "validator %d is in two committees", member)
			seen[uint64(member)] = true
		}
		size += len(committee)
	}
	indices, err := s.GetAttestingIndicies(&solid.Attestation{
		AggregationBits: allAttested(&cfg, size),
		Data:            &solid.AttestationData{Slot: slot},
		CommitteeBits:   committeeBits,
	}, true)
	require.NoError(t, err)
	require.Len(t, indices, size)
	slices.Sort(indices)
	require.Len(t, slices.Compact(indices), size)
}

// gloasAttestationFixture returns a state and an attestation of all committees of the previous slot, with the
// members of those committees.
func gloasAttestationFixture(t *testing.T, validators int) (*state.CachingBeaconState, *solid.Attestation, []uint64) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	vals := make([]solid.Validator, validators)
	for i := range vals {
		balance := uint64(20+i%12) * 1_000_000_000
		vals[i] = solid.NewValidatorFromParameters([48]byte{byte(i), byte(i >> 8), byte(i >> 16), 1}, common.Hash{}, balance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	}
	s := electraStateWith(t, &cfg, vals...)
	s.SetVersion(clparams.GloasVersion)
	epochStart := s.Slot()
	require.NoError(t, s.SetSlot(epochStart+2))
	require.NoError(t, s.SetBlockRootAt(int(epochStart%cfg.SlotsPerHistoricalRoot), common.Hash{1}))
	require.NoError(t, s.SetBlockRootAt(int((epochStart+1)%cfg.SlotsPerHistoricalRoot), common.Hash{2}))

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	var members []uint64
	for i := range s.CommitteeCount(state.Epoch(s)) {
		require.NoError(t, committeeBits.SetBitAt(int(i), true))
		committee, err := s.GetBeaconCommitee(epochStart+1, i)
		require.NoError(t, err)
		for _, member := range committee {
			members = append(members, uint64(member))
		}
	}
	require.Greater(t, len(members), 2)
	att := &solid.Attestation{
		AggregationBits: allAttested(&cfg, len(members)),
		Data: &solid.AttestationData{
			Slot:            epochStart + 1,
			BeaconBlockRoot: common.Hash{2},
			Source:          s.CurrentJustifiedCheckpoint(),
			Target:          solid.Checkpoint{Epoch: state.Epoch(s), Root: common.Hash{1}},
		},
		CommitteeBits: committeeBits,
	}
	return s, att, members
}

func setPendingPayment(s *state.CachingBeaconState, slot, weight, amount uint64) (paymentIndex int) {
	paymentIndex = int(s.BeaconConfig().SlotsPerEpoch + slot%s.BeaconConfig().SlotsPerEpoch)
	payments := s.GetBuilderPendingPayments()
	payments.Set(paymentIndex, &cltypes.BuilderPendingPayment{Weight: weight, Withdrawal: &cltypes.BuilderPendingWithdrawal{Amount: amount}})
	s.SetBuilderPendingPayments(payments)
	return paymentIndex
}

func totalEffectiveBalance(t *testing.T, s *state.CachingBeaconState, indices []uint64) (total uint64) {
	t.Helper()
	for _, index := range indices {
		balance, err := s.ValidatorEffectiveBalance(int(index))
		require.NoError(t, err)
		total += balance
	}
	return total
}

func TestProcessAttestationsGloasBuilderPaymentWeight(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blockRoot common.Hash
		amount    uint64
		counted   bool
	}{
		{name: "same slot", blockRoot: common.Hash{2}, amount: 1, counted: true},
		{name: "not same slot", blockRoot: common.Hash{1}, amount: 1},
		{name: "zero amount", blockRoot: common.Hash{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, att, members := gloasAttestationFixture(t, 256)
			att.Data.BeaconBlockRoot = tc.blockRoot
			s.SetEpochParticipationForValidatorIndex(true, int(members[0]), cltypes.ParticipationFlags(0).Add(int(s.BeaconConfig().TimelySourceFlagIndex)))
			paymentIndex := setPendingPayment(s, att.Data.Slot, 5, tc.amount)

			want := uint64(5)
			if tc.counted {
				want += totalEffectiveBalance(t, s, members[1:])
			}

			require.NoError(t, (&impl{}).ProcessAttestations(s, attestationList(att), att.Data.Slot))
			require.True(t, s.EpochParticipationForValidatorIndex(true, int(members[1])).HasFlag(int(s.BeaconConfig().TimelyTargetFlagIndex)))
			require.Equal(t, want, s.GetBuilderPendingPayments().Get(paymentIndex).Weight)
		})
	}
}

// 65536 validators give 2048 attesters per slot, enough for more than one chunk.
func TestProcessAttestationsManyAttesters(t *testing.T) {
	s, att, members := gloasAttestationFixture(t, 1<<16)
	require.Len(t, members, 2048)
	cfg := s.BeaconConfig()
	paymentIndex := setPendingPayment(s, att.Data.Slot, 5, 1)

	var activeBalance uint64
	for i := range s.ValidatorLength() {
		activeBalance += totalEffectiveBalance(t, s, []uint64{uint64(i)})
	}
	baseRewardPerIncrement := cfg.EffectiveBalanceIncrement * cfg.BaseRewardFactor / utils.IntegerSquareRoot(activeBalance)
	attestingBalance := totalEffectiveBalance(t, s, members)
	// Every attester gains the source, target and head flags.
	numerator := attestingBalance / cfg.EffectiveBalanceIncrement * baseRewardPerIncrement *
		(cfg.TimelySourceWeight + cfg.TimelyTargetWeight + cfg.TimelyHeadWeight)
	reward := numerator / ((cfg.WeightDenominator - cfg.ProposerWeight) * cfg.WeightDenominator / cfg.ProposerWeight)

	proposer, err := s.GetBeaconProposerIndex()
	require.NoError(t, err)
	before, err := s.ValidatorBalance(int(proposer))
	require.NoError(t, err)

	require.NoError(t, (&impl{}).ProcessAttestations(s, attestationList(att), att.Data.Slot))

	after, err := s.ValidatorBalance(int(proposer))
	require.NoError(t, err)
	require.Equal(t, reward, after-before)
	require.Equal(t, 5+attestingBalance, s.GetBuilderPendingPayments().Get(paymentIndex).Weight)
}

// A custom config may give a flag index that has no reward weight. Such a flag is not set.
func TestProcessAttestationsIgnoresFlagWithoutWeight(t *testing.T) {
	s, att, members := gloasAttestationFixture(t, 256)
	s.BeaconConfig().TimelyHeadFlagIndex = 3

	require.NoError(t, (&impl{}).ProcessAttestations(s, attestationList(att), att.Data.Slot))

	want := cltypes.ParticipationFlags(0).Add(int(s.BeaconConfig().TimelySourceFlagIndex)).Add(int(s.BeaconConfig().TimelyTargetFlagIndex))
	require.Equal(t, want, s.EpochParticipationForValidatorIndex(true, int(members[0])))
}

func TestProcessAttestationsReturnsParticipationError(t *testing.T) {
	s, att, _ := gloasAttestationFixture(t, 256)
	s.SetCurrentEpochParticipation(solid.NewParticipationBitList(0, int(s.BeaconConfig().ValidatorRegistryLimit)))

	err := (&impl{}).ProcessAttestations(s, attestationList(att), att.Data.Slot)
	require.ErrorIs(t, err, raw.ErrInvalidValidatorIndex)
}
