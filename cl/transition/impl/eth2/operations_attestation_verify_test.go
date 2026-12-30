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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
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

func TestProcessAttestationsRejectsIndicesCount(t *testing.T) {
	for _, tc := range []struct {
		name         string
		electra      bool
		participants int
		errText      string
	}{
		{name: "empty", errText: "attesting indices are empty"},
		{name: "too many", electra: true, participants: 8, errText: "too many attesting indices"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
			cfg.TargetCommitteeSize, cfg.MaxValidatorsPerCommittee, cfg.MaxCommitteesPerSlot = 2, 3, 2
			if tc.electra {
				cfg.ElectraForkEpoch = 0
			}
			keys := attestationTestKeys(t, 256)
			s := attestationTestState(t, &cfg, keys)
			if !tc.electra {
				s.SetVersion(clparams.DenebVersion)
			}
			slot := s.Slot()
			require.NoError(t, s.SetSlot(slot+2))
			att := &solid.Attestation{Data: &solid.AttestationData{
				Slot:   slot + 1,
				Source: s.CurrentJustifiedCheckpoint(),
				Target: solid.Checkpoint{Epoch: state.Epoch(s)},
			}}
			committee, err := s.GetBeaconCommitee(att.Data.Slot, 0)
			require.NoError(t, err)
			size := len(committee)
			if tc.electra {
				size *= 2
				att.CommitteeBits = solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
				require.NoError(t, att.CommitteeBits.SetBitAt(0, true))
				require.NoError(t, att.CommitteeBits.SetBitAt(1, true))
			}
			bits := make([]byte, size/8+1)
			for i := range tc.participants {
				bits[i/8] |= 1 << (i % 8)
			}
			bits[size/8] |= 1 << (size % 8) // the bitlist length marker
			att.AggregationBits = solid.BitlistFromBytes(bits, 64)
			indices, err := s.GetAttestingIndicies(att, true)
			require.NoError(t, err)
			require.Len(t, indices, tc.participants)
			att.Signature = signAttestation(t, s, att.Data, keys, []uint64{0})

			err = (&impl{FullValidation: true}).ProcessAttestations(s, attestationList(att), att.Data.Slot)
			require.ErrorContains(t, err, tc.errText)
		})
	}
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
	bits := make([]byte, size/8+1)
	for i := range size + 1 { // the last one is the bitlist length marker
		bits[i/8] |= 1 << (i % 8)
	}
	att := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes(bits, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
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
		{name: "missing signer", signers: indices[1:]},
		{name: "extra signer", signers: append(slices.Clone(indices), indices[0])},
	} {
		t.Run(tc.name, func(t *testing.T) {
			att.Signature = signAttestation(t, s, data, keys, tc.signers)
			wantValid, wantErr := sortedVerification(s, att, indices)
			require.Equal(t, tc.valid, wantValid)

			post, err := s.Copy()
			require.NoError(t, err)
			err = (&impl{FullValidation: true}).ProcessAttestations(post, attestationList(att), data.Slot)
			if wantErr == nil {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, "attestation signature: "+wantErr.Error())
			}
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
	bits := make([]byte, size/8+1)
	for i := range size + 1 { // the last one is the bitlist length marker
		bits[i/8] |= 1 << (i % 8)
	}
	indices, err := s.GetAttestingIndicies(&solid.Attestation{
		AggregationBits: solid.BitlistFromBytes(bits, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{Slot: slot},
		CommitteeBits:   committeeBits,
	}, true)
	require.NoError(t, err)
	require.Len(t, indices, size)
	slices.Sort(indices)
	require.Len(t, slices.Compact(indices), size)
}
