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
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

// upgrade_to_izar keeps the first PTC_SIZE_IZAR members of each committee of the epoch before the fork and draws the
// later committees again with PTC_SIZE_IZAR members.
func TestIzarPayloadCommittee(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	s := New(&cfg)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))
	preWindow := make([][]uint64, cfg.SlotsPerEpoch)
	for offset := range preWindow {
		ptc := s.GetPtcWindow().Get(offset)
		for i := range ptc.Length() {
			preWindow[offset] = append(preWindow[offset], ptc.Get(i))
		}
	}

	require.NoError(t, s.UpgradeToIzar())

	want := New(&cfg)
	require.NoError(t, utils.DecodeSSZSnappy(want, izarUpgradePost, int(clparams.IzarVersion)))
	firstSlot := (Epoch(s.BeaconState) - 1) * cfg.SlotsPerEpoch
	for offset := range want.GetPtcWindow().Length() {
		slot := firstSlot + uint64(offset)
		ptc, err := s.GetPTC(slot)
		require.NoError(t, err)
		require.Len(t, ptc, int(cfg.PtcSizeIzar), "slot %d", slot)
		wantPtc := want.GetPtcWindow().Get(offset)
		for i, index := range ptc {
			require.Equal(t, wantPtc.Get(i), index, "slot %d, position %d", slot, i)
		}
		if offset < int(cfg.SlotsPerEpoch) {
			require.Equal(t, preWindow[offset][:cfg.PtcSizeIzar], ptc, "slot %d", slot)
		}
	}

	forkSlot := firstSlot + cfg.SlotsPerEpoch
	att := &cltypes.PayloadAttestation{AggregationBits: solid.NewBitVector(int(cfg.PtcSizeIzar)), Data: &cltypes.PayloadAttestationData{Slot: forkSlot}}
	require.NoError(t, att.AggregationBits.SetBitAt(int(cfg.PtcSizeIzar)-1, true))
	indexed, err := s.GetIndexedPayloadAttestation(att)
	require.NoError(t, err)
	require.Equal(t, int(cfg.PtcSizeIzar), indexed.AttestingIndices.Cap())
	require.Equal(t, 1, indexed.AttestingIndices.Length())
	require.Equal(t, want.GetPtcWindow().Get(int(cfg.SlotsPerEpoch)).Get(int(cfg.PtcSizeIzar)-1), indexed.AttestingIndices.Get(0))
}

func TestMaxIndexedAttestationIndicesIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	electraLimit := cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlot
	require.Equal(t, electraLimit, MaxIndexedAttestationIndices(&cfg, clparams.GloasVersion))
	require.Equal(t, electraLimit, MaxIndexedAttestationIndices(&cfg, clparams.IzarVersion))
}

func TestIsValidIndexedAttestationIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 0
	s := New(&cfg)
	s.SetVersion(clparams.IzarVersion)

	keys := make([]*leanpq.XmssSecretKey, 2)
	for i := range keys {
		key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{byte(i + 1)}, 0, 0)
		require.NoError(t, err)
		t.Cleanup(key.Close)
		keys[i] = key
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[8:], pubkey[:])
		v := solid.NewValidatorPQ()
		v.SetPublicKey(padded)
		require.NoError(t, s.AddValidator(v, 0))
	}

	domain, err := s.GetDomain(cfg.DomainBeaconAttester, 0)
	require.NoError(t, err)
	data := &solid.AttestationData{}
	signingRoot, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)
	signFor := func(idx int) solid.XMSSSignature {
		raw, err := keys[idx].Sign(pq.SigningMessage(signingRoot), 0)
		require.NoError(t, err)
		var sig solid.XMSSSignature
		copy(sig[:], raw[:])
		return sig
	}

	withIndicesAndSigs := func(indices []uint64, sigs ...solid.XMSSSignature) *cltypes.IndexedAttestation {
		attestation := cltypes.NewIndexedAttestationWithConfig(clparams.IzarVersion, &cfg)
		attestation.AttestingIndices = solid.NewRawUint64List(len(indices), indices)
		attestation.Data = data
		for _, sig := range sigs {
			attestation.XMSSSignatures.Append(&sig)
		}
		return attestation
	}

	sig0, sig1 := signFor(0), signFor(1)
	valid, err := IsValidIndexedAttestation(s, withIndicesAndSigs([]uint64{0, 1}, sig0, sig1))
	require.NoError(t, err)
	require.True(t, valid)

	// Missing signature or extra signature must fail.
	valid, err = IsValidIndexedAttestation(s, withIndicesAndSigs([]uint64{0, 1}, sig0))
	require.ErrorContains(t, err, "signature count")
	require.False(t, valid)

	valid, err = IsValidIndexedAttestation(s, withIndicesAndSigs([]uint64{0}, sig0, sig1))
	require.ErrorContains(t, err, "signature count")
	require.False(t, valid)

	// Swapped/invalid signature bytes for the same pubkey and signing root must fail.
	badSig1 := sig1
	badSig1[42] ^= 1
	valid, err = IsValidIndexedAttestation(s, withIndicesAndSigs([]uint64{0, 1}, sig0, badSig1))
	require.ErrorIs(t, err, pq.ErrInvalidSignature)
	require.False(t, valid)

	for name, indices := range map[string][]uint64{
		"no indices":      {},
		"not sorted":      {1, 0},
		"repeated":        {1, 1},
		"index too large": {0, 2},
	} {
		t.Run(name, func(t *testing.T) {
			valid, err := IsValidIndexedAttestation(s, withIndicesAndSigs(indices))
			require.Error(t, err)
			require.False(t, valid)
		})
	}

	tooMany := make([]uint64, cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot+1)
	for i := range tooMany {
		tooMany[i] = uint64(i)
	}
	valid, err = IsValidIndexedAttestation(s, withIndicesAndSigs(tooMany))
	require.ErrorContains(t, err, "too many attesting indices")
	require.False(t, valid)
}
