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

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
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

// From Izar an indexed attestation has no signature, so only its indices are checked.
func TestIsValidIndexedAttestationIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 0
	s := New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	for range 2 {
		require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	}
	withIndices := func(indices ...uint64) *cltypes.IndexedAttestation {
		attestation := cltypes.NewIndexedAttestationWithConfig(clparams.IzarVersion, &cfg)
		attestation.AttestingIndices = solid.NewRawUint64List(len(indices), indices)
		return attestation
	}

	valid, err := IsValidIndexedAttestation(s, withIndices(0, 1))
	require.NoError(t, err)
	require.True(t, valid)

	for name, indices := range map[string][]uint64{
		"no indices":      {},
		"not sorted":      {1, 0},
		"repeated":        {1, 1},
		"index too large": {0, 2},
	} {
		t.Run(name, func(t *testing.T) {
			valid, err := IsValidIndexedAttestation(s, withIndices(indices...))
			require.Error(t, err)
			require.False(t, valid)
		})
	}

	tooMany := make([]uint64, cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot+1)
	for i := range tooMany {
		tooMany[i] = uint64(i)
	}
	valid, err = IsValidIndexedAttestation(s, withIndices(tooMany...))
	require.ErrorContains(t, err, "too many attesting indices")
	require.False(t, valid)
}
