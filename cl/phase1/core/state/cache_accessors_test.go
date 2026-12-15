// Copyright 2024 The Erigon Authors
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

package state_test

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
)

// TestComputeNextSyncCommittee_ZeroActiveValidators verifies that computing the
// next sync committee on a state with no active validators returns the sentinel
// error instead of panicking with an integer divide-by-zero (i % activeValidatorCount)
// on the pre-Gloas path or an unclassified shuffling error on the Gloas path.
func TestComputeNextSyncCommittee_ZeroActiveValidators(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			s := state.New(&clparams.MainnetBeaconConfig)
			s.SetVersion(version)
			for i := range 100 {
				var pk [48]byte
				binary.BigEndian.PutUint64(pk[:], uint64(i))
				v := solid.NewValidator()
				v.SetActivationEpoch(0)
				v.SetExitEpoch(0) // already exited → not active at any epoch
				v.SetPublicKey(pk)
				v.SetEffectiveBalance(2000000000)
				require.NoError(t, s.AddValidator(v, 2000000000))
			}
			require.NoError(t, s.SetSlot(8160))

			_, err := s.ComputeNextSyncCommittee()
			require.ErrorIs(t, err, state.ErrNoActiveValidators)
			require.ErrorIs(t, err, shuffling.ErrNoValidatorsToSelect)
			require.ErrorContains(t, err, "cannot compute next sync committee")
		})
	}
}

// TestGetBeaconProposerIndex_ZeroActiveValidators verifies that an empty active
// set fails every proposer lookup instead of caching validator 0 after the first error.
func TestGetBeaconProposerIndex_ZeroActiveValidators(t *testing.T) {
	s := state.New(&clparams.MainnetBeaconConfig)
	for i := range 4 {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetActivationEpoch(0)
		v.SetExitEpoch(0) // already exited, so not active at any epoch
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(32000000000)
		require.NoError(t, s.AddValidator(v, 32000000000))
	}
	require.NoError(t, s.SetSlot(64))

	for range 2 {
		_, err := s.GetBeaconProposerIndex()
		require.ErrorIs(t, err, shuffling.ErrEmptyProposerIndices)
	}
	_, err := s.GetBeaconProposerIndexForSlot(65)
	require.ErrorIs(t, err, shuffling.ErrEmptyProposerIndices)
}

func TestProposerIndexFromLookahead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	stateEpoch := uint64(3)
	s := state.New(&cfg)
	require.NoError(t, s.SetSlot(stateEpoch*cfg.SlotsPerEpoch+5))

	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(1000+i))
	}
	s.SetProposerLookahead(lookahead)

	s.SetVersion(clparams.ElectraVersion)
	_, ok := s.ProposerIndexFromLookahead(stateEpoch * cfg.SlotsPerEpoch)
	require.False(t, ok)

	s.SetVersion(clparams.FuluVersion)
	tests := []struct {
		name string
		slot uint64
		want uint64
		ok   bool
	}{
		{name: "first slot of state epoch", slot: stateEpoch * cfg.SlotsPerEpoch, want: 1000, ok: true},
		{name: "slot in state epoch", slot: stateEpoch*cfg.SlotsPerEpoch + 7, want: 1007, ok: true},
		{name: "first slot of last lookahead epoch", slot: (stateEpoch + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch, want: 1000 + cfg.MinSeedLookahead*cfg.SlotsPerEpoch, ok: true},
		{name: "last slot of last lookahead epoch", slot: (stateEpoch+cfg.MinSeedLookahead+1)*cfg.SlotsPerEpoch - 1, want: 1000 + (cfg.MinSeedLookahead+1)*cfg.SlotsPerEpoch - 1, ok: true},
		{name: "after lookahead", slot: (stateEpoch + cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch},
		{name: "before state epoch", slot: stateEpoch*cfg.SlotsPerEpoch - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := s.ProposerIndexFromLookahead(tt.slot)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGetIndexedPayloadAttestationLimit(t *testing.T) {
	for _, minimal := range []bool{false, true} {
		t.Run(fmt.Sprint("minimal=", minimal), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			if minimal {
				clparams.ApplyMinimalPreset(&cfg)
			}
			cfg.GloasForkEpoch = 0
			s := state.New(&cfg)
			s.SetVersion(clparams.GloasVersion)
			ptc := s.GetPtcWindow().Get(int(cfg.SlotsPerEpoch))
			ptc.Set(0, 3)
			ptc.Set(1, 1)
			ptc.Set(2, 2)
			for _, votes := range []int{0, 3} {
				t.Run(fmt.Sprint(votes), func(t *testing.T) {
					payload := &cltypes.PayloadAttestation{AggregationBits: solid.NewBitVector(int(cfg.PtcSize)), Data: &cltypes.PayloadAttestationData{}, Signature: [96]byte{9}}
					for i := range votes {
						require.NoError(t, payload.AggregationBits.SetBitAt(i, true))
					}
					indexed, err := s.GetIndexedPayloadAttestation(payload)
					require.NoError(t, err)
					indices := []uint64{}
					if votes > 0 {
						indices = []uint64{1, 2, 3}
					}
					expected := &cltypes.IndexedPayloadAttestation{AttestingIndices: solid.NewRawUint64List(int(cfg.PtcSize), indices), Data: payload.Data, Signature: payload.Signature}
					root, err := indexed.HashSSZ()
					require.NoError(t, err)
					expectedRoot, err := expected.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, expectedRoot, root)
					require.Equal(t, int(cfg.PtcSize), indexed.AttestingIndices.Cap())
					require.Equal(t, votes, indexed.AttestingIndices.Length())
					for i, v := range indices {
						require.Equal(t, v, indexed.AttestingIndices.Get(i))
					}
				})
			}
		})
	}
}

func TestGetActiveValidatorsIndicesIsExactLength(t *testing.T) {
	s := state.New(&clparams.MainnetBeaconConfig)
	var want []uint32
	for i := range 100 {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(32_000_000_000)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(^uint64(0))
		switch {
		case i%5 == 1:
			v.SetActivationEpoch(10)
		case i%5 == 2:
			v.SetExitEpoch(1)
		default:
			want = append(want, uint32(i))
		}
		require.NoError(t, s.AddValidator(v, 32_000_000_000))
	}

	got := s.GetActiveValidatorsIndices(1)
	require.Equal(t, want, got)
	require.Equal(t, len(got), cap(got))
}
