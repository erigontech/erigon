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
	"github.com/erigontech/erigon/cl/cltypes/solid"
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

func TestMinAttestationInclusionDelay(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.GloasVersion)
	require.Equal(t, uint64(1), MinAttestationInclusionDelay(s))
	s.SetVersion(clparams.PQVersion)
	require.Equal(t, uint64(2), MinAttestationInclusionDelay(s))
}
