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

package statechange_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
)

func newOrbitEpochTestState(t *testing.T, epoch uint64, count int, coreSize, orbitSize uint64) *state.CachingBeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.CoreSize = coreSize
	cfg.OrbitSize = orbitSize
	cfg.MinPerEpochChurnLimitElectra = 256e9
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: epoch - 1})
	for i := range count {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		eb := uint64(32e9)
		if i == count-2 {
			eb = 64e9
		} else if i == count-1 {
			eb = 128e9
		}
		v.SetEffectiveBalance(eb)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, eb))
		s.AddPreviousEpochParticipationFlags(0)
		s.AddCurrentEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}
	require.NoError(t, state.InitializeAttestingSets(s))
	return s
}

func TestProcessAttestingSetUpdate(t *testing.T) {
	s := newOrbitEpochTestState(t, 5, 6, 2, 2)
	targetEpoch := state.Epoch(s) + s.BeaconConfig().MinSeedLookahead + 1
	require.Equal(t, uint64(7), targetEpoch)

	require.NoError(t, statechange.ProcessAttestingSetUpdate(s))

	set, err := state.GetAttestingSet(s, targetEpoch)
	require.NoError(t, err)
	require.Equal(t, targetEpoch, set.Epoch)
	require.Equal(t, []uint64{5, 4}, set.Core.Values())
	require.Equal(t, uint64(4), set.OrbitCandidateCount)
	require.Len(t, set.Orbit.Values(), 2)
}

func TestProcessEpochUpdatesAttestingSet(t *testing.T) {
	s := newOrbitEpochTestState(t, 5, 34, 16, 16)
	// Slot at end of epoch 5
	require.NoError(t, s.SetSlot(6*s.BeaconConfig().SlotsPerEpoch-1))

	require.NoError(t, statechange.ProcessEpoch(s))

	set, err := state.GetAttestingSet(s, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(7), set.Epoch)
	require.Equal(t, []uint64{33, 32}, set.Core.Values()[:2])
	require.Len(t, set.Core.Values(), 16)
	require.Equal(t, uint64(18), set.OrbitCandidateCount)
	require.Len(t, set.Orbit.Values(), 16)
}
