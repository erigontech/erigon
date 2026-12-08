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

package statechange_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
)

func syncCommittee(size int, value byte) *solid.SyncCommittee {
	committee := make([]common.Bytes48, size)
	for i := range committee {
		committee[i][0] = value
	}
	return solid.NewSyncCommitteeFromParameters(committee, common.Bytes48{value})
}

func syncCommitteeState(t *testing.T, version clparams.StateVersion) *state.CachingBeaconState {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	const validatorCount = 512
	var publicKey [48]byte
	copy(publicKey[:], common.Hex2Bytes("88c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e"))
	s := state.New(cfg)
	s.SetVersion(version)
	for range validatorCount {
		validator := solid.NewValidator()
		validator.SetPublicKey(publicKey)
		validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		validator.SetActivationEpoch(0)
		validator.SetExitEpoch(cfg.FarFutureEpoch)
		validator.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	if version >= clparams.AltairVersion {
		s.SetPreviousEpochParticipationFlags(make(cltypes.ParticipationFlagsList, validatorCount))
		s.SetCurrentEpochParticipationFlags(make(cltypes.ParticipationFlagsList, validatorCount))
		s.SetInactivityScores(make([]uint64, validatorCount))
	}
	require.NoError(t, s.SetCurrentSyncCommittee(syncCommittee(int(cfg.SyncCommitteeSize), 1)))
	require.NoError(t, s.SetNextSyncCommittee(syncCommittee(int(cfg.SyncCommitteeSize), 2)))
	require.NoError(t, s.SetSlot(8160))
	return s
}

func TestProcessSyncCommittee(t *testing.T) {
	s := syncCommitteeState(t, clparams.AltairVersion)
	previousNext := s.NextSyncCommittee().Copy()
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, 8192))
	require.Equal(t, previousNext, s.CurrentSyncCommittee())
	require.NotEqual(t, previousNext, s.NextSyncCommittee())
}

func TestProcessSyncCommitteeIgnoredBeforeAltair(t *testing.T) {
	s := syncCommitteeState(t, clparams.Phase0Version)
	previousCurrent := s.CurrentSyncCommittee().Copy()
	previousNext := s.NextSyncCommittee().Copy()
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, 8192))
	require.Equal(t, previousCurrent, s.CurrentSyncCommittee())
	require.Equal(t, previousNext, s.NextSyncCommittee())
}
