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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
)

func syncCommitteeGenesis(t *testing.T, version clparams.StateVersion) (*state.CachingBeaconState, uint64) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	if version == clparams.AltairVersion {
		cfg.AltairForkEpoch = 0
	}
	cfg.InitializeForkSchedule()
	s, _, err := devgenesis.BuildGenesisState("sync-committee", int(cfg.MinGenesisActiveValidatorCount), &cfg, 0, common.Hash{})
	require.NoError(t, err)
	require.Equal(t, version, s.Version())
	return s, cfg.SlotsPerEpoch * cfg.EpochsPerSyncCommitteePeriod
}

func TestProcessSyncCommittee(t *testing.T) {
	s, period := syncCommitteeGenesis(t, clparams.AltairVersion)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, period))
	previousNext := s.NextSyncCommittee().Copy()
	require.NotEqual(t, previousNext, s.CurrentSyncCommittee())
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, 2*period))
	require.Equal(t, previousNext, s.CurrentSyncCommittee())
	require.NotEqual(t, previousNext, s.NextSyncCommittee())
}

func TestEpochSkipsSyncCommitteeUpdateBeforeAltair(t *testing.T) {
	s, period := syncCommitteeGenesis(t, clparams.Phase0Version)
	unexpectedCommittee := func(*solid.SyncCommittee) error { return errors.New("unexpected Phase0 sync committee update") }
	s.SetEvents(raw.Events{OnNewCurrentSyncCommittee: unexpectedCommittee, OnNewNextSyncCommittee: unexpectedCommittee})
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, period))
}
