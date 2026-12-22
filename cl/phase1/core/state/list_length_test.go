// Copyright 2025 The Erigon Authors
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
)

const listLengthTestValidators = 4

func matchingListsState(t testing.TB, version clparams.StateVersion, count int) *CachingBeaconState {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	limit := int(cfg.ValidatorRegistryLimit)
	st := New(cfg)
	st.SetVersion(version)
	if version < clparams.GloasVersion {
		st.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(version))
	}
	validators := solid.NewValidatorSet(limit)
	balances := make([]uint64, count)
	for i := range count {
		validators.Append(activeValidatorWithIndex(uint64(i)))
		balances[i] = 32_000_000_000
	}
	st.SetValidators(validators)
	st.SetBalances(solid.NewUint64ListSSZFromSlice(limit, balances))
	if version >= clparams.AltairVersion {
		st.SetInactivityScores(make([]uint64, count))
		st.SetPreviousEpochParticipation(solid.NewParticipationBitList(count, limit))
		st.SetCurrentEpochParticipation(solid.NewParticipationBitList(count, limit))
	}
	require.NoError(t, st.InitBeaconState())
	return st
}

func TestInitBeaconStateRejectsListLengthMismatch(t *testing.T) {
	limit := int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit)
	n := listLengthTestValidators
	corruptions := []struct {
		name    string
		version clparams.StateVersion
		corrupt func(*CachingBeaconState)
		field   string
	}{
		{"RejectsShortPreviousParticipation", clparams.AltairVersion, func(s *CachingBeaconState) {
			s.SetPreviousEpochParticipation(solid.NewParticipationBitList(n-1, limit))
		}, "previous_epoch_participation"},
		{"RejectsLongPreviousParticipation", clparams.AltairVersion, func(s *CachingBeaconState) {
			s.SetPreviousEpochParticipation(solid.NewParticipationBitList(n+1, limit))
		}, "previous_epoch_participation"},
		{"RejectsShortCurrentParticipation", clparams.AltairVersion, func(s *CachingBeaconState) {
			s.SetCurrentEpochParticipation(solid.NewParticipationBitList(n-1, limit))
		}, "current_epoch_participation"},
		{"RejectsShortInactivityScores", clparams.AltairVersion, func(s *CachingBeaconState) {
			s.SetInactivityScores(make([]uint64, n-1))
		}, "inactivity_scores"},
		{"RejectsShortBalances", clparams.AltairVersion, func(s *CachingBeaconState) {
			s.SetBalances(solid.NewUint64ListSSZFromSlice(limit, make([]uint64, n-1)))
		}, "balances"},
		{"RejectsShortBalancesPhase0", clparams.Phase0Version, func(s *CachingBeaconState) {
			s.SetBalances(solid.NewUint64ListSSZFromSlice(limit, make([]uint64, n-1)))
		}, "balances"},
	}
	for _, tc := range corruptions {
		t.Run(tc.name, func(t *testing.T) {
			st := matchingListsState(t, tc.version, n)
			tc.corrupt(st)

			err := st.InitBeaconState()
			require.ErrorContains(t, err, tc.field)

			_, err = st.InitBeaconStateSharing(noReference)
			require.ErrorContains(t, err, tc.field)

			if tc.version < clparams.AltairVersion {
				return
			}
			encoded, err := st.EncodeSSZ(nil)
			require.NoError(t, err)
			require.ErrorContains(t, New(st.BeaconConfig()).DecodeSSZ(encoded, int(tc.version)), tc.field)
		})
	}
}

func TestInitBeaconStateAcceptsMatchingLists(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		t.Run(version.String(), func(t *testing.T) {
			st := matchingListsState(t, version, listLengthTestValidators)
			require.NoError(t, st.InitBeaconState())
			_, err := st.InitBeaconStateSharing(noReference)
			require.NoError(t, err)
		})
	}
}

func TestDecodeSSZRoundTripsMatchingLists(t *testing.T) {
	st := matchingListsState(t, clparams.AltairVersion, listLengthTestValidators)
	encoded, err := st.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := New(st.BeaconConfig())
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.AltairVersion)))
	want, err := st.HashSSZ()
	require.NoError(t, err)
	got, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func addValidator(st *CachingBeaconState, validator solid.Validator, balance uint64) error {
	if err := st.AddValidator(validator, balance); err != nil {
		return err
	}
	if st.Version() >= clparams.AltairVersion {
		st.AddPreviousEpochParticipationFlags(0)
		st.AddCurrentEpochParticipationFlags(0)
		st.AddInactivityScore(0)
	}
	return nil
}

func resetListsToValidatorCount(st *CachingBeaconState) {
	count := st.ValidatorLength()
	limit := int(st.BeaconConfig().ValidatorRegistryLimit)
	st.SetBalances(solid.NewUint64ListSSZFromSlice(limit, make([]uint64, count)))
	st.SetInactivityScores(make([]uint64, count))
	st.SetPreviousEpochParticipation(solid.NewParticipationBitList(count, limit))
	st.SetCurrentEpochParticipation(solid.NewParticipationBitList(count, limit))
}
