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

package statechange

import (
	_ "embed"
	"testing"

	"github.com/erigontech/erigon/cl/abstract"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/stretchr/testify/require"
)

type processFunc func(s abstract.BeaconState) error

func runEpochTransitionConsensusTest(t *testing.T, sszSnappyTest, sszSnappyExpected []byte, f processFunc) {
	testState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(testState, sszSnappyTest, int(clparams.BellatrixVersion)))
	_, err := testState.HashSSZ()
	require.NoError(t, err)
	expectedState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(expectedState, sszSnappyExpected, int(clparams.BellatrixVersion)))
	// Make up state transistor
	require.NoError(t, f(testState))
	haveRoot, err := testState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := expectedState.HashSSZ()
	require.NoError(t, err)
	// Lastly compare
	require.Equal(t, expectedRoot, haveRoot)
}

//go:embed test_data/epoch_processing/rewards_penalty_test_expected.ssz_snappy
var expectedRewardsPenaltyState []byte

//go:embed test_data/epoch_processing/rewards_penalty_test_state.ssz_snappy
var startingRewardsPenaltyState []byte

//go:embed test_data/epoch_processing/registry_updates_test_expected.ssz_snappy
var expectedRegistryUpdatesState []byte

//go:embed test_data/epoch_processing/registry_updates_test_state.ssz_snappy
var startingRegistryUpdatesState []byte

//go:embed test_data/epoch_processing/effective_balances_expected.ssz_snappy
var expectedEffectiveBalancesState []byte

//go:embed test_data/epoch_processing/effective_balances_test_state.ssz_snappy
var startingEffectiveBalancesState []byte

//go:embed test_data/epoch_processing/historical_roots_expected_test.ssz_snappy
var expectedHistoricalRootsState []byte

//go:embed test_data/epoch_processing/historical_roots_state_test.ssz_snappy
var startingHistoricalRootsState []byte

//go:embed test_data/epoch_processing/participation_flag_updates_expected_test.ssz_snappy
var expectedParticipationFlagState []byte

//go:embed test_data/epoch_processing/participation_flag_updates_state_test.ssz_snappy
var startingParticipationFlagState []byte

//go:embed test_data/epoch_processing/slashings_expected_test.ssz_snappy
var expectedSlashingsState []byte

//go:embed test_data/epoch_processing/slashings_state_test.ssz_snappy
var startingSlashingsState []byte

//go:embed test_data/epoch_processing/justification_and_finality_expected_test.ssz_snappy
var expectedJustificationAndFinalityState []byte

//go:embed test_data/epoch_processing/justification_and_finality_state_test.ssz_snappy
var startingJustificationAndFinalityState []byte

//go:embed test_data/epoch_processing/eth1_data_reset_expected_test.ssz_snappy
var expectedEth1DataResetState []byte

//go:embed test_data/epoch_processing/eth1_data_reset_state_test.ssz_snappy
var startingEth1DataResetState []byte

//go:embed test_data/epoch_processing/randao_mixes_reset_expected_test.ssz_snappy
var expectedRandaoMixesResetState []byte

//go:embed test_data/epoch_processing/randao_mixes_reset_state_test.ssz_snappy
var startingRandaoMixesResetState []byte

//go:embed test_data/epoch_processing/slashings_reset_expected_test.ssz_snappy
var expectedSlashingsResetState []byte

//go:embed test_data/epoch_processing/slashings_reset_state_test.ssz_snappy
var startingSlashingsResetState []byte

func TestProcessRewardsAndPenalties(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingRewardsPenaltyState, expectedRewardsPenaltyState, func(s abstract.BeaconState) error {
		var unslashedIndiciesSet [][]bool
		if s.Version() >= clparams.AltairVersion {
			unslashedIndiciesSet = GetUnslashedIndiciesSet(s.BeaconConfig(), state.PreviousEpoch(s), s.ValidatorSet(), s.PreviousEpochParticipation())
		}
		return ProcessRewardsAndPenalties(s, state.EligibleValidatorsIndicies(s), unslashedIndiciesSet)
	})
}

func TestEligibleValidatorsAndParticipation(t *testing.T) {
	s := newRewardsTestState(t, 2053)
	previous := state.PreviousEpoch(s)
	for i := range s.ValidatorLength() {
		require.NoError(t, s.SetActivationEpochForValidatorAtIndex(i, 0))
		require.NoError(t, s.SetExitEpochForValidatorAtIndex(i, previous))
		require.NoError(t, s.SetValidatorSlashed(i, false))
	}
	require.Nil(t, state.EligibleValidatorsIndicies(s))

	for _, i := range []int{1, 1024, 2052} {
		require.NoError(t, s.SetExitEpochForValidatorAtIndex(i, previous+1))
	}
	for _, i := range []int{2, 3, 1024} {
		require.NoError(t, s.SetValidatorSlashed(i, true))
		require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(i, previous+2))
	}
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(3, previous+1))
	eligible, flags := state.EligibleValidatorsAndParticipation(s)
	require.Equal(t, []uint64{1, 2, 1024, 2052}, eligible)
	require.Len(t, flags, len(s.BeaconConfig().ParticipationWeights()))
	for i, row := range flags {
		want := make([]bool, s.ValidatorLength())
		want[1] = i == int(s.BeaconConfig().TimelySourceFlagIndex)
		want[2052] = true
		require.Equal(t, want, row)
	}
}

func TestProcessRegistryUpdates(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingRegistryUpdatesState, expectedRegistryUpdatesState, ProcessRegistryUpdates)
}

func TestProcessEffectiveBalances(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingEffectiveBalancesState, expectedEffectiveBalancesState, ProcessEffectiveBalanceUpdates)
}

func TestProcessHistoricalRoots(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingHistoricalRootsState, expectedHistoricalRootsState, ProcessHistoricalRootsUpdate)
}

func TestProcessParticipationFlagUpdates(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingParticipationFlagState, expectedParticipationFlagState, ProcessParticipationFlagUpdates)
}

func TestProcessSlashings(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingSlashingsState, expectedSlashingsState, ProcessSlashings)
}

func TestProcessJustificationAndFinality(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingJustificationAndFinalityState, expectedJustificationAndFinalityState, func(s abstract.BeaconState) error {
		return ProcessJustificationBitsAndFinality(s, nil)
	})
}

func TestEth1DataReset(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingEth1DataResetState, expectedEth1DataResetState, func(s abstract.BeaconState) error {
		ProcessEth1DataReset(s)
		return nil
	})
}

func TestProcessEpochResetsEth1DataVotesOnlyBeforeHeze(t *testing.T) {
	for _, test := range []struct {
		version clparams.StateVersion
		votes   int
	}{
		{clparams.GloasVersion, 0},
		{clparams.HezeVersion, 1},
	} {
		t.Run(test.version.String(), func(t *testing.T) {
			s := newRewardsTestState(t, 64)
			upgradeTo(t, s, test.version)
			cfg := s.BeaconConfig()
			require.NoError(t, s.SetSlot((cfg.EpochsPerEth1VotingPeriod-1)*cfg.SlotsPerEpoch))
			require.Zero(t, (state.Epoch(s)+1)%cfg.EpochsPerEth1VotingPeriod)
			require.NoError(t, s.AddEth1DataVote(&cltypes.Eth1Data{DepositCount: 1}))
			require.NoError(t, s.InitBeaconState())

			require.NoError(t, ProcessEpoch(s))
			require.Equal(t, test.votes, s.Eth1DataVotes().Len())
		})
	}
}

func TestRandaoMixesReset(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingRandaoMixesResetState, expectedRandaoMixesResetState, ProcessRandaoMixesReset)
}

func TestSlashingsReset(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingSlashingsResetState, expectedSlashingsResetState, ProcessSlashingsReset)
}

//go:embed test_data/epoch_processing/inactivity_scores_expected_test.ssz_snappy
var expectedInactivityScoresState []byte

//go:embed test_data/epoch_processing/inactivity_scores_state_test.ssz_snappy
var startingInactivityScoresState []byte

func TestInactivityScores(t *testing.T) {
	runEpochTransitionConsensusTest(t, startingInactivityScoresState, expectedInactivityScoresState, func(s abstract.BeaconState) error {
		var unslashedIndiciesSet [][]bool
		if s.Version() >= clparams.AltairVersion {
			unslashedIndiciesSet = GetUnslashedIndiciesSet(s.BeaconConfig(), state.PreviousEpoch(s), s.ValidatorSet(), s.PreviousEpochParticipation())
		}

		return ProcessInactivityScores(s, state.EligibleValidatorsIndicies(s), unslashedIndiciesSet)
	})
}
