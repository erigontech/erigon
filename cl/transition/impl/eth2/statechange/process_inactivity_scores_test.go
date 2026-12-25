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

package statechange

import (
	"errors"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/stretchr/testify/require"
)

func TestProcessInactivityScoresWithAndWithoutLeak(t *testing.T) {
	for _, leak := range []bool{false, true} {
		s := newRewardsTestState(t, 2053)
		cfg := s.BeaconConfig()
		require.NoError(t, s.SetSlot((cfg.MinEpochsToInactivityPenalty+2)*cfg.SlotsPerEpoch))
		finalized := state.PreviousEpoch(s)
		if leak {
			finalized = 0
		}
		s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: finalized})
		require.Equal(t, leak, state.InactivityLeaking(s))
		flags := make([][]bool, len(cfg.ParticipationWeights()))
		row := make([]bool, s.ValidatorLength())
		flags[cfg.TimelyTargetFlagIndex] = row
		ids := make([]uint64, s.ValidatorLength())
		for i := range ids {
			ids[i] = uint64(i)
			row[i] = i%2 == 0
			require.NoError(t, s.SetValidatorInactivityScore(i, []uint64{0, 0, 20, 20}[i%4]))
		}
		_, err := s.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, ProcessInactivityScores(s, nil, nil))
		require.NoError(t, ProcessInactivityScores(s, ids, flags))
		want := []uint64{0, 0, 3, 8}
		if leak {
			want = []uint64{0, 4, 19, 24}
		}
		for i := range ids {
			got, err := s.ValidatorInactivityScore(i)
			require.NoError(t, err)
			require.Equal(t, want[i%4], got, "index %d", i)
		}
		requireWarmRootEqualsColdRoot(t, s)
	}
}

type rejectingScores struct {
	*state.CachingBeaconState
	err error
}

func (s *rejectingScores) SetValidatorInactivityScore(int, uint64) error { return s.err }

func TestProcessInactivityScoresSetterError(t *testing.T) {
	s := &rejectingScores{newRewardsTestState(t, 2053), errors.New("rejected")}
	require.NoError(t, s.CachingBeaconState.SetValidatorInactivityScore(0, 0))
	require.False(t, state.InactivityLeaking(s))
	cfg := s.BeaconConfig()
	flags := make([][]bool, len(cfg.ParticipationWeights()))
	flags[cfg.TimelyTargetFlagIndex] = []bool{false}
	require.ErrorIs(t, ProcessInactivityScores(s, []uint64{0}, flags), s.err)
	flags[cfg.TimelyTargetFlagIndex][0] = true
	require.NoError(t, ProcessInactivityScores(s, []uint64{0}, flags))
}

type failingScoreRead struct {
	*state.CachingBeaconState
	err            error
	finalizedReads int
}

func (s *failingScoreRead) ValidatorInactivityScore(int) (uint64, error) { return 0, s.err }

func (s *failingScoreRead) FinalizedCheckpoint() solid.Checkpoint {
	s.finalizedReads++
	return s.CachingBeaconState.FinalizedCheckpoint()
}

func TestProcessInactivityScoresReadError(t *testing.T) {
	s := &failingScoreRead{newRewardsTestState(t, 2053), errors.New("no score"), 0}
	require.ErrorIs(t, ProcessInactivityScores(s, []uint64{0}, nil), s.err)
	require.Zero(t, s.finalizedReads)
}
