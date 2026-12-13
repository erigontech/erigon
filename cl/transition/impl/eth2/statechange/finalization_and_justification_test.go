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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func warmTargetBalances(t testing.TB, s *state.CachingBeaconState) {
	t.Helper()
	previous, current, err := computePreviousAndCurrentTargetBalancePostAltair(s, nil)
	require.NoError(t, err)
	s.SetCachedTargetBalances(previous, current)
}

func processOnCopy(t testing.TB, s *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	c, err := s.Copy()
	require.NoError(t, err)
	if _, _, ok := s.CachedTargetBalances(); ok {
		_, _, copied := c.CachedTargetBalances()
		require.True(t, copied, "copy must carry the cache")
	}
	require.NoError(t, ProcessJustificationBitsAndFinality(c, nil))
	return c
}

func requireSameJustification(t testing.TB, want, got *state.CachingBeaconState, stage string) {
	t.Helper()
	require.Equal(t, want.JustificationBits(), got.JustificationBits(), stage)
	require.Equal(t, want.CurrentJustifiedCheckpoint(), got.CurrentJustifiedCheckpoint(), stage)
	require.Equal(t, want.PreviousJustifiedCheckpoint(), got.PreviousJustifiedCheckpoint(), stage)
	require.Equal(t, want.FinalizedCheckpoint(), got.FinalizedCheckpoint(), stage)
}

func setAllTargetFlags(s *state.CachingBeaconState, currentEpoch bool, from, to int) {
	flags := cltypes.ParticipationFlags(0).Add(int(s.BeaconConfig().TimelyTargetFlagIndex))
	for i := from; i < to; i++ {
		s.SetEpochParticipationForValidatorIndex(currentEpoch, i, flags)
	}
}

func TestProcessJustificationWarmCacheMatchesColdScan(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			const n = 2048
			cold := newRewardsTestState(t, n)
			upgradeTo(t, cold, version)
			require.NoError(t, cold.SetSlot(cold.Slot()+1))
			warm, err := cold.Copy()
			require.NoError(t, err)
			warmTargetBalances(t, warm)
			_, _, ok := cold.CachedTargetBalances()
			require.False(t, ok)

			cfg := cold.BeaconConfig()
			stages := []struct {
				name   string
				mutate func(s *state.CachingBeaconState)
			}{
				{"baseline", func(s *state.CachingBeaconState) {}},
				{"previous epoch attestations", func(s *state.CachingBeaconState) { setAllTargetFlags(s, false, 0, n) }},
				{"slashing", func(s *state.CachingBeaconState) {
					for i := 0; i < n; i += 2 {
						require.NoError(t, s.SetValidatorSlashed(i, true))
					}
				}},
				{"current epoch attestations", func(s *state.CachingBeaconState) { setAllTargetFlags(s, true, 0, n) }},
				{"effective balance change", func(s *state.CachingBeaconState) {
					for i := 0; i < n; i += 3 {
						require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(i, cfg.EffectiveBalanceIncrement))
					}
				}},
				{"unslash", func(s *state.CachingBeaconState) {
					for i := range n {
						require.NoError(t, s.SetValidatorSlashed(i, false))
					}
				}},
			}
			seen := map[uint64]bool{}
			for _, stage := range stages {
				stage.mutate(cold)
				stage.mutate(warm)
				want := processOnCopy(t, cold)
				got := processOnCopy(t, warm)
				requireSameJustification(t, want, got, stage.name)
				seen[want.CurrentJustifiedCheckpoint().Epoch] = true
			}
			require.Greater(t, len(seen), 1, "stages must exercise both justified and not justified outcomes")
		})
	}
}

func TestProcessJustificationUsesCacheWithoutScanning(t *testing.T) {
	s := newRewardsTestState(t, 2048)
	upgradeTo(t, s, clparams.FuluVersion)
	setAllTargetFlags(s, false, 0, 2048)
	warmTargetBalances(t, s)

	// direct list writes bypass the setters, so a registry scan would no longer see any target flag
	for i := range 2048 {
		s.PreviousEpochParticipation().Set(i, 0)
	}

	require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))
	require.Equal(t, state.PreviousEpoch(s), s.CurrentJustifiedCheckpoint().Epoch)
}

func TestProcessJustificationStoresCacheOnColdScan(t *testing.T) {
	s := newRewardsTestState(t, 2048)
	upgradeTo(t, s, clparams.FuluVersion)
	_, _, ok := s.CachedTargetBalances()
	require.False(t, ok)

	require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))

	previous, current, ok := s.CachedTargetBalances()
	require.True(t, ok)
	wantPrevious, wantCurrent, err := computePreviousAndCurrentTargetBalancePostAltair(s, nil)
	require.NoError(t, err)
	require.Equal(t, [2]uint64{wantPrevious, wantCurrent}, [2]uint64{previous, current})
}

func TestProcessJustificationWithParticipatingIndicesDoesNotTouchCache(t *testing.T) {
	const n = 2048
	s := newRewardsTestState(t, n)
	upgradeTo(t, s, clparams.FuluVersion)
	indices := make([][]bool, 3)
	for i := range indices {
		indices[i] = make([]bool, n)
	}

	require.NoError(t, ProcessJustificationBitsAndFinality(s, indices))

	_, _, ok := s.CachedTargetBalances()
	require.False(t, ok)
}
