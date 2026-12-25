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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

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
			_, _, err = WarmTargetBalances(warm)
			require.NoError(t, err)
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
	_, _, err := WarmTargetBalances(s)
	require.NoError(t, err)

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

func newIzarJustificationState(t *testing.T, epoch uint64, ebs []uint64) *state.CachingBeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch+1))
	for i, eb := range ebs {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(eb)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, eb))
		s.AddPreviousEpochParticipationFlags(0)
		s.AddCurrentEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}
	return s
}

func setJustificationAttestingSet(s *state.CachingBeaconState, epoch uint64, core, orbit []uint64) {
	cfg := s.BeaconConfig()
	limit := int(cfg.AttestingSetLimit)
	sets := s.GetAttestingSets()
	if sets == nil || sets.Length() != int(cfg.AttestingSetEpochs) {
		sets = solid.NewAttestingSets(int(cfg.AttestingSetEpochs), limit)
	}
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(limit, core...),
		solid.NewAttestingSetIndices(limit, orbit...),
		uint64(len(orbit)),
	))
	s.SetAttestingSets(sets)
}

func TestProcessJustificationAndFinalizationIzar(t *testing.T) {
	targetFlag := cltypes.ParticipationFlags(0).Add(int(clparams.MainnetBeaconConfig.TimelyTargetFlagIndex))

	t.Run("skips first two epochs", func(t *testing.T) {
		s := newIzarJustificationState(t, 1, []uint64{32e9, 32e9, 32e9})
		setJustificationAttestingSet(s, 0, []uint64{0, 1, 2}, nil)
		setJustificationAttestingSet(s, 1, []uint64{0, 1, 2}, nil)
		setAllTargetFlags(s, false, 0, 3)
		setAllTargetFlags(s, true, 0, 3)

		require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))
		require.Equal(t, uint64(0), s.CurrentJustifiedCheckpoint().Epoch)
		require.Equal(t, cltypes.JustificationBits{}, s.JustificationBits())
	})

	t.Run("orbit votes cannot justify", func(t *testing.T) {
		s := newIzarJustificationState(t, 4, []uint64{32e9, 32e9, 32e9, 256e9, 256e9})
		setJustificationAttestingSet(s, 3, []uint64{0, 1, 2}, []uint64{3, 4})
		setJustificationAttestingSet(s, 4, []uint64{0, 1, 2}, []uint64{3, 4})
		// Only orbit members (and 1/3 of core) vote target.
		for _, idx := range []int{0, 3, 4} {
			s.SetEpochParticipationForValidatorIndex(false, idx, targetFlag)
			s.SetEpochParticipationForValidatorIndex(true, idx, targetFlag)
		}

		require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))
		require.Equal(t, uint64(0), s.CurrentJustifiedCheckpoint().Epoch)
		require.False(t, s.JustificationBits()[0])
		require.False(t, s.JustificationBits()[1])
	})

	t.Run("core supermajority justifies and finalizes despite low total stake", func(t *testing.T) {
		s := newIzarJustificationState(t, 4, []uint64{32e9, 32e9, 32e9, 256e9, 256e9})
		setJustificationAttestingSet(s, 3, []uint64{0, 1, 2}, []uint64{3})
		setJustificationAttestingSet(s, 4, []uint64{0, 1, 2}, []uint64{3})
		s.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: 2})
		s.SetPreviousJustifiedCheckpoint(solid.Checkpoint{Epoch: 1})
		s.SetJustificationBits(cltypes.JustificationBits{true, true, false, false})
		// 2/3 of core vote target; total active stake voted is only 64 / 608 ETH.
		for _, idx := range []int{0, 1} {
			s.SetEpochParticipationForValidatorIndex(false, idx, targetFlag)
			s.SetEpochParticipationForValidatorIndex(true, idx, targetFlag)
		}

		require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))
		require.Equal(t, uint64(4), s.CurrentJustifiedCheckpoint().Epoch)
		require.Equal(t, uint64(2), s.FinalizedCheckpoint().Epoch)
		require.True(t, s.JustificationBits()[0])
		require.True(t, s.JustificationBits()[1])
	})

	t.Run("slashed core member vote is ignored", func(t *testing.T) {
		s := newIzarJustificationState(t, 4, []uint64{32e9, 32e9, 32e9})
		setJustificationAttestingSet(s, 3, []uint64{0, 1, 2}, nil)
		setJustificationAttestingSet(s, 4, []uint64{0, 1, 2}, nil)
		require.NoError(t, s.SetValidatorSlashed(1, true))
		for _, idx := range []int{0, 1} {
			s.SetEpochParticipationForValidatorIndex(false, idx, targetFlag)
			s.SetEpochParticipationForValidatorIndex(true, idx, targetFlag)
		}

		require.NoError(t, ProcessJustificationBitsAndFinality(s, nil))
		require.Equal(t, uint64(0), s.CurrentJustifiedCheckpoint().Epoch)
	})

	t.Run("warm target balances skips izar", func(t *testing.T) {
		s := newIzarJustificationState(t, 4, []uint64{32e9, 32e9, 32e9})
		setJustificationAttestingSet(s, 3, []uint64{0, 1, 2}, nil)
		setJustificationAttestingSet(s, 4, []uint64{0, 1, 2}, nil)
		setAllTargetFlags(s, false, 0, 3)

		prev, curr, err := WarmTargetBalances(s)
		require.NoError(t, err)
		require.Zero(t, prev)
		require.Zero(t, curr)
		_, _, ok := s.CachedTargetBalances()
		require.False(t, ok)
	})
}
