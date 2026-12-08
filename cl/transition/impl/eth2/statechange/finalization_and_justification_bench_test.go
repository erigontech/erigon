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
)

func BenchmarkTargetBalances2400k(b *testing.B) {
	s := newRewardsTestState(b, 2_400_000)
	upgradeTo(b, s, clparams.FuluVersion)
	b.ReportAllocs()
	for b.Loop() {
		_, _, err := computePreviousAndCurrentTargetBalancePostAltair(s, nil)
		require.NoError(b, err)
	}
}

func BenchmarkTargetBalancesWarmCache2400k(b *testing.B) {
	s := newRewardsTestState(b, 2_400_000)
	upgradeTo(b, s, clparams.FuluVersion)
	require.NoError(b, ProcessJustificationBitsAndFinality(s, nil))
	b.ReportAllocs()
	for b.Loop() {
		require.NoError(b, ProcessJustificationBitsAndFinality(s, nil))
	}
}

func benchmarkAttestationParticipation(b *testing.B, warmCache bool) {
	const attesters = 30_000
	s := newRewardsTestState(b, 2_400_000)
	upgradeTo(b, s, clparams.FuluVersion)
	cfg := s.BeaconConfig()
	for i := range attesters {
		s.SetEpochParticipationForValidatorIndex(true, 4*i+3, 0)
	}
	if warmCache {
		require.NoError(b, ProcessJustificationBitsAndFinality(s, nil))
	}
	flagIndexes := []int{int(cfg.TimelySourceFlagIndex), int(cfg.TimelyTargetFlagIndex), int(cfg.TimelyHeadFlagIndex)}
	b.ReportAllocs()
	for b.Loop() {
		for i := range attesters {
			index := 4*i + 3
			flags := cltypes.ParticipationFlags(0)
			for _, flagIndex := range flagIndexes {
				flags = flags.Add(flagIndex)
				s.SetEpochParticipationForValidatorIndex(true, index, flags)
			}
		}
		b.StopTimer()
		for i := range attesters {
			s.SetEpochParticipationForValidatorIndex(true, 4*i+3, 0)
		}
		b.StartTimer()
	}
}

func BenchmarkAttestationParticipationLiveCache2400k(b *testing.B) {
	benchmarkAttestationParticipation(b, true)
}

func BenchmarkAttestationParticipationNoCache2400k(b *testing.B) {
	benchmarkAttestationParticipation(b, false)
}
