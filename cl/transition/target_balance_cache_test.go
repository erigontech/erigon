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

package transition_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
)

func scanTargetBalances(s *state.CachingBeaconState) (previous, current uint64) {
	flag := int(s.BeaconConfig().TimelyTargetFlagIndex)
	currentEpoch, previousEpoch := state.Epoch(s), state.PreviousEpoch(s)
	for i := 0; i < s.ValidatorLength(); i++ {
		v, err := s.ValidatorForValidatorIndex(i)
		if err != nil {
			panic(err)
		}
		if v.Slashed() {
			continue
		}
		if v.Active(previousEpoch) && cltypes.ParticipationFlags(s.PreviousEpochParticipation().Get(i)).HasFlag(flag) {
			previous += v.EffectiveBalance()
		}
		if v.Active(currentEpoch) && cltypes.ParticipationFlags(s.CurrentEpochParticipation().Get(i)).HasFlag(flag) {
			current += v.EffectiveBalance()
		}
	}
	return
}

func coldCopy(t *testing.T, s *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	encoded, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	cold := state.New(s.BeaconConfig())
	require.NoError(t, cold.DecodeSSZ(encoded, int(s.Version())))
	_, _, ok := cold.CachedTargetBalances()
	require.False(t, ok)
	return cold
}

func TestTargetBalanceCacheMatchesScanAcrossBlocks(t *testing.T) {
	fixtures := map[string]func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState){
		"bellatrix": tests.GetBellatrixRandom,
		"capella":   tests.GetCapellaRandom,
		"electra":   tests.GetElectraRandom,
	}
	for name, load := range fixtures {
		t.Run(name, func(t *testing.T) {
			blocks, s, _ := load()
			available := 0
			for _, block := range blocks {
				previous, current := scanTargetBalances(s)
				s.SetCachedTargetBalances(previous, current)

				require.NoError(t, transition.TransitionState(s, block, nil, false))

				if p, c, ok := s.CachedTargetBalances(); ok {
					wantP, wantC := scanTargetBalances(s)
					require.Equal(t, [2]uint64{wantP, wantC}, [2]uint64{p, c}, "slot %d", block.Block.Slot)
					available++
				}

				warm, err := s.Copy()
				require.NoError(t, err)
				cold := coldCopy(t, s)
				errWarm := statechange.ProcessJustificationBitsAndFinality(warm, nil)
				errCold := statechange.ProcessJustificationBitsAndFinality(cold, nil)
				require.Equal(t, fmt.Sprint(errCold), fmt.Sprint(errWarm))
				require.Equal(t, cold.JustificationBits(), warm.JustificationBits())
				require.Equal(t, cold.CurrentJustifiedCheckpoint(), warm.CurrentJustifiedCheckpoint())
				require.Equal(t, cold.PreviousJustifiedCheckpoint(), warm.PreviousJustifiedCheckpoint())
				require.Equal(t, cold.FinalizedCheckpoint(), warm.FinalizedCheckpoint())
			}
			if name == "bellatrix" {
				require.NotZero(t, available, "the cache must survive at least one block")
			}
		})
	}
}
