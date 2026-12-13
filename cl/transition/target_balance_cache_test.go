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
	"github.com/erigontech/erigon/cl/clparams"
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

func TestPrecomputedEpochStateTargetBalancesSurviveFirstBlock(t *testing.T) {
	gloas := func(name string, transitionFixture bool, forkEpoch uint64) func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState) {
		return func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState) {
			f := tests.GetGloasFixture(name, transitionFixture, forkEpoch)
			return f.Blocks, f.PreState
		}
	}
	random := func(load func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState)) func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState) {
		return func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState) {
			blocks, pre, _ := load()
			return blocks, pre
		}
	}
	type counters struct{ warm, notWarmed, skipped, delta int }
	rows := []struct {
		name           string
		load           func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState)
		fullValidation bool
		want           counters
	}{
		{"phase0", random(tests.GetPhase0Random), true, counters{0, 2, 0, 0}},
		{"bellatrix", random(tests.GetBellatrixRandom), true, counters{3, 0, 0, 3}},
		{"capella", random(tests.GetCapellaRandom), true, counters{2, 0, 1, 1}},
		{"electra", random(tests.GetElectraRandom), true, counters{1, 0, 0, 1}},
		{"gloas/normal_transition", gloas("normal_transition", true, 2), false, counters{2, 1, 0, 0}},
		{"gloas/transition_missing_first_post_block", gloas("transition_missing_first_post_block", true, 2), false, counters{2, 1, 0, 0}},
		{"gloas/transition_only_blocks_post_fork", gloas("transition_only_blocks_post_fork", true, 2), false, counters{0, 1, 1, 0}},
		{"gloas/empty_epoch_transition", gloas("empty_epoch_transition", false, 0), true, counters{0, 1, 0, 0}},
		{"gloas/builder_payment_after_missed_epochs", gloas("builder_payment_after_missed_epochs", false, 0), true, counters{1, 0, 1, 0}},
		{"gloas/finality_no_updates_at_genesis", gloas("finality_no_updates_at_genesis", false, 0), true, counters{1, 1, 0, 1}},
		{"gloas/attestation", gloas("attestation", false, 0), true, counters{1, 0, 0, 0}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			blocks, parent := row.load()
			slotsPerEpoch := parent.BeaconConfig().SlotsPerEpoch
			var got counters
			for _, block := range blocks {
				parentEpoch := state.Epoch(parent)
				blockEpoch := block.Block.Slot / slotsPerEpoch
				if blockEpoch <= parentEpoch {
					require.NoError(t, transition.TransitionState(parent, block, nil, false), "slot %d", block.Block.Slot)
					continue
				}
				pre, err := parent.Copy()
				require.NoError(t, err)
				require.NoError(t, transition.DefaultMachine.ProcessSlots(pre, (parentEpoch+1)*slotsPerEpoch))
				require.NoError(t, statechange.WarmTargetBalances(pre))

				var before [2]uint64
				warmed := pre.Version() != clparams.Phase0Version && state.Epoch(pre) > pre.BeaconConfig().GenesisEpoch+1
				if warmed {
					p, c, ok := pre.CachedTargetBalances()
					require.True(t, ok, "slot %d", block.Block.Slot)
					wantP, wantC := scanTargetBalances(pre)
					require.Equal(t, [2]uint64{wantP, wantC}, [2]uint64{p, c}, "slot %d", block.Block.Slot)
					before = [2]uint64{p, c}
					got.warm++
				} else {
					_, _, ok := pre.CachedTargetBalances()
					require.False(t, ok, "slot %d", block.Block.Slot)
					got.notWarmed++
				}

				require.NoError(t, transition.TransitionStateFromPrecomputedEpochState(pre, block, nil, row.fullValidation), "slot %d", block.Block.Slot)

				p, c, ok := pre.CachedTargetBalances()
				if blockEpoch > parentEpoch+1 {
					require.False(t, ok, "slot %d", block.Block.Slot)
					got.skipped++
				} else if warmed {
					require.True(t, ok, "slot %d", block.Block.Slot)
					wantP, wantC := scanTargetBalances(pre)
					require.Equal(t, [2]uint64{wantP, wantC}, [2]uint64{p, c}, "slot %d", block.Block.Slot)
					if before != [2]uint64{p, c} {
						got.delta++
					}
				}
				parent = pre
			}
			require.Equal(t, row.want, got)
		})
	}

	t.Run("heze_upgrade", func(t *testing.T) {
		s := tests.GetGloasFixture("builder_payment_after_missed_epochs", false, 0).PreState
		s.BeaconConfig().HezeForkEpoch = 5
		require.NoError(t, transition.DefaultMachine.ProcessSlots(s, 5*s.BeaconConfig().SlotsPerEpoch))
		require.Equal(t, clparams.HezeVersion, s.Version())
		require.NoError(t, statechange.WarmTargetBalances(s))
		p, c, ok := s.CachedTargetBalances()
		require.True(t, ok)
		wantP, wantC := scanTargetBalances(s)
		require.Equal(t, [2]uint64{wantP, wantC}, [2]uint64{p, c})
	})
}
