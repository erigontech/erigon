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

package eth2_test

import (
	_ "embed"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common/hexutil"
)

// The pre-state is the pyspec upgrade_to_izar post-state at epoch 10, with previous epoch
// participation flags i%8 and inactivity scores 3i. The expected values come from pyspec.
//
//go:embed testdata/izar_rewards_pre.ssz_snappy
var izarRewardsPre []byte

var izarRewardsPostBalances = []uint64{
	63998802841, 31999779627, 8999972034, 32000280195, 30999414589, 31999841010,
	31999967664, 32000347300, 0, 2019985366476, 31999387126, 64000560395,
	31999451368, 32000000013, 31999967672, 32000347308, 31999378549, 31999756755,
	31999900575, 32000280211, 31999439932, 31999818138, 31999967680, 32000347316,
	31999367113, 31999745319, 31999900583, 32000280219, 31999428496, 31999806702,
	31999967688, 32000347324, 31999355677, 31999733883, 31999900591, 32000280227,
	31999417060, 31999795266, 31999967696, 32000347332, 31999344241, 31999722447,
	31999900599, 32000280235, 31999405624, 31999783829, 31999967704, 32000347340,
	31999332805, 31999711010, 31999900607, 32000280243, 31999394188, 31999772393,
	31999967712, 32000347348, 31999321369, 31999699574, 31999900615, 32000280251,
	31999382752, 31999760957, 31999967720, 32000347356, 31999309933, 31999688138,
	31999900623, 32000280259, 31999371316, 31999749521, 31999967728, 32000347364,
	31999298497, 31999676702, 31999900631, 32000280267, 31999359880, 31999738085,
	31999967736, 32000347372, 31999287061, 31999665266, 31999900639, 32000280275,
	31999348444, 31999726649, 31999967744, 32000347380, 31999275624, 31999653830,
	31999900647, 32000280283, 31999337007, 31999715213, 31999967752, 32000347388,
}

const izarRewardsAttestation = "0x900000003f010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000090000000000000000000000000000000000000000000000000000000000000000000000000000009100000001000000000000000f"

func izarRewardsState(t *testing.T) *state.CachingBeaconState {
	t.Helper()
	s := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarRewardsPre, int(clparams.IzarVersion)))
	return s
}

func TestProcessRewardsAndPenaltiesIzarMatchesPyspec(t *testing.T) {
	s := izarRewardsState(t)
	eligible := state.EligibleValidatorsIndicies(s)
	participation := statechange.GetUnslashedIndiciesSet(s.BeaconConfig(), state.PreviousEpoch(s), s.ValidatorSet(), s.PreviousEpochParticipation())

	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, participation))

	require.Equal(t, len(izarRewardsPostBalances), s.ValidatorLength())
	for i, want := range izarRewardsPostBalances {
		got, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}
}

// Committee 0 of the previous slot is validators 1, 62 and 51, and validator 92 proposes.
func TestProcessAttestationIzarProposerRewardMatchesPyspec(t *testing.T) {
	s := izarRewardsState(t)
	prevEpoch := state.PreviousEpoch(s)
	cfg := s.BeaconConfig()
	core := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	s.ForEachValidator(func(v solid.ValidatorView, idx, _ int) bool {
		if v.Active(prevEpoch) {
			core.Append(uint64(idx))
		}
		return true
	})
	sets := s.GetAttestingSets()
	sets.Set(int(prevEpoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		prevEpoch,
		core,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)
	encoded, err := hexutil.Decode(izarRewardsAttestation)
	require.NoError(t, err)
	attestation := &solid.Attestation{}
	require.NoError(t, attestation.DecodeSSZ(encoded, int(clparams.IzarVersion)))
	attestations := solid.NewDynamicListSSZ[*solid.Attestation](int(s.BeaconConfig().MaxAttestationsElectra))
	attestations.Append(attestation)

	require.NoError(t, transition.DefaultMachine.ProcessAttestations(s, attestations, s.Slot()-1))

	balance, err := s.ValidatorBalance(92)
	require.NoError(t, err)
	require.Equal(t, uint64(32000148172), balance)
	for _, index := range []int{1, 62, 51} {
		require.Equal(t, uint8(7), uint8(s.EpochParticipationForValidatorIndex(false, index)), "validator %d", index)
	}
}
