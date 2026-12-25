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
// participation flags i%8 and inactivity scores 3i. Its epoch 9 attesting set is empty.
//
//go:embed testdata/izar_rewards_pre.ssz_snappy
var izarRewardsPre []byte

var izarRewardsAllCorePostBalances = []uint64{
	63998802841, 31999772226, 8999970485, 32000267286, 30999414589, 31999830518,
	31999959065, 32000331300, 0, 2019984899316, 31999387126, 64000534579,
	31999448277, 32000000013, 31999959073, 32000331308, 31999378549, 31999749354,
	31999895067, 32000267302, 31999436841, 31999807646, 31999959081, 32000331316,
	31999367113, 31999737918, 31999895075, 32000267310, 31999425405, 31999796210,
	31999959089, 32000331324, 31999355677, 31999726482, 31999895083, 32000267318,
	31999413969, 31999784774, 31999959097, 32000331332, 31999344241, 31999715046,
	31999895091, 32000267326, 31999402533, 31999773337, 31999959105, 32000331340,
	31999332805, 31999703609, 31999895099, 32000267334, 31999391097, 31999761901,
	31999959113, 32000331348, 31999321369, 31999692173, 31999895107, 32000267342,
	31999379661, 31999750465, 31999959121, 32000331356, 31999309933, 31999680737,
	31999895115, 32000267350, 31999368225, 31999739029, 31999959129, 32000331364,
	31999298497, 31999669301, 31999895123, 32000267358, 31999356789, 31999727593,
	31999959137, 32000331372, 31999287061, 31999657865, 31999895131, 32000267366,
	31999345353, 31999716157, 31999959145, 32000331380, 31999275624, 31999646429,
	31999895139, 32000267374, 31999333916, 31999704721, 31999959153, 32000331388,
}

var izarRewardsOrbitPostBalances = []uint64{
	63998802841, 31999799181, 8999957357, 32000247565, 30999414589, 31999824948,
	31999879864, 32000279054, 0, 2019986600873, 31999387126, 64000495137,
	31999415752, 32000000013, 31999879872, 32000279062, 31999378549, 31999776309,
	31999848391, 32000247581, 31999404316, 31999802076, 31999879880, 32000737503,
	31998383734, 31999437303, 31999599298, 32000654297, 31998461226, 31999514795,
	31999682512, 32000737511, 31998372298, 31999425867, 31999599306, 32000654305,
	32000000036, 32000000037, 32000000038, 32000000039, 32000000040, 32000000041,
	32000000042, 32000000043, 32000000044, 32000000045, 32000000046, 32000000047,
	32000000048, 32000000049, 32000000050, 32000000051, 32000000052, 32000000053,
	32000000054, 32000000055, 32000000056, 32000000057, 32000000058, 32000000059,
	32000000060, 32000000061, 32000000062, 32000000063, 32000000064, 32000000065,
	32000000066, 32000000067, 32000000068, 32000000069, 32000000070, 32000000071,
	32000000072, 32000000073, 32000000074, 32000000075, 32000000076, 32000000077,
	32000000078, 32000000079, 32000000080, 32000000081, 32000000082, 32000000083,
	32000000084, 32000000085, 32000000086, 32000000087, 32000000088, 32000000089,
	32000000090, 32000000091, 32000000092, 32000000093, 32000000094, 32000000095,
}

const izarRewardsAttestation = "0x900000003f010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000090000000000000000000000000000000000000000000000000000000000000000000000000000009100000001000000000000000f"

func izarRewardsState(t *testing.T) *state.CachingBeaconState {
	t.Helper()
	s := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarRewardsPre, int(clparams.IzarVersion)))
	return s
}

func setIzarAttestingSet(s *state.CachingBeaconState, epoch uint64, core, orbit []uint64, orbitCandidateCount uint64) {
	cfg := s.BeaconConfig()
	limit := int(cfg.AttestingSetLimit)
	sets := s.GetAttestingSets()
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(limit, core...),
		solid.NewAttestingSetIndices(limit, orbit...),
		orbitCandidateCount,
	))
	s.SetAttestingSets(sets)
}

func TestProcessRewardsAndPenaltiesIzarEmptyPrevSet(t *testing.T) {
	s := izarRewardsState(t)
	before := make([]uint64, s.ValidatorLength())
	for i := range before {
		bal, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		before[i] = bal
	}
	eligible := state.EligibleValidatorsIndicies(s)
	participation, err := statechange.GetPreviousEpochUnslashedIndiciesSet(s)
	require.NoError(t, err)

	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, participation))

	// Only slashed validators 4 and 10 are eligible when epoch 9's attesting set is empty.
	expected := append([]uint64(nil), before...)
	expected[4] = 30999414589
	expected[10] = 31999387126
	for i, want := range expected {
		got, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}
}

func TestProcessRewardsAndPenaltiesIzarAllCoreMatchesPython(t *testing.T) {
	s := izarRewardsState(t)
	prevEpoch := state.PreviousEpoch(s)
	var core []uint64
	s.ForEachValidator(func(v solid.ValidatorView, idx, _ int) bool {
		if v.Active(prevEpoch) {
			core = append(core, uint64(idx))
		}
		return true
	})
	setIzarAttestingSet(s, prevEpoch, core, nil, 0)

	eligible := state.EligibleValidatorsIndicies(s)
	participation, err := statechange.GetPreviousEpochUnslashedIndiciesSet(s)
	require.NoError(t, err)

	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, participation))

	require.Equal(t, len(izarRewardsAllCorePostBalances), s.ValidatorLength())
	for i, want := range izarRewardsAllCorePostBalances {
		got, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}
}

func TestProcessRewardsAndPenaltiesIzarOrbitMatchesPython(t *testing.T) {
	s := izarRewardsState(t)
	prevEpoch := state.PreviousEpoch(s)
	core := []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22}
	orbit := []uint64{10, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35}
	setIzarAttestingSet(s, prevEpoch, core, orbit, 37)

	eligible := state.EligibleValidatorsIndicies(s)
	participation, err := statechange.GetPreviousEpochUnslashedIndiciesSet(s)
	require.NoError(t, err)

	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, participation))

	require.Equal(t, len(izarRewardsOrbitPostBalances), s.ValidatorLength())
	for i, want := range izarRewardsOrbitPostBalances {
		got, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}
}

func TestProcessRewardsAndPenaltiesIzarExcludesOutsideFlags(t *testing.T) {
	s := izarRewardsState(t)
	prevEpoch := state.PreviousEpoch(s)
	core := []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22}
	orbit := []uint64{10, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35}
	setIzarAttestingSet(s, prevEpoch, core, orbit, 37)

	eligible := state.EligibleValidatorsIndicies(s)
	require.NotContains(t, eligible, uint64(36))
	require.Contains(t, eligible, uint64(10))
	participation := statechange.GetUnslashedIndiciesSet(s.BeaconConfig(), prevEpoch, s.ValidatorSet(), s.PreviousEpochParticipation())
	require.True(t, participation[0][39])

	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, participation))

	for i, want := range izarRewardsOrbitPostBalances {
		got, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}
}

func TestGetPreviousEpochUnslashedIndiciesSetIzarMissingSet(t *testing.T) {
	s := izarRewardsState(t)
	setIzarAttestingSet(s, state.PreviousEpoch(s)+s.BeaconConfig().AttestingSetEpochs, nil, nil, 0)

	_, err := statechange.GetPreviousEpochUnslashedIndiciesSet(s)

	require.ErrorContains(t, err, "attesting set epoch mismatch")
}

func TestProcessEpochIzarAttestingMemberActivityIsIgnored(t *testing.T) {
	run := func(lateMembers ...int) (balances, scores []uint64) {
		s := izarRewardsState(t)
		core := []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22}
		orbit := []uint64{10, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35}
		setIzarAttestingSet(s, state.PreviousEpoch(s), core, orbit, 37)
		for _, index := range lateMembers {
			require.NoError(t, s.SetActivationEpochForValidatorAtIndex(index, state.Epoch(s)))
		}
		require.NoError(t, statechange.ProcessEpoch(s))
		for i := range s.ValidatorLength() {
			balance, err := s.ValidatorBalance(i)
			require.NoError(t, err)
			score, err := s.ValidatorInactivityScore(i)
			require.NoError(t, err)
			balances, scores = append(balances, balance), append(scores, score)
		}
		return balances, scores
	}

	wantBalances, wantScores := run()
	haveBalances, haveScores := run(7, 23)

	require.Equal(t, wantScores, haveScores)
	require.Equal(t, wantBalances, haveBalances)
}

// Committee 0 of the previous slot is validators 1, 62 and 51, and validator 92 proposes.
func TestProcessAttestationIzarProposerRewardMatchesPyspec(t *testing.T) {
	active9 := func(s *state.CachingBeaconState) []uint64 {
		prevEpoch := state.PreviousEpoch(s)
		var indices []uint64
		s.ForEachValidator(func(v solid.ValidatorView, idx, _ int) bool {
			if v.Active(prevEpoch) {
				indices = append(indices, uint64(idx))
			}
			return true
		})
		return indices
	}
	without := func(all, drop []uint64) []uint64 {
		skip := make(map[uint64]struct{}, len(drop))
		for _, idx := range drop {
			skip[idx] = struct{}{}
		}
		var kept []uint64
		for _, idx := range all {
			if _, ok := skip[idx]; !ok {
				kept = append(kept, idx)
			}
		}
		return kept
	}
	cases := []struct {
		name  string
		orbit []uint64
		count uint64
		want  uint64
	}{
		{name: "all_core", want: 32000148172},
		{name: "all_orbit", orbit: []uint64{0, 1, 2, 3, 5, 6, 7, 8, 9, 11, 12, 51, 62}, count: 37, want: 32000421552},
		{name: "mixed", orbit: []uint64{0, 1, 2, 3, 5, 6, 7, 8, 9, 11, 12, 14}, count: 37, want: 32000326321},
	}
	encoded, err := hexutil.Decode(izarRewardsAttestation)
	require.NoError(t, err)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := izarRewardsState(t)
			prevEpoch := state.PreviousEpoch(s)
			core := without(active9(s), tc.orbit)
			setIzarAttestingSet(s, prevEpoch, core, tc.orbit, tc.count)

			attestation := &solid.Attestation{}
			require.NoError(t, attestation.DecodeSSZ(encoded, int(clparams.IzarVersion)))
			attestations := solid.NewDynamicListSSZ[*solid.Attestation](int(s.BeaconConfig().MaxAttestationsElectra))
			attestations.Append(attestation)

			require.NoError(t, transition.DefaultMachine.ProcessAttestations(s, attestations, s.Slot()-1))

			balance, err := s.ValidatorBalance(92)
			require.NoError(t, err)
			require.Equal(t, tc.want, balance)
			for _, index := range []int{1, 62, 51} {
				require.Equal(t, uint8(7), uint8(s.EpochParticipationForValidatorIndex(false, index)), "validator %d", index)
			}
		})
	}
}
