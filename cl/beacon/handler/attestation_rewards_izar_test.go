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

package handler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
)

func TestComputeAttestationsRewardsForIzarMatchesStateTransition(t *testing.T) {
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	const epoch = uint64(2)
	const prevEpoch = epoch - 1
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	// Finalized checkpoint recent enough to avoid inactivity leak.
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: prevEpoch})

	allFlags := cltypes.ParticipationFlags(0)
	for _, flag := range []uint8{cfg.TimelySourceFlagIndex, cfg.TimelyTargetFlagIndex, cfg.TimelyHeadFlagIndex} {
		allFlags |= 1 << flag
	}

	// 0: core attested all flags
	// 1: orbit attested all flags (scaled by orbitCandidateCount / orbitLen = 6 / 2 = 3)
	// 2: orbit missed all flags (penalty scaled by 3)
	// 3: active outside attesting set (0 reward/penalty, still counted in total active stake)
	// 4: slashed orbit member withdrawable in future (eligible, NOT scaled, treated as missed)
	balances := []uint64{
		32_000_000_000,
		32_000_000_000,
		32_000_000_000,
		64_000_000_000,
		32_000_000_000,
	}
	flags := []cltypes.ParticipationFlags{allFlags, allFlags, 0, 0, allFlags}
	for i, bal := range balances {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(bal)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		if i == 4 {
			v.SetSlashed(true)
			v.SetWithdrawableEpoch(epoch + 10)
		}
		require.NoError(t, s.AddValidator(v, bal))
		s.AddPreviousEpochParticipationFlags(flags[i])
		s.AddCurrentEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}

	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	prevSet := solid.NewAttestingSet(
		prevEpoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1, 2, 4),
		9, // orbitCandidateCount = 9, orbitLen = 3 => scale factor 3
	)
	curSet := solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1, 2, 4),
		9,
	)
	sets.Set(int(prevEpoch%cfg.AttestingSetEpochs), prevSet)
	sets.Set(int(epoch%cfg.AttestingSetEpochs), curSet)
	s.SetAttestingSets(sets)

	api := &ApiHandler{beaconChainCfg: cfg}
	resp, err := api.computeAttestationsRewardsForIzar(
		s.ValidatorSet(),
		s.InactivityScores(),
		s.PreviousEpochParticipation(),
		&orbitAttestingSet{
			core:                prevSet.Core.Values(),
			orbit:               prevSet.Orbit.Values(),
			orbitCandidateCount: prevSet.OrbitCandidateCount,
		},
		false,
		nil,
		epoch,
	)
	require.NoError(t, err)
	got := resp.Data.(*attestationsRewardsResponse)
	require.Len(t, got.TotalRewards, len(balances))

	before := make([]uint64, len(balances))
	for i := range balances {
		b, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		before[i] = b
	}
	unslashed := statechange.GetUnslashedIndiciesSet(cfg, prevEpoch, s.ValidatorSet(), s.PreviousEpochParticipation())
	eligible := state.EligibleValidatorsIndicies(s)
	require.NoError(t, statechange.ProcessRewardsAndPenalties(s, eligible, unslashed))

	for i := range balances {
		after, err := s.ValidatorBalance(i)
		require.NoError(t, err)
		wantDelta := int64(after) - int64(before[i])
		tr := got.TotalRewards[i]
		gotDelta := tr.Head + tr.Target + tr.Source + tr.Inactivity
		require.Equal(t, wantDelta, gotDelta, "validator %d delta mismatch", i)
	}
	// Orbit unslashed (1) earns 3x core (0) reward.
	require.Equal(t, 3*got.TotalRewards[0].Head, got.TotalRewards[1].Head)
	require.Equal(t, 3*got.TotalRewards[0].Target, got.TotalRewards[1].Target)
	require.Equal(t, 3*got.TotalRewards[0].Source, got.TotalRewards[1].Source)
	// Outside validator (3) earns and loses nothing.
	require.Equal(t, TotalReward{ValidatorIndex: 3}, got.TotalRewards[3])
	// Slashed orbit validator (4) is not scaled by orbitCandidateCount / orbitLen.
	require.Equal(t, got.TotalRewards[2].Target, 3*got.TotalRewards[4].Target)
	require.Equal(t, got.TotalRewards[2].Source, 3*got.TotalRewards[4].Source)
}

func TestLighthouseGlobalActiveBalanceUsesTotalActiveStakeAtIzar(t *testing.T) {
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	for i, bal := range []uint64{32_000_000_000, 64_000_000_000} {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(bal)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, bal))
	}
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(0, solid.NewAttestingSet(0, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0), solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)), 0))
	s.SetAttestingSets(sets)

	api := &ApiHandler{beaconChainCfg: cfg}
	require.Equal(t, uint64(32_000_000_000), s.GetTotalActiveBalance())
	require.Equal(t, uint64(96_000_000_000), api.totalActiveStake(s.ValidatorSet(), 0))
}
