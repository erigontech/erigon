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

package state

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func newIzarTestState(t *testing.T, cfg *clparams.BeaconChainConfig, epoch uint64, effectiveBalances []uint64) *CachingBeaconState {
	t.Helper()
	s := New(cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	for i, eb := range effectiveBalances {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1), 46: byte((i + 1) >> 8)})
		v.SetEffectiveBalance(eb)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, eb))
	}
	return s
}

func TestIzarBaseRewardFromParallelReaders(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 64e9, 128e9})
	rewards := func() []uint64 {
		got := make([]uint64, 8)
		var readers sync.WaitGroup
		for i := range got {
			readers.Go(func() { got[i] = s.BaseRewardPerIncrement() })
		}
		readers.Wait()
		return got
	}
	want := func(stake uint64) uint64 {
		return cfg.EffectiveBalanceIncrement * cfg.BaseRewardFactor / utils.IntegerSquareRoot(stake)
	}

	for _, got := range rewards() {
		require.Equal(t, want(224e9), got)
	}
	require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(0, 2048e9))
	for _, got := range rewards() {
		require.Equal(t, want(2240e9), got)
	}
	require.NoError(t, s.SetExitEpochForValidatorAtIndex(2, 6))
	require.NoError(t, s.SetSlot(6*cfg.SlotsPerEpoch))
	require.Equal(t, want(2112e9), s.BaseRewardPerIncrement())
}

func TestIzarBaseRewardAfterNewValidatorAndCopy(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	src := newIzarTestState(t, &cfg, 5, []uint64{32e9, 2048e9})
	want := src.BaseRewardPerIncrement()

	s := newIzarTestState(t, &cfg, 5, []uint64{32e9})
	require.Less(t, want, s.BaseRewardPerIncrement())
	added := solid.NewValidatorPQ()
	added.SetEffectiveBalance(2048e9)
	added.SetExitEpoch(cfg.FarFutureEpoch)
	require.NoError(t, s.AddValidator(added, 2048e9))
	require.Equal(t, want, s.BaseRewardPerIncrement())

	reused := newIzarTestState(t, &cfg, 5, []uint64{32e9})
	require.Less(t, want, reused.BaseRewardPerIncrement())
	require.NoError(t, src.CopyInto(reused))
	require.Equal(t, want, reused.BaseRewardPerIncrement())
}

func TestGetAttestingSet(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 32e9})
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(5%3, solid.NewAttestingSet(5, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1), solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0), 1))
	s.SetAttestingSets(sets)

	got, err := GetAttestingSet(s, 5)
	require.NoError(t, err)
	require.Equal(t, uint64(5), got.Epoch)
	require.Equal(t, []uint64{1}, got.Core.Values())

	_, err = GetAttestingSet(s, 2)
	require.Error(t, err)
}

func TestGetAttestingCandidatesAndTotalActiveStake(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 64e9, 128e9, 256e9})
	// 1: slashed (still active), 2: not yet active, 3: exited
	require.NoError(t, s.SetValidatorSlashed(1, true))
	require.NoError(t, s.SetActivationEpochForValidatorAtIndex(2, 6))
	require.NoError(t, s.SetExitEpochForValidatorAtIndex(3, 5))

	require.Equal(t, []uint64{0}, GetAttestingCandidates(s, 5))
	require.Equal(t, uint64(32e9+64e9), GetTotalActiveStake(s))

	empty := newIzarTestState(t, &cfg, 0, nil)
	require.Equal(t, cfg.EffectiveBalanceIncrement, GetTotalActiveStake(empty))
}

func TestCoreRankAndOrbitIndicesMatchPython(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	ebs := []uint64{
		32e9, 64e9, 32e9, 128e9,
		64e9, 32e9, 256e9, 64e9,
		32e9, 128e9, 32e9, 64e9,
	}
	epoch := uint64(10)
	s := newIzarTestState(t, &cfg, epoch, ebs)
	for _, ep := range []uint64{0, 1, 5, 10} {
		mixIdx := int((ep + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector)
		mix := crypto.Sha256(fmt.Appendf(nil, "mix-%d", ep))
		require.NoError(t, s.SetRandaoMixAt(mixIdx, mix))
	}

	wantRanks := []CoreRank{
		{8160000000000, 4081288829274260750, 0},
		{8128000000000, 12219790974767868043, 1},
		{8160000000000, 2247609921760174386, 2},
		{8064000000000, 2160867784214344548, 3},
		{8128000000000, 7554397338617683151, 4},
		{8160000000000, 17252476984107708015, 5},
		{7936000000000, 11014785375555707027, 6},
		{8128000000000, 13057205955658561045, 7},
		{8160000000000, 16289811012301178654, 8},
		{8064000000000, 1384785821842175326, 9},
		{8160000000000, 5508887859226425184, 10},
		{8128000000000, 17089547390410892516, 11},
	}
	for i, want := range wantRanks {
		got, err := GetCoreRank(s, epoch, uint64(i))
		require.NoError(t, err)
		require.Equal(t, want, got, "validator %d", i)
	}

	orbitCandidates := []uint64{1, 7, 11, 2, 0, 10, 8, 5}
	orbitFull, err := ComputeOrbitIndices(s, epoch, orbitCandidates)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2, 5, 7, 8, 10, 11}, orbitFull)

	smallCfg := cfg
	smallCfg.OrbitSize = 3
	sSmall := newIzarTestState(t, &smallCfg, epoch, ebs)
	for _, ep := range []uint64{0, 1, 5, 10} {
		mixIdx := int((ep + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector)
		mix := crypto.Sha256(fmt.Appendf(nil, "mix-%d", ep))
		require.NoError(t, sSmall.SetRandaoMixAt(mixIdx, mix))
	}
	orbitSmall, err := ComputeOrbitIndices(sSmall, epoch, orbitCandidates)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 2, 10}, orbitSmall)
}

func TestInitializeAttestingSets(t *testing.T) {
	t.Run("genesis skips previous slot", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 2
		cfg.OrbitSize = 2
		s := newIzarTestState(t, &cfg, 0, []uint64{32e9, 64e9, 128e9, 32e9, 32e9})
		// validator 2 is exiting so it must not enter core, but is still an orbit candidate
		require.NoError(t, s.SetExitEpochForValidatorAtIndex(2, 5))
		// validator 4 activates at epoch 1 so it joins epoch 1 orbit candidates
		require.NoError(t, s.SetActivationEpochForValidatorAtIndex(4, 1))

		require.NoError(t, InitializeAttestingSets(s))

		set0, err := GetAttestingSet(s, 0)
		require.NoError(t, err)
		require.Len(t, set0.Core.Values(), 2)
		require.Equal(t, uint64(1), set0.Core.Get(0))
		require.Equal(t, uint64(2), set0.OrbitCandidateCount)
		require.Len(t, set0.Orbit.Values(), 2)

		set1, err := GetAttestingSet(s, 1)
		require.NoError(t, err)
		require.Equal(t, set0.Core.Values(), set1.Core.Values())
		require.Equal(t, uint64(3), set1.OrbitCandidateCount)
		require.Len(t, set1.Orbit.Values(), 2)

		// slot 2 stays untouched zero value
		require.Equal(t, uint64(0), s.GetAttestingSets().Get(2).Epoch)
		require.Empty(t, s.GetAttestingSets().Get(2).Core.Values())
	})

	t.Run("upgrade populates previous epoch empty slot", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 2
		cfg.OrbitSize = 2
		s := newIzarTestState(t, &cfg, 10, []uint64{32e9, 64e9, 128e9})
		require.NoError(t, InitializeAttestingSets(s))

		prev, err := GetAttestingSet(s, 9)
		require.NoError(t, err)
		require.Empty(t, prev.Core.Values())
		require.Empty(t, prev.Orbit.Values())
		require.Equal(t, uint64(0), prev.OrbitCandidateCount)

		cur, err := GetAttestingSet(s, 10)
		require.NoError(t, err)
		require.Equal(t, []uint64{2, 1}, cur.Core.Values())
		require.Equal(t, []uint64{0}, cur.Orbit.Values())
		require.Equal(t, uint64(1), cur.OrbitCandidateCount)

		next, err := GetAttestingSet(s, 11)
		require.NoError(t, err)
		require.Equal(t, []uint64{2, 1}, next.Core.Values())
		require.Equal(t, []uint64{0}, next.Orbit.Values())
		require.Equal(t, uint64(1), next.OrbitCandidateCount)
	})
}

func TestComputeCoreIndicesAndUpdateChurn(t *testing.T) {
	t.Run("free seats and reset budget when all admitted", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 2
		cfg.MinPerEpochChurnLimitElectra = 128e9
		s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 16e9, 128e9})
		s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 4})
		sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
		sets.Set(6%3, solid.NewAttestingSet(6, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0), nil, 0))
		s.SetAttestingSets(sets)
		s.SetCoreEntryBalance(10e9)

		core, err := ComputeCoreIndicesAndUpdateChurn(s, 7)
		require.NoError(t, err)
		// core has 0 (32), target is [2 (128), 0 (32)], free seat takes 2 costing 128 <= 138; all entrants admitted -> budget reset to 0
		require.Equal(t, []uint64{2, 0}, core)
		require.Equal(t, uint64(0), s.GetCoreEntryBalance())
	})

	t.Run("displacement costs double and carries leftover budget when waiting", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 2
		cfg.MinPerEpochChurnLimitElectra = 100e9
		s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 32e9, 64e9, 128e9})
		s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 4})
		sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
		sets.Set(6%3, solid.NewAttestingSet(6, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0, 1), nil, 0))
		s.SetAttestingSets(sets)
		// budget = 100 + 100 = 200; displacing 32 with 128 costs 128 + 64 = 192 (fits, 8 left).
		// next entrant 64 cannot enter because 64 + 64 = 128 > 8, so budget carries over as 8.
		s.SetCoreEntryBalance(100e9)

		core, err := ComputeCoreIndicesAndUpdateChurn(s, 7)
		require.NoError(t, err)
		require.Len(t, core, 2)
		require.Equal(t, uint64(3), core[0])
		require.Equal(t, uint64(8e9), s.GetCoreEntryBalance())
	})

	t.Run("inactivity leak keeps active core without changing budget", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 2
		s := newIzarTestState(t, &cfg, 10, []uint64{32e9, 64e9, 256e9})
		s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 0})
		require.True(t, InactivityLeaking(s))
		// validator 0 is slashed but still active at epoch 12
		require.NoError(t, s.SetValidatorSlashed(0, true))
		require.NoError(t, s.SetExitEpochForValidatorAtIndex(0, 13))
		sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
		// intentionally non-rank order to verify previous_core order is preserved
		sets.Set(11%3, solid.NewAttestingSet(11, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0, 1), nil, 0))
		s.SetAttestingSets(sets)
		s.SetCoreEntryBalance(42e9)

		core, err := ComputeCoreIndicesAndUpdateChurn(s, 12)
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 1}, core)
		require.Equal(t, uint64(42e9), s.GetCoreEntryBalance())
	})

	t.Run("exiting candidate excluded from target core", func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.CoreSize = 1
		cfg.MinPerEpochChurnLimitElectra = 1000e9
		s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 256e9})
		s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 4})
		require.NoError(t, s.SetExitEpochForValidatorAtIndex(1, 10))
		sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
		sets.Set(6%3, solid.NewAttestingSet(6, solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0), nil, 0))
		s.SetAttestingSets(sets)

		core, err := ComputeCoreIndicesAndUpdateChurn(s, 7)
		require.NoError(t, err)
		require.Equal(t, []uint64{0}, core)
		require.Equal(t, uint64(0), s.GetCoreEntryBalance())
	})
}

func TestTotalBalanceHelpersAndCallersIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	// Make attesting balance exceed MinPerEpochChurnLimitElectra * ChurnLimitQuotientGloas (128 * 2^17 ETH)
	// while keeping significant active stake outside the attesting set.
	const coreCount = 2100
	const orbitCount = 100
	const outsideCount = 200
	const totalCount = coreCount + orbitCount + outsideCount
	all := make([]uint64, totalCount)
	for i := range all {
		all[i] = 8192e9
	}
	all[1] = 4096e9
	s := newIzarTestState(t, &cfg, 5, all)
	for range totalCount {
		s.AddPreviousEpochParticipationFlags(0)
		s.AddCurrentEpochParticipationFlags(0)
	}
	targetFlag := cltypes.ParticipationFlags(0).Add(int(cfg.TimelyTargetFlagIndex))
	s.SetEpochParticipationForValidatorIndex(true, 0, targetFlag)
	s.SetEpochParticipationForValidatorIndex(true, 1, targetFlag)
	require.NoError(t, s.SetValidatorSlashed(1, true))

	coreIdx := make([]uint64, coreCount)
	for i := range coreCount {
		coreIdx[i] = uint64(i)
	}
	orbitIdx := make([]uint64, orbitCount)
	for i := range orbitCount {
		orbitIdx[i] = uint64(coreCount + i)
	}
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(5%3, solid.NewAttestingSet(
		5,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), coreIdx...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), orbitIdx...),
		uint64(orbitCount+outsideCount),
	))
	s.SetAttestingSets(sets)

	wantCore := uint64(coreCount-1)*8192e9 + 4096e9
	wantAttesting := wantCore + uint64(orbitCount)*8192e9
	wantStake := wantAttesting + uint64(outsideCount)*8192e9

	require.Equal(t, wantAttesting, s.GetTotalActiveBalance())
	require.Equal(t, wantStake, GetTotalActiveStake(s))

	gotCore, err := GetTotalCoreBalance(s)
	require.NoError(t, err)
	require.Equal(t, wantCore, gotCore)

	gotCoreTarget, err := GetCoreTargetBalance(s, 5)
	require.NoError(t, err)
	require.Equal(t, uint64(8192e9), gotCoreTarget)

	// BaseRewardPerIncrement uses GetTotalActiveStake (including outside validators).
	wantBRPI := cfg.EffectiveBalanceIncrement * cfg.BaseRewardFactor / utils.IntegerSquareRoot(wantStake)
	require.Equal(t, wantBRPI, s.BaseRewardPerIncrement())
	require.NotEqual(t, cfg.EffectiveBalanceIncrement*cfg.BaseRewardFactor/utils.IntegerSquareRoot(wantAttesting), s.BaseRewardPerIncrement())

	// GetAttesterBaseReward scales orbit members only and handles empty orbit safely.
	coreBR, err := GetAttesterBaseReward(s, 0, 5)
	require.NoError(t, err)
	wantCoreBR := (8192e9 / cfg.EffectiveBalanceIncrement) * wantBRPI
	require.Equal(t, wantCoreBR, coreBR)

	orbitBR, err := GetAttesterBaseReward(s, coreCount, 5)
	require.NoError(t, err)
	require.Equal(t, wantCoreBR*uint64(orbitCount+outsideCount)/uint64(orbitCount), orbitBR)

	// Churn limits and builder quorum use GetTotalActiveBalance (core + orbit) and exceed floors.
	wantBalanceChurn := wantAttesting / cfg.ChurnLimitQuotientGloas
	wantBalanceChurn -= wantBalanceChurn % cfg.EffectiveBalanceIncrement
	require.Greater(t, wantBalanceChurn, cfg.MinPerEpochChurnLimitElectra)
	require.Equal(t, wantBalanceChurn, GetBalanceChurnLimit(s))
	require.Equal(t, wantBalanceChurn, GetCoreEntryChurnLimit(s))
	require.NotEqual(t, wantStake/cfg.ChurnLimitQuotientGloas-(wantStake/cfg.ChurnLimitQuotientGloas)%cfg.EffectiveBalanceIncrement, GetBalanceChurnLimit(s))
	wantConsChurn := wantAttesting / cfg.ConsolidationChurnLimitQuotient
	wantConsChurn -= wantConsChurn % cfg.EffectiveBalanceIncrement
	require.Equal(t, wantConsChurn, GetConsolidationChurnLimit(s))
	wantQuorum := (wantAttesting / cfg.SlotsPerEpoch) * clparams.BuilderPaymentThresholdNumerator / clparams.BuilderPaymentThresholdDenominator
	require.Equal(t, wantQuorum, s.GetBuilderPaymentQuorumThreshold())

	// Updating attesting sets invalidates the cached GetTotalActiveBalance.
	sets.Set(5%3, solid.NewAttestingSet(
		5,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)
	require.Equal(t, uint64(8192e9), s.GetTotalActiveBalance())

	emptyOrbitBR, err := GetAttesterBaseReward(s, 0, 5)
	require.NoError(t, err)
	require.Equal(t, wantCoreBR, emptyOrbitBR)
}

func TestEligibleValidatorsIndicesIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newIzarTestState(t, &cfg, 5, []uint64{32e9, 32e9, 32e9, 32e9, 32e9})
	// 0: core, 1: orbit, 2: outside unslashed, 3: outside slashed (eligible), 4: outside slashed (withdrawable)
	require.NoError(t, s.SetValidatorSlashed(3, true))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(3, 6))
	require.NoError(t, s.SetValidatorSlashed(4, true))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(4, 5))

	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(4%3, solid.NewAttestingSet(
		4,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1),
		2,
	))
	s.SetAttestingSets(sets)

	require.Equal(t, []uint64{0, 1, 3}, EligibleValidatorsIndicies(s))
}

func TestTotalBalanceCachesInvalidateOnEffectiveBalanceChange(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newIzarTestState(t, &cfg, 5, []uint64{100e9, 200e9, 400e9})
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(5%3, solid.NewAttestingSet(
		5,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1),
		1,
	))
	s.SetAttestingSets(sets)

	require.Equal(t, uint64(300e9), s.GetTotalActiveBalance())
	beforeBRPI := s.BaseRewardPerIncrement()

	require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(0, 50e9))
	require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(2, 100e9))

	require.Equal(t, uint64(250e9), s.GetTotalActiveBalance())
	afterBRPI := s.BaseRewardPerIncrement()
	require.Greater(t, afterBRPI, beforeBRPI)
	wantStake := GetTotalActiveStake(s)
	require.Equal(t, uint64(350e9), wantStake)
}
