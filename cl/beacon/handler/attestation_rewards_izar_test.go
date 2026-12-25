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
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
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

func TestIzarAttestationRewardsIncludesExitedValidatorInAttestingSet(t *testing.T) {
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	const epoch = uint64(3)
	const prevEpoch = uint64(2)
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	var allFlags cltypes.ParticipationFlags
	for _, flag := range []uint8{cfg.TimelySourceFlagIndex, cfg.TimelyTargetFlagIndex, cfg.TimelyHeadFlagIndex} {
		allFlags |= 1 << flag
	}
	bal := uint64(32_000_000_000)
	v := solid.NewValidatorPQ()
	v.SetPublicKey(common.Bytes48{47: 1})
	v.SetEffectiveBalance(bal)
	v.SetActivationEpoch(0)
	v.SetExitEpoch(prevEpoch)
	v.SetWithdrawableEpoch(prevEpoch + cfg.MinValidatorWithdrawabilityDelay)
	require.NoError(t, s.AddValidator(v, bal))
	s.AddPreviousEpochParticipationFlags(allFlags)
	s.AddCurrentEpochParticipationFlags(0)
	s.AddInactivityScore(0)

	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(prevEpoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		prevEpoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)

	api := &ApiHandler{beaconChainCfg: cfg}
	resp, err := api.computeAttestationsRewardsForIzar(
		s.ValidatorSet(),
		s.InactivityScores(),
		s.PreviousEpochParticipation(),
		&orbitAttestingSet{core: []uint64{0}},
		false,
		nil,
		epoch,
	)
	require.NoError(t, err)
	got := resp.Data.(*attestationsRewardsResponse)
	require.Len(t, got.TotalRewards, 1)
	require.Positive(t, got.TotalRewards[0].Source)
	require.Positive(t, got.TotalRewards[0].Target)
	require.Positive(t, got.TotalRewards[0].Head)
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

type izarRewardsForkChoiceMock struct {
	*mock_services2.ForkChoiceStorageMock
	inactivityScores solid.Uint64ListSSZ
	prevPart         *solid.ParticipationBitList
	validatorSet     *solid.ValidatorSet
}

func (m *izarRewardsForkChoiceMock) GetInactivitiesScores(common.Hash) (solid.Uint64ListSSZ, error) {
	return m.inactivityScores, nil
}

func (m *izarRewardsForkChoiceMock) GetPreviousParticipationIndicies(common.Hash) (*solid.ParticipationBitList, error) {
	return m.prevPart, nil
}

func (m *izarRewardsForkChoiceMock) GetValidatorSet(common.Hash) (*solid.ValidatorSet, error) {
	return m.validatorSet, nil
}

func TestPostAttestationRewardsIzarReturnsErrorWithoutAttestingSet(t *testing.T) {
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(2*cfg.SlotsPerEpoch))
	v := solid.NewValidatorPQ()
	v.SetPublicKey(common.Bytes48{47: 1})
	v.SetEffectiveBalance(32_000_000_000)
	v.SetActivationEpoch(0)
	v.SetExitEpoch(cfg.FarFutureEpoch)
	v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
	require.NoError(t, s.AddValidator(v, 32_000_000_000))
	s.AddPreviousEpochParticipationFlags(0)
	s.AddCurrentEpochParticipationFlags(0)
	s.AddInactivityScore(0)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blockRoot := common.Hash{0xaa}
	slot := cfg.SlotsPerEpoch
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.MarkRootCanonical(tx, slot, blockRoot); err != nil {
			return err
		}
		if err := beacon_indicies.WriteHeaderSlot(tx, blockRoot, slot); err != nil {
			return err
		}
		return state_accessors.SetStateProcessingProgress(tx, slot)
	}))

	sd := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sd.OnHeadState(s))
	selectCurrentHead(sd)

	newReq := func(epoch string) *http.Request {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/rewards/attestations/"+epoch, http.NoBody)
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("epoch", epoch)
		return req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	}

	t.Run("forkchoice missing attesting set", func(t *testing.T) {
		baseFcu := mock_services2.NewForkChoiceStorageMock(t)
		lowest := uint64(0)
		baseFcu.LowestAvailableSlotVal = &lowest
		baseFcu.GetFinalityCheckpointsVal[blockRoot] = [3]solid.Checkpoint{
			{Epoch: 1, Root: common.Hash{1}},
			{Epoch: 1, Root: common.Hash{2}},
			{Epoch: 1, Root: common.Hash{3}},
		}
		fcu := &izarRewardsForkChoiceMock{
			ForkChoiceStorageMock: baseFcu,
			inactivityScores:      s.InactivityScores(),
			prevPart:              s.PreviousEpochParticipation(),
			validatorSet:          s.ValidatorSet(),
		}
		api := &ApiHandler{
			indiciesDB:              db,
			beaconChainCfg:          cfg,
			forkchoiceStore:         fcu,
			syncedData:              sd,
			enableMemoizedHeadState: true,
		}
		resp, err := api.PostEthV1BeaconRewardsAttestations(httptest.NewRecorder(), newReq("0"))
		require.Nil(t, resp)
		var endpointErr *beaconhttp.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		require.Equal(t, http.StatusNotFound, endpointErr.Code)
		require.Contains(t, endpointErr.Message, "no attesting set found for this epoch")
	})

	t.Run("historical unsupported", func(t *testing.T) {
		fcu := mock_services2.NewForkChoiceStorageMock(t)
		lowest := 2 * cfg.SlotsPerEpoch
		fcu.LowestAvailableSlotVal = &lowest
		api := &ApiHandler{
			indiciesDB:              db,
			beaconChainCfg:          cfg,
			forkchoiceStore:         fcu,
			syncedData:              sd,
			enableMemoizedHeadState: true,
		}
		resp, err := api.PostEthV1BeaconRewardsAttestations(httptest.NewRecorder(), newReq("0"))
		require.Nil(t, resp)
		var endpointErr *beaconhttp.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		require.Equal(t, http.StatusNotImplemented, endpointErr.Code)
		require.Contains(t, endpointErr.Message, "historical attestation rewards are not supported for izar")
	})
}
