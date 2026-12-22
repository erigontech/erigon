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

package eth2

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func syncAggregateTestKey(index int) common.Bytes48 {
	var key common.Bytes48
	binary.LittleEndian.PutUint64(key[:8], uint64(index)+1)
	return key
}

func syncAggregateTestState(t testing.TB, count int) *state.CachingBeaconState {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	s := state.New(cfg)
	s.SetVersion(clparams.AltairVersion)
	validators := solid.NewValidatorSet(int(cfg.ValidatorRegistryLimit))
	balances := make([]uint64, count)
	for i := range count {
		validator := solid.NewValidator()
		validator.SetPublicKey(syncAggregateTestKey(i))
		validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		validator.SetActivationEpoch(0)
		validator.SetExitEpoch(math.MaxUint64)
		validator.SetWithdrawableEpoch(math.MaxUint64)
		validators.Append(validator)
		balances[i] = cfg.MaxEffectiveBalance + uint64(i)*1_000
	}
	s.SetValidators(validators)
	s.SetBalances(solid.NewUint64ListSSZFromSlice(int(cfg.ValidatorRegistryLimit), balances))
	s.SetInactivityScores(make([]uint64, len(balances)))
	s.SetPreviousEpochParticipation(solid.NewParticipationBitList(len(balances), int(cfg.ValidatorRegistryLimit)))
	s.SetCurrentEpochParticipation(solid.NewParticipationBitList(len(balances), int(cfg.ValidatorRegistryLimit)))
	require.NoError(t, s.InitBeaconState())
	return s
}

func randomSyncCommittee(rng *rand.Rand, registrySize int) *solid.SyncCommittee {
	members := make([]common.Bytes48, clparams.MainnetBeaconConfig.SyncCommitteeSize)
	for i := range members {
		members[i] = syncAggregateTestKey(rng.IntN(registrySize))
	}
	return solid.NewSyncCommitteeFromParameters(members, syncAggregateTestKey(registrySize+rng.IntN(1000)))
}

func reversedSyncCommittee(c *solid.SyncCommittee) *solid.SyncCommittee {
	members := c.GetCommittee()
	slices.Reverse(members)
	return solid.NewSyncCommitteeFromParameters(members, c.AggregatePublicKey())
}

func randomSyncAggregate(rng *rand.Rand) *cltypes.SyncAggregate {
	agg := cltypes.NewSyncAggregateWithSize(int(clparams.MainnetBeaconConfig.SyncCommitteeSize) / 8)
	for i := range agg.SyncCommiteeBits {
		agg.SyncCommiteeBits[i] = byte(rng.UintN(256))
	}
	return agg
}

func balancesOf(s *state.CachingBeaconState) []uint64 {
	balances := s.Balances()
	out := make([]uint64, balances.Length())
	for i := range out {
		out[i] = balances.Get(i)
	}
	return out
}

func TestProcessSyncAggregateMatchesUncachedAcrossPeriods(t *testing.T) {
	const registrySize = 1024
	rng := rand.New(rand.NewPCG(7, 8))
	c1 := randomSyncCommittee(rng, registrySize)
	committees := []*solid.SyncCommittee{c1, reversedSyncCommittee(c1), randomSyncCommittee(rng, registrySize), randomSyncCommittee(rng, registrySize)}

	optimized := syncAggregateTestState(t, registrySize)
	reference := syncAggregateTestState(t, registrySize)
	for _, s := range []*state.CachingBeaconState{optimized, reference} {
		require.NoError(t, s.SetCurrentSyncCommittee(committees[0].Copy()))
		require.NoError(t, s.SetNextSyncCommittee(committees[1].Copy()))
	}

	imp := &impl{}
	for period := range committees {
		if period > 0 {
			for _, s := range []*state.CachingBeaconState{optimized, reference} {
				require.NoError(t, s.SetCurrentSyncCommittee(s.NextSyncCommittee()))
				next := committees[min(period+1, len(committees)-1)].Copy()
				require.NoError(t, s.SetNextSyncCommittee(next))
			}
		}
		for block := range 3 {
			var err error
			optimized, err = optimized.Copy()
			require.NoError(t, err)
			reference, err = reference.Copy()
			require.NoError(t, err)
			agg := randomSyncAggregate(rng)
			require.NoError(t, imp.ProcessSyncAggregate(optimized, agg), "period %d block %d", period, block)
			reference.SetValidators(reference.ValidatorSet())
			require.NoError(t, imp.ProcessSyncAggregate(reference, agg), "period %d block %d", period, block)
			require.Equal(t, balancesOf(reference), balancesOf(optimized), "period %d block %d", period, block)
		}
	}

	members := committees[3].GetCommittee()
	members[300] = syncAggregateTestKey(registrySize + 5000)
	broken := solid.NewSyncCommitteeFromParameters(members, committees[3].AggregatePublicKey())
	for _, s := range []*state.CachingBeaconState{optimized, reference} {
		require.NoError(t, s.SetCurrentSyncCommittee(broken.Copy()))
	}
	var err error
	optimized, err = optimized.Copy()
	require.NoError(t, err)
	reference, err = reference.Copy()
	require.NoError(t, err)
	agg := cltypes.NewSyncAggregateWithSize(int(clparams.MainnetBeaconConfig.SyncCommitteeSize) / 8)
	for i := range agg.SyncCommiteeBits {
		agg.SyncCommiteeBits[i] = 0xff
	}
	before := balancesOf(optimized)
	optimizedErr := imp.ProcessSyncAggregate(optimized, agg)
	reference.SetValidators(reference.ValidatorSet())
	referenceErr := imp.ProcessSyncAggregate(reference, agg)
	require.Error(t, optimizedErr)
	require.EqualError(t, optimizedErr, referenceErr.Error())
	require.Equal(t, before, balancesOf(optimized), "failed block changed balances")
}
