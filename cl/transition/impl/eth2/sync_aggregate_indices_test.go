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
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/abstract"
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
	for i, j := 0, len(members)-1; i < j; i, j = i+1, j-1 {
		members[i], members[j] = members[j], members[i]
	}
	return solid.NewSyncCommitteeFromParameters(members, c.AggregatePublicKey())
}

func randomSyncAggregate(rng *rand.Rand) *cltypes.SyncAggregate {
	agg := cltypes.NewSyncAggregateWithSize(int(clparams.MainnetBeaconConfig.SyncCommitteeSize) / 8)
	for i := range agg.SyncCommiteeBits {
		agg.SyncCommiteeBits[i] = byte(rng.UintN(256))
	}
	return agg
}

func referenceSyncAggregate(s abstract.BeaconState, sync *cltypes.SyncAggregate) error {
	currentSyncCommittee := s.CurrentSyncCommittee()

	if currentSyncCommittee == nil {
		return fmt.Errorf("nil current sync committee in s")
	}
	committeeKeys := currentSyncCommittee.GetCommittee()
	if len(sync.SyncCommiteeBits)*8 > len(committeeKeys) {
		return fmt.Errorf("bits length exceeds committee length")
	}

	proposerReward, participantReward, err := s.SyncRewards()
	if err != nil {
		return err
	}

	proposerIndex, err := s.GetBeaconProposerIndex()
	if err != nil {
		return err
	}

	syncAggregateBits := sync.SyncCommiteeBits
	earnedProposerReward := uint64(0)
	currPubKeyIndex := 0
	for i := range syncAggregateBits {
		for bit := 1; bit <= 128; bit *= 2 {
			vIdx, exists := s.ValidatorIndexByPubkey(committeeKeys[currPubKeyIndex])
			if !exists {
				return fmt.Errorf(
					"validator public key does not exist in state: %x",
					committeeKeys[currPubKeyIndex],
				)
			}
			if syncAggregateBits[i]&byte(bit) > 0 {
				if err := state.IncreaseBalance(s, vIdx, participantReward); err != nil {
					return err
				}
				earnedProposerReward += proposerReward
			} else {
				if err := state.DecreaseBalance(s, vIdx, participantReward); err != nil {
					return err
				}
			}
			currPubKeyIndex++
		}
	}
	return state.IncreaseBalance(s, proposerIndex, earnedProposerReward)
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
			require.NoError(t, referenceSyncAggregate(reference, agg), "period %d block %d", period, block)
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
	referenceErr := referenceSyncAggregate(reference, agg)
	require.Error(t, optimizedErr)
	require.EqualError(t, optimizedErr, referenceErr.Error())
	require.Equal(t, before, balancesOf(optimized), "failed block changed balances")
}

var errInjected = errors.New("injected proposer error")

type precedenceState struct {
	*state.CachingBeaconState
	proposerErr error
	resolved    int
}

func (w *precedenceState) GetBeaconProposerIndex() (uint64, error) {
	if w.proposerErr != nil {
		return 0, w.proposerErr
	}
	return w.CachingBeaconState.GetBeaconProposerIndex()
}

func (w *precedenceState) CurrentSyncCommitteeIndices() ([]uint64, error) {
	w.resolved++
	return w.CachingBeaconState.CurrentSyncCommitteeIndices()
}

func TestProcessSyncAggregateProposerErrorPrecedesCommitteeResolution(t *testing.T) {
	const registrySize = 1024
	rng := rand.New(rand.NewPCG(9, 10))
	committee := randomSyncCommittee(rng, registrySize)
	members := committee.GetCommittee()
	members[7] = syncAggregateTestKey(registrySize + 1)
	committee = solid.NewSyncCommitteeFromParameters(members, committee.AggregatePublicKey())
	agg := randomSyncAggregate(rng)

	for _, tc := range []struct {
		name        string
		proposerErr error
	}{
		{"proposer-error", errInjected},
		{"control", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := syncAggregateTestState(t, registrySize)
			require.NoError(t, s.SetCurrentSyncCommittee(committee))
			w := &precedenceState{CachingBeaconState: s, proposerErr: tc.proposerErr}
			_, err := (&impl{}).processSyncAggregate(w, agg)
			if tc.proposerErr != nil {
				require.ErrorIs(t, err, errInjected)
				require.Zero(t, w.resolved)
				return
			}
			require.ErrorContains(t, err, "validator public key does not exist in state")
			require.Equal(t, 1, w.resolved)
		})
	}
}
