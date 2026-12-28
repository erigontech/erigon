// Copyright 2024 The Erigon Authors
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

package state_test

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/common"
)

// TestComputeNextSyncCommittee_ZeroActiveValidators verifies that computing the
// next sync committee on a state with no active validators returns the sentinel
// error instead of panicking with an integer divide-by-zero (i % activeValidatorCount)
// on the pre-Gloas path or an unclassified shuffling error on the Gloas path.
func TestComputeNextSyncCommittee_ZeroActiveValidators(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			s := state.New(&clparams.MainnetBeaconConfig)
			s.SetVersion(version)
			for i := range 100 {
				var pk [48]byte
				binary.BigEndian.PutUint64(pk[:], uint64(i))
				v := solid.NewValidator()
				v.SetActivationEpoch(0)
				v.SetExitEpoch(0) // already exited → not active at any epoch
				v.SetPublicKey(pk)
				v.SetEffectiveBalance(2000000000)
				require.NoError(t, s.AddValidator(v, 2000000000))
			}
			require.NoError(t, s.SetSlot(8160))

			_, err := s.ComputeNextSyncCommittee()
			require.ErrorIs(t, err, state.ErrNoActiveValidators)
			require.ErrorIs(t, err, shuffling.ErrNoValidatorsToSelect)
			require.ErrorContains(t, err, "cannot compute next sync committee")
		})
	}
}

func TestGetBeaconProposerIndex_ZeroActiveValidators(t *testing.T) {
	s := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, s.AddValidator(solid.NewValidator(), 0))
	require.NoError(t, s.SetSlot(64))

	for range 2 {
		_, err := s.GetBeaconProposerIndex()
		require.ErrorIs(t, err, shuffling.ErrEmptyProposerIndices)
	}
	_, err := s.GetBeaconProposerIndexForSlot(65)
	require.ErrorIs(t, err, shuffling.ErrEmptyProposerIndices)
}

func TestGetBeaconProposerIndex_ZeroActiveValidatorsCopiedIntoUsedState(t *testing.T) {
	empty := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, empty.AddValidator(solid.NewValidator(), 0))

	used := state.New(&clparams.MainnetBeaconConfig)
	v := solid.NewValidator()
	v.SetExitEpoch(clparams.MainnetBeaconConfig.FarFutureEpoch)
	v.SetEffectiveBalance(32000000000)
	require.NoError(t, used.AddValidator(v, 32000000000))
	_, err := used.GetBeaconProposerIndex()
	require.NoError(t, err)

	require.NoError(t, empty.CopyInto(used))
	_, err = used.GetBeaconProposerIndex()
	require.ErrorIs(t, err, shuffling.ErrEmptyProposerIndices)
}

func TestProposerIndexFromLookahead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	stateEpoch := uint64(3)
	s := state.New(&cfg)
	require.NoError(t, s.SetSlot(stateEpoch*cfg.SlotsPerEpoch+5))

	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(1000+i))
	}
	s.SetProposerLookahead(lookahead)

	s.SetVersion(clparams.ElectraVersion)
	_, ok := s.ProposerIndexFromLookahead(stateEpoch * cfg.SlotsPerEpoch)
	require.False(t, ok)

	s.SetVersion(clparams.FuluVersion)
	tests := []struct {
		name string
		slot uint64
		want uint64
		ok   bool
	}{
		{name: "first slot of state epoch", slot: stateEpoch * cfg.SlotsPerEpoch, want: 1000, ok: true},
		{name: "slot in state epoch", slot: stateEpoch*cfg.SlotsPerEpoch + 7, want: 1007, ok: true},
		{name: "first slot of last lookahead epoch", slot: (stateEpoch + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch, want: 1000 + cfg.MinSeedLookahead*cfg.SlotsPerEpoch, ok: true},
		{name: "last slot of last lookahead epoch", slot: (stateEpoch+cfg.MinSeedLookahead+1)*cfg.SlotsPerEpoch - 1, want: 1000 + (cfg.MinSeedLookahead+1)*cfg.SlotsPerEpoch - 1, ok: true},
		{name: "after lookahead", slot: (stateEpoch + cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch},
		{name: "before state epoch", slot: stateEpoch*cfg.SlotsPerEpoch - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := s.ProposerIndexFromLookahead(tt.slot)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGetIndexedPayloadAttestationLimit(t *testing.T) {
	for _, minimal := range []bool{false, true} {
		t.Run(fmt.Sprint("minimal=", minimal), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			if minimal {
				clparams.ApplyMinimalPreset(&cfg)
			}
			cfg.GloasForkEpoch = 0
			s := state.New(&cfg)
			s.SetVersion(clparams.GloasVersion)
			ptc := s.GetPtcWindow().Get(int(cfg.SlotsPerEpoch))
			ptc.Set(0, 3)
			ptc.Set(1, 1)
			ptc.Set(2, 2)
			for _, votes := range []int{0, 3} {
				t.Run(fmt.Sprint(votes), func(t *testing.T) {
					payload := &cltypes.PayloadAttestation{AggregationBits: solid.NewBitVector(int(cfg.PtcSize)), Data: &cltypes.PayloadAttestationData{}, Signature: [96]byte{9}}
					for i := range votes {
						require.NoError(t, payload.AggregationBits.SetBitAt(i, true))
					}
					indexed, err := s.GetIndexedPayloadAttestation(payload)
					require.NoError(t, err)
					indices := []uint64{}
					if votes > 0 {
						indices = []uint64{1, 2, 3}
					}
					expected := &cltypes.IndexedPayloadAttestation{AttestingIndices: solid.NewRawUint64List(int(cfg.PtcSize), indices), Data: payload.Data, Signature: payload.Signature}
					root, err := indexed.HashSSZ()
					require.NoError(t, err)
					expectedRoot, err := expected.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, expectedRoot, root)
					require.Equal(t, int(cfg.PtcSize), indexed.AttestingIndices.Cap())
					require.Equal(t, votes, indexed.AttestingIndices.Length())
					for i, v := range indices {
						require.Equal(t, v, indexed.AttestingIndices.Get(i))
					}
				})
			}
		})
	}
}

func TestGetActiveValidatorsIndicesIsExactLength(t *testing.T) {
	s := state.New(&clparams.MainnetBeaconConfig)
	var want []uint32
	for i := range 100 {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(32_000_000_000)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(^uint64(0))
		switch {
		case i%5 == 1:
			v.SetActivationEpoch(10)
		case i%5 == 2:
			v.SetExitEpoch(1)
		default:
			want = append(want, uint32(i))
		}
		require.NoError(t, s.AddValidator(v, 32_000_000_000))
	}

	got := s.GetActiveValidatorsIndices(1)
	require.Equal(t, want, got)
	require.Equal(t, len(got), cap(got))
}

func useFreshSharedCaches(t *testing.T) {
	t.Helper()
	prevShuffled := caches.ShuffledIndiciesCacheGlobal
	prevLookaheadShuffled := caches.LookaheadShuffledIndiciesCacheGlobal
	prevActive := caches.ActiveValidatorsCacheGlobal
	prevLookaheadActive := caches.LookaheadActiveValidatorsCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	caches.LookaheadShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("lookahead_shuffled_indicies", caches.MaxLookaheadShuffledIndiciesCacheSize)
	caches.ActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("active_validators", caches.MaxActiveValidatorsCacheSize)
	caches.LookaheadActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("lookahead_active_validators", caches.MaxLookaheadActiveValidatorsCacheSize)
	t.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = prevShuffled
		caches.LookaheadShuffledIndiciesCacheGlobal = prevLookaheadShuffled
		caches.ActiveValidatorsCacheGlobal = prevActive
		caches.LookaheadActiveValidatorsCacheGlobal = prevLookaheadActive
	})
}

func setDecisionRoots(t *testing.T, s *state.CachingBeaconState, epoch uint64, atDecisionSlot bool) (common.Hash, common.Hash) {
	t.Helper()
	cfg := s.BeaconConfig()
	decisionSlot := (epoch-1)*cfg.SlotsPerEpoch - 1
	decisionIndex := int(decisionSlot % cfg.SlotsPerHistoricalRoot)
	if !atDecisionSlot {
		require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
		decisionRoot := common.Hash{0x55}
		require.NoError(t, s.SetBlockRootAt(decisionIndex, decisionRoot))
		return decisionRoot, common.Hash{}
	}
	require.NoError(t, s.SetSlot(decisionSlot))
	header := s.LatestBlockHeader()
	header.Slot = decisionSlot
	header.Root = common.Hash{0x77}
	s.SetLatestBlockHeader(&header)
	root, err := header.HashSSZ()
	require.NoError(t, err)
	decisionRoot := common.Hash(root)
	lookaheadRoot := common.Hash{0x88}
	require.NoError(t, s.SetBlockRootAt(decisionIndex, decisionRoot))
	require.NoError(t, s.SetStateRootAt(decisionIndex, lookaheadRoot))
	return decisionRoot, lookaheadRoot
}

func newComputeCommitteeTestState(t *testing.T, minSeedLookahead uint64, atDecisionSlot bool) (*state.CachingBeaconState, uint64, uint64, []uint32, common.Hash, common.Hash, common.Hash) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.MinSeedLookahead = minSeedLookahead

	s := state.New(&cfg)
	const validatorCount = 64
	indicies := make([]uint32, validatorCount)
	for i := range validatorCount {
		indicies[i] = uint32(i)
	}

	epoch := uint64(2)
	targetSlot := epoch * cfg.SlotsPerEpoch
	mixPosition := int((epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector)
	mix := common.Hash{0x42, byte(minSeedLookahead)}
	require.NoError(t, s.SetRandaoMixAt(mixPosition, mix))

	decisionRoot, lookaheadRoot := setDecisionRoots(t, s, epoch, atDecisionSlot)
	return s, epoch, targetSlot, indicies, mix, decisionRoot, lookaheadRoot
}

func TestComputeCommitteeSharedShuffleCacheGate(t *testing.T) {
	cases := []struct {
		name             string
		minSeedLookahead uint64
		lookaheadCache   bool
	}{
		{name: "MinSeedLookahead 0 main cache", minSeedLookahead: 0, lookaheadCache: false},
		{name: "MinSeedLookahead 0 lookahead cache", minSeedLookahead: 0, lookaheadCache: true},
		{name: "MinSeedLookahead 1 main cache", minSeedLookahead: 1, lookaheadCache: false},
		{name: "MinSeedLookahead 1 lookahead cache", minSeedLookahead: 1, lookaheadCache: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useFreshSharedCaches(t)
			s, epoch, targetSlot, indicies, mix, decisionRoot, lookaheadRoot := newComputeCommitteeTestState(t, tc.minSeedLookahead, tc.lookaheadCache)
			planted := make([]uint32, len(indicies))
			for i := range planted {
				planted[i] = uint32(len(planted) - 1 - i)
			}
			if tc.lookaheadCache {
				caches.LookaheadShuffledIndiciesCacheGlobal.Put(epoch, lookaheadRoot, planted)
			} else {
				caches.ShuffledIndiciesCacheGlobal.Put(epoch, decisionRoot, planted)
			}

			want := planted
			if tc.minSeedLookahead == 0 {
				want = shuffling.ComputeShuffledIndicies(s.BeaconConfig(), mix, make([]uint32, len(indicies)), indicies, targetSlot)
				require.NotEqual(t, want, planted)
			}

			got, err := s.ComputeCommittee(indicies, targetSlot, 0, 1)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestSharedCacheGatesDoNotWriteLookahead(t *testing.T) {
	t.Run("MinSeedLookahead zero", func(t *testing.T) {
		useFreshSharedCaches(t)
		s, epoch, targetSlot, indicies, _, _, lookaheadRoot := newComputeCommitteeTestState(t, 0, true)

		_, err := s.ComputeCommittee(indicies, targetSlot, 0, 1)
		require.NoError(t, err)
		_, ok := caches.LookaheadShuffledIndiciesCacheGlobal.Get(epoch, lookaheadRoot)
		require.False(t, ok)
	})

	t.Run("MaxSeedLookahead zero", func(t *testing.T) {
		useFreshSharedCaches(t)
		const epoch = uint64(2)
		s, _, lookaheadRoot, _ := newActiveSetTestState(t, 1, 0, epoch, true)

		_, err := s.GetBeaconCommitee(epoch*s.BeaconConfig().SlotsPerEpoch, 0)
		require.NoError(t, err)
		_, ok := caches.LookaheadActiveValidatorsCacheGlobal.Get(epoch, lookaheadRoot)
		require.False(t, ok)
	})
}

func newActiveSetTestState(t *testing.T, minSeedLookahead, maxSeedLookahead uint64, epoch uint64, atDecisionSlot bool) (*state.CachingBeaconState, common.Hash, common.Hash, []uint32) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.MinSeedLookahead = minSeedLookahead
	cfg.MaxSeedLookahead = maxSeedLookahead
	s := state.New(&cfg)
	var otherFork []uint32
	for i := range 128 {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(32_000_000_000)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(^uint64(0))
		if i%2 == 1 {
			v.SetExitEpoch(epoch)
			otherFork = append(otherFork, uint32(i))
		}
		require.NoError(t, s.AddValidator(v, 32_000_000_000))
	}
	decisionRoot, lookaheadRoot := setDecisionRoots(t, s, epoch, atDecisionSlot)
	return s, decisionRoot, lookaheadRoot, otherFork
}

func TestGetBeaconCommiteeSharedActiveSetCacheGate(t *testing.T) {
	cases := []struct {
		name             string
		minSeedLookahead uint64
		maxSeedLookahead uint64
		lookaheadCache   bool
	}{
		{name: "MaxSeedLookahead 0 main cache", minSeedLookahead: 1, maxSeedLookahead: 0, lookaheadCache: false},
		{name: "MaxSeedLookahead 0 lookahead cache", minSeedLookahead: 1, maxSeedLookahead: 0, lookaheadCache: true},
		{name: "MaxSeedLookahead 1 main cache", minSeedLookahead: 1, maxSeedLookahead: 1, lookaheadCache: false},
		{name: "MaxSeedLookahead 1 lookahead cache", minSeedLookahead: 1, maxSeedLookahead: 1, lookaheadCache: true},
		{name: "MinSeedLookahead 0 MaxSeedLookahead 1 main cache", minSeedLookahead: 0, maxSeedLookahead: 1, lookaheadCache: false},
		{name: "MinSeedLookahead 0 MaxSeedLookahead 1 lookahead cache", minSeedLookahead: 0, maxSeedLookahead: 1, lookaheadCache: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const epoch = uint64(2)
			useFreshSharedCaches(t)
			clean, _, _, _ := newActiveSetTestState(t, tc.minSeedLookahead, tc.maxSeedLookahead, epoch, tc.lookaheadCache)
			targetSlot := epoch * clean.BeaconConfig().SlotsPerEpoch
			want, err := clean.GetBeaconCommitee(targetSlot, 0)
			require.NoError(t, err)
			require.NotEmpty(t, want)

			useFreshSharedCaches(t)
			s, decisionRoot, lookaheadRoot, otherFork := newActiveSetTestState(t, tc.minSeedLookahead, tc.maxSeedLookahead, epoch, tc.lookaheadCache)
			if tc.lookaheadCache {
				caches.LookaheadActiveValidatorsCacheGlobal.Put(epoch, lookaheadRoot, otherFork)
			} else {
				caches.ActiveValidatorsCacheGlobal.Put(epoch, decisionRoot, otherFork)
			}

			got, err := s.GetBeaconCommitee(targetSlot, 0)
			require.NoError(t, err)
			if tc.maxSeedLookahead == 0 {
				require.Equal(t, want, got)
				return
			}
			require.NotEqual(t, want, got)
			require.Equal(t, otherFork, s.GetActiveValidatorsIndices(epoch))
		})
	}
}
