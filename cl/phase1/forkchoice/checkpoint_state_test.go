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

package forkchoice

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/common"
)

func newCheckpointStateFixture() func() *checkpointState {
	_, _, beaconState := tests.GetBellatrixRandom()
	beaconConfig := beaconState.BeaconConfig()
	publicKeysRegistry := public_keys_registry.NewInMemoryPublicKeysRegistry()
	validators := beaconState.ValidatorSet()
	randaoMixes := beaconState.RandaoMixes()
	genesisValidatorsRoot := beaconState.GenesisValidatorsRoot()
	fork := beaconState.Fork()
	unslashedActiveBalance := beaconState.GetTotalActiveBalance()
	epoch := state.Epoch(beaconState.BeaconState)

	return func() *checkpointState {
		return newCheckpointState(
			beaconConfig,
			publicKeysRegistry,
			validators,
			randaoMixes,
			genesisValidatorsRoot,
			fork,
			unslashedActiveBalance,
			epoch,
			solid.Checkpoint{},
			nil,
		)
	}
}

func TestNewCheckpointStateShuffledSet(t *testing.T) {
	checkpointState := newCheckpointStateFixture()()

	require.Equal(t, []uint32{
		141, 27, 43, 235, 253, 34, 194, 214, 90, 74, 75, 0, 159, 185, 140, 29,
		249, 242, 9, 243, 233, 110, 38, 62, 146, 22, 202, 11, 241, 61, 95, 12,
		206, 17, 46, 21, 92, 33, 229, 224, 197, 100, 226, 77, 193, 151, 105, 68,
		153, 63, 112, 44, 162, 200, 103, 1, 139, 69, 135, 232, 195, 158, 8, 123,
		198, 250, 220, 155, 93, 25, 15, 163, 113, 217, 57, 116, 166, 120, 212, 94,
		164, 204, 169, 178, 127, 142, 228, 2, 251, 78, 23, 216, 188, 10, 205, 36,
		13, 39, 85, 215, 177, 101, 147, 189, 65, 234, 130, 58, 248, 138, 114, 255,
		252, 184, 160, 207, 76, 55, 199, 19, 70, 143, 237, 122, 31, 16, 14, 208,
		148, 3, 42, 225, 91, 179, 5, 87, 131, 47, 119, 28, 80, 99, 4, 107,
		137, 136, 45, 124, 50, 168, 121, 82, 246, 72, 40, 186, 108, 88, 60, 6,
		71, 221, 48, 238, 81, 183, 118, 154, 201, 181, 24, 84, 97, 37, 157, 56,
		51, 236, 30, 59, 172, 128, 171, 67, 174, 196, 190, 245, 106, 145, 219, 175,
		187, 102, 244, 165, 210, 134, 211, 180, 209, 54, 79, 111, 149, 125, 222, 7,
		230, 173, 203, 191, 213, 109, 89, 218, 176, 152, 150, 227, 182, 66, 117, 144,
		167, 133, 83, 64, 20, 73, 53, 223, 98, 115, 170, 41, 129, 254, 239, 156,
		52, 161, 247, 132, 240, 49, 96, 35, 192, 26, 104, 126, 231, 18, 86, 32,
	}, checkpointState.shuffledSet)
}

func TestNewCheckpointStateWithoutActiveValidatorsHasEmptyCommittee(t *testing.T) {
	beaconConfig := &clparams.MainnetBeaconConfig
	beaconState := state.New(beaconConfig)
	checkpointState := newCheckpointState(beaconConfig, public_keys_registry.NewInMemoryPublicKeysRegistry(), beaconState.ValidatorSet(),
		beaconState.RandaoMixes(), beaconState.GenesisValidatorsRoot(), beaconState.Fork(), 0, 0, solid.Checkpoint{}, nil)

	committee, committeesPerSlot := checkpointState.beaconCommittee(0, 0)
	require.Equal(t, uint64(1), committeesPerSlot)
	require.NotNil(t, committee)
	require.Empty(t, committee)
}

func TestNewCheckpointStateAllocations(t *testing.T) {
	result := testing.Benchmark(BenchmarkNewCheckpointState)
	require.Less(t, result.AllocedBytesPerOp(), int64(64*1024),
		"checkpoint construction must not copy the RANDAO vector")
}

func TestCheckpointStateGetActiveIndiciesAllocations(t *testing.T) {
	checkpointState := &checkpointState{
		actives:          []byte{0x81, 0x89},
		validatorSetSize: 16,
	}
	expected := []uint32{0, 7, 8, 11, 15}

	var allocated []uint32
	allocations := testing.AllocsPerRun(10, func() {
		allocated = checkpointState.getActiveIndicies()
	})
	require.Equal(t, float64(1), allocations)
	require.Equal(t, len(allocated), cap(allocated))
	require.Equal(t, expected, allocated)
}

type checkpointStateBuildTestFixture struct {
	store      *ForkChoiceStore
	baseState  *state.CachingBeaconState
	checkpoint solid.Checkpoint
}

func newCheckpointStateBuildTestFixtureFromState(tb testing.TB, baseState *state.CachingBeaconState) checkpointStateBuildTestFixture {
	tb.Helper()
	epoch := state.Epoch(baseState.BeaconState)
	checkpoint := solid.Checkpoint{Epoch: epoch, Root: common.Hash{1}}
	store := &ForkChoiceStore{
		beaconCfg:          baseState.BeaconConfig(),
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
	}
	store.publicKeysRegistry.ResetAnchor(baseState)
	store.justifiedCheckpoint.Store(checkpoint)
	store.finalizedCheckpoint.Store(checkpoint)
	return checkpointStateBuildTestFixture{store: store, baseState: baseState, checkpoint: checkpoint}
}

func (f checkpointStateBuildTestFixture) build(tb testing.TB) *checkpointState {
	tb.Helper()
	checkpointState, err := f.store.buildCheckpointState(f.checkpoint, f.baseState)
	require.NoError(tb, err)
	return checkpointState
}

func useFreshShuffledIndiciesCache(tb testing.TB) {
	previous := caches.ShuffledIndiciesCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	tb.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = previous
	})
}

func checkpointStateShuffle(tb testing.TB, baseState *state.CachingBeaconState, epoch uint64) (common.Hash, []uint32) {
	cfg := baseState.BeaconConfig()
	dependentSlot := computeShufflingDependentSlot(epoch, cfg.MinSeedLookahead, cfg.SlotsPerEpoch)
	root, err := baseState.GetBlockRootAtSlot(dependentSlot)
	require.NoError(tb, err)
	indices := baseState.GetActiveValidatorsIndices(epoch)
	mixPosition := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	shuffledSet := shuffling.ComputeShuffledIndicies(cfg, baseState.GetRandaoMix(int(mixPosition)), make([]uint32, len(indices)), indices, epoch*cfg.SlotsPerEpoch)
	return root, shuffledSet
}

func TestBuildCheckpointStateUsesCachedShuffledSet(t *testing.T) {
	useFreshShuffledIndiciesCache(t)
	_, _, baseState := tests.GetBellatrixRandom()
	fixture := newCheckpointStateBuildTestFixtureFromState(t, baseState)
	epoch := fixture.checkpoint.Epoch
	dependentSlot := computeShufflingDependentSlot(epoch, baseState.BeaconConfig().MinSeedLookahead, baseState.BeaconConfig().SlotsPerEpoch)
	require.Greater(t, dependentSlot, uint64(0))
	rootBefore := common.Hash{2}
	correctRoot := common.Hash{3}
	rootAfter := common.Hash{4}
	require.NoError(t, baseState.SetBlockRootAt(int(dependentSlot-1), rootBefore))
	require.NoError(t, baseState.SetBlockRootAt(int(dependentSlot), correctRoot))
	require.NoError(t, baseState.SetBlockRootAt(int(dependentSlot+1), rootAfter))
	eager := fixture.build(t)
	sentinel := make([]uint32, len(eager.shuffledSet))
	sentinel[0] = 42
	caches.ShuffledIndiciesCacheGlobal.Put(epoch, rootBefore, sentinel)
	caches.ShuffledIndiciesCacheGlobal.Put(epoch, rootAfter, sentinel)
	caches.ShuffledIndiciesCacheGlobal.Put(epoch-1, correctRoot, sentinel)
	caches.ShuffledIndiciesCacheGlobal.Put(epoch+1, correctRoot, sentinel)
	caches.ShuffledIndiciesCacheGlobal.Put(epoch, fixture.checkpoint.Root, sentinel)

	got := fixture.build(t)
	require.Equal(t, eager.shuffledSet, got.shuffledSet)
	caches.ShuffledIndiciesCacheGlobal.Put(epoch, correctRoot, sentinel)
	got = fixture.build(t)
	require.Equal(t, sentinel, got.shuffledSet)
	require.True(t, &got.shuffledSet[0] == &sentinel[0])
}

func TestBuildCheckpointStateCachedShuffledSetMatchesEager(t *testing.T) {
	useFreshShuffledIndiciesCache(t)
	buildCached := func(baseState *state.CachingBeaconState) {
		fixture := newCheckpointStateBuildTestFixtureFromState(t, baseState)
		eager := fixture.build(t)
		root, shuffledSet := checkpointStateShuffle(t, baseState, fixture.checkpoint.Epoch)
		caches.ShuffledIndiciesCacheGlobal.Put(fixture.checkpoint.Epoch, root, shuffledSet)
		cached := fixture.build(t)
		require.Equal(t, eager.shuffledSet, cached.shuffledSet)
		require.True(t, &cached.shuffledSet[0] == &shuffledSet[0])
		committee, _ := cached.beaconCommittee(cached.epoch*cached.beaconConfig.SlotsPerEpoch, 0)
		require.Equal(t, len(committee), cap(committee))
	}
	_, _, baseState := tests.GetBellatrixRandom()
	buildCached(baseState)

	_, _, epochOneState := tests.GetBellatrixRandom()
	cfg := epochOneState.BeaconConfig()
	require.NoError(t, epochOneState.SetSlot(cfg.SlotsPerEpoch+1))
	require.Equal(t, uint64(1), state.Epoch(epochOneState.BeaconState))
	require.Equal(t, uint64(0), computeShufflingDependentSlot(1, cfg.MinSeedLookahead, cfg.SlotsPerEpoch))
	buildCached(epochOneState)
}

func TestBuildCheckpointStateIgnoresWrongLengthCachedShuffledSet(t *testing.T) {
	useFreshShuffledIndiciesCache(t)
	_, _, baseState := tests.GetBellatrixRandom()
	fixture := newCheckpointStateBuildTestFixtureFromState(t, baseState)
	cfg := baseState.BeaconConfig()
	epoch := fixture.checkpoint.Epoch
	dependentSlot := computeShufflingDependentSlot(epoch, cfg.MinSeedLookahead, cfg.SlotsPerEpoch)
	root, err := baseState.GetBlockRootAtSlot(dependentSlot)
	require.NoError(t, err)
	eager := fixture.build(t)
	require.Greater(t, len(eager.shuffledSet), 1)

	for _, tc := range []struct {
		name        string
		shuffledSet []uint32
	}{
		{name: "empty", shuffledSet: []uint32{}},
		{name: "shorter", shuffledSet: eager.shuffledSet[:len(eager.shuffledSet)-1]},
		{name: "longer", shuffledSet: append(append([]uint32(nil), eager.shuffledSet...), 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caches.ShuffledIndiciesCacheGlobal.Put(epoch, root, tc.shuffledSet)
			got := fixture.build(t)
			require.Equal(t, eager.shuffledSet, got.shuffledSet)
			startSlot := epoch * cfg.SlotsPerEpoch
			for slot := startSlot; slot < startSlot+cfg.SlotsPerEpoch; slot++ {
				_, committeesPerSlot := eager.beaconCommittee(slot, 0)
				for index := range committeesPerSlot {
					eagerCommittee, eagerCount := eager.beaconCommittee(slot, index)
					gotCommittee, gotCount := got.beaconCommittee(slot, index)
					require.Equal(t, eagerCount, gotCount)
					require.Equal(t, eagerCommittee, gotCommittee)
				}
			}
		})
	}
}

func TestBuildCheckpointStateShuffleBenchmarkSeedsFullShuffledSet(t *testing.T) {
	fixture := newCheckpointStateShuffleBenchmarkFixture(t, 512, true)
	cfg := fixture.baseState.BeaconConfig()
	dependentSlot := computeShufflingDependentSlot(fixture.checkpoint.Epoch, cfg.MinSeedLookahead, cfg.SlotsPerEpoch)
	root, err := fixture.baseState.GetBlockRootAtSlot(dependentSlot)
	require.NoError(t, err)
	cached, ok := caches.ShuffledIndiciesCacheGlobal.Get(fixture.checkpoint.Epoch, root)
	require.True(t, ok)

	useFreshShuffledIndiciesCache(t)
	eager := fixture.build(t)
	require.Len(t, cached, len(eager.shuffledSet))
	require.Equal(t, eager.shuffledSet, cached)
}
