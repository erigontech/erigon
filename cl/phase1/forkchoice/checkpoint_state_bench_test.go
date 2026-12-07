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
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/common"
)

func BenchmarkNewCheckpointState(b *testing.B) {
	build := newCheckpointStateFixture()

	b.ReportAllocs()
	for b.Loop() {
		_ = build()
	}
}

type buildCheckpointStateBenchmarkFixture struct {
	store      *ForkChoiceStore
	baseState  *state.CachingBeaconState
	checkpoint solid.Checkpoint
	epoch      uint64
	root       common.Hash
}

func newBuildCheckpointStateBenchmarkFixture(b *testing.B) buildCheckpointStateBenchmarkFixture {
	b.Helper()
	_, _, baseState := tests.GetBellatrixRandom()
	cfg := baseState.BeaconConfig()
	for baseState.ValidatorLength() < 1_100_000 {
		index := baseState.ValidatorLength()
		var publicKey [48]byte
		binary.LittleEndian.PutUint64(publicKey[:], uint64(index))
		validator := solid.NewValidatorFromParameters(publicKey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		if err := baseState.AddValidator(validator, cfg.MaxEffectiveBalance); err != nil {
			b.Fatal(err)
		}
	}

	epoch := state.Epoch(baseState.BeaconState)
	if epoch < 2 {
		b.Fatalf("state epoch %d is less than 2", epoch)
	}
	checkpoint := solid.Checkpoint{Epoch: epoch, Root: common.Hash{1}}
	store := &ForkChoiceStore{
		beaconCfg:          cfg,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
	}
	store.publicKeysRegistry.ResetAnchor(baseState)
	store.justifiedCheckpoint.Store(checkpoint)
	store.finalizedCheckpoint.Store(checkpoint)

	dependentSlot := computeShufflingDependentSlot(epoch, cfg.MinSeedLookahead, cfg.SlotsPerEpoch)
	root, err := baseState.GetBlockRootAtSlot(dependentSlot)
	if err != nil {
		b.Fatal(err)
	}
	return buildCheckpointStateBenchmarkFixture{
		store:      store,
		baseState:  baseState,
		checkpoint: checkpoint,
		epoch:      epoch,
		root:       root,
	}
}

func BenchmarkBuildCheckpointStateShuffleCached(b *testing.B) {
	benchmarkBuildCheckpointStateShuffle(b, true)
}

func BenchmarkBuildCheckpointStateShuffleUncached(b *testing.B) {
	benchmarkBuildCheckpointStateShuffle(b, false)
}

func benchmarkBuildCheckpointStateShuffle(b *testing.B, cached bool) {
	previousCache := caches.ShuffledIndiciesCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	b.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = previousCache
	})

	fixture := newBuildCheckpointStateBenchmarkFixture(b)
	if cached {
		cfg := fixture.baseState.BeaconConfig()
		indices := fixture.baseState.GetActiveValidatorsIndices(fixture.epoch)
		mix := fixture.baseState.GetRandaoMix(int((fixture.epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector))
		shuffledSet := shuffling.ComputeShuffledIndicies(cfg, mix, make([]uint32, len(indices)), indices, fixture.epoch*cfg.SlotsPerEpoch)
		caches.ShuffledIndiciesCacheGlobal.Put(fixture.epoch, fixture.root, shuffledSet)
	}

	if _, err := fixture.store.buildCheckpointState(fixture.checkpoint, fixture.baseState); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := fixture.store.buildCheckpointState(fixture.checkpoint, fixture.baseState); err != nil {
			b.Fatal(err)
		}
	}
}
