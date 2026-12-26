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
	"github.com/erigontech/erigon/common"
)

func BenchmarkNewCheckpointState(b *testing.B) {
	build := newCheckpointStateFixture()

	b.ReportAllocs()
	for b.Loop() {
		_ = build()
	}
}

func BenchmarkBuildCheckpointStateShuffleCached(b *testing.B) {
	benchmarkBuildCheckpointStateShuffle(b, true)
}

func BenchmarkBuildCheckpointStateShuffleUncached(b *testing.B) {
	benchmarkBuildCheckpointStateShuffle(b, false)
}

func newCheckpointStateShuffleBenchmarkFixture(tb testing.TB, validatorCount int, cached bool) checkpointStateBuildTestFixture {
	tb.Helper()
	useFreshShuffledIndiciesCache(tb)
	_, _, baseState := tests.GetBellatrixRandom()
	cfg := baseState.BeaconConfig()
	for baseState.ValidatorLength() < validatorCount {
		index := baseState.ValidatorLength()
		var publicKey [48]byte
		binary.LittleEndian.PutUint64(publicKey[:], uint64(index))
		validator := solid.NewValidatorFromParameters(publicKey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		if err := baseState.AddValidator(validator, cfg.MaxEffectiveBalance); err != nil {
			tb.Fatal(err)
		}
	}
	fixture := newCheckpointStateBuildTestFixtureFromState(tb, baseState)
	if cached {
		dependentSlot := computeShufflingDependentSlot(fixture.checkpoint.Epoch, cfg.MinSeedLookahead, cfg.SlotsPerEpoch)
		root, err := baseState.GetBlockRootAtSlot(dependentSlot)
		if err != nil {
			tb.Fatal(err)
		}
		caches.ShuffledIndiciesCacheGlobal.Put(fixture.checkpoint.Epoch, root, fixture.build(tb).shuffledSet)
	}
	return fixture
}

func benchmarkBuildCheckpointStateShuffle(b *testing.B, cached bool) {
	fixture := newCheckpointStateShuffleBenchmarkFixture(b, 1_100_000, cached)
	fixture.build(b)
	b.ReportAllocs()
	for b.Loop() {
		fixture.build(b)
	}
}
