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

package shuffling_test

import (
	"crypto/sha256"
	_ "embed"
	"runtime"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/utils/eth2shuffle"
	"github.com/erigontech/erigon/common"
)

func TestShuffling(t *testing.T) {
	s := raw.GetTestState()
	idx, err := shuffling.ComputeProposerIndex(s, []uint64{1, 2, 3, 4, 5, 6, 7, 8}, [32]byte{1})
	require.NoError(t, err)
	require.Equal(t, uint64(2), idx)
}

func TestComputeProposerIndexFuluAllowsSlashedValidators(t *testing.T) {
	s := raw.GetTestState()
	s.SetVersion(clparams.FuluVersion)
	require.NoError(t, s.SetValidatorSlashed(1, true))

	idx, err := shuffling.ComputeProposerIndex(s, []uint64{1}, [32]byte{1})
	require.NoError(t, err)
	require.Equal(t, uint64(1), idx)
}

func TestComputeUnslashedBalanceWeightedProposerIndexFiltersSlashedValidators(t *testing.T) {
	s := raw.GetTestState()
	s.SetVersion(clparams.GloasVersion)
	require.NoError(t, s.SetValidatorSlashed(1, true))

	idx, err := shuffling.ComputeUnslashedBalanceWeightedProposerIndex(s, []uint64{1, 2}, [32]byte{1})
	require.NoError(t, err)
	require.Equal(t, uint64(2), idx)
}

func TestComputeUnslashedBalanceWeightedSelectionFiltersSlashedValidators(t *testing.T) {
	s := raw.GetTestState()
	s.SetVersion(clparams.GloasVersion)
	require.NoError(t, s.SetValidatorSlashed(1, true))

	indices, err := shuffling.ComputeUnslashedBalanceWeightedSelection(s, []uint64{1, 2}, [32]byte{1}, 4, true)
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 2, 2, 2}, indices)
}

func TestShuffledIndicesMatchReference(t *testing.T) {
	for _, n := range []int{65_535, 65_536, 65_537, 131_071} {
		checkShuffledIndices[uint32](t, n)
		checkShuffledIndices[uint64](t, n)
	}
	previous := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(previous)
	checkShuffledIndices[uint32](t, 262_147)
	checkShuffledIndices[uint64](t, 262_147)
}

func checkShuffledIndices[T uint32 | uint64](t *testing.T, n int) {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	mix := common.Hash{byte(n), byte(n >> 8), 0xde}
	input := make([]T, n)
	for i := range input {
		input[i] = T(i*17 + 13)
	}
	want := slices.Clone(input)
	seed := shuffling.GetSeed(mix, 37, cfg.DomainBeaconAttester)
	eth2shuffle.UnshuffleList(func(buf []byte) []byte {
		h := sha256.Sum256(buf)
		return h[:]
	}, want, uint8(cfg.ShuffleRoundCount), seed)
	got := shuffling.ComputeShuffledIndicies(cfg, mix, input, input, 37*cfg.SlotsPerEpoch)
	require.True(t, slices.Equal(want, got), "in-place shuffle of %d %T entries", n, T(0))
}
