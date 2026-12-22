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
	_ "embed"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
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

// The expected selections come from the pyspec compute_balance_weighted_selection of each fork.
func TestComputeBalanceWeightedSelectionUsesTheForkMaxEffectiveBalance(t *testing.T) {
	balances := []uint64{8192, 2048, 4096, 32, 8192, 1024, 64, 6000}
	var seed [32]byte
	for i := range seed {
		seed[i] = byte(i)
	}
	for _, tc := range []struct {
		version           clparams.StateVersion
		shuffled, inOrder []uint64
	}{
		{clparams.HezeVersion, []uint64{1, 2, 7, 0, 4, 1, 2, 7, 0, 4, 1, 2, 7, 5, 0, 4}, []uint64{0, 1, 2, 4, 5, 7, 0, 1, 2, 3, 4, 5, 7, 0, 1, 2}},
		{clparams.IzarVersion, []uint64{2, 0, 4, 7, 0, 4, 2, 7, 0, 4, 2, 0, 4, 7, 0, 4}, []uint64{0, 1, 2, 4, 5, 7, 0, 2, 4, 5, 0, 1, 4, 7, 0, 2}},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			s := raw.New(&clparams.MainnetBeaconConfig)
			s.SetVersion(tc.version)
			indices := make([]uint64, len(balances))
			for i, balance := range balances {
				v := solid.NewValidator()
				if tc.version >= clparams.IzarVersion {
					v = solid.NewValidatorPQ()
				}
				v.SetEffectiveBalance(balance * 1_000_000_000)
				require.NoError(t, s.AddValidator(v, balance*1_000_000_000))
				indices[i] = uint64(i)
			}
			shuffled, err := shuffling.ComputeBalanceWeightedSelection(s, indices, seed, 16, true)
			require.NoError(t, err)
			require.Equal(t, tc.shuffled, shuffled)
			inOrder, err := shuffling.ComputeBalanceWeightedSelection(s, indices, seed, 16, false)
			require.NoError(t, err)
			require.Equal(t, tc.inOrder, inOrder)
		})
	}
}
