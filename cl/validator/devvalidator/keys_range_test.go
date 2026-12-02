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

package devvalidator

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A fork's validator set is named once in its spec and shared by every node
// that joins, so two hosts given that spec derive the same keys. Each must run
// a disjoint slice of the set or both sign every duty, which is double-signing.
func TestLoadKeysRange_HostsRunDisjointSlices(t *testing.T) {
	const seed = "fork-fleet"

	first, err := LoadKeysRange(seed, 0, 4)
	require.NoError(t, err)
	second, err := LoadKeysRange(seed, 4, 4)
	require.NoError(t, err)
	require.Len(t, first, 4)
	require.Len(t, second, 4)

	held := map[[48]byte]bool{}
	for _, k := range first {
		held[k.PubKeyBytes] = true
	}
	for _, k := range second {
		require.False(t, held[k.PubKeyBytes],
			"a key held by the first host must not also be held by the second")
	}
}

// The slices have to be slices OF the shared set, not independent sets, or the
// keys a host signs with are not in the genesis every node derived.
func TestLoadKeysRange_IsASliceOfTheWholeSet(t *testing.T) {
	const seed = "fork-fleet-slice"

	whole, err := LoadKeysRange(seed, 0, 8)
	require.NoError(t, err)
	tail, err := LoadKeysRange(seed, 4, 4)
	require.NoError(t, err)

	for i, k := range tail {
		require.Equal(t, whole[4+i].PubKeyBytes, k.PubKeyBytes,
			"offset 4 must give the same keys as positions 4..7 of the whole set")
	}
}

// LoadKeys is the whole set, which is the single-host case.
func TestLoadKeys_IsTheRangeFromZero(t *testing.T) {
	const seed = "fork-fleet-zero"
	all, err := LoadKeys(seed, 4)
	require.NoError(t, err)
	ranged, err := LoadKeysRange(seed, 0, 4)
	require.NoError(t, err)
	for i := range all {
		require.Equal(t, all[i].PubKeyBytes, ranged[i].PubKeyBytes)
	}
}

func TestLoadKeysRange_RejectsNonsense(t *testing.T) {
	_, err := LoadKeysRange("s", -1, 4)
	require.Error(t, err, "a negative offset names no key")
	_, err = LoadKeysRange("s", 0, 0)
	require.Error(t, err, "a host that runs no validator should say so, not start empty")
}
