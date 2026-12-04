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

func TestNodesRunningDisjointRangesRunTheWholeGenesisSetBetweenThem(t *testing.T) {
	all, err := LoadKeys("range-seed", 8)
	require.NoError(t, err)

	var together [][48]byte
	for _, r := range [][2]int{{0, 3}, {3, 3}, {6, 0}} {
		keys, err := LoadKeyRange("range-seed", 8, r[0], r[1])
		require.NoError(t, err)
		for _, k := range keys {
			together = append(together, k.PubKeyBytes)
		}
	}
	require.Len(t, together, len(all))
	for i, k := range all {
		require.Equal(t, k.PubKeyBytes, together[i], "key %d", i)
	}
}

func TestARangeOutsideTheGenesisSetIsRefused(t *testing.T) {
	_, err := LoadKeyRange("range-seed", 8, 6, 3)
	require.Error(t, err)
	_, err = LoadKeyRange("range-seed", 8, 8, 0)
	require.Error(t, err)
}
