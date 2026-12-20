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

package services

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func TestBitset(t *testing.T) {
	var bits bitset
	for _, index := range []uint64{0, 63, 64, 130} {
		require.False(t, bits.contains(index))
		require.True(t, bits.claim(index))
		require.True(t, bits.contains(index))
		require.False(t, bits.claim(index))
	}
	require.Len(t, bits, 3)
}

func TestSeenValidatorsRememberHighIndexStoresOneEntry(t *testing.T) {
	var seen seenValidators
	var signature common.Bytes96
	signature[0] = 1

	seen.remember(2_000_000, signature)

	require.Equal(t, 1, len(seen.signatures))
	require.True(t, seen.signatureMatches(2_000_000, signature))
}
