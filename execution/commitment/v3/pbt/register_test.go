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

package pbt

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/commitment"
)

func TestCommitmentTrie(t *testing.T) {
	trie, updates := NewCommitmentTrie(t.TempDir(), commitment.DefaultTrieConfig())
	defer updates.Close()
	defer trie.Release()

	bin, ok := trie.(*CommitmentTrie)
	require.True(t, ok)
	require.Implements(t, (*commitment.StatefulTrie)(nil), trie)
	require.Equal(t, commitment.VariantBinPatriciaTrie, trie.Variant())
	require.Equal(t, commitment.ModeDirect, updates.Mode())
	bin.ResetContext(newTrieTestContext())
	_, err := bin.ProcessPBinFeed(t.Context(), &commitment.PBinFeed{}, nil)
	require.NoError(t, err)
	state, err := bin.EncodeCurrentState(nil)
	require.NoError(t, err)
	require.Equal(t, byte(commitment.PBinStateMarker), state[0])
	require.Equal(t, byte(commitment.PBinRowStateFormat), state[1])
	require.NoError(t, commitment.PBinValidateRowStateFormat(state))
}

func TestRowStateFormatRejectsLegacyFormats(t *testing.T) {
	for format := byte(0); format <= 7; format++ {
		err := commitment.PBinValidateRowStateFormat([]byte{commitment.PBinStateMarker, format})
		require.Error(t, err, "legacy flags %d must be rejected", format)
	}
	require.Error(t, commitment.PBinValidateRowStateFormat([]byte{commitment.PBinStateMarker, 0x10}))
}
