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

	"github.com/erigontech/erigon/execution/commitment/eip8297"
)

func TestReplaceSubtreeRowReturnsRootDescriptorError(t *testing.T) {
	prefix := eip8297.Bitpath{}
	trie := NewTrie(newTrieTestContext())
	row := &rowNode{path: prefix}
	trie.root = &treeRoot{form: RowRoot, row: row}
	row.parent = nil

	replaced, err := trie.replaceSubtreeRow(row, &prefix, phaseBucketResult{
		present:    true,
		descriptor: bucketDescriptor{form: RowRoot},
	})
	require.False(t, replaced)
	require.ErrorContains(t, err, "subtree descriptor has no row")
}
