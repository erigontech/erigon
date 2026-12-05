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

package trie

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func encodeList(t *testing.T, items ...[]byte) []byte {
	t.Helper()
	enc, err := rlp.EncodeToBytes(items)
	require.NoError(t, err)
	return enc
}

// branchOf returns the branch node holding child, by hash, at each of
// nibbles, and value.
func branchOf(t *testing.T, child, value []byte, nibbles ...byte) []byte {
	t.Helper()
	items := make([][]byte, 17)
	for i := range items {
		items[i] = []byte{}
	}
	h := crypto.Keccak256Hash(child)
	for _, n := range nibbles {
		items[n] = h[:]
	}
	items[16] = value
	return encodeList(t, items...)
}

// accountLeaf returns a leaf of an account with storage root root; wrapped
// encodes the account as a string inside the leaf's value string.
func accountLeaf(t *testing.T, root common.Hash, wrapped bool) []byte {
	t.Helper()
	acc := accounts.Account{Nonce: 1, Root: root, CodeHash: accounts.EmptyCodeHash}
	enc := make([]byte, acc.EncodingLengthForHashing())
	acc.EncodeForHashing(enc)
	if wrapped {
		var err error
		enc, err = rlp.EncodeToBytes(enc)
		require.NoError(t, err)
	}
	return encodeList(t, append([]byte{0x20}, bytes.Repeat([]byte{3}, 31)...), enc)
}

// repeated returns nodes whose last is a branch of branches, levels deep,
// holding at each of their 16 children the same node.
func repeated(t *testing.T, levels int) [][]byte {
	t.Helper()
	all := make([]byte, 16)
	for i := range all {
		all[i] = byte(i)
	}
	nodes := [][]byte{accountLeaf(t, empty.RootHash, false)}
	for range levels {
		nodes = append(nodes, branchOf(t, nodes[len(nodes)-1], nil, all...))
	}
	return nodes
}

// rooted returns nodes with their last, the root, first.
func rooted(nodes [][]byte) [][]byte {
	return append([][]byte{nodes[len(nodes)-1]}, nodes...)
}

// TestRLPDecodeLimited: nodes that would decode into more nodes than the
// budget, counting a node at each reference to it, or into a path over the
// depth, or a branch holding a value, are refused; a key-less short node is
// an error, not a panic.
func TestRLPDecodeLimited(t *testing.T) {
	t.Run("repeated", func(t *testing.T) {
		nodes := repeated(t, 4)
		_, err := RLPDecodeLimited(rooted(nodes), 1000, 128)
		require.ErrorIs(t, err, ErrDecodeLimit)
	})
	t.Run("storage of a double-wrapped account", func(t *testing.T) {
		storage := repeated(t, 4)
		leaf := accountLeaf(t, crypto.Keccak256Hash(storage[len(storage)-1]), true)
		_, err := RLPDecodeLimited(append([][]byte{leaf}, storage...), 1000, 128)
		require.ErrorIs(t, err, ErrDecodeLimit)
	})
	t.Run("deep", func(t *testing.T) {
		nodes := repeated(t, 0)
		for range 129 {
			nodes = append(nodes, branchOf(t, nodes[len(nodes)-1], nil, 0))
		}
		_, err := RLPDecodeLimited(rooted(nodes), 1000, 128)
		require.ErrorIs(t, err, ErrDecodeLimit)
	})
	t.Run("branch value", func(t *testing.T) {
		nodes := repeated(t, 0)
		nodes = append(nodes, branchOf(t, nodes[0], []byte{1}, 0))
		_, err := RLPDecodeLimited(rooted(nodes), 1000, 128)
		require.ErrorContains(t, err, "branch holding a value")
	})
	t.Run("extension without nibbles", func(t *testing.T) {
		nodes := repeated(t, 0)
		for range 1000 {
			h := crypto.Keccak256Hash(nodes[len(nodes)-1])
			nodes = append(nodes, encodeList(t, []byte{0}, h[:]))
		}
		_, err := RLPDecodeLimited(rooted(nodes), 1_000_000, 128)
		require.ErrorContains(t, err, "extension without nibbles")
	})
	t.Run("keyless", func(t *testing.T) {
		h := crypto.Keccak256Hash(repeated(t, 0)[0])
		_, err := RLPDecode([][]byte{encodeList(t, []byte{}, h[:])})
		require.ErrorContains(t, err, "without a key")
	})
	t.Run("within", func(t *testing.T) {
		tr := New(common.Hash{})
		for i := range 64 {
			key := crypto.Keccak256Hash([]byte{byte(i)})
			tr.UpdateAccount(key[:], &accounts.Account{Nonce: uint64(i), Root: empty.RootHash, CodeHash: accounts.EmptyCodeHash})
		}
		nodes, err := tr.RLPEncode()
		require.NoError(t, err)
		got, err := RLPDecodeLimited(nodes, 2*len(nodes), 128)
		require.NoError(t, err)
		require.Equal(t, tr.Hash(), got.Hash())
	})
}
