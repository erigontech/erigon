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
package stateless

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/rlp"
)

func encodeNode(t *testing.T, items [][]byte) []byte {
	t.Helper()
	enc, err := rlp.EncodeToBytes(items)
	require.NoError(t, err)
	return enc
}

// branch returns the branch node holding child, by hash, at each of nibbles.
func branch(t *testing.T, child []byte, nibbles ...byte) []byte {
	t.Helper()
	items := make([][]byte, 17)
	for i := range items {
		items[i] = []byte{}
	}
	h := crypto.Keccak256Hash(child)
	for _, n := range nibbles {
		items[n] = h[:]
	}
	return encodeNode(t, items)
}

// TestWitnessShape: a witness deeper than keys reach, decoding into many
// copies of its nodes, or with a keyless short node is refused before it is
// decoded; one with equal storage tries is not.
func TestWitnessShape(t *testing.T) {
	leaf := encodeNode(t, [][]byte{append([]byte{0x20}, bytes.Repeat([]byte{1}, 31)...), bytes.Repeat([]byte{2}, 40)})
	every := make([]byte, 16)
	for i := range every {
		every[i] = byte(i)
	}
	refused := func(t *testing.T, nodes [][]byte) {
		t.Helper()
		_, err := newWitnessState(nodes, nil, crypto.Keccak256Hash(nodes[len(nodes)-1]))
		require.ErrorIs(t, err, ErrWitnessShape)
	}
	t.Run("deep", func(t *testing.T) {
		nodes := [][]byte{leaf}
		for range maxDepth {
			nodes = append(nodes, branch(t, nodes[len(nodes)-1], 0))
		}
		refused(t, nodes)
	})
	t.Run("repeated", func(t *testing.T) {
		nodes := [][]byte{leaf}
		for range 4 {
			nodes = append(nodes, branch(t, nodes[len(nodes)-1], every...))
		}
		refused(t, nodes)
	})
	t.Run("keyless", func(t *testing.T) {
		h := crypto.Keccak256Hash(leaf)
		refused(t, [][]byte{leaf, encodeNode(t, [][]byte{{}, h[:]})})
	})
	t.Run("equal storage", func(t *testing.T) {
		slots := []common.Hash{slot1, slot2}
		tr := stateTrie([]common.Address{alice, bob}, map[common.Address][]common.Hash{alice: slots, bob: slots})
		nodes := proofNodes(t, tr, true, slotKey(alice, slot1), slotKey(alice, slot2), slotKey(bob, slot1), slotKey(bob, slot2))
		_, err := newWitnessState(nodes, nil, tr.Hash())
		require.NoError(t, err)
	})
}
