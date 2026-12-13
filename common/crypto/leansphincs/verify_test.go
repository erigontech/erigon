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

package leansphincs

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopLeaf(t *testing.T) {
	// The top_leaf_3ffff vector uses the last leaf of the 18-bit top tree.
	input, err := os.ReadFile("testdata/top-leaf.bin")
	require.NoError(t, err)
	const keyEnd = MessageSize + PublicKeySize
	require.Len(t, input, keyEnd+SignatureSize)
	message, key, signature := input[:MessageSize], input[MessageSize:keyEnd], input[keyEnd:]
	require.True(t, Verify(key, message, signature))
	require.False(t, Verify(message, message, signature))
	require.False(t, Verify(key, key, signature))
	require.False(t, Verify(key, message[:32], signature))
	require.False(t, Verify(key[:32], message, signature))
	require.False(t, Verify(key, message, signature[:len(signature)-1]))
	for _, offset := range []int{0, n, n + forsSigSize, len(signature) - 1} {
		changed := bytes.Clone(signature)
		changed[offset] ^= 1
		require.False(t, Verify(key, message, changed), "signature byte %d", offset)
	}
}

func TestWotsCodewordDigitSum(t *testing.T) {
	var h hasher
	var sig [wotsSigSize]byte
	_, sum := h.digits(0, 0, 0, &node{}, sig[:counterLen])
	require.Equal(t, 327, sum)
	_, valid := h.wotsPkFromSig(0, 0, 0, &node{}, sig[:])
	require.False(t, valid)
}
