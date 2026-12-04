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

func TestEthLibKnownAnswer(t *testing.T) {
	// The vector stores the public key, message and signature in verification order.
	input, err := os.ReadFile("testdata/ethlib-known-answer.bin")
	require.NoError(t, err)
	require.Len(t, input, PublicKeySize+MessageSize+SignatureSize)
	key, message, signature := input[:32], input[32:64], input[64:]
	require.True(t, Verify(key, message, signature))
	require.False(t, Verify(message, message, signature))
	require.False(t, Verify(key, key, signature))
	require.False(t, Verify(key, message, signature[:len(signature)-1]))
	for _, offset := range []int{0, sigForsOffset, sigLayersOffset, len(signature) - 1} {
		changed := bytes.Clone(signature)
		changed[offset] ^= 1
		require.False(t, Verify(key, message, changed), "signature byte %d", offset)
	}
}

func TestWotsCodewordDigitSum(t *testing.T) {
	var h hasher
	digits, valid := h.encode(0, 0, 0, node{}, make([]byte, counterLen))
	var sum int
	for _, d := range digits {
		sum += int(d)
	}
	require.Equal(t, 89, sum)
	require.False(t, valid)
}
