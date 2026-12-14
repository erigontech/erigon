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
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/hexutil"
)

func TestReferenceVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/reference.json")
	require.NoError(t, err)
	var vectors []struct {
		Name      string
		Valid     bool
		PublicKey hexutil.Bytes
		Message   hexutil.Bytes
		Signature hexutil.Bytes
	}
	require.NoError(t, json.Unmarshal(data, &vectors))
	require.Len(t, vectors, 35)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			// The invalid cases must reach the root or digit sum check.
			require.Len(t, v.PublicKey, PublicKeySize)
			require.Len(t, v.Message, MessageSize)
			require.Len(t, v.Signature, SignatureSize)
			require.Equal(t, v.Valid, Verify(v.PublicKey, v.Message, v.Signature))
		})
	}
}

func TestTopLeaf(t *testing.T) {
	// This uses the same key and last leaf as top_leaf_3ffff. The signature
	// covers the 32-byte frame message padded with four zero bytes for EIP-8141.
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
