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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/hexutil"
)

type referenceVector struct {
	Name      string
	Valid     bool
	PublicKey hexutil.Bytes
	Message   hexutil.Bytes
	Signature hexutil.Bytes
}

func loadReferenceVectors(t *testing.T) []referenceVector {
	t.Helper()
	data, err := os.ReadFile("testdata/reference.json")
	require.NoError(t, err)
	var vectors []referenceVector
	require.NoError(t, json.Unmarshal(data, &vectors))
	return vectors
}

func TestReferenceVectors(t *testing.T) {
	vectors := loadReferenceVectors(t)
	require.Len(t, vectors, 37)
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
	// top_leaf_fffff signs with the last leaf of the top tree.
	vectors := loadReferenceVectors(t)
	i := slices.IndexFunc(vectors, func(v referenceVector) bool { return v.Name == "top_leaf_fffff" })
	require.GreaterOrEqual(t, i, 0)
	key, message, signature := vectors[i].PublicKey, vectors[i].Message, vectors[i].Signature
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
