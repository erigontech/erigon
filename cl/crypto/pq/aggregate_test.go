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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64)) && !android && !ios

package pq

import (
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

func TestAggregateVerify(t *testing.T) {
	messages := [][32]byte{{1}, {2}, {3}}
	signed := make([]leanpq.XmssSignedMessage, len(messages))
	claims := make([]Claim, len(messages))
	for i, message := range messages {
		key, err := leanpq.XmssSecretKeyFromSeed([32]byte{byte(i + 1)})
		require.NoError(t, err)
		t.Cleanup(key.Close)

		publicKey, err := key.PublicKey()
		require.NoError(t, err)
		signature, err := key.Sign(message, 0)
		require.NoError(t, err)
		signed[i] = leanpq.XmssSignedMessage{PublicKey: publicKey, Message: message, Signature: signature}
		claims[i] = Claim{PublicKey: publicKey, Message: message}
	}

	aggregate, err := leanpq.AggregateSignatures(nil, signed, nil)
	require.NoError(t, err)
	defer aggregate.Close()
	proof, err := aggregate.Bytes()
	require.NoError(t, err)

	require.NoError(t, AggregateVerify(claims, proof))

	differentLeafClaims := append([]Claim(nil), claims...)
	differentLeafClaims[0].LeafIndex = 1
	require.NoError(t, AggregateVerify(differentLeafClaims, proof))

	tampered := append([]byte(nil), proof...)
	tampered[len(tampered)/2] ^= 1
	require.Error(t, AggregateVerify(claims, tampered))

	differentClaims := append([]Claim(nil), claims...)
	differentClaims[0].Message[0]++
	require.Error(t, AggregateVerify(differentClaims, proof))

	t.Run("repeated claim counts once", func(t *testing.T) {
		repeatedClaims := append(append([]Claim(nil), claims...), claims[0])
		require.NoError(t, AggregateVerify(repeatedClaims, proof))
	})
	t.Run("missing claim", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims[:len(claims)-1], proof))
	})
	t.Run("extra unsigned claim", func(t *testing.T) {
		key, err := leanpq.XmssSecretKeyFromSeed([32]byte{byte(len(messages) + 1)})
		require.NoError(t, err)
		t.Cleanup(key.Close)
		publicKey, err := key.PublicKey()
		require.NoError(t, err)
		extra := Claim{PublicKey: publicKey, Message: [32]byte{byte(len(messages) + 1)}}
		require.Error(t, AggregateVerify(append(append([]Claim(nil), claims...), extra), proof))
	})

	overSize := make([]byte, MaxSTARKProofSize+1)
	err = AggregateVerify(claims, overSize)
	require.ErrorContains(t, err, "aggregate proof length")
}
