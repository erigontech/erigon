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
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

func TestProtocolVersion(t *testing.T) {
	require.Equal(t, uint32(1), leanpq.ProtocolVersion())
}

func signXMSS(t *testing.T, message [32]byte, leaf uint32) ([32]byte, leanpq.XmssSignature) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{1})
	require.NoError(t, err)
	defer key.Close()
	publicKey, err := key.PublicKey()
	require.NoError(t, err)
	signature, err := key.Sign(message, leaf)
	require.NoError(t, err)
	return publicKey, signature
}

func TestXMSSVerify(t *testing.T) {
	const leaf = 0x01020304
	message := [32]byte{42}
	publicKey, sig := signXMSS(t, message, leaf)
	require.NoError(t, XMSSVerify(publicKey, leaf, message, sig[:]))
}

func TestXMSSRejects(t *testing.T) {
	const leaf = 7
	message := [32]byte{42}
	publicKey, sig := signXMSS(t, message, leaf)
	otherKey := publicKey
	otherKey[0] ^= 1

	for _, tc := range []struct {
		name      string
		publicKey [XMSSPublicKeySize]byte
		leaf      uint64
		message   [32]byte
		signature []byte
	}{
		{"wrong message", publicKey, leaf, [32]byte{43}, sig[:]},
		{"wrong public key", otherKey, leaf, message, sig[:]},
		{"wrong leaf", publicKey, leaf + 1, message, sig[:]},
		{"leaf exceeds uint32", publicKey, 1<<32 + leaf, message, sig[:]},
		{"short signature", publicKey, leaf, message, sig[:len(sig)-1]},
		{"long signature", publicKey, leaf, message, append(sig[:], 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, XMSSVerify(tc.publicKey, tc.leaf, tc.message, tc.signature))
		})
	}
}

func TestVRFVerify(t *testing.T) {
	key, err := leanpq.VrfKeyFromSeed([32]byte{2}, 0, 4)
	require.NoError(t, err)
	defer key.Close()

	root, err := key.Root()
	require.NoError(t, err)
	proof, err := key.Proof(2)
	require.NoError(t, err)
	require.NoError(t, VRFVerify(root, 2, proof[:]))
	require.Error(t, VRFVerify(root, 3, proof[:]))
	require.Error(t, VRFVerify(root, 2, proof[:len(proof)-1]))
	require.Error(t, VRFVerify(root, 2, append(proof[:], 0)))

	tampered := append([]byte(nil), proof[:]...)
	tampered[len(tampered)-1] ^= 1
	require.Error(t, VRFVerify(root, 2, tampered))
}

func TestVRFVerifySpecVector(t *testing.T) {
	proof := make([]byte, VRFProofSize)
	for i := range proof {
		proof[i] = byte(i/32 + 1)
	}
	rootBytes, err := hex.DecodeString("ab1d9d1d54034bb8c10e1a0700f82d85121ffc0348e85e05e779ec2eeeae1420")
	require.NoError(t, err)
	root := [32]byte(rootBytes)
	require.NoError(t, VRFVerify(root, 0x2AAAAAAB, proof))
	require.Error(t, VRFVerify(root, 0x2AAAAAAA, proof))
}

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

	t.Run("trailing byte", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims, append(proof, 0)))
	})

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

	overSize := make([]byte, 1048576+1)
	err = AggregateVerify(claims, overSize)
	require.ErrorContains(t, err, "aggregate proof length")

	t.Run("no claims and empty proof", func(t *testing.T) {
		require.NoError(t, AggregateVerify(nil, nil))
		require.NoError(t, AggregateVerify([]Claim{}, []byte{}))
	})
	t.Run("no claims and a proof", func(t *testing.T) {
		require.Error(t, AggregateVerify(nil, proof))
	})
	t.Run("claims and empty proof", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims, nil))
	})
}
