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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64))

package pq

import (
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
	require.NoError(t, XMSSVerify(publicKey[:], leaf, message, sig[:]))
}

func TestXMSSRejects(t *testing.T) {
	const leaf = 7
	message := [32]byte{42}
	publicKey, sig := signXMSS(t, message, leaf)
	otherKey := publicKey
	otherKey[0] ^= 1

	for _, tc := range []struct {
		name      string
		publicKey []byte
		leaf      uint64
		message   [32]byte
		signature []byte
	}{
		{"wrong message", publicKey[:], leaf, [32]byte{43}, sig[:]},
		{"wrong public key", otherKey[:], leaf, message, sig[:]},
		{"wrong leaf", publicKey[:], leaf + 1, message, sig[:]},
		{"leaf exceeds uint32", publicKey[:], 1<<32 + leaf, message, sig[:]},
		{"short public key", publicKey[1:], leaf, message, sig[:]},
		{"long public key", append(publicKey[:], 0), leaf, message, sig[:]},
		{"short signature", publicKey[:], leaf, message, sig[:len(sig)-1]},
		{"long signature", publicKey[:], leaf, message, append(sig[:], 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, XMSSVerify(tc.publicKey, tc.leaf, tc.message, tc.signature))
		})
	}
}
