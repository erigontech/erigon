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

package ucan

import (
	"crypto/sha256"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// Varsig v1.0.1: prefix 0x34, version 0x01, ECDSA (0xec01) on secp256k1
// (0xe701) over SHA2-256 (0x12), DAG-CBOR payload (0x71).
var es256kDagCBOR = []byte{0x34, 0x01, 0xec, 0x01, 0xe7, 0x01, 0x12, 0x71}

func TestSeal_NamesItsAlgorithmAsVarsigV1Does(t *testing.T) {
	key, _ := keyPair(t)
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	var outer []cbor.RawMessage
	require.NoError(t, cbor.Unmarshal(raw, &outer))
	var body struct {
		H []byte `cbor:"h"`
	}
	require.NoError(t, cbor.Unmarshal(outer[1], &body))
	require.Equal(t, es256kDagCBOR, body.H)
}

func TestSeal_SignsAsRAndSWithoutARecoveryByte(t *testing.T) {
	key, _ := keyPair(t)
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	_, sig, err := Decode(raw)
	require.NoError(t, err)
	require.Len(t, sig, 64)
}

// A byte appended to the signature changes the envelope's CID while the
// signature still checks, so one grant would have two names.
func TestVerify_RefusesASignatureWithTrailingBytes(t *testing.T) {
	key, pub := keyPair(t)
	d := sampleDelegation()
	body, err := signingBytes(d, scid.Secp256k1)
	require.NoError(t, err)
	digest := sha256.Sum256(body)
	sig, err := crypto.Sign(digest[:], key)
	require.NoError(t, err)
	require.Len(t, sig, 65)

	raw, err := Encode(d, scid.Secp256k1, sig)
	require.NoError(t, err)
	_, err = Verify(raw, [][]byte{pub}, issuedAt)
	require.Error(t, err)

	raw, err = Encode(d, scid.Secp256k1, sig[:64])
	require.NoError(t, err)
	_, err = Verify(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)
}

func TestVerifyRevocation_RefusesASignatureWithTrailingBytes(t *testing.T) {
	key, pub := keyPair(t)
	r := &Revocation{Issuer: granterDID, Subject: granterDID, Command: RevokeCommand, Revoke: "bafyreigh2akiscaildc", Nonce: []byte{1}}
	body, err := revocationBody(r, scid.Secp256k1)
	require.NoError(t, err)
	digest := sha256.Sum256(body)
	sig, err := crypto.Sign(digest[:], key)
	require.NoError(t, err)

	raw, err := encodeEnvelope(body, sig)
	require.NoError(t, err)
	_, err = VerifyRevocation(raw, [][]byte{pub})
	require.Error(t, err)
}
