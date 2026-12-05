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

package scid

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mldsaSeed(b byte) []byte {
	seed := make([]byte, MinSeedLen)
	for i := range seed {
		seed[i] = b
	}
	return seed
}

func TestMLDSA44_SignAndVerify(t *testing.T) {
	signer, err := AuthoritySignerAt(mldsaSeed(1), 0, MLDSA44)
	require.NoError(t, err)
	require.Len(t, signer.PublicKey(), MLDSA44.PublicKeySize())

	digest := sha256.Sum256([]byte("body"))
	sig, err := signer.Sign(context.Background(), digest[:])
	require.NoError(t, err)
	require.Len(t, sig, MLDSA44.SignatureSize())

	assert.True(t, VerifyDigest(signer.PublicKey(), digest[:], sig))
	other := sha256.Sum256([]byte("different body"))
	assert.False(t, VerifyDigest(signer.PublicKey(), other[:], sig))
}

// A generation must be reproducible from the seed alone: pre-rotation commits
// to the next key before it is used, possibly on a rebuilt host.
func TestMLDSA44_GenerationsAreDerivedFromTheSeed(t *testing.T) {
	a, err := AuthoritySignerAt(mldsaSeed(2), 7, MLDSA44)
	require.NoError(t, err)
	b, err := AuthoritySignerAt(mldsaSeed(2), 7, MLDSA44)
	require.NoError(t, err)
	assert.Equal(t, a.PublicKey(), b.PublicKey())

	next, err := AuthoritySignerAt(mldsaSeed(2), 8, MLDSA44)
	require.NoError(t, err)
	assert.NotEqual(t, a.PublicKey(), next.PublicKey())
}

// The two suites must stay distinguishable by key length, because a key
// travels through the log as bare hex with nothing naming its algorithm.
func TestSuites_AreDistinguishableByKeyLength(t *testing.T) {
	assert.NotEqual(t, Secp256k1.PublicKeySize(), MLDSA44.PublicKeySize())

	s, err := SuiteForKey(make([]byte, MLDSA44.PublicKeySize()))
	require.NoError(t, err)
	assert.Same(t, MLDSA44, s)

	s, err = SuiteForKey(make([]byte, Secp256k1.PublicKeySize()))
	require.NoError(t, err)
	assert.Same(t, Secp256k1, s)
}

// A signature of one suite's length must not verify against the other's key.
func TestSuites_DoNotAcceptEachOthersSignatures(t *testing.T) {
	ml, err := AuthoritySignerAt(mldsaSeed(3), 0, MLDSA44)
	require.NoError(t, err)
	ec, err := AuthoritySignerAt(mldsaSeed(3), 0, Secp256k1)
	require.NoError(t, err)

	digest := sha256.Sum256([]byte("body"))
	mlSig, err := ml.Sign(context.Background(), digest[:])
	require.NoError(t, err)
	ecSig, err := ec.Sign(context.Background(), digest[:])
	require.NoError(t, err)

	assert.False(t, VerifyDigest(ec.PublicKey(), digest[:], mlSig))
	assert.False(t, VerifyDigest(ml.PublicKey(), digest[:], ecSig))
}

// The header travels inside the signed body, so its bytes are wire. Changing
// them has to be a deliberate break, not a side effect.
func TestMLDSA44_VarsigHeaderIsPinned(t *testing.T) {
	// Varsig v1: sigil, version, the ML-DSA-44 discriminant 0x1210 as a
	// varint, SHA2-256, DAG-CBOR. One algorithm segment, because ML-DSA-44
	// has no sub-code to put in a second.
	assert.Equal(t, []byte{0x34, 0x01, 0x90, 0x24, 0x12, 0x71}, MLDSA44.VarsigHeader())
	s, err := SuiteForHeader(MLDSA44.VarsigHeader())
	require.NoError(t, err)
	assert.Same(t, MLDSA44, s)
}

// ML-DSA signing appends nothing, so there is no recovery byte to tolerate and
// a longer signature is a longer signature.
func TestMLDSA44_HasNoRecoveryByte(t *testing.T) {
	sig := make([]byte, MLDSA44.SignatureSize()+1)
	_, ok := MLDSA44.SignatureDroppingRecoveryByte(sig)
	assert.False(t, ok)

	exact := make([]byte, MLDSA44.SignatureSize())
	trimmed, ok := MLDSA44.SignatureDroppingRecoveryByte(exact)
	require.True(t, ok)
	assert.True(t, bytes.Equal(exact, trimmed))
}
