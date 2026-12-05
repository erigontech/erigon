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
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newHybridSigner(t *testing.T, seedByte byte) Signer {
	t.Helper()
	s, err := AuthoritySignerAt(mldsaSeed(seedByte), 0, Hybrid)
	require.NoError(t, err)
	return s
}

func TestHybrid_SignAndVerify(t *testing.T) {
	signer := newHybridSigner(t, 20)
	assert.Len(t, signer.PublicKey(), Secp256k1.PublicKeySize()+MLDSA44.PublicKeySize())

	digest := sha256.Sum256([]byte("body"))
	sig, err := signer.Sign(context.Background(), digest[:])
	require.NoError(t, err)
	assert.Len(t, sig, Secp256k1.SignatureSize()+MLDSA44.SignatureSize())

	assert.True(t, VerifyDigest(signer.PublicKey(), digest[:], sig))
}

// Both halves are required. A break in either algorithm, or either
// implementation, must not be enough on its own.
func TestHybrid_RequiresBothHalves(t *testing.T) {
	signer := newHybridSigner(t, 21)
	digest := sha256.Sum256([]byte("body"))
	sig, err := signer.Sign(context.Background(), digest[:])
	require.NoError(t, err)

	classical := func() []byte { b := append([]byte(nil), sig...); b[0] ^= 0xff; return b }
	postQuantum := func() []byte {
		b := append([]byte(nil), sig...)
		b[Secp256k1.SignatureSize()] ^= 0xff
		return b
	}

	assert.False(t, VerifyDigest(signer.PublicKey(), digest[:], classical()),
		"a forged classical half must not pass on the strength of the post-quantum one")
	assert.False(t, VerifyDigest(signer.PublicKey(), digest[:], postQuantum()),
		"a forged post-quantum half must not pass on the strength of the classical one")
}

// The halves are the keys each component suite derives from the same seed, so
// a hybrid identity's classical half is the key it already had.
func TestHybrid_HalvesAreTheComponentSuiteKeys(t *testing.T) {
	seed := mldsaSeed(22)
	hybrid, err := AuthoritySignerAt(seed, 3, Hybrid)
	require.NoError(t, err)
	ec, err := AuthoritySignerAt(seed, 3, Secp256k1)
	require.NoError(t, err)
	ml, err := AuthoritySignerAt(seed, 3, MLDSA44)
	require.NoError(t, err)

	assert.Equal(t, ec.PublicKey(), hybrid.PublicKey()[:Secp256k1.PublicKeySize()])
	assert.Equal(t, ml.PublicKey(), hybrid.PublicKey()[Secp256k1.PublicKeySize():])
}

func TestHybrid_IsDistinguishableFromItsComponents(t *testing.T) {
	for _, other := range []*Suite{Secp256k1, MLDSA44} {
		assert.NotEqual(t, other.PublicKeySize(), Hybrid.PublicKeySize())
	}
	s, err := SuiteForKey(make([]byte, Hybrid.PublicKeySize()))
	require.NoError(t, err)
	assert.Same(t, Hybrid, s)
}

func TestHybrid_VarsigHeaderIsPinned(t *testing.T) {
	// Varsig v1 with a provisional composite discriminant: 0x300001, from
	// multicodec's private-use range, which is never assigned meaning. One
	// algorithm segment, because one code stands for the pair.
	assert.Equal(t, []byte{0x34, 0x01, 0x81, 0x80, 0xc0, 0x01, 0x12, 0x71}, Hybrid.VarsigHeader())
	s, err := SuiteForHeader(Hybrid.VarsigHeader())
	require.NoError(t, err)
	assert.Same(t, Hybrid, s)
}

// Neither half contributes a recovery byte to the concatenation, because the
// classical half is trimmed before it is joined.
func TestHybrid_HasNoRecoveryByte(t *testing.T) {
	_, ok := Hybrid.SignatureDroppingRecoveryByte(make([]byte, Hybrid.SignatureSize()+1))
	assert.False(t, ok)
	_, ok = Hybrid.SignatureDroppingRecoveryByte(make([]byte, Hybrid.SignatureSize()))
	assert.True(t, ok)
}

// The hybrid's discriminant is provisional, so what has to hold is not the
// number but where it comes from: multicodec's private-use range, which the
// specification will never assign meaning to. A number picked outside it could
// one day mean something else to someone else.
func TestHybrid_ProvisionalDiscriminantCannotCollide(t *testing.T) {
	const (
		privateUseFirst = 0x300000
		privateUseLast  = 0x3fffff
	)
	header := Hybrid.VarsigHeader()
	require.Equal(t, byte(0x34), header[0], "varsig sigil")
	require.Equal(t, byte(0x01), header[1], "varsig version 1")

	algorithm, read := binary.Uvarint(header[2:])
	require.Positive(t, read, "the algorithm field must be a varint")
	assert.GreaterOrEqual(t, algorithm, uint64(privateUseFirst))
	assert.LessOrEqual(t, algorithm, uint64(privateUseLast))

	// What follows the algorithm is the hash and the payload encoding, as for
	// every other suite.
	assert.Equal(t, []byte{0x12, 0x71}, header[2+read:])
}
