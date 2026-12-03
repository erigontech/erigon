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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func suiteSigner(t *testing.T, suite *scid.Suite, seedByte byte) scid.Signer {
	t.Helper()
	seed := make([]byte, scid.MinSeedLen)
	for i := range seed {
		seed[i] = seedByte
	}
	signer, err := scid.AuthoritySignerAt(seed, 0, suite)
	require.NoError(t, err)
	return signer
}

func TestSeal_MLDSADelegationVerifies(t *testing.T) {
	signer := suiteSigner(t, scid.MLDSA44, 9)
	raw, err := Seal(context.Background(), sampleDelegation(), signer)
	require.NoError(t, err)

	got, err := Verify(raw, [][]byte{signer.PublicKey()}, issuedAt)
	require.NoError(t, err)
	assert.Equal(t, sampleDelegation().Command, got.Command)
}

// The varsig header declares the algorithm from inside the signed body. An
// envelope sealed by one suite must not verify against the other's key, which
// is the swap the header exists to prevent.
func TestVerify_RefusesAKeyOfAnotherSuite(t *testing.T) {
	ml := suiteSigner(t, scid.MLDSA44, 10)
	ec := suiteSigner(t, scid.Secp256k1, 10)

	mlRaw, err := Seal(context.Background(), sampleDelegation(), ml)
	require.NoError(t, err)
	_, err = Verify(mlRaw, [][]byte{ec.PublicKey()}, issuedAt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no authority holds")

	ecRaw, err := Seal(context.Background(), sampleDelegation(), ec)
	require.NoError(t, err)
	_, err = Verify(ecRaw, [][]byte{ml.PublicKey()}, issuedAt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no authority holds")
}

// A node holding both kinds of authority key verifies either envelope, which
// is what makes a staged rollout possible.
func TestVerify_MixedAuthoritySetAcceptsEitherSuite(t *testing.T) {
	ml := suiteSigner(t, scid.MLDSA44, 11)
	ec := suiteSigner(t, scid.Secp256k1, 11)
	both := [][]byte{ec.PublicKey(), ml.PublicKey()}

	for _, signer := range []scid.Signer{ml, ec} {
		raw, err := Seal(context.Background(), sampleDelegation(), signer)
		require.NoError(t, err)
		_, err = Verify(raw, both, issuedAt)
		require.NoError(t, err)
	}
}

// The hybrid is the suite a staged rollout actually signs with: a delegation
// sealed by it verifies through the ordinary envelope path, with no second
// envelope shape and no second signature field.
func TestSeal_HybridDelegationVerifies(t *testing.T) {
	signer := suiteSigner(t, scid.Hybrid, 13)
	raw, err := Seal(context.Background(), sampleDelegation(), signer)
	require.NoError(t, err)

	got, err := Verify(raw, [][]byte{signer.PublicKey()}, issuedAt)
	require.NoError(t, err)
	assert.Equal(t, sampleDelegation().Command, got.Command)
}

// A hybrid envelope must not verify against either half alone, or the
// classical key would still be sufficient authority.
func TestVerify_HybridIsNotSatisfiedByEitherHalfAlone(t *testing.T) {
	hybrid := suiteSigner(t, scid.Hybrid, 14)
	raw, err := Seal(context.Background(), sampleDelegation(), hybrid)
	require.NoError(t, err)

	half := hybrid.PublicKey()[:scid.Secp256k1.PublicKeySize()]
	_, err = Verify(raw, [][]byte{half}, issuedAt)
	require.Error(t, err)

	other := hybrid.PublicKey()[scid.Secp256k1.PublicKeySize():]
	_, err = Verify(raw, [][]byte{other}, issuedAt)
	require.Error(t, err)
}

// An ML-DSA envelope is an order of magnitude bigger, which is the cost that
// makes CID addressing necessary rather than optional.
func TestSeal_MLDSAEnvelopeSize(t *testing.T) {
	for _, tc := range []struct {
		suite *scid.Suite
		seed  byte
	}{{scid.Secp256k1, 12}, {scid.MLDSA44, 12}, {scid.Hybrid, 12}} {
		raw, err := Seal(context.Background(), sampleDelegation(), suiteSigner(t, tc.suite, tc.seed))
		require.NoError(t, err)
		t.Logf("%s envelope: %d bytes", tc.suite.Name(), len(raw))
	}
}
