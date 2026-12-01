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
	"crypto/ecdsa"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// A revocation names its target by CID and nothing else, so the same sealed
// delegation has to render the same CID every time.
func TestCID_IsTheSameForTheSameEnvelope(t *testing.T) {
	key, _ := keyPair(t)
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	a, err := CID(raw)
	require.NoError(t, err)
	b, err := CID(raw)
	require.NoError(t, err)
	require.Equal(t, a, b)
	require.True(t, strings.HasPrefix(a, "b"), "CIDv1 base32: %s", a)
}

func TestCID_DiffersWhenTheGrantDiffers(t *testing.T) {
	key, _ := keyPair(t)
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)
	a, err := CID(raw)
	require.NoError(t, err)

	d := sampleDelegation()
	d.Command = "/snapshot/publish"
	other, err := Seal(t.Context(), d, scid.LocalSigner(key))
	require.NoError(t, err)
	b, err := CID(other)
	require.NoError(t, err)

	require.NotEqual(t, a, b)
}

func TestRevocation_RoundTrips(t *testing.T) {
	key, pub := keyPair(t)
	target := sealedCID(t, key)

	raw, err := SealRevocation(t.Context(), &Revocation{
		Issuer:  granterDID,
		Subject: granterDID,
		Revoke:  target,
	}, scid.LocalSigner(key))
	require.NoError(t, err)

	r, err := VerifyRevocation(raw, [][]byte{pub})
	require.NoError(t, err)
	require.Equal(t, target, r.Revoke)
	require.Equal(t, granterDID, r.Issuer)
	require.Equal(t, RevokeCommand, r.Command)
}

func TestVerifyRevocation_RefusesAKeyTheAuthoritySetDoesNotName(t *testing.T) {
	key, _ := keyPair(t)
	_, strangerPub := keyPair(t)
	target := sealedCID(t, key)

	raw, err := SealRevocation(t.Context(), &Revocation{
		Issuer: granterDID, Subject: granterDID, Revoke: target,
	}, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyRevocation(raw, [][]byte{strangerPub})
	require.Error(t, err)
}

// A revocation carries no time bounds, so nothing stops one being replayed —
// it names a CID and is idempotent. What it must not do is be mistaken for a
// delegation, which is what the command and the envelope tag are for.
func TestVerifyRevocation_RefusesADelegationEnvelope(t *testing.T) {
	key, pub := keyPair(t)
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyRevocation(raw, [][]byte{pub})
	require.Error(t, err)
}

func TestVerifyDelegation_RefusesARevocationEnvelope(t *testing.T) {
	key, pub := keyPair(t)
	target := sealedCID(t, key)
	raw, err := SealRevocation(t.Context(), &Revocation{
		Issuer: granterDID, Subject: granterDID, Revoke: target,
	}, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = Verify(raw, [][]byte{pub}, issuedAt)
	require.Error(t, err)
}

func TestRevocation_RequiresATarget(t *testing.T) {
	key, _ := keyPair(t)
	_, err := SealRevocation(t.Context(), &Revocation{
		Issuer: granterDID, Subject: granterDID,
	}, scid.LocalSigner(key))
	require.Error(t, err)
}

// One revocation, one encoding — a re-ordered body would be a second set of
// bytes naming the same withdrawal, and the store keys on what it was told.
func TestVerifyRevocation_RefusesANonCanonicalEnvelope(t *testing.T) {
	key, pub := keyPair(t)
	raw, err := SealRevocation(t.Context(), &Revocation{
		Issuer: granterDID, Subject: granterDID, Revoke: sealedCID(t, key),
	}, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyRevocation(raw, [][]byte{pub})
	require.NoError(t, err)

	_, err = VerifyRevocation(withReorderedBody(t, raw, InvocationTag), [][]byte{pub})
	require.Error(t, err)
}

func sealedCID(t *testing.T, key *ecdsa.PrivateKey) string {
	t.Helper()
	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)
	id, err := CID(raw)
	require.NoError(t, err)
	return id
}
