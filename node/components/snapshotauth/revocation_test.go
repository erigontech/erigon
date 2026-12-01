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

package snapshotauth

import (
	"crypto/ecdsa"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

func revocationOf(t *testing.T, issuerDID, target string, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	raw, err := ucan.SealRevocation(t.Context(), &ucan.Revocation{
		Issuer:  issuerDID,
		Subject: issuerDID,
		Revoke:  target,
	}, scid.LocalSigner(key))
	require.NoError(t, err)
	return raw
}

func TestAcceptRevocation_WithdrawsTheDelegationItNames(t *testing.T) {
	g, cur, _ := mintLog(t)
	delegation := sealedBy(t, g.DID, cur)
	target, err := ucan.CID(delegation)
	require.NoError(t, err)

	store := NewRevocationStore()
	_, err = VerifyDelegation(delegation, beforeRotation, logOf(g.Doc))
	require.NoError(t, err, "live before the revocation")

	require.NoError(t, store.Accept(revocationOf(t, g.DID, target, cur), beforeRotation, logOf(g.Doc)))

	_, err = VerifyDelegationUnrevoked(delegation, beforeRotation, logOf(g.Doc), store)
	require.ErrorContains(t, err, "revoked")
}

// A revocation is an act, so the key behind it has to be the identity now.
// A rotated-out key that could still revoke turns a stolen key into a way of
// withdrawing live delegations.
func TestAcceptRevocation_RefusesARotatedOutKey(t *testing.T) {
	g, cur, next := mintLog(t)
	delegation := sealedBy(t, g.DID, cur)
	target, err := ucan.CID(delegation)
	require.NoError(t, err)
	rotated := rotate(t, g, next)

	store := NewRevocationStore()
	err = store.Accept(revocationOf(t, g.DID, target, cur), afterRotation, logOf(g.Doc, rotated))
	require.Error(t, err)

	_, err = VerifyDelegationUnrevoked(delegation, beforeRotation, logOf(g.Doc, rotated), store)
	require.NoError(t, err, "a refused revocation must not withdraw anything")
}

// Only an issuer of the delegation may withdraw it. Another identity's
// authority over its own log says nothing about this grant.
func TestAcceptRevocation_RefusesAnIssuerThatIsNotTheDelegations(t *testing.T) {
	g, cur, _ := mintLog(t)
	other, otherKey, _ := mintLog(t)
	delegation := sealedBy(t, g.DID, cur)
	target, err := ucan.CID(delegation)
	require.NoError(t, err)

	store := NewRevocationStore()
	require.NoError(t, store.Accept(revocationOf(t, other.DID, target, otherKey), beforeRotation, logOf(other.Doc)))

	_, err = VerifyDelegationUnrevoked(delegation, beforeRotation, logOf(g.Doc), store)
	require.NoError(t, err, "a stranger's revocation must not withdraw this grant")
}

// Revocation is idempotent, and irreversible: accepting the same one twice
// changes nothing and there is no way back.
func TestAcceptRevocation_IsIdempotent(t *testing.T) {
	g, cur, _ := mintLog(t)
	delegation := sealedBy(t, g.DID, cur)
	target, err := ucan.CID(delegation)
	require.NoError(t, err)

	store := NewRevocationStore()
	raw := revocationOf(t, g.DID, target, cur)
	require.NoError(t, store.Accept(raw, beforeRotation, logOf(g.Doc)))
	require.NoError(t, store.Accept(raw, beforeRotation, logOf(g.Doc)))

	_, err = VerifyDelegationUnrevoked(delegation, beforeRotation, logOf(g.Doc), store)
	require.ErrorContains(t, err, "revoked")
}

// A node with no revocations behaves exactly as one that never had a store.
func TestVerifyDelegationUnrevoked_EmptyStoreWithholdsNothing(t *testing.T) {
	g, cur, _ := mintLog(t)
	delegation := sealedBy(t, g.DID, cur)

	_, err := VerifyDelegationUnrevoked(delegation, beforeRotation, logOf(g.Doc), NewRevocationStore())
	require.NoError(t, err)
}
