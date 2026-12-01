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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

var (
	beforeRotation = time.Unix(1700000500, 0).UTC()
	rotatedAt      = time.Unix(1700001000, 0).UTC()
	afterRotation  = time.Unix(1700002000, 0).UTC()
)

func sealedBy(t *testing.T, issuerDID string, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	raw, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   issuerDID,
		Audience: issuerDID,
		Subject:  issuerDID,
		Command:  "/snapshot/advertise",
		Nonce:    []byte{0x07},
	}, scid.LocalSigner(key))
	require.NoError(t, err)
	return raw
}

func logOf(entries ...map[string]any) LogResolver {
	return func(string) ([]map[string]any, error) { return entries, nil }
}

func TestVerifyDelegation_AcceptsTheIssuersAuthorityAtThatMoment(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw := sealedBy(t, g.DID, cur)

	d, err := VerifyDelegation(raw, beforeRotation, logOf(g.Doc))
	require.NoError(t, err)
	require.Equal(t, g.DID, d.Issuer)
	require.Equal(t, "/snapshot/advertise", d.Command)
}

// A rotation revokes: the key that signed this is no longer the identity, so
// asking about a moment after the rotation has to refuse.
func TestVerifyDelegation_RefusesAKeyRotatedOutBeforeThatMoment(t *testing.T) {
	g, cur, next := mintLog(t)
	raw := sealedBy(t, g.DID, cur)
	rotated := rotate(t, g, next)

	_, err := VerifyDelegation(raw, afterRotation, logOf(g.Doc, rotated))
	require.Error(t, err)
}

// The same delegation still verifies at the moment it was issued. That is what
// stops a rotation voiding everything the identity signed before it.
func TestVerifyDelegation_StillAcceptsItAtTheMomentItWasIssued(t *testing.T) {
	g, cur, next := mintLog(t)
	raw := sealedBy(t, g.DID, cur)
	rotated := rotate(t, g, next)

	_, err := VerifyDelegation(raw, beforeRotation, logOf(g.Doc, rotated))
	require.NoError(t, err)
}

// A resolver answering with some other identity's log would otherwise let its
// authorities speak for this issuer.
func TestVerifyDelegation_RefusesALogThatIsNotTheIssuer(t *testing.T) {
	g, cur, _ := mintLog(t)
	other, _, _ := mintLog(t)
	raw := sealedBy(t, g.DID, cur)

	_, err := VerifyDelegation(raw, beforeRotation, logOf(other.Doc))
	require.ErrorContains(t, err, other.SCID)
}

func TestVerifyDelegation_RefusesAnIssuerThatIsNotAnIdentity(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw := sealedBy(t, g.DID, cur)

	badIssuer, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK",
		Audience: g.DID,
		Subject:  g.DID,
		Command:  "/snapshot/advertise",
	}, scid.LocalSigner(cur))
	require.NoError(t, err)
	require.NotNil(t, raw)

	_, err = VerifyDelegation(badIssuer, beforeRotation, logOf(g.Doc))
	require.Error(t, err)
}

func TestVerifyDelegation_NeedsAResolver(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw := sealedBy(t, g.DID, cur)

	_, err := VerifyDelegation(raw, beforeRotation, nil)
	require.ErrorContains(t, err, "resolver")
}

func rotate(t *testing.T, g *scid.Genesis, next *ecdsa.PrivateKey) map[string]any {
	t.Helper()
	third, err := crypto.GenerateKey()
	require.NoError(t, err)
	entry, err := scid.AppendEntry(t.Context(), g.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&next.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&third.PublicKey))},
		Time:          rotatedAt,
	}, scid.LocalSigner(next))
	require.NoError(t, err)
	return entry
}
