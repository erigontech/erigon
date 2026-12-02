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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// The transport says where the bytes came from; the attestation says what
// they are. Checking the second against the bytes in hand is what keeps the
// guarantee from resting on whichever transport delivered them.
func TestAttestation_BindsTheIdentityToTheseBytes(t *testing.T) {
	g, cur, _ := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")

	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest,
		mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.NoError(t, VerifyAttestation(raw, manifest, g.DID, mintedAt, logOf(g.Doc)))
}

// One byte different is a different manifest, whoever delivered it.
func TestAttestation_RefusesOtherBytes(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur),
		[]byte("the manifest"), mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyAttestation(raw, []byte("the manifesT"), g.DID, mintedAt, logOf(g.Doc)))
}

// An attestation is the publisher's own word about its own bytes, so one
// issued by anybody else says nothing about this peer.
func TestAttestation_RefusesAnotherIdentitysWord(t *testing.T) {
	g, cur, _ := mintLog(t)
	other, _, _ := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")

	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest,
		mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyAttestation(raw, manifest, other.DID, mintedAt, logsOf(g, other)))
}

// The key that signed it has to be one the identity named at the moment it is
// checked, exactly as a grant is.
func TestAttestation_RefusesARotatedOutKey(t *testing.T) {
	g, cur, next := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")

	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest,
		rotatedAt.Add(24*time.Hour))
	require.NoError(t, err)
	rotated := rotate(t, g, next)

	require.NoError(t, VerifyAttestation(raw, manifest, g.DID, mintedAt, logOf(g.Doc)))
	require.Error(t, VerifyAttestation(raw, manifest, g.DID, rotatedAt.Add(time.Hour),
		logOf(g.Doc, rotated)))
}

func TestAttestation_RefusesAnExpiredOne(t *testing.T) {
	g, cur, _ := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")
	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest,
		mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyAttestation(raw, manifest, g.DID, mintedAt.Add(2*time.Hour), logOf(g.Doc)))
}

// Re-attesting the same bytes has to render the same envelope, or the sidecar
// it is published as would change name on every republish.
func TestAttestation_IsStableForTheSameBytes(t *testing.T) {
	g, cur, _ := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")

	first, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest, mintedAt.Add(time.Hour))
	require.NoError(t, err)
	second, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest, mintedAt.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, first, second)
}

// Why a fork binds its validators in its genesis rather than adding them
// later: a membership change is a log entry, every log entry rotates the
// authority key, and an attestation signed by the retired key stops verifying
// the moment it does.
//
// The grant from the parent survives — the parent signed that — but
// everything the fleet had said about its own published bytes has to be said
// again. A fork that knows its validators at creation never pays this.
func TestAttestation_MembershipChangeVoidsOutstandingOnes(t *testing.T) {
	g, cur, next := mintLog(t)
	manifest := []byte("chain.v2 manifest bytes")

	raw, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(cur), manifest,
		rotatedAt.Add(30*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, VerifyAttestation(raw, manifest, g.DID, mintedAt, logOf(g.Doc)))

	rotated := rotate(t, g, next)
	err = VerifyAttestation(raw, manifest, g.DID, rotatedAt.Add(time.Hour),
		logOf(g.Doc, rotated))
	require.Error(t, err, "the key that said it is no longer the identity")

	// Saying it again under the new authority is what restores it.
	reminted, err := MintAttestation(t.Context(), g.DID, scid.LocalSigner(next), manifest,
		rotatedAt.Add(30*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, VerifyAttestation(reminted, manifest, g.DID, rotatedAt.Add(time.Hour),
		logOf(g.Doc, rotated)))
}
