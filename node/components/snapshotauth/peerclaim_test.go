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

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

var (
	claimMinted = time.Unix(1764500000, 0).UTC()
	claimLater  = time.Unix(1764600000, 0).UTC()
)

func claimLog(t *testing.T, seed []byte, hosts ...[]byte) ([]map[string]any, string) {
	t.Helper()
	ring := scid.SeedKeyring{Seed: seed}
	a0, err := ring.At(t.Context(), 0)
	require.NoError(t, err)
	a1, err := ring.At(t.Context(), 1)
	require.NoError(t, err)

	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{a0.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(a1.PublicKey())},
		NodeKeys:      hosts,
		Time:          claimMinted,
	})
	require.NoError(t, err)
	return []map[string]any{g.Doc}, g.SCID
}

func hostKey(t *testing.T) []byte {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return crypto.CompressPubkey(&k.PublicKey)
}

func TestVerifyPeerClaim_BoundPeerIsTheIdentity(t *testing.T) {
	host := hostKey(t)
	log, id := claimLog(t, seedOf(0x11), host)

	state, err := VerifyPeerClaim(log, id, host, claimLater)
	require.NoError(t, err)
	require.Equal(t, id, state.SCID)
}

func TestVerifyPeerClaim_LogForAnotherIdentityIsRefused(t *testing.T) {
	host := hostKey(t)
	log, _ := claimLog(t, seedOf(0x11), host)
	_, other := claimLog(t, seedOf(0x22), host)

	_, err := VerifyPeerClaim(log, other, host, claimLater)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not identify")
}

func TestVerifyPeerClaim_UnboundPeerIsRefused(t *testing.T) {
	log, id := claimLog(t, seedOf(0x11), hostKey(t))

	_, err := VerifyPeerClaim(log, id, hostKey(t), claimLater)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not bind")
}

// The two slots are separate on purpose: a key that may rewrite the
// identity does not thereby get to claim to be one of its peers.
func TestVerifyPeerClaim_AnAuthorityIsNotABinding(t *testing.T) {
	ring := scid.SeedKeyring{Seed: seedOf(0x11)}
	a0, err := ring.At(t.Context(), 0)
	require.NoError(t, err)

	log, id := claimLog(t, seedOf(0x11), hostKey(t))

	_, err = VerifyPeerClaim(log, id, a0.PublicKey(), claimLater)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not bind")
}

// A host dropped from the binding stops being the identity now, but what
// it served while bound is still served by that identity.
func TestVerifyPeerClaim_AsksAtTheMomentGiven(t *testing.T) {
	ring := scid.SeedKeyring{Seed: seedOf(0x11)}
	a1, err := ring.At(t.Context(), 1)
	require.NoError(t, err)
	a2, err := ring.At(t.Context(), 2)
	require.NoError(t, err)

	leaving, staying := hostKey(t), hostKey(t)
	log, id := claimLog(t, seedOf(0x11), leaving, staying)

	dropped, err := scid.AppendEntry(t.Context(), log[0], scid.EntryParams{
		UpdateKeys:    [][]byte{a1.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(a2.PublicKey())},
		NodeKeys:      [][]byte{staying},
		Time:          claimLater,
	}, a1)
	require.NoError(t, err)
	log = append(log, dropped)

	_, err = VerifyPeerClaim(log, id, leaving, claimLater.Add(time.Hour))
	require.Error(t, err, "removal takes effect at once")

	_, err = VerifyPeerClaim(log, id, leaving, claimMinted.Add(time.Minute))
	require.NoError(t, err, "it was bound when it served")
}

func TestVerifyPeerClaim_RefusesAnUnverifiableLog(t *testing.T) {
	log, id := claimLog(t, seedOf(0x11), hostKey(t))
	log[0]["versionId"] = "tampered"

	_, err := VerifyPeerClaim(log, id, hostKey(t), claimLater)
	require.Error(t, err)
}
