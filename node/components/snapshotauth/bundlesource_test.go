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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func selfIdentity(t *testing.T) (*NodeIdentity, scid.Signer) {
	t.Helper()
	g, cur, _ := mintLog(t)
	return &NodeIdentity{SCID: g.SCID, DID: g.DID, Log: []map[string]any{g.Doc}}, scid.LocalSigner(cur)
}

// A node with no operator behind it publishes a bundle that vouches for
// itself: enough to advertise, and by construction never enough for anyone
// else to trust.
func TestBundleSource_MintsASelfBundle(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}

	raw, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)

	b, err := ParseBundle(raw)
	require.NoError(t, err)
	resolve, err := b.Resolver(nil)
	require.NoError(t, err)

	accepted, err := AcceptBundle(b.Delegations, []string{id.DID}, id.DID, CommandAdvertise, mintedAt, resolve, nil)
	require.NoError(t, err)
	require.Equal(t, id.DID, accepted.Voter)
}

// The bundle travels with the logs its own chain is checked against, so a
// verifier that has never heard of this identity can still decide.
func TestBundleSource_CarriesItsOwnLog(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}

	raw, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)
	b, err := ParseBundle(raw)
	require.NoError(t, err)

	resolve, err := CarriedLogs(b.Logs)
	require.NoError(t, err)
	entries, err := resolve(id.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

// The sidecar is named by the hash of these bytes, so a live grant has to
// render identically every time it is asked for — re-minting would publish a
// new generation that says nothing new.
func TestBundleSource_IsStableWhileTheGrantIsLive(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}

	first, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)
	second, err := src.Bundle(t.Context(), mintedAt.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, first, second)
}

// A grant is reissued rather than revoked, so the source renews itself well
// before the one it holds runs out.
func TestBundleSource_RenewsBeforeItExpires(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}

	first, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)

	later := mintedAt.Add(50 * time.Minute)
	second, err := src.Bundle(t.Context(), later)
	require.NoError(t, err)
	require.NotEqual(t, first, second)

	b, err := ParseBundle(second)
	require.NoError(t, err)
	resolve, err := b.Resolver(nil)
	require.NoError(t, err)
	_, err = AcceptBundle(b.Delegations, []string{id.DID}, id.DID, CommandAdvertise, later, resolve, nil)
	require.NoError(t, err)
}

// An operator-issued bundle is used as it stands — the node cannot mint the
// authority someone else granted it.
func TestBundleSource_PrefersTheConfiguredBundle(t *testing.T) {
	id, signer := selfIdentity(t)
	issued, err := (&BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}).
		Bundle(t.Context(), mintedAt)
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "snapshot.ucan")
	require.NoError(t, os.WriteFile(path, issued, 0o600))

	src := &BundleSource{Path: path, Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}
	got, err := src.Bundle(t.Context(), mintedAt.Add(50*time.Minute))
	require.NoError(t, err)
	require.Equal(t, issued, got, "a granted bundle is never re-minted locally")
}

// A configured path that holds something else is a misconfiguration, not a
// reason to fall back to a credential nobody granted.
func TestBundleSource_RefusesAConfiguredFileThatIsNotABundle(t *testing.T) {
	id, signer := selfIdentity(t)
	path := filepath.Join(t.TempDir(), "snapshot.ucan")
	require.NoError(t, os.WriteFile(path, []byte("not a bundle"), 0o600))

	src := &BundleSource{Path: path, Identity: id, Signer: signer, Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}}}
	_, err := src.Bundle(t.Context(), mintedAt)
	require.Error(t, err)
}

// Grants are siblings in one bundle: a consumer's chain walk keeps whichever
// covers the command it asks about.
func TestBundleSource_CarriesEveryGrant(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{
		{Command: CommandAdvertise, Validity: time.Hour},
		{Command: "/activate/map", Validity: 10 * time.Minute},
	}}

	raw, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)
	b, err := ParseBundle(raw)
	require.NoError(t, err)
	resolve, err := b.Resolver(nil)
	require.NoError(t, err)
	for _, command := range []string{CommandAdvertise, "/activate/map"} {
		_, err := AcceptBundle(b.Delegations, []string{id.DID}, id.DID, command, mintedAt, resolve, nil)
		require.NoError(t, err, command)
	}
}

// The bundle is renewed whole, so the shortest grant sets the pace.
func TestBundleSource_RenewsAtHalfTheShortestGrant(t *testing.T) {
	id, signer := selfIdentity(t)
	src := &BundleSource{Identity: id, Signer: signer, Grants: []GrantSpec{
		{Command: CommandAdvertise, Validity: time.Hour},
		{Command: "/activate/map", Validity: 10 * time.Minute},
	}}

	first, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)
	same, err := src.Bundle(t.Context(), mintedAt.Add(4*time.Minute))
	require.NoError(t, err)
	require.Equal(t, first, same)
	renewed, err := src.Bundle(t.Context(), mintedAt.Add(6*time.Minute))
	require.NoError(t, err)
	require.NotEqual(t, first, renewed)
}
