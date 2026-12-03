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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// What an operator issues to a node is what that node publishes: a bundle a
// consumer can walk to the root, with the root's own log inside it so a cold
// root needs nobody online.
func TestIssueBundle_IsAcceptedUnderTheIssuingRoot(t *testing.T) {
	root, cur, _ := mintLog(t)
	node, _ := selfIdentity(t)

	raw, err := IssueBundle(t.Context(), []map[string]any{root.Doc}, scid.LocalSigner(cur),
		node.DID, []GrantSpec{{Command: CommandSnapshot, Validity: 24 * time.Hour}}, mintedAt)
	require.NoError(t, err)

	b, err := ParseBundle(raw)
	require.NoError(t, err)
	resolve, err := b.Resolver(nil)
	require.NoError(t, err)

	accepted, err := AcceptBundle(b.Delegations, []string{root.DID}, node.DID,
		CommandAdvertise, mintedAt, resolve, nil)
	require.NoError(t, err)
	require.Equal(t, root.DID, accepted.Root)
	require.Equal(t, node.DID, accepted.Voter)
}

// The anchor an operator must give consumers is derived from the same log the
// grant was issued under, so the two can never disagree.
func TestAnchorSpelling_NamesTheRootAndItsFloor(t *testing.T) {
	root, _, _ := mintLog(t)
	spelling, err := AnchorSpelling([]map[string]any{root.Doc})
	require.NoError(t, err)

	roots, err := ParseTrustRoots(spelling)
	require.NoError(t, err)
	require.Equal(t, root.SCID, roots[0].SCID)
	require.NotNil(t, roots[0].Floor)
	require.Equal(t, 1, roots[0].Floor.Depth)

	resolved, err := ResolveTrustRoots(roots, logOf(root.Doc))
	require.NoError(t, err)
	require.NotNil(t, resolved[0].State, "the floor the anchor names must match the log it came from")
}

// A key that is not the root's authority cannot issue under it, however well
// formed the request is.
func TestIssueBundle_RefusesAKeyTheRootDoesNotName(t *testing.T) {
	root, _, _ := mintLog(t)
	_, stranger, _ := mintLog(t)
	node, _ := selfIdentity(t)

	_, err := IssueBundle(t.Context(), []map[string]any{root.Doc}, scid.LocalSigner(stranger),
		node.DID, []GrantSpec{{Command: CommandSnapshot, Validity: time.Hour}}, mintedAt)
	require.Error(t, err)
}

func TestIssueBundle_RefusesAnAudienceThatIsNotAnIdentity(t *testing.T) {
	root, cur, _ := mintLog(t)
	_, err := IssueBundle(t.Context(), []map[string]any{root.Doc}, scid.LocalSigner(cur),
		"02aabbcc", []GrantSpec{{Command: CommandSnapshot, Validity: time.Hour}}, mintedAt)
	require.Error(t, err)
}

// A minted root is a usable one: it verifies, it names the seed's first
// generation as its authority, and a grant issued under it is accepted.
func TestMintRoot_IsUsableImmediately(t *testing.T) {
	seed := []byte("a-root-operator-keeps-this-secret-0123456789")
	rootLog, err := MintRoot(t.Context(), seed, "hoodi", common.HexToHash("0xbe1a"), mintedAt)
	require.NoError(t, err)

	state, err := scid.VerifyLog(rootLog)
	require.NoError(t, err)
	signer, err := AuthoritySignerFor(t.Context(), scid.SeedKeyring{Seed: seed}, state, len(rootLog), mintedAt)
	require.NoError(t, err)
	require.NotNil(t, signer, "the seed that minted it must still speak for it")

	node, _ := selfIdentity(t)
	raw, err := IssueBundle(t.Context(), rootLog, signer, node.DID, []GrantSpec{{Command: CommandSnapshot, Validity: time.Hour}}, mintedAt)
	require.NoError(t, err)

	anchor, err := AnchorSpelling(rootLog)
	require.NoError(t, err)
	roots, err := ParseTrustRoots(anchor)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)

	b, err := ParseBundle(raw)
	require.NoError(t, err)
	verifier := NewVerifier(resolved)
	resolve, err := b.Resolver(verifier.RootLogs())
	require.NoError(t, err)
	_, err = AcceptBundle(b.Delegations, verifier.RootDIDs(), node.DID, CommandAdvertise, mintedAt, resolve, nil)
	require.NoError(t, err)
}

func TestParseGrantSpecs(t *testing.T) {
	specs, err := ParseGrantSpecs([]string{"/snapshot", "/activate/map=24h"})
	require.NoError(t, err)
	require.Equal(t, []GrantSpec{
		{Command: "/snapshot", Validity: DefaultAuthorityValidity},
		{Command: "/activate/map", Validity: 24 * time.Hour},
	}, specs)

	for _, bad := range []string{"", "snapshot", "/activate/map=soon", "/activate/map=-1h"} {
		_, err := ParseGrantSpecs([]string{bad})
		require.Error(t, err, bad)
	}
}
