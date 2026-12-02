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

func forkRoots(t *testing.T, g *scid.Genesis) []ResolvedRoot {
	t.Helper()
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, logOf(g.Doc))
	require.NoError(t, err)
	return resolved
}

// A transition is authorised by the same thing that authorises publishing:
// an identity the node already trusts, saying so in a bundle that carries
// whatever is needed to check it.
func TestForkTransition_RootIssuedIsAccepted(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
		"hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.NoError(t, VerifyForkTransition(raw, "hoodi-fork", forkRoots(t, g), mintedAt))
}

// The command names the chain, so a grant minted for one fork cannot move a
// node onto another.
func TestForkTransition_IsBoundToItsChain(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
		"hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyForkTransition(raw, "other-fork", forkRoots(t, g), mintedAt))
}

// A chain name carrying a separator would widen the command past the chain it
// names, so it is refused where it is written.
func TestForkTransition_RefusesASeparatorInTheChainName(t *testing.T) {
	g, cur, _ := mintLog(t)
	for _, bad := range []string{"a/b", "/x", "", "   "} {
		_, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
			bad, mintedAt.Add(time.Hour))
		require.Error(t, err, bad)
	}
}

// An identity the node does not trust cannot move it, however well formed its
// word is.
func TestForkTransition_RefusesAnotherRoot(t *testing.T) {
	g, _, _ := mintLog(t)
	stranger, strangerKey, _ := mintLog(t)

	raw, err := MintForkTransition(t.Context(), []map[string]any{stranger.Doc},
		scid.LocalSigner(strangerKey), "hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyForkTransition(raw, "hoodi-fork", forkRoots(t, g), mintedAt))
}

func TestForkTransition_RefusesAnExpiredGrant(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
		"hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyForkTransition(raw, "hoodi-fork", forkRoots(t, g), mintedAt.Add(2*time.Hour)))
}

// Nothing to check it against is a refusal, never a pass: a node with no
// trust root has no fork-transition surface at all.
func TestForkTransition_RefusesWithNoRoots(t *testing.T) {
	g, cur, _ := mintLog(t)
	raw, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
		"hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.Error(t, VerifyForkTransition(raw, "hoodi-fork", nil, mintedAt))
}

// A root kept cold works here too: the bundle carries the root's log, so the
// node needs only the anchor.
func TestForkTransition_WorksAgainstAColdRoot(t *testing.T) {
	g, cur, _ := mintLog(t)
	anchor, err := AnchorSpelling([]map[string]any{g.Doc})
	require.NoError(t, err)
	roots, err := ParseTrustRoots(anchor)
	require.NoError(t, err)
	cold, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)
	require.Nil(t, cold[0].State)

	raw, err := MintForkTransition(t.Context(), []map[string]any{g.Doc}, scid.LocalSigner(cur),
		"hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	require.NoError(t, VerifyForkTransition(raw, "hoodi-fork", cold, mintedAt))
}

// Configuring a bare key as a trust root has always meant the identity that
// key amounts to, so an operator holding the key can still issue under it
// without first minting an identity they would then have to keep.
func TestForkTransition_FrozenKeyRootStillIssues(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	rootLog, signer, err := FrozenRoot(key)
	require.NoError(t, err)
	raw, err := MintForkTransition(t.Context(), rootLog, signer, "hoodi-fork", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	root, err := TrustRootForKey(crypto.CompressPubkey(&key.PublicKey))
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots([]TrustRoot{root}, nil)
	require.NoError(t, err)

	require.NoError(t, VerifyForkTransition(raw, "hoodi-fork", resolved, mintedAt))
}
