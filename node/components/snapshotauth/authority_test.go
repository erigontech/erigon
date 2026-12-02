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

var mintedAt = time.Unix(1700000500, 0).UTC()

// A node with no operator behind it vouches for itself. That is enough to
// publish and, by construction, never enough to be trusted by anyone else:
// the chain starts and ends at the same identity, so it reaches no root.
func TestMintSelfAuthority_IsAChainOfOne(t *testing.T) {
	g, cur, _ := mintLog(t)

	raw, err := MintSelfAuthority(t.Context(), g.DID, scid.LocalSigner(cur), CommandAdvertise, mintedAt.Add(time.Hour))
	require.NoError(t, err)

	chain, err := VerifyChain(raw2bundle(raw), ChainClaim{
		Root: g.DID, Audience: g.DID, Command: CommandAdvertise, At: mintedAt,
	}, logOf(g.Doc), nil)
	require.NoError(t, err)
	require.Len(t, chain, 1)
	require.Equal(t, g.DID, chain[0].Issuer)
	require.Equal(t, g.DID, chain[0].Audience)
}

// It must not satisfy a claim rooted anywhere else — that is the whole
// reason a self-signed credential is harmless.
func TestMintSelfAuthority_ReachesNoOtherRoot(t *testing.T) {
	g, cur, _ := mintLog(t)
	root, _, _ := mintLog(t)

	raw, err := MintSelfAuthority(t.Context(), g.DID, scid.LocalSigner(cur), CommandAdvertise, mintedAt.Add(time.Hour))
	require.NoError(t, err)

	_, err = VerifyChain(raw2bundle(raw), ChainClaim{
		Root: root.DID, Audience: g.DID, Command: CommandAdvertise, At: mintedAt,
	}, logsOf(g, root), nil)
	require.Error(t, err)
}

// The grant names a command it can actually confer, and narrower ones under
// it, but nothing above.
func TestMintSelfAuthority_ConfersOnlyWhatItNames(t *testing.T) {
	g, cur, _ := mintLog(t)

	raw, err := MintSelfAuthority(t.Context(), g.DID, scid.LocalSigner(cur), "/snapshot", mintedAt.Add(time.Hour))
	require.NoError(t, err)

	for _, tc := range []struct {
		command string
		ok      bool
	}{
		{"/snapshot", true},
		{CommandAdvertise, true},
		{CommandActivateSnapshot, false},
		{"/map/execute", false},
	} {
		_, err := VerifyChain(raw2bundle(raw), ChainClaim{
			Root: g.DID, Audience: g.DID, Command: tc.command, At: mintedAt,
		}, logOf(g.Doc), nil)
		if tc.ok {
			require.NoError(t, err, tc.command)
		} else {
			require.Error(t, err, tc.command)
		}
	}
}

// An expiry is always set. A grant that never expires can never have its
// revocation dropped, and expiry is the instrument this model prefers.
func TestMintSelfAuthority_Expires(t *testing.T) {
	g, cur, _ := mintLog(t)

	raw, err := MintSelfAuthority(t.Context(), g.DID, scid.LocalSigner(cur), CommandAdvertise, mintedAt.Add(time.Hour))
	require.NoError(t, err)

	_, err = VerifyChain(raw2bundle(raw), ChainClaim{
		Root: g.DID, Audience: g.DID, Command: CommandAdvertise, At: mintedAt.Add(2 * time.Hour),
	}, logOf(g.Doc), nil)
	require.Error(t, err)
}

// A grant that never expires can never have its revocation dropped, and
// short grants reissued are what this model prefers to revocation.
func TestMintSelfAuthority_RefusesAGrantWithNoExpiry(t *testing.T) {
	g, cur, _ := mintLog(t)

	_, err := MintSelfAuthority(t.Context(), g.DID, scid.LocalSigner(cur), CommandAdvertise, time.Time{})
	require.ErrorContains(t, err, "retired")
}

func TestMintSelfAuthority_RefusesAnIssuerThatIsNotAnIdentity(t *testing.T) {
	_, cur, _ := mintLog(t)

	_, err := MintSelfAuthority(t.Context(), "not-a-did", scid.LocalSigner(cur), CommandAdvertise, mintedAt.Add(time.Hour))
	require.Error(t, err)
}

func raw2bundle(raw []byte) [][]byte { return [][]byte{raw} }
