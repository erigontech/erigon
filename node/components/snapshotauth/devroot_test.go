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
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// Every build has to agree on who the development identity is, or two nodes
// configured the same way would root at different identities.
func TestDevRoot_IsTheSameEverywhere(t *testing.T) {
	first, err := DevRoot()
	require.NoError(t, err)
	second, err := DevRoot()
	require.NoError(t, err)
	require.Equal(t, first.SCID, second.SCID)
	require.Equal(t, DevRootSpec, first.DID, "the spelling an operator writes is what names it back")
	require.NotEmpty(t, first.SCID)
}

func TestParseTrustRoots_AcceptsDev(t *testing.T) {
	roots, err := ParseTrustRoots(DevRootSpec)
	require.NoError(t, err)
	require.Len(t, roots, 1)

	dev, err := DevRoot()
	require.NoError(t, err)
	require.Equal(t, dev.SCID, roots[0].SCID)
}

// The development root is a root a node can actually chain to: its key is
// public, so any node can be granted authority under it without the operator
// wiring a DID per node. That is what makes it a test root and never a
// production one.
func TestDevRoot_GrantsAreAcceptedUnderIt(t *testing.T) {
	id, _ := selfIdentity(t)
	dev, err := DevRoot()
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots([]TrustRoot{dev}, nil)
	require.NoError(t, err)

	src := &BundleSource{
		Identity: id,
		Grantor:  DevGrantor(),
		Grants:   []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}},
	}
	raw, err := src.Bundle(t.Context(), mintedAt)
	require.NoError(t, err)

	b, err := ParseBundle(raw)
	require.NoError(t, err)
	verifier := NewVerifier(resolved)
	resolve, err := b.Resolver(verifier.RootLogs())
	require.NoError(t, err)

	accepted, err := AcceptBundle(b.Delegations, verifier.RootDIDs(), id.DID, CommandAdvertise, mintedAt, resolve, nil)
	require.NoError(t, err)
	require.Equal(t, id.DID, accepted.Voter, "the root granted straight to this node")
}

// A grant under the development root must not satisfy a claim rooted
// anywhere else — configuring a real root still keeps dev nodes out.
func TestDevRoot_ReachesNoOtherRoot(t *testing.T) {
	id, _ := selfIdentity(t)
	other, _, _ := mintLog(t)

	raw, err := (&BundleSource{
		Identity: id, Grantor: DevGrantor(), Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), mintedAt)
	require.NoError(t, err)
	b, err := ParseBundle(raw)
	require.NoError(t, err)
	resolve, err := b.Resolver(logOf(other.Doc))
	require.NoError(t, err)

	_, err = AcceptBundle(b.Delegations, []string{other.DID}, id.DID, CommandAdvertise, mintedAt, resolve, nil)
	require.Error(t, err)
}

// The development key is a hash of a published phrase, so anyone can rederive
// it without this binary — which is the point of a test root.
func TestDevRoot_KeyIsAHashOfThePublishedPhrase(t *testing.T) {
	secret := sha256.Sum256([]byte(DevSecretPhrase))
	key, err := crypto.ToECDSA(secret[:])
	require.NoError(t, err)
	expected, err := scid.FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	require.NoError(t, err)

	root, err := DevRoot()
	require.NoError(t, err)
	require.Equal(t, expected.SCID, root.SCID)
}

// Only a spec that names the development root yields its key. Anything else
// is a root whose key this process has no business holding.
func TestDevGrantorFor(t *testing.T) {
	require.NotNil(t, DevGrantorFor(DevRootSpec))
	require.NotNil(t, DevGrantorFor("did:scid:vh:1:Whoever, dev"))
	require.Nil(t, DevGrantorFor(""))
	require.Nil(t, DevGrantorFor("did:scid:vh:1:Whoever"))
	require.Nil(t, DevGrantorFor("development"), "a root is matched whole, never by prefix")
}

// The spec the fork launchers pass: a node's own trust-root key for
// authorising transitions, and dev for publishing under. One root cannot do
// both — a transition is minted under the key, and a node's proof bundle is
// rooted at its own identity, which nothing grants under a bare key's frozen
// identity. Both must resolve, and dev must still be the grantor.
func TestDevRoot_AlongsideABareKeyRoot(t *testing.T) {
	hexPub, _ := compressedPubkeyHex(t)
	spec := hexPub + "," + DevRootSpec

	roots, err := ParseTrustRoots(spec)
	require.NoError(t, err)
	require.Len(t, roots, 2)

	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err, "both roots resolve with no resolver: each carries its own log")

	dev, err := DevRoot()
	require.NoError(t, err)
	dids := NewVerifier(resolved).RootDIDs()
	require.Contains(t, dids, scid.DIDPrefix+dev.SCID)

	require.NotNil(t, DevGrantorFor(spec), "the node must still grant itself under dev")
}
