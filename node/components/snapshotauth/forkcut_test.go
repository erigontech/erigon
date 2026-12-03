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
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// forkChainIdentity mints a chain identity whose genesis records where it left
// its parent — the edge that places it in the tree.
func forkChainIdentity(t *testing.T, parentSCID string, at uint64) *scid.Genesis {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain: scid.ChainRef{
			Name:        "hoodi-fork",
			GenesisHash: common.HexToHash("0xf0f0"),
			ForkedFrom: &scid.ForkRef{
				SCID:       parentSCID,
				AtBlock:    at,
				ParentHash: common.HexToHash("0xabcd"),
			},
		},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)
	return g
}

// The archive enforces a cut from chain config; the identity commits to one in
// its genesis. If they can disagree, a chain can publish outside the range its
// identity was granted for, so the two have to be the same number.
func TestForkCutOf_ReadsTheIdentitysEdge(t *testing.T) {
	parent, _, _ := mintLog(t)
	g := forkChainIdentity(t, parent.SCID, 900)

	cut, forked, err := ForkCutOf([]map[string]any{g.Doc})
	require.NoError(t, err)
	require.True(t, forked)
	require.Equal(t, uint64(900), cut)
}

// A root chain names no parent, so it declares no cut and nothing to agree
// with — it owns its archive from genesis.
func TestForkCutOf_ARootChainNamesNoEdge(t *testing.T) {
	g, _, _ := mintLog(t)
	_, forked, err := ForkCutOf([]map[string]any{g.Doc})
	require.NoError(t, err)
	require.False(t, forked)
}

// The edge is in the genesis entry, so later rotations cannot move it — a
// chain cannot relocate itself in the tree by appending to its own log.
func TestForkCutOf_LaterEntriesCannotMoveTheEdge(t *testing.T) {
	parent, _, _ := mintLog(t)
	g := forkChainIdentity(t, parent.SCID, 900)

	cut, forked, err := ForkCutOf([]map[string]any{g.Doc, g.Doc})
	require.NoError(t, err)
	require.True(t, forked)
	require.Equal(t, uint64(900), cut, "the genesis is the only entry that places a chain")
}

func TestForkCutOf_RefusesAnEmptyLog(t *testing.T) {
	_, _, err := ForkCutOf(nil)
	require.Error(t, err)
}

// The check itself: a chain that publishes under a root whose identity names a
// different fork point is speaking outside the range it was granted.
func TestCutMatchesIdentity(t *testing.T) {
	parent, _, _ := mintLog(t)
	g := forkChainIdentity(t, parent.SCID, 900)
	entries := []map[string]any{g.Doc}

	require.NoError(t, CutMatchesIdentity(entries, 900))
	require.Error(t, CutMatchesIdentity(entries, 1500),
		"the archive's cut and the identity's edge must be the same block")

	// A root chain is asked nothing: it has no edge to disagree with.
	root, _, _ := mintLog(t)
	require.NoError(t, CutMatchesIdentity([]map[string]any{root.Doc}, 0))
	require.Error(t, CutMatchesIdentity([]map[string]any{root.Doc}, 900),
		"a chain with no edge cannot claim to have cut from one")
}

// A fork's identity must name as its parent the identity that granted it.
//
// Without this a fork granted by one chain can claim descent from another: the
// cut block is checked against the archive, but the claimed parent is what
// places a chain in the tree, so a false one misplaces every file it serves
// and borrows a lineage nobody vouched for.
func TestChainEdgeAgrees_RefusesAForkThatNamesAnotherParent(t *testing.T) {
	granter, granterKey, _ := mintLog(t)
	other, _, _ := mintLog(t)
	fork := forkChainIdentity(t, other.SCID, 1500)

	grant, err := MintGrant(t.Context(), granter.DID, fork.DID, CommandSnapshot,
		scid.LocalSigner(granterKey), time.Unix(1700000000, 0).Add(time.Hour))
	require.NoError(t, err)
	d, _, err := ucan.Decode(grant)
	require.NoError(t, err)
	chain := []*ucan.Delegation{d}

	resolve := logsOf(granter, other, fork)
	err = ChainEdgeAgrees(chain, resolve)
	require.ErrorContains(t, err, "granted by")
}

func TestChainEdgeAgrees_AcceptsAForkNamingItsGranter(t *testing.T) {
	granter, granterKey, _ := mintLog(t)
	fork := forkChainIdentity(t, granter.SCID, 1500)

	grant, err := MintGrant(t.Context(), granter.DID, fork.DID, CommandSnapshot,
		scid.LocalSigner(granterKey), time.Unix(1700000000, 0).Add(time.Hour))
	require.NoError(t, err)
	d, _, err := ucan.Decode(grant)
	require.NoError(t, err)
	chain := []*ucan.Delegation{d}

	require.NoError(t, ChainEdgeAgrees(chain, logsOf(granter, fork)))
}

// A distributor's own identity names no parent, so it has nothing to agree
// about — only a chain in the tree does.
func TestChainEdgeAgrees_SaysNothingAboutARootChain(t *testing.T) {
	granter, granterKey, _ := mintLog(t)
	peer, _, _ := mintLog(t)

	grant, err := MintGrant(t.Context(), granter.DID, peer.DID, CommandSnapshot,
		scid.LocalSigner(granterKey), time.Unix(1700000000, 0).Add(time.Hour))
	require.NoError(t, err)
	d, _, err := ucan.Decode(grant)
	require.NoError(t, err)
	chain := []*ucan.Delegation{d}

	require.NoError(t, ChainEdgeAgrees(chain, logsOf(granter, peer)))
}
