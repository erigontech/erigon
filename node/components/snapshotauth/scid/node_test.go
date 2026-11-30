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

package scid

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func nodeParams() NodeParams {
	return NodeParams{
		UpdateKeys:    [][]byte{bytesOf(33, 0x01)},
		NextKeyHashes: [][]byte{bytesOf(32, 0x02)},
		NodeKeys:      [][]byte{bytesOf(33, 0x03)},
		Time:          time.Unix(1764500000, 0).UTC(),
	}
}

func mustPub(t *testing.T) []byte {
	t.Helper()
	_, pub := keyPair(t)
	return pub
}

func bytesOf(n int, fill byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = fill
	}
	return b
}

func TestNodeGenesis_SCIDIsTheHashOfItsOwnDocument(t *testing.T) {
	g, err := NewNodeGenesis(nodeParams())
	require.NoError(t, err)
	require.NotEmpty(t, g.SCID)
	require.Equal(t, DIDPrefix+g.SCID, g.DID)

	again, err := NewNodeGenesis(nodeParams())
	require.NoError(t, err)
	require.Equal(t, g.SCID, again.SCID, "the same inputs name the same identity")
}

// The two claims must live in different slots: a key that may extend the log
// can rewrite the identity, and saying "this ENR is me" must never imply that.
func TestNodeGenesis_BindingIsNotTheAuthoritySet(t *testing.T) {
	g, err := NewNodeGenesis(nodeParams())
	require.NoError(t, err)

	authorities, err := updateKeysOf(g.Doc)
	require.NoError(t, err)
	require.Equal(t, [][]byte{bytesOf(33, 0x01)}, authorities)

	bound, err := NodeKeysOf(g.Doc)
	require.NoError(t, err)
	require.Equal(t, [][]byte{bytesOf(33, 0x03)}, bound,
		"the devp2p key is a network binding, never an authority")
}

// Adoption removes the node's own key from the authority set. If the binding
// were derived from that set, adoption would silently break the node's
// network identity.
func TestNodeGenesis_BindingSurvivesAnAuthoritySetItIsNotIn(t *testing.T) {
	p := nodeParams()
	p.UpdateKeys = [][]byte{bytesOf(33, 0xaa)}
	p.NodeKeys = [][]byte{bytesOf(33, 0xbb)}

	g, err := NewNodeGenesis(p)
	require.NoError(t, err)

	bound, err := NodeKeysOf(g.Doc)
	require.NoError(t, err)
	require.Equal(t, [][]byte{bytesOf(33, 0xbb)}, bound)
}

// Several hosts serve one publisher identity, each with its own devp2p key,
// so one compromise is one host and not the fleet.
func TestNodeGenesis_BindingIsASet(t *testing.T) {
	p := nodeParams()
	p.NodeKeys = [][]byte{bytesOf(33, 0x03), bytesOf(33, 0x04), bytesOf(33, 0x05)}

	g, err := NewNodeGenesis(p)
	require.NoError(t, err)
	bound, err := NodeKeysOf(g.Doc)
	require.NoError(t, err)
	require.Len(t, bound, 3)
}

func TestNodeGenesis_BindingIsCommittedTo(t *testing.T) {
	a, err := NewNodeGenesis(nodeParams())
	require.NoError(t, err)

	p := nodeParams()
	p.NodeKeys = [][]byte{bytesOf(33, 0x09)}
	b, err := NewNodeGenesis(p)
	require.NoError(t, err)

	require.NotEqual(t, a.SCID, b.SCID,
		"changing which peers are this identity changes the document")
}

func TestNodeGenesis_PreRotationIsRequired(t *testing.T) {
	p := nodeParams()
	p.NextKeyHashes = nil
	_, err := NewNodeGenesis(p)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nextKeyHashes")
}

func TestNodeGenesis_NeedsAnAuthority(t *testing.T) {
	p := nodeParams()
	p.UpdateKeys = nil
	_, err := NewNodeGenesis(p)
	require.Error(t, err)
	require.Contains(t, err.Error(), "authority")
}

// An identity that binds no peer names nobody on the network.
func TestNodeGenesis_NeedsABinding(t *testing.T) {
	p := nodeParams()
	p.NodeKeys = nil
	_, err := NewNodeGenesis(p)
	require.Error(t, err)
	require.Contains(t, err.Error(), "binding")
}

func TestNodeKeysOf_RejectsADocumentWithNoBinding(t *testing.T) {
	g, err := NewChainGenesis(hoodiParams())
	require.NoError(t, err)

	_, err = NodeKeysOf(g.Doc)
	require.Error(t, err, "a chain identity binds no peer")
}

// A log entry today carries only the authority set. If the binding does not
// travel with it, the first authority rotation silently un-names every peer
// serving the identity.
func TestNodeLog_BindingSurvivesAnAuthorityRotation(t *testing.T) {
	_, curPub := keyPair(t)
	next, nextPub := keyPair(t)
	bound := bytesOf(33, 0x03)

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{curPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		NodeKeys:      [][]byte{bound},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	after, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(mustPub(t))},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(next))
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc, after})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID)
	require.Equal(t, [][]byte{bound}, state.BindingAt(time.Unix(1764600001, 0)),
		"rotating the authority must not un-name the peers serving the identity")
}

// Rolling an ENR key is one entry, and the identity, its history and every
// delegation issued to it carry over.
func TestNodeLog_BindingRotatesInOneEntry(t *testing.T) {
	_, curPub := keyPair(t)
	next, nextPub := keyPair(t)
	oldHost, newHost := bytesOf(33, 0x03), bytesOf(33, 0x07)

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{curPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		NodeKeys:      [][]byte{oldHost},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	after, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(mustPub(t))},
		NodeKeys:      [][]byte{newHost},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(next))
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc, after})
	require.NoError(t, err)

	require.Equal(t, [][]byte{newHost}, state.BindingAt(time.Unix(1764600001, 0)),
		"a removed host stops being this identity immediately")
	require.Equal(t, [][]byte{oldHost}, state.BindingAt(time.Unix(1764500001, 0)),
		"what it published while it was bound stays published by this identity")
}
