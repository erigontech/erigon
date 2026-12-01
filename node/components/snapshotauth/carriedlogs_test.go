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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func marshalled(t *testing.T, entries ...map[string]any) []byte {
	t.Helper()
	raw, err := scid.MarshalLog(entries)
	require.NoError(t, err)
	return raw
}

// A chain is unverifiable without every issuer's log, so a bundle that
// carries the delegations and not the logs is still only partly available —
// the failure a list of fetch handles would have had.
func TestCarriedLogs_ResolvesAnIdentityTravellingWithTheBundle(t *testing.T) {
	g, _, _ := mintLog(t)

	resolve, err := CarriedLogs([][]byte{marshalled(t, g.Doc)})
	require.NoError(t, err)

	entries, err := resolve(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestCarriedLogs_ErrorsForAnIdentityItDoesNotCarry(t *testing.T) {
	g, _, _ := mintLog(t)
	other, _, _ := mintLog(t)

	resolve, err := CarriedLogs([][]byte{marshalled(t, g.Doc)})
	require.NoError(t, err)

	_, err = resolve(other.SCID)
	require.ErrorContains(t, err, other.SCID)
}

// The bundle is one artefact from one peer. A log in it that does not verify
// means that peer sent something broken, and taking the rest on trust would
// be deciding which half of a bad bundle to believe.
func TestCarriedLogs_RefusesTheWholeBundleOnABadLog(t *testing.T) {
	g, _, _ := mintLog(t)

	_, err := CarriedLogs([][]byte{
		marshalled(t, g.Doc),
		marshalled(t, map[string]any{"versionId": "nonsense"}),
	})
	require.Error(t, err)
}

// The whole point: a root that is never a peer still resolves, because the
// publisher carries its log.
func TestCarriedLogs_ResolvesAChainToAColdRoot(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	resolve, err := CarriedLogs([][]byte{
		marshalled(t, root.Doc), marshalled(t, op.Doc), marshalled(t, node.Doc),
	})
	require.NoError(t, err)

	bundle := [][]byte{
		grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot"),
		grant(t, op.DID, opKey, node.DID, root.DID, "/snapshot/advertise"),
	}
	chain, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, resolve, nil)
	require.NoError(t, err)
	require.Len(t, chain, 2)
}

// The ratchet has to guard whatever the log came from, not just the swarm.
func TestRatcheted_RefusesARegressionFromAnySource(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)

	ratchet := NewLogRatchet()
	require.NoError(t, ratchet.Accept(g.SCID, full))

	short, err := CarriedLogs([][]byte{marshalled(t, g.Doc)})
	require.NoError(t, err)

	_, err = Ratcheted(short, ratchet)(g.SCID)
	require.ErrorContains(t, err, "shorter")
}

func TestRatcheted_PassesThroughAndAdvancesTheMark(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)

	ratchet := NewLogRatchet()
	carried, err := CarriedLogs([][]byte{marshalled(t, full...)})
	require.NoError(t, err)

	entries, err := Ratcheted(carried, ratchet)(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 2)

	depth, seen := ratchet.Depth(g.SCID)
	require.True(t, seen)
	require.Equal(t, 2, depth)
}
