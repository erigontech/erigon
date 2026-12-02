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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func floorSpelling(t *testing.T, g *scid.Genesis, depth int, entries ...map[string]any) string {
	t.Helper()
	version, err := scid.VersionIDOf(entries[depth-1])
	require.NoError(t, err)
	return fmt.Sprintf("%s@%d:%s", g.DID, depth, version)
}

// A root kept cold is never a peer, so its log arrives from whoever carries
// it. The anchor therefore names how far the log had run when it was written,
// which is the floor a carried copy has to clear.
func TestParseTrustRoots_AnchorCarriesAFloor(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(floorSpelling(t, g, 1, g.Doc))
	require.NoError(t, err)
	require.Len(t, roots, 1)
	require.Equal(t, g.SCID, roots[0].SCID)
	require.NotNil(t, roots[0].Floor)
	require.Equal(t, 1, roots[0].Floor.Depth)
}

func TestParseTrustRoots_RejectsAMalformedFloor(t *testing.T) {
	g, _, _ := mintLog(t)
	for _, bad := range []string{g.DID + "@", g.DID + "@x:v", g.DID + "@0:v", g.DID + "@2"} {
		_, err := ParseTrustRoots(bad)
		require.Error(t, err, bad)
	}
}

// A root with a floor needs no local log: the floor is what makes a carried
// copy safe, so the node starts and learns the log from the swarm.
func TestResolveTrustRoots_AFlooredRootMayStartUnresolved(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(floorSpelling(t, g, 1, g.Doc))
	require.NoError(t, err)

	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Nil(t, resolved[0].State, "nothing has been proven about it yet")
}

// Without a floor there is nothing for a carried log to clear, so the first
// peer to answer would define the root. That is refused at startup.
func TestResolveTrustRoots_AnUnflooredRootStillNeedsItsLog(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)

	_, err = ResolveTrustRoots(roots, nil)
	require.Error(t, err)
}

// An unresolved root must not answer its own log, or the gate would hand the
// chain walk an empty one instead of falling through to what was carried.
func TestRootLogs_SaysNothingAboutAnUnresolvedRoot(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(floorSpelling(t, g, 1, g.Doc))
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)

	_, err = NewVerifier(resolved).RootLogs()(g.SCID)
	require.Error(t, err)
}

// A local log that does not reach the anchor's floor is the truncation the
// floor exists to catch, and it is caught at startup rather than in the gate.
func TestResolveTrustRoots_RefusesALogShortOfTheFloor(t *testing.T) {
	g, _, next := mintLog(t)
	rotated := rotate(t, g, next)

	roots, err := ParseTrustRoots(floorSpelling(t, g, 2, g.Doc, rotated))
	require.NoError(t, err)

	_, err = ResolveTrustRoots(roots, logOf(g.Doc))
	require.Error(t, err, "a one-entry log cannot satisfy a floor at depth 2")
}

// A floor the datadir has never seen a log for still has to bite, or a node
// starting fresh would accept whatever the first peer carried.
func TestLogRatchet_SeedRefusesACarriedLogShortOfTheFloor(t *testing.T) {
	g, _, next := mintLog(t)
	rotated := rotate(t, g, next)
	full := []map[string]any{g.Doc, rotated}

	version, err := scid.VersionIDOf(rotated)
	require.NoError(t, err)

	ratchet := NewLogRatchet()
	require.NoError(t, ratchet.Seed(g.SCID, LogFloor{Depth: 2, Version: version}))

	require.Error(t, ratchet.Accept(g.SCID, []map[string]any{g.Doc}),
		"a truncated copy must not clear a floor it never reached")
	require.NoError(t, ratchet.Accept(g.SCID, full))
}

// Seeding is a floor, never a rewind: a datadir that has already proven more
// keeps what it proved.
func TestLogRatchet_SeedNeverWindsBackWhatWasProven(t *testing.T) {
	g, _, next := mintLog(t)
	rotated := rotate(t, g, next)
	full := []map[string]any{g.Doc, rotated}

	ratchet := NewLogRatchet()
	require.NoError(t, ratchet.Accept(g.SCID, full))

	genesisVersion, err := scid.VersionIDOf(g.Doc)
	require.NoError(t, err)
	require.NoError(t, ratchet.Seed(g.SCID, LogFloor{Depth: 1, Version: genesisVersion}))

	depth, seen := ratchet.Depth(g.SCID)
	require.True(t, seen)
	require.Equal(t, 2, depth, "the floor is behind what was proven, so it changes nothing")
}

// A floor that disagrees with what the datadir already proved is a fork
// between the anchor and this node's history, and refusing it is the point.
func TestLogRatchet_SeedRefusesAFloorThatForksWhatWasProven(t *testing.T) {
	g, _, next := mintLog(t)
	rotated := rotate(t, g, next)

	ratchet := NewLogRatchet()
	require.NoError(t, ratchet.Accept(g.SCID, []map[string]any{g.Doc, rotated}))

	require.Error(t, ratchet.Seed(g.SCID, LogFloor{Depth: 2, Version: "something-else"}))
}
