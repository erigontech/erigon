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
)

func answering(entries []map[string]any) PeerLog {
	return func(string) ([]map[string]any, error) { return entries, nil }
}

func silent() PeerLog {
	return func(string) ([]map[string]any, error) { return nil, fmt.Errorf("not holding it") }
}

// The headline property: freshness is a maximum, not a majority, so one
// honest answer defeats any number of peers withholding the rotation.
func TestSwarmLogResolver_OneHonestAnswerBeatsTheTruncators(t *testing.T) {
	g, _, next := mintLog(t)
	genesisOnly := []map[string]any{g.Doc}
	full := extend(t, g, genesisOnly, next, next, rotatedAt)

	resolve := SwarmLogResolver(func() []PeerLog {
		return []PeerLog{
			answering(genesisOnly),
			answering(genesisOnly),
			answering(full),
			answering(genesisOnly),
		}
	}, NewLogRatchet())

	entries, err := resolve(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 2, "the longest proven chain wins, however few offer it")
}

// An answer that does not verify is not an answer, and must not shadow one
// that does.
func TestSwarmLogResolver_IgnoresAnAnswerThatDoesNotVerify(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)
	forged := append(append([]map[string]any{}, full...), map[string]any{"versionId": "nonsense"})

	resolve := SwarmLogResolver(func() []PeerLog {
		return []PeerLog{answering(forged), answering(full)}
	}, NewLogRatchet())

	entries, err := resolve(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

// A peer answering with some other identity's log is answering a different
// question.
func TestSwarmLogResolver_IgnoresAnotherIdentitysLog(t *testing.T) {
	g, _, _ := mintLog(t)
	other, _, _ := mintLog(t)

	resolve := SwarmLogResolver(func() []PeerLog {
		return []PeerLog{answering([]map[string]any{other.Doc})}
	}, NewLogRatchet())

	_, err := resolve(g.SCID)
	require.Error(t, err)
}

func TestSwarmLogResolver_ErrorsWhenNobodyHoldsIt(t *testing.T) {
	g, _, _ := mintLog(t)

	resolve := SwarmLogResolver(func() []PeerLog {
		return []PeerLog{silent(), silent()}
	}, NewLogRatchet())

	_, err := resolve(g.SCID)
	require.ErrorContains(t, err, g.SCID)
}

// If every peer has gone backwards the resolver must fail rather than hand
// back a regression — refusing to answer is safe, answering with a retired
// key is not.
func TestSwarmLogResolver_RefusesWhenTheWholeSwarmRegressed(t *testing.T) {
	g, _, next := mintLog(t)
	genesisOnly := []map[string]any{g.Doc}
	full := extend(t, g, genesisOnly, next, next, rotatedAt)

	ratchet := NewLogRatchet()
	require.NoError(t, ratchet.Accept(g.SCID, full))

	resolve := SwarmLogResolver(func() []PeerLog {
		return []PeerLog{answering(genesisOnly), answering(genesisOnly)}
	}, ratchet)

	_, err := resolve(g.SCID)
	require.ErrorContains(t, err, "shorter")
}

// Resolving advances the mark, so a later answer cannot walk it back.
func TestSwarmLogResolver_AdvancesTheRatchet(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)

	ratchet := NewLogRatchet()
	resolve := SwarmLogResolver(func() []PeerLog { return []PeerLog{answering(full)} }, ratchet)

	_, err := resolve(g.SCID)
	require.NoError(t, err)

	depth, seen := ratchet.Depth(g.SCID)
	require.True(t, seen)
	require.Equal(t, 2, depth)
}
