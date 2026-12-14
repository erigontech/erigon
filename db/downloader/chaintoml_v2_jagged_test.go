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

package downloader

import (
	"testing"

	"github.com/stretchr/testify/require"

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// jaggedInventory holds one canonical kv file and one history file whose step
// range is not power-of-two aligned - the normal product of a mode C or D
// unwind, per Coordinates.alignment_must_not_gate_the_offer.
func jaggedInventory(t *testing.T) *snapshotinv.Inventory {
	t.Helper()
	inv := snapshotinv.NewInventory()
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainAccounts, FromStep: 384, ToStep: 400,
		Name: "v2.0-accounts.384-400.kv", TorrentHash: [20]byte{0x11},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainAccounts, Kind: snapshotinv.KindHistory,
		FromStep: 397, ToStep: 400,
		Name: "v2.1-accounts.397-400.v", TorrentHash: [20]byte{0x22},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	return inv
}

// A node that holds a file must offer it whatever shape its range has. The
// publisher held this one, seeded it, and told no consumer, so a consumer that
// needed those steps to unwind concluded nobody had them.
func TestGenerateV2_AJaggedRangeIsOfferedNotWithheld(t *testing.T) {
	t.Parallel()

	m := GenerateV2(jaggedInventory(t))

	require.NotNil(t, m.Domains["accounts"])
	var jagged *DomainFileEntry
	for i := range m.Domains["accounts"].Files {
		if m.Domains["accounts"].Files[i].Name == "v2.1-accounts.397-400.v" {
			jagged = &m.Domains["accounts"].Files[i]
		}
	}
	require.NotNil(t, jagged, "a held file is offered whatever shape its range has")
	require.True(t, jagged.PendingReplacement,
		"an off-boundary range is declared transitional, so quorum does not lock onto it")
}

// Shape decides what the catalogue counts, never what may be fetched.
func TestGenerateV2_AJaggedRangeIsFetchableButNotCanonical(t *testing.T) {
	t.Parallel()

	m := GenerateV2(jaggedInventory(t))

	var inOffer, inCanonical bool
	for _, it := range ChainTomlV2ToItems(m) {
		if it.Name == "v2.1-accounts.397-400.v" {
			inOffer = true
		}
	}
	for _, it := range ChainTomlV2ToCanonicalItems(m) {
		if it.Name == "v2.1-accounts.397-400.v" {
			inCanonical = true
		}
	}
	require.True(t, inOffer, "the offer view carries it: a consumer may fetch it")
	require.False(t, inCanonical, "the canonical view does not: quorum must not accumulate on it")
}

// Coverage is the domain's canonical step span, so a transitional entry must
// not move it.
func TestGenerateV2_AJaggedRangeDoesNotMoveCoverage(t *testing.T) {
	t.Parallel()

	m := GenerateV2(jaggedInventory(t))

	require.Equal(t, [2]uint64{384, 400}, m.Domains["accounts"].Coverage)
}
