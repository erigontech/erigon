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

package flow

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func entriesFor(names []string) (snapcfg.PreverifiedItems, []*snapshot.FileEntry) {
	items := make(snapcfg.PreverifiedItems, 0, len(names))
	entries := make([]*snapshot.FileEntry, 0, len(names))
	for _, name := range names {
		items = append(items, preverified.Item{Name: name, Hash: "00"})
		entries = append(entries, &snapshot.FileEntry{Name: name})
	}
	return items, entries
}

// The block tip bounds what a node under a block-distance policy fetches. A
// beacon-block name measures slots and reaches far past the execution tip;
// counting one raises the horizon above every body on offer.
func TestABeaconBlockOfferDoesNotRaiseTheBlockTip(t *testing.T) {
	t.Parallel()
	names := []string{
		"v1.1-004220-004221-headers.seg",
		"v1.0-004220-004221-bodies.seg",
		"v1.0-004220-004221-transactions.seg",
		"v1.1-004570-004580-beaconblocks.idx",
		"domain/v2.0-commitment.406-407.kv",
	}
	items, entries := entriesFor(names)

	require.Equal(t, snapshotsync.DeriveManifestTips(items).BlockTip, offeredFrom(entries).BlockTip)
	require.Equal(t, uint64(4_220_999), offeredFrom(entries).BlockTip)
	require.Equal(t, uint64(407), offeredFrom(entries).FrontierStep)
}

// A list advertising headers but no bodies names no block tip: a tip read off
// headers alone would place a horizon no body on offer can clear.
func TestAnIncompleteBlockTripleOffersNoTip(t *testing.T) {
	t.Parallel()
	_, entries := entriesFor([]string{
		"v1.1-004220-004221-headers.seg",
		"v1.1-004221-004222-headers.seg",
	})
	require.Zero(t, offeredFrom(entries).BlockTip)
}
