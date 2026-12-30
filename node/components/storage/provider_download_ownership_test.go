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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

const publishedName = "domain/v2.0-accounts.414-415.kv"

func publishing(inv *snapshot.Inventory, names ...string) *flow.Orchestrator {
	o := flow.New(event.NewEventBus(nil), inv, log.Root())
	o.SetCatalogue(func() snapcfg.PreverifiedItems {
		items := make(snapcfg.PreverifiedItems, 0, len(names))
		for _, name := range names {
			items = append(items, snapcfg.PreverifiedItem{
				Name: name,
				Hash: "abababababababababababababababababababab",
			})
		}
		return items
	})
	return o
}

// A removal claims the name for a local producer, and the swarm goes on
// publishing it. Deferring to the publication there leaves the name to nobody:
// the producer waits on the swarm while the fetcher waits on the claim.
func TestAClaimedNameIsNotTheDownloaders(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{Name: publishedName, Local: true}))
	require.NotEmpty(t, inv.RemoveFile(publishedName))
	p := &Provider{Inventory: inv, Orchestrator: publishing(inv, publishedName)}

	require.False(t, p.OwnedByDownloader(publishedName, nil))
}

// A live transfer says the downloader serves the name as much as publication
// does, so the claim has to be read against it too: a fetch admitted here lands
// a supplier's copy over the range a rebuild is producing.
func TestAClaimedNameIsNotTheDownloadersWhileATransferRuns(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{Name: publishedName, Local: true}))
	require.NotEmpty(t, inv.RemoveFile(publishedName))
	p := &Provider{Inventory: inv, Orchestrator: publishing(inv)}

	require.False(t, p.OwnedByDownloader(publishedName, func(string) bool { return true }))
}

// Without a claim of its own the node has nothing to say about the name, and a
// published range is the downloader's as before.
func TestAnUnclaimedPublishedNameIsTheDownloaders(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	p := &Provider{Inventory: inv, Orchestrator: publishing(inv, publishedName)}

	require.True(t, p.OwnedByDownloader(publishedName, nil))
}

// The claim is spent once the rebuild has delivered or given up, and the name
// goes back to the downloader with it.
func TestAReleasedClaimReturnsTheNameToTheDownloader(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{Name: publishedName, Local: true}))
	require.NotEmpty(t, inv.RemoveFile(publishedName))
	p := &Provider{Inventory: inv, Orchestrator: publishing(inv, publishedName)}
	require.False(t, p.OwnedByDownloader(publishedName, nil))

	require.True(t, inv.AbandonRebuild(publishedName))
	require.True(t, p.OwnedByDownloader(publishedName, nil))
}
