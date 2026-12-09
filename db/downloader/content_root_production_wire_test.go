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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// The production publish path builds a fresh publisher per call, so an index
// owned by the publisher is discarded every round and never finishes hashing
// anything. The Downloader has to own it.
func TestDownloaderKeepsOneContentRootIndexAcrossPublishRounds(t *testing.T) {
	d := &Downloader{}
	d.ctx = context.Background()

	first := d.ContentRootIndex()
	require.NotNil(t, first)
	require.Same(t, first, d.ContentRootIndex(), "a new index per round would restart hashing and never publish a root")
}

// A publisher built for one round must be given the Downloader's index, or
// populateInventoryContentRoots looks into an empty one.
func TestPublishRoundInjectsTheDownloadersContentRootIndex(t *testing.T) {
	snapDir := t.TempDir()
	d := &Downloader{}
	d.ctx = context.Background()

	pub, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	require.NotSame(t, d.ContentRootIndex(), pub.contentRoots, "precondition: a fresh publisher starts with its own empty index")

	pub.SetContentRootIndex(d.ContentRootIndex())
	require.Same(t, d.ContentRootIndex(), pub.contentRoots)
}

// Lookup enqueues on a miss and hashing finishes off the publish path, so the
// first round carries no root and a later one does. That only holds if the
// index survives the round that enqueued the work.
func TestASecondPublishRoundCarriesTheRootsTheFirstEnqueued(t *testing.T) {
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "domain"), 0o755))
	name := "v1.0-accounts.0-1024.kv"
	path := filepath.Join(snapDir, "domain", name)
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{7}, 20_000), 0o644))

	d := &Downloader{}
	d.ctx = context.Background()
	idx := d.ContentRootIndex()

	newInventory := func() *snapshotinv.Inventory {
		inv := snapshotinv.NewInventory()
		require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
			Domain: snapshotinv.DomainAccounts, FromStep: 0, ToStep: 1024,
			Name: name, Kind: snapshotinv.KindKV,
			TorrentHash: [20]byte{1}, Local: true, Trust: snapshotinv.TrustVerified,
		}))
		return inv
	}

	firstRound := newInventory()
	populateInventoryContentRoots(firstRound, snapDir, idx)
	require.Empty(t, GenerateV2(firstRound).Domains["accounts"].Files[0].Root,
		"the first round only enqueues: nothing has been hashed yet")

	wantRoot, _ := waitForRoot(t, idx, path)

	secondRound := newInventory()
	populateInventoryContentRoots(secondRound, snapDir, idx)
	require.Equal(t, wantRoot, GenerateV2(secondRound).Domains["accounts"].Files[0].Root)
}
