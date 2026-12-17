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
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// Removing a file locally claims it: the inventory reads it as removed with
// intent to rebuild, and a name the local producer owns is not fetched from a
// peer. So the claim has to be released when the rebuild is abandoned, or the
// name is stuck - not held, not fetchable. The gap scan runs on a peer's offer
// changing, and a peer with nothing new to say sends nothing, so the release
// has to be re-asked locally rather than waited on.
func TestAnAbandonedRebuildReleasesTheNameForFetching(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	o.postIndexedRecheck = 20 * time.Millisecond
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	var (
		mu        sync.Mutex
		requested []string
	)
	require.NoError(t, bus.Subscribe(func(e DownloadRequested) {
		mu.Lock()
		requested = append(requested, e.FileName)
		mu.Unlock()
	}))
	asked := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(requested)
	}

	file := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {file}},
	})
	waitUntil(t, func() bool { return asked() == 1 }, 2*time.Second, "initial DownloadRequested")

	held := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: file.Name, Local: true,
	}
	require.NoError(t, storage.RecordFile(held))
	bus.Publish(DownloadComplete{FileName: file.Name})

	// Held, so the re-check has nothing to ask for however often it runs.
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 1, asked(), "a file the node holds is not asked for again")

	// The cut takes it away and the local producer owns the name, so asking
	// again is refused however loudly it is asked.
	storage.inv.RemoveFile(file.Name)
	o.ReleasedForRefetch(file.Name)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 1, asked(), "a name the local producer owns is not fetched from a peer")

	// The rebuild cannot run, so the claim goes and the peer copy is back in play.
	require.True(t, storage.inv.AbandonRebuild(file.Name))
	waitUntil(t, func() bool { return asked() == 2 }, 2*time.Second,
		"a released name is asked for again")
}

// A name the node never held is ordinary gap-fill, which applies merge
// subsumption. Re-asking must not reach it: a smaller file a peer still
// advertises is subsumed by the merged file this node holds instead.
func TestOnlyAReleasedNameIsAskedForAgain(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	o.postIndexedRecheck = 20 * time.Millisecond
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	var (
		mu        sync.Mutex
		requested []string
	)
	require.NoError(t, bus.Subscribe(func(e DownloadRequested) {
		mu.Lock()
		requested = append(requested, e.FileName)
		mu.Unlock()
	}))

	file := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {file}},
	})
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) == 1
	}, 2*time.Second, "initial DownloadRequested")
	bus.Publish(DownloadComplete{FileName: file.Name})

	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	n := len(requested)
	mu.Unlock()
	require.Equal(t, 1, n, "a claim nothing released is left to gap-fill")
}
