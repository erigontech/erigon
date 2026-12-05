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

// TestRequeueForDownload pins the re-queue path used by the storage
// Provider's settle-watcher under the `redownload` revalidation policy:
// a file the orchestrator already knows (peer-claimed) can be re-issued
// for download even after it has finished; an unknown file cannot; a
// file already in flight is not double-requested.
func TestRequeueForDownload(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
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

	stateFile := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {stateFile}},
	})
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) == 1
	}, 2*time.Second, "initial DownloadRequested")

	// Download completes — file leaves the pending set.
	bus.Publish(DownloadComplete{FileName: stateFile.Name})

	// An unknown file cannot be re-queued.
	require.False(t, o.RequeueForDownload("v1.0-storage.0-256.kv"),
		"file with no peer claim is not re-fetchable")

	// A known, completed file is re-queued: a fresh DownloadRequested fires.
	require.True(t, o.RequeueForDownload(stateFile.Name))
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) == 2
	}, 2*time.Second, "re-queued DownloadRequested")

	// The file is now in flight — re-queueing again returns true but does
	// not double-request.
	require.True(t, o.RequeueForDownload(stateFile.Name))
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	require.Equal(t, 2, len(requested), "in-flight re-queue must not double-request")
	mu.Unlock()
}

// TestDownloadFailedIsRetried pins that a failed download is re-issued
// rather than abandoned. A file can fail because it is gone for good
// (merged away by the publisher) or because the publisher has not
// produced it yet; dropping it permanently strands the second case,
// which is what left a consumer with 95 never-fetched segments while
// the publisher was still catching up.
func TestDownloadFailedIsRetried(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	// A long canonical debounce isolates the retry under test: the
	// canonical recompute also re-requests missing files, but only
	// when a manifest arrives to trigger it.
	o.offeredDebounce = time.Hour
	o.redownloadBackoff = 50 * time.Millisecond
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

	stateFile := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {stateFile}},
	})
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) == 1
	}, 2*time.Second, "initial DownloadRequested")

	bus.Publish(DownloadFailed{
		FileName: stateFile.Name,
		Reason:   "no progress for 20m0s (0 bytes)",
	})

	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) >= 2
	}, 2*time.Second, "failed download to be re-issued without waiting on a new manifest")
}

// TestDownloadFailedIsNotRetriedForAFileRemovedLocally pins the other
// side of TestDownloadFailedIsRetried. A local rebuild that splits an
// aggregated segment deletes the original, which closes its torrent and
// surfaces as a download failure. The peer still advertises the name, so
// the retry refetches a file the node deliberately removed and leaves a
// block triple with one member under a range the other two no longer
// use. A name the inventory holds in flux is ours to produce, not to
// fetch.
func TestDownloadFailedIsNotRetriedForAFileRemovedLocally(t *testing.T) {
	bus := newBusForTest()
	inv := snapshot.NewInventory()
	o := NewWithStorage(bus, &recordingStorage{inv: inv}, logger())
	o.offeredDebounce = time.Hour
	o.redownloadBackoff = 20 * time.Millisecond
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

	stateFile := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {stateFile}},
	})
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requested) == 1
	}, 2*time.Second, "initial DownloadRequested")

	require.NoError(t, inv.AddFile(stateFile.Clone()))
	inv.RemoveFile(stateFile.Name)
	require.True(t, inv.IsProducing(stateFile.Name), "removal must mark the set in flux")

	bus.Publish(DownloadFailed{
		FileName: stateFile.Name,
		Reason:   `torrent unexpectedly closed: "v1.0-accounts.0-256.kv"`,
	})

	time.Sleep(10 * o.redownloadBackoff)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, len(requested),
		"a file the node removed with intent to rebuild must not be re-fetched")
}
