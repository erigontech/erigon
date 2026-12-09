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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A manifest's root names the bytes; its hash only says where to fetch them.
// Bytes that arrive under the right locator and the wrong root are not the
// file that was advertised.
func TestContentRootMismatchDemotesTrust(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "v2.0-commitment.0-256.kv")
	require.NoError(t, os.WriteFile(path, []byte("the bytes that actually arrived"), 0o644))

	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())

	var promoted atomic.Int32
	_ = bus.Subscribe(func(TrustPromoted) { promoted.Add(1) })
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	entry := peerEntry("v2.0-commitment.0-256.kv", 0, 256)
	entry.ContentRoot = "0000000000000000000000000000000000000000000000000000000000000000"

	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {entry}},
	})
	bus.Publish(DownloadComplete{FileName: entry.Name, LocalPath: path, Size: entry.Size})

	waitUntil(t, func() bool { return len(storage.snapshotRecorded()) == 1 }, 2*time.Second, "RecordFile call")

	got := storage.snapshotRecorded()[0]
	require.Equal(t, snapshot.TrustNone, got.Trust,
		"bytes that do not match the advertised root are never recorded as verified")
	require.True(t, got.Local, "the bytes are on disk; only trust is downgraded")

	time.Sleep(50 * time.Millisecond)
	require.Zero(t, promoted.Load(), "TrustPromoted must not fire on a root mismatch")
}

func TestContentRootMatchKeepsTrustAndRecordsTheRoot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "v2.0-commitment.0-256.kv")
	require.NoError(t, os.WriteFile(path, []byte("the bytes that were advertised"), 0o644))
	root, _, err := snapshot.ContentRootFile(path)
	require.NoError(t, err)

	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())

	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	entry := peerEntry("v2.0-commitment.0-256.kv", 0, 256)
	entry.ContentRoot = root

	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {entry}},
	})
	bus.Publish(DownloadComplete{FileName: entry.Name, LocalPath: path, Size: entry.Size})

	waitUntil(t, func() bool { return len(storage.snapshotRecorded()) == 1 }, 2*time.Second, "RecordFile call")

	got := storage.snapshotRecorded()[0]
	require.Equal(t, snapshot.TrustVerified, got.Trust)
	require.Equal(t, root, got.ContentRoot, "the consumer keeps the root it verified against")
}

// Until every producer publishes roots, most entries carry none. A missing
// root is not a mismatch.
func TestNoContentRootClaimedLeavesTrustAlone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "v2.0-commitment.0-256.kv")
	require.NoError(t, os.WriteFile(path, []byte("unrooted"), 0o644))

	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())

	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	entry := peerEntry("v2.0-commitment.0-256.kv", 0, 256)
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {entry}},
	})
	bus.Publish(DownloadComplete{FileName: entry.Name, LocalPath: path, Size: entry.Size})

	waitUntil(t, func() bool { return len(storage.snapshotRecorded()) == 1 }, 2*time.Second, "RecordFile call")
	require.Equal(t, snapshot.TrustVerified, storage.snapshotRecorded()[0].Trust)
}
