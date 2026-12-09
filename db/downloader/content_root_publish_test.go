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
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

func waitForRoot(t *testing.T, idx *ContentRootIndex, path string) (string, int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if root, size, ok := idx.Lookup(path); ok {
			return root, size
		}
		if time.Now().After(deadline) {
			t.Fatalf("no content root for %s", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestGenerateV2AdvertisesTheContentRootTheIndexComputed(t *testing.T) {
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "domain"), 0o755))
	name := "v1.0-accounts.0-1024.kv"
	path := filepath.Join(snapDir, "domain", name)
	body := make([]byte, 40_000)
	for i := range body {
		body[i] = byte(i)
	}
	require.NoError(t, os.WriteFile(path, body, 0o644))

	idx := NewContentRootIndex()
	idx.Start(context.Background())
	wantRoot, wantSize := waitForRoot(t, idx, path)
	require.Equal(t, int64(len(body)), wantSize)

	inv := snapshotinv.NewInventory()
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    0,
		ToStep:      1024,
		Name:        name,
		Kind:        snapshotinv.KindKV,
		TorrentHash: [20]byte{1},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	}))

	populateInventoryContentRoots(inv, snapDir, idx)
	manifest := GenerateV2(inv)

	dm := manifest.Domains["accounts"]
	require.NotNil(t, dm)
	require.Len(t, dm.Files, 1)
	require.Equal(t, wantRoot, dm.Files[0].Root)
	require.Equal(t, uint64(len(body)), dm.Files[0].Size)

	raw, err := MarshalV2(manifest)
	require.NoError(t, err)
	parsed, err := ParseV2(raw)
	require.NoError(t, err)
	require.Equal(t, wantRoot, parsed.Domains["accounts"].Files[0].Root)
}

// A file rebuilt in place keeps its name and can keep its length, so a root
// remembered by path alone would describe bytes that are gone.
func TestContentRootIndexFollowsBytesRewrittenUnderTheSameName(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "v1.0-accounts.0-1024.kv")
	require.NoError(t, os.WriteFile(path, []byte("1st... generation"), 0o644))

	idx := NewContentRootIndex()
	idx.Start(context.Background())
	first, _ := waitForRoot(t, idx, path)

	require.NoError(t, os.WriteFile(path, []byte("second generation"), 0o644))
	deadline := time.Now().Add(10 * time.Second)
	for {
		root, _, ok := idx.Lookup(path)
		if ok && root != first {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the index kept the root of bytes that were replaced")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Nothing starts the index in a test or harness that does not ask for roots;
// a publish round must still produce a manifest, just without them.
func TestGenerateV2OmitsRootsWhenNothingHashes(t *testing.T) {
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "domain"), 0o755))
	name := "v1.0-accounts.0-1024.kv"
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "domain", name), []byte("bytes"), 0o644))

	inv := snapshotinv.NewInventory()
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    0,
		ToStep:      1024,
		Name:        name,
		Kind:        snapshotinv.KindKV,
		TorrentHash: [20]byte{1},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	}))

	populateInventoryContentRoots(inv, snapDir, NewContentRootIndex())
	dm := GenerateV2(inv).Domains["accounts"]
	require.NotNil(t, dm)
	require.Len(t, dm.Files, 1)
	require.Empty(t, dm.Files[0].Root)
	require.Zero(t, dm.Files[0].Size)
}
