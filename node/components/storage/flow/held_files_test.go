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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// requestedFor returns what an orchestrator holding local requests of a peer's block list.
func requestedFor(t *testing.T, local, offered []*snapshot.FileEntry) []string {
	t.Helper()
	return requestedForManifest(t, local, PeerManifestReceived{PeerID: "peer-A", Blocks: offered})
}

// requestedForDomain is requestedFor for a state domain's list.
func requestedForDomain(t *testing.T, domain snapshot.Domain, local, offered []*snapshot.FileEntry) []string {
	t.Helper()
	return requestedForManifest(t, local, PeerManifestReceived{
		PeerID:  "peer-A",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{domain: offered},
	})
}

func requestedForManifest(t *testing.T, local []*snapshot.FileEntry, manifest PeerManifestReceived) []string {
	t.Helper()
	inv := snapshot.NewInventory()
	for _, e := range local {
		e.Local = true
		require.NoError(t, inv.AddFile(e))
	}
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: inv}, logger())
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
	bus.Publish(manifest)
	bus.WaitAsync()
	mu.Lock()
	defer mu.Unlock()
	return requested
}

func TestAHeldFileIsHeldUnderEitherSpelling(t *testing.T) {
	const name = "v2.0-rcache.396-397.kvi"
	offer := func(hash byte) []*snapshot.FileEntry {
		return []*snapshot.FileEntry{
			{Name: "domain/" + name, FromStep: 396, ToStep: 397, TorrentHash: [20]byte{hash}},
			{Name: name, FromStep: 396, ToStep: 397, TorrentHash: [20]byte{hash}},
		}
	}
	held := func() []*snapshot.FileEntry { return []*snapshot.FileEntry{{Name: name, TorrentHash: [20]byte{1}}} }

	require.Empty(t, requestedForDomain(t, snapshot.DomainRCache, held(), offer(1)))
	require.NotEmpty(t, requestedForDomain(t, snapshot.DomainRCache, held(), offer(2)),
		"a rebuilt file is not the one held")
}

// A block file's range reaches the consumer on the block axis, and the step
// fields carry it too (manifest_exchange/convert.go). Both are set here: a
// fixture that sets only the step axis cannot fail the way production does.
func TestAHeldBlockFileSubsumesTheSmallerOnesInsideIt(t *testing.T) {
	const wide, raw = "v1.1-004133-004134-headers.seg", "v1.1-4133812-4134000-headers.seg"
	blockAxis := func(e *snapshot.FileEntry) *snapshot.FileEntry {
		if !snapshot.PopulateFromName(e) {
			t.Fatalf("fixture name must parse: %s", e.Name)
		}
		return e
	}
	offerRaw := blockAxis(&snapshot.FileEntry{Name: raw, FromStep: 4133812, ToStep: 4134000, TorrentHash: [20]byte{2}})
	offerWide := func(hash byte) *snapshot.FileEntry {
		return blockAxis(&snapshot.FileEntry{Name: wide, FromStep: 4133000, ToStep: 4134000, TorrentHash: [20]byte{hash}})
	}
	held := func(name string) []*snapshot.FileEntry {
		return []*snapshot.FileEntry{blockAxis(&snapshot.FileEntry{Name: name, TorrentHash: [20]byte{1}})}
	}

	require.Empty(t, requestedFor(t, held(wide), []*snapshot.FileEntry{offerWide(1), offerRaw}))
	// Holding a part and taking the whole puts two files over one range, and
	// the overlap takes the range out of the visible set — the remainder has
	// to come from a file that does not overlap, or from a local rebuild.
	require.Empty(t, requestedFor(t, held(raw), []*snapshot.FileEntry{offerWide(9)}),
		"a whole overlapping a held part is not fetched")
	require.Contains(t, requestedFor(t, held(wide), []*snapshot.FileEntry{offerWide(9), offerRaw}), wide, "a rebuilt file is fetched again")
	require.Equal(t, []string{"v1.1-4133812-4134000-bodies.seg"}, requestedFor(t, held(wide), []*snapshot.FileEntry{
		{Name: "v1.1-4133812-4134000-bodies.seg", FromStep: 4133812, ToStep: 4134000, TorrentHash: [20]byte{3}},
	}), "headers do not stand for bodies")
	require.Equal(t, []string{"v1.2-004133-004134-headers.seg"}, requestedFor(t, held(wide), []*snapshot.FileEntry{
		{Name: "v1.2-004133-004134-headers.seg", FromStep: 4133000, ToStep: 4134000, TorrentHash: [20]byte{4}},
	}), "another version of the same range is not inside it")
}
