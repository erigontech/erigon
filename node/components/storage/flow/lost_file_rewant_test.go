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

// A cut rebuilds the block file that straddles its target as a narrower
// jagged replacement, and releases the wide original it replaced. Asking a
// peer for that original brings back a file overlapping the replacement, and
// the overlap takes the whole range out of the visible set: the node then
// reports a head whose block it cannot read, and the forward sync never
// restarts because every forkchoice re-clamps from the same origin.
//
// The rule is the one the ordinary peer-offer path already applies. A
// released name is re-asked against the same local coverage.
func TestAReleasedBlockNameOverlappingLocalCoverageIsNotAskedForAgain(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	o.postIndexedRecheck = 20 * time.Millisecond
	o.SetOfferedDebounce(time.Millisecond)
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

	wide := peerBlockEntry(t, "v1.1-004100-004200-headers.seg", 4100, 4200)
	bus.Publish(PeerManifestReceived{PeerID: "peer-1", Blocks: []*snapshot.FileEntry{wide}})
	waitUntil(t, func() bool { return asked() == 1 }, 2*time.Second,
		"cold start asks for the range it lacks")

	held := blockEntry(t, wide.Name)
	held.Local = true
	require.NoError(t, storage.RecordFile(held))
	bus.Publish(DownloadComplete{FileName: wide.Name})

	// The cut: the wide original goes, and the rebuild leaves a jagged file
	// covering everything up to the new head.
	storage.inv.RemoveFile(wide.Name)
	jagged := blockEntry(t, "v1.1-4100000-4162648-headers.seg")
	jagged.Local = true
	require.NoError(t, storage.RecordFile(jagged))

	require.True(t, storage.inv.AbandonRebuild(wide.Name))
	o.ReleasedForRefetch(wide.Name)

	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	got := append([]string(nil), requested...)
	mu.Unlock()
	require.Equal(t, 1, len(got),
		"the released range is already covered locally, so asking a peer re-creates the overlap: %v", got)
}

// peerBlockEntry builds a block entry the way a peer manifest delivers one:
// the step fields carry the name's digits (manifest_exchange/convert.go) and
// the block axis is read off the name by the shared parser.
func peerBlockEntry(t *testing.T, name string, fromStep, toStep uint64) *snapshot.FileEntry {
	t.Helper()
	e := &snapshot.FileEntry{Name: name, FromStep: fromStep, ToStep: toStep}
	require.True(t, snapshot.PopulateFromName(e), "fixture name must parse: %s", name)
	require.NotZero(t, e.ToBlock, "a peer block entry carries the block axis")
	return e
}

// Both ways a retracted name gets fetched again: the release queue the cut
// fills, and the gap scan a later offer drives. A retraction only says no
// producer will rebuild the name, and neither path may read it as an
// invitation — re-execution produces the range past the target, and the copy a
// peer still holds is the pre-cut one.
func TestARangeAboveTheCutIsNotAskedForAgain(t *testing.T) {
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
	asked := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), requested...)
	}

	above := &snapshot.FileEntry{Domain: testDomain, FromStep: 414, ToStep: 415, Name: "v2.0-accounts.414-415.kv"}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {above}},
	})
	waitUntil(t, func() bool { return len(asked()) == 1 }, 2*time.Second, "initial DownloadRequested")

	require.NoError(t, storage.RecordFile(&snapshot.FileEntry{
		Domain: testDomain, FromStep: 414, ToStep: 415, Name: above.Name, Local: true,
	}))
	bus.Publish(DownloadComplete{FileName: above.Name})

	// The cut takes the range, retracts the claim so the set can leave flux,
	// and releases the name — every step the run that wedged took.
	o.DisownAbove(4_305_803, 414)
	storage.inv.RemoveFile(above.Name)
	require.True(t, storage.inv.AbandonRebuild(above.Name))
	o.ReleasedForRefetch(above.Name)

	// And the peer says so again, which is the other way in: a retracted claim
	// no longer stops the gap scan, so the offer alone would fetch it.
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {above}},
	})
	bus.WaitAsync()
	time.Sleep(200 * time.Millisecond)

	require.Equal(t, []string{above.Name}, asked(),
		"the range past the cut is produced by replaying forward, not fetched")
}
