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

func TestWantedScopesRequestsNotTheOffer(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	wanted := map[string]bool{"v1.0-accounts.2048-4096.kv": true, "v1.0-000500-001000-headers.seg": true, "salt-state.txt": true}
	require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry, _ Offer) bool { return wanted[e.Name] }))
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
	bus.Publish(PeerManifestReceived{
		PeerID: "peer-A",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {
			{Domain: testDomain, FromStep: 0, ToStep: 2048, Name: "v1.0-accounts.0-2048.kv"},
			{Domain: testDomain, FromStep: 2048, ToStep: 4096, Name: "v1.0-accounts.2048-4096.kv"},
		}},
		Blocks: []*snapshot.FileEntry{
			{FromStep: 0, ToStep: 500, Name: "v1.0-000000-000500-headers.seg"},
			{FromStep: 500, ToStep: 1000, Name: "v1.0-000500-001000-headers.seg"},
		},
		Salt: []*snapshot.FileEntry{{Name: "salt-state.txt"}, {Name: "salt-blocks.txt"}},
	})
	bus.WaitAsync()

	mu.Lock()
	defer mu.Unlock()
	require.ElementsMatch(t, []string{"v1.0-accounts.2048-4096.kv", "v1.0-000500-001000-headers.seg", "salt-state.txt"}, requested)
	require.Equal(t, []string{"peer-A"}, o.PeersOffering("v1.0-accounts.0-2048.kv"), "an unwanted file is still part of the peer's offer")
}

func TestWantedHoldsThroughTheOfferedRecompute(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.SetOfferedDebounce(time.Millisecond)
	require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry, _ Offer) bool { return e.Name == "v1.0-accounts.2048-4096.kv" }))
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	var (
		mu        sync.Mutex
		requested []string
		changed   = make(chan struct{}, 1)
	)
	require.NoError(t, bus.Subscribe(func(e DownloadRequested) {
		mu.Lock()
		requested = append(requested, e.FileName)
		mu.Unlock()
	}))
	require.NoError(t, bus.Subscribe(func(OfferedChanged) {
		select {
		case changed <- struct{}{}:
		default:
		}
	}))
	bus.Publish(PeerManifestReceived{
		PeerID: "peer-A",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {
			{Domain: testDomain, FromStep: 0, ToStep: 2048, Name: "v1.0-accounts.0-2048.kv"},
			{Domain: testDomain, FromStep: 2048, ToStep: 4096, Name: "v1.0-accounts.2048-4096.kv"},
		}},
	})
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("the offered set was never recomputed")
	}
	bus.WaitAsync()

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"v1.0-accounts.2048-4096.kv"}, requested)
}

func TestWantedIsFixedAtStart(t *testing.T) {
	o := NewWithStorage(newBusForTest(), &recordingStorage{inv: snapshot.NewInventory()}, logger())
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })
	require.Error(t, o.SetWanted(func(*snapshot.FileEntry, Offer) bool { return true }))
}

// A consumer's block window is placed against a tip, and before it syncs the
// only tip it has is the one the offer reaches — so the orchestrator, which is
// what sees the offer, has to supply it. A block file's range arrives in
// FromBlock/ToBlock from the bootstrap path and in FromStep/ToStep from a V2
// peer manifest, so the tip is read from the name: off either field it would be
// zero for the other sender, and the window would go unplaced in silence. A tip
// stands on the complete triple, so the offer names all three types.
func TestWantedIsGivenTheOfferedTip(t *testing.T) {
	for _, c := range []struct {
		name   string
		blocks []*snapshot.FileEntry
	}{
		{
			name: "bootstrap fills the block axis",
			blocks: []*snapshot.FileEntry{
				{FromBlock: 0, ToBlock: 500_000, Name: "v1.0-000000-000500-bodies.seg"},
				{FromBlock: 500_000, ToBlock: 1_000_000, Name: "v1.0-000500-001000-bodies.seg"},
				{FromBlock: 500_000, ToBlock: 1_000_000, Name: "v1.0-000500-001000-headers.seg"},
				{FromBlock: 500_000, ToBlock: 1_000_000, Name: "v1.0-000500-001000-transactions.seg"},
			},
		},
		{
			name: "a peer manifest fills the step axis",
			blocks: []*snapshot.FileEntry{
				{FromStep: 0, ToStep: 500_000, Name: "v1.0-000000-000500-bodies.seg"},
				{FromStep: 500_000, ToStep: 1_000_000, Name: "v1.0-000500-001000-bodies.seg"},
				{FromStep: 500_000, ToStep: 1_000_000, Name: "v1.0-000500-001000-headers.seg"},
				{FromStep: 500_000, ToStep: 1_000_000, Name: "v1.0-000500-001000-transactions.seg"},
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			bus := newBusForTest()
			o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())

			var (
				mu    sync.Mutex
				tips  []uint64
				names []string
			)
			require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry, offer Offer) bool {
				mu.Lock()
				defer mu.Unlock()
				tips = append(tips, offer.BlockTip)
				names = append(names, e.Name)
				return true
			}))
			require.NoError(t, o.Start(context.Background()))
			t.Cleanup(func() { _ = o.Close() })

			bus.Publish(PeerManifestReceived{PeerID: "peer-A", Blocks: c.blocks})
			bus.WaitAsync()

			mu.Lock()
			defer mu.Unlock()
			require.NotEmpty(t, names, "the predicate must be asked about the offered files")
			for i, tip := range tips {
				require.Equal(t, uint64(999_999), tip,
					"%s was judged against a tip below the offer's own reach", names[i])
			}
		})
	}
}
