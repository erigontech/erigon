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
	"encoding/hex"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// canonicalTestOrch builds an orchestrator wired for canonical tests: bus,
// empty inventory, tiny debounce for fast test convergence, running.
func canonicalTestOrch(t *testing.T, debounce time.Duration) (*Orchestrator, event.EventBus) {
	t.Helper()
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	o.SetOfferedDebounce(debounce)
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })
	return o, bus
}

func fe(name string, dom snapshot.Domain, from, to uint64, hashSeed byte) *snapshot.FileEntry {
	var h [20]byte
	for i := range h {
		h[i] = hashSeed
	}
	return &snapshot.FileEntry{
		Domain: dom, FromStep: from, ToStep: to,
		Name: name, Kind: snapshot.KindKV,
		TorrentHash: h,
	}
}

// P2-1: zero trusted peers → canonical empty.
func TestOrchestrator_Canonical_EmptyWithNoPeers(t *testing.T) {
	o, _ := canonicalTestOrch(t, 10*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	require.Empty(t, o.Offered())
}

// P2-2: one trusted peer with manifest → canonical mirrors it (trivial
// quorum — intersection of one set is itself).
func TestOrchestrator_Canonical_SinglePeerMirrors(t *testing.T) {
	o, bus := canonicalTestOrch(t, 10*time.Millisecond)
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
		// Declares it serves X's range too, so being silent about X is a
		// disagreement rather than a range it never claimed.
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "canonical settles")
	c := o.Offered()
	require.Len(t, c, 1)
	require.NotNil(t, c["A.kv"])
	require.Equal(t, byte(0xA1), c["A.kv"].TorrentHash[0])
}

// P2-3: two peers with identical manifests → canonical is that set.
func TestOrchestrator_Canonical_TwoPeersMatchingSetsUnion(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	m := map[snapshot.Domain][]*snapshot.FileEntry{
		snapshot.DomainCommitment: {
			fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
			fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1),
		},
	}
	bus.Publish(PeerManifestReceived{PeerID: "P1", Domains: m})
	bus.Publish(PeerManifestReceived{PeerID: "P2", Domains: m})
	waitUntil(t, func() bool { return len(o.Offered()) == 2 }, 2*time.Second, "canonical settles at 2")
	c := o.Offered()
	require.Contains(t, c, "A.kv")
	require.Contains(t, c, "B.kv")
}

// Two peers, one advertising a superset → everything either serves is
// offered. A range only one publisher holds is still fetchable from it.
func TestOrchestrator_Offered_UnionOfBothPeers(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1),
			},
		},
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})
	waitUntil(t, func() bool {
		c := o.Offered()
		return len(c) == 3 && c["A.kv"] != nil && c["B.kv"] != nil && c["X.kv"] != nil
	}, 2*time.Second, "offered settles at the union {A, B, X}")
}

// Two peers advertise one filename with different bytes. The ledger says
// which binding is the chain's; the other is not offered, whoever claimed
// the name first.
func TestOrchestrator_Offered_LedgerRejectsTheDivergentCopy(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	wanted := fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)
	o.SetCanonicalOracle(func(name, hash string) bool {
		if name != "A.kv" {
			return true
		}
		return hash == hex.EncodeToString(wanted.TorrentHash[:])
	})

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA2),
				fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1),
			},
		},
	})
	waitUntil(t, func() bool {
		c := o.Offered()
		return len(c) == 1 && c["B.kv"] != nil && c["A.kv"] == nil
	}, 2*time.Second, "P1's copy of A is not the ledger's")

	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				wanted,
				fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1),
			},
		},
	})
	waitUntil(t, func() bool {
		a := o.Offered()["A.kv"]
		return a != nil && a.TorrentHash == wanted.TorrentHash
	}, 2*time.Second, "P2 serves the ledger's copy, so A becomes offered")
}

// A peer joining with a narrower set adds what it has and removes nothing;
// OfferedChanged carries the addition.
func TestOrchestrator_Offered_PeerJoinAddsAndFiresChanged(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	var (
		mu     sync.Mutex
		events []OfferedChanged
	)
	require.NoError(t, bus.Subscribe(func(e OfferedChanged) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}))

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
	})
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "offered = {A} with P1 alone")

	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	waitUntil(t, func() bool { return len(o.Offered()) == 2 }, 2*time.Second, "offered grows to {A, X}")

	waitForOfferedEvent(t, &mu, &events,
		func(e OfferedChanged) bool { return slices.Contains(e.Added, "X.kv") },
		"OfferedChanged.Added contains X")
}

// The last peer serving a file departs → it stops being offered and
// OfferedChanged carries the removal.
func TestOrchestrator_Offered_LastAdvertiserDepartsAndFires(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	var (
		mu     sync.Mutex
		events []OfferedChanged
	)
	require.NoError(t, bus.Subscribe(func(e OfferedChanged) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}))

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
	})
	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	waitUntil(t, func() bool { return len(o.Offered()) == 2 }, 2*time.Second, "offered = {A, X}")

	bus.Publish(PeerDeparted{PeerID: "P2"})
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "offered drops X with its only holder")

	waitForOfferedEvent(t, &mu, &events,
		func(e OfferedChanged) bool { return slices.Contains(e.Removed, "X.kv") },
		"OfferedChanged.Removed contains X after P2 departs")
}

// P2-8: debounced re-eval — N peer manifests within debounce → single recompute.
func TestOrchestrator_Canonical_DebouncedSingleRecompute(t *testing.T) {
	o, bus := canonicalTestOrch(t, 100*time.Millisecond)
	var (
		mu     sync.Mutex
		events []OfferedChanged
	)
	require.NoError(t, bus.Subscribe(func(e OfferedChanged) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}))

	// Burst three manifests within the debounce window from three peers.
	// Debounce should batch into a single canonical recompute (one event
	// or zero, not three).
	for _, peerID := range []string{"P1", "P2", "P3"} {
		bus.Publish(PeerManifestReceived{
			PeerID: peerID,
			Domains: map[snapshot.Domain][]*snapshot.FileEntry{
				snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
			},
		})
	}
	// Wait past the debounce + a small margin.
	time.Sleep(200 * time.Millisecond)

	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "canonical settles at {A}")

	mu.Lock()
	defer mu.Unlock()
	require.LessOrEqual(t, len(events), 2,
		"debounced: burst of 3 manifests within window produces at most 2 OfferedChanged events (first fire + final settle); got %d", len(events))
}

// P2-11: peer flap (drop then re-appear with same manifest) → canonical
// bounces via prior-canonical fallback. Recomputes cleanly.
func TestOrchestrator_Canonical_PeerFlapReSettles(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)

	m := map[snapshot.Domain][]*snapshot.FileEntry{
		snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
	}
	bus.Publish(PeerManifestReceived{PeerID: "P1", Domains: m})
	bus.Publish(PeerManifestReceived{PeerID: "P2", Domains: m})
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "settle {A}")

	bus.Publish(PeerDeparted{PeerID: "P2"})
	// P2 gone → canonical = P1's manifest still {A} (single-peer canonical).
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "still {A} with just P1")

	bus.Publish(PeerManifestReceived{PeerID: "P2", Domains: m})
	// P2 back with same manifest → canonical stays {A}.
	waitUntil(t, func() bool { return len(o.Offered()) == 1 }, 2*time.Second, "re-settle {A}")
	require.Contains(t, o.Offered(), "A.kv")
}

// waitForOfferedEvent waits until a delivered OfferedChanged satisfies
// pred. Canonical() is updated before the event reaches subscribers, so
// waiting on the state alone and then reading the newest recorded event races
// the delivery and can observe the previous one.
func waitForOfferedEvent(t *testing.T, mu *sync.Mutex, events *[]OfferedChanged, pred func(OfferedChanged) bool, msg string) {
	t.Helper()
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.ContainsFunc(*events, pred)
	}, 2*time.Second, msg)
}

// Availability is the union, not the intersection. A file only one peer
// holds can still be fetched from that peer; whether the swarm agrees it
// belongs to the canonical history is a separate question with a separate
// answer. Conflating the two leaves a file nobody will fetch although
// somebody serves it.
func TestOrchestrator_AdvertisedEntries_UnionNotIntersection(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
			},
		},
	})
	waitUntil(t, func() bool {
		a := o.AdvertisedEntries()
		return len(a) == 2 && a["A.kv"] != nil && a["X.kv"] != nil
	}, 2*time.Second, "X is served by one peer, so it is available")
}
