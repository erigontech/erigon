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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func captureSuperseded(t *testing.T, bus interface {
	Subscribe(any) error
},
) func() []string {
	t.Helper()
	var mu sync.Mutex
	var events []string
	require.NoError(t, bus.Subscribe(func(e DownloadSuperseded) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e.FileName)
	}))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(events))
		copy(out, events)
		return out
	}
}

// P4-2: a file that leaves the offered set but was never pending fires no
// cancel — there is nothing in flight to stop.
func TestOrchestrator_CancelOnTransition_NonPendingRemoved_NoEvent(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)

	// X.kv is already local, so the haveLocally gate keeps it out of pending.
	inv := o.storage.Inventory()
	_ = inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 2, ToStep: 3,
		Name: "X.kv", Kind: snapshot.KindKV, Local: true,
	})

	getCanc := captureSuperseded(t, bus)

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	waitUntil(t, func() bool { _, ok := o.Offered()["X.kv"]; return ok }, 2*time.Second, "X offered")

	// P1 rotates X out of its manifest — nobody serves it now.
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
	})
	waitUntil(t, func() bool { _, ok := o.Offered()["X.kv"]; return !ok }, 2*time.Second, "X no longer offered")

	time.Sleep(100 * time.Millisecond)
	require.NotContains(t, getCanc(), "X.kv",
		"X was never pending — no supersede signal should fire")
}

// P4-3: peer P departs, orphaning a pending file that was in canonical
// (single-peer trivial quorum) → DownloadSuperseded fires. Closes the
// current gap where onPeerDeparted retained pending entries forever.
func TestOrchestrator_CancelOnTransition_PeerDepartOrphansPending_Fires(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	getReqs := captureRequests(t, bus)
	getCanc := captureSuperseded(t, bus)

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
		// Declares it serves X's range too, so being silent about X is a
		// disagreement rather than a range it never claimed.
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})
	waitUntil(t, func() bool { return slices.Contains(getReqs(), "A.kv") }, 2*time.Second, "A.kv requested")
	waitUntil(t, func() bool { _, ok := o.Offered()["A.kv"]; return ok }, 2*time.Second, "canonical has A")

	// P1 departs → canonical shrinks to empty (no peers left).
	bus.Publish(PeerDeparted{PeerID: "P1"})
	waitUntil(t, func() bool { return len(o.Offered()) == 0 }, 2*time.Second, "canonical drops A")

	// Pending A must be cancelled.
	waitUntil(t, func() bool { return slices.Contains(getCanc(), "A.kv") }, 2*time.Second, "supersede event for A")
}

// P4-4: file cancelled, then peer re-advertises it → requestGapsFor picks
// it up again cleanly (no phantom-cancel state that permanently rejects).
func TestOrchestrator_CancelOnTransition_ReAdvertiseRerequests(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	getReqs := captureRequests(t, bus)
	getCanc := captureSuperseded(t, bus)

	// P1 sends A; get requested + in canonical.
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
		// Declares it serves X's range too, so being silent about X is a
		// disagreement rather than a range it never claimed.
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})
	waitUntil(t, func() bool { return slices.Contains(getReqs(), "A.kv") }, 2*time.Second, "A requested")

	// P1 sends empty manifest → canonical drops A → cancel fires.
	bus.Publish(PeerManifestReceived{PeerID: "P1"})
	waitUntil(t, func() bool { return slices.Contains(getCanc(), "A.kv") }, 2*time.Second, "A cancelled")

	initialReqCount := len(getReqs())

	// P1 re-sends A → canonical rebuilds → A must be re-requested.
	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
		// Declares it serves X's range too, so being silent about X is a
		// disagreement rather than a range it never claimed.
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})
	waitUntil(t, func() bool { return len(getReqs()) > initialReqCount }, 2*time.Second, "A re-requested after cancel")
	waitUntil(t, func() bool { _, ok := o.Offered()["A.kv"]; return ok }, 2*time.Second, "canonical restored to include A")
	require.Contains(t, o.Offered(), "A.kv")
}

// A peer that does not list a file is not a veto over it. One trusted peer
// still offers X, and nothing has said X is off the chain's history, so the
// download must continue — intersecting the connected peers would cancel it.
func TestOrchestrator_CancelOnTransition_SilentPeerDoesNotSupersede(t *testing.T) {
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	getReqs := captureRequests(t, bus)
	getCanc := captureSuperseded(t, bus)

	bus.Publish(PeerManifestReceived{
		PeerID: "P1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1),
				fe("X.kv", snapshot.DomainCommitment, 2, 3, 0xC1),
			},
		},
	})
	waitUntil(t, func() bool { return slices.Contains(getReqs(), "X.kv") }, 2*time.Second, "X.kv requested")

	bus.Publish(PeerManifestReceived{
		PeerID: "P2",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)},
		},
		Coverage: map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: {0, 3}},
	})

	time.Sleep(150 * time.Millisecond)
	require.NotContains(t, getCanc(), "X.kv",
		"P1 still offers X — a second peer's silence must not cancel the fetch")
	require.Contains(t, o.Offered(), "X.kv", "X is offered by P1")
}
