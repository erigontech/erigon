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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func canonicalSourceOrch(t *testing.T, canonical func() []*snapshot.FileEntry) (*Orchestrator, func() []string) {
	t.Helper()
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.SetOfferedDebounce(time.Millisecond)
	require.NoError(t, o.SetCanonicalSource(canonical))
	getAll := captureRequests(t, bus)
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })
	return o, getAll
}

func TestCanonicalSourceRequestsAFileNobodyOffers(t *testing.T) {
	_, getAll := canonicalSourceOrch(t, func() []*snapshot.FileEntry {
		return []*snapshot.FileEntry{fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)}
	})
	waitUntil(t, func() bool { return slices.Contains(getAll(), "A.kv") }, 2*time.Second, "A.kv requested with no offer")
}

func TestCanonicalSourceKeepsAFileRequestedWhenItsOnlyOfferGoes(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.SetOfferedDebounce(time.Millisecond)
	a := fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)
	require.NoError(t, o.SetCanonicalSource(func() []*snapshot.FileEntry { return []*snapshot.FileEntry{a} }))
	superseded := make(chan string, 4)
	require.NoError(t, bus.Subscribe(func(e DownloadSuperseded) { superseded <- e.FileName }))
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	bus.Publish(PeerManifestReceived{PeerID: "P1", Domains: map[snapshot.Domain][]*snapshot.FileEntry{snapshot.DomainCommitment: {a}}})
	waitUntil(t, func() bool { _, ok := o.Offered()["A.kv"]; return ok }, 2*time.Second, "A.kv offered by P1")
	bus.Publish(PeerDeparted{PeerID: "P1"})
	waitUntil(t, func() bool { _, ok := o.Offered()["A.kv"]; return !ok }, 2*time.Second, "A.kv no longer offered")
	bus.WaitAsync()

	select {
	case name := <-superseded:
		t.Fatalf("%s was dropped although it is canonical", name)
	default:
	}
	require.Equal(t, 1, o.PendingCount())
}

func TestCanonicalSourceRetriesAFailedFileAfterItsOnlyOfferGoes(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.SetOfferedDebounce(time.Millisecond)
	o.redownloadBackoff = 50 * time.Millisecond
	a := fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)
	require.NoError(t, o.SetCanonicalSource(func() []*snapshot.FileEntry { return []*snapshot.FileEntry{a} }))
	getAll := captureRequests(t, bus)
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	bus.Publish(PeerManifestReceived{PeerID: "P1", Domains: map[snapshot.Domain][]*snapshot.FileEntry{snapshot.DomainCommitment: {a}}})
	bus.WaitAsync()
	bus.Publish(DownloadFailed{FileName: "A.kv", Reason: "no seeder"})
	bus.Publish(PeerDeparted{PeerID: "P1"})
	bus.WaitAsync()

	waitUntil(t, func() bool {
		n := 0
		for _, name := range getAll() {
			if name == "A.kv" {
				n++
			}
		}
		return n >= 2
	}, 2*time.Second, "A.kv requested again")
}

func TestCanonicalSourceRequestsAFilePromotedAfterStart(t *testing.T) {
	var (
		mu        sync.Mutex
		canonical = []*snapshot.FileEntry{fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)}
	)
	o, getAll := canonicalSourceOrch(t, func() []*snapshot.FileEntry {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(canonical)
	})
	waitUntil(t, func() bool { return slices.Contains(getAll(), "A.kv") }, 2*time.Second, "A.kv requested")

	b := fe("B.kv", snapshot.DomainCommitment, 1, 2, 0xB1)
	mu.Lock()
	canonical = append(canonical, b)
	mu.Unlock()
	o.bus.Publish(PeerManifestReceived{PeerID: "P1", Domains: map[snapshot.Domain][]*snapshot.FileEntry{snapshot.DomainAccounts: {
		fe("C.kv", snapshot.DomainAccounts, 0, 1, 0xC1),
	}}})
	waitUntil(t, func() bool { return slices.Contains(getAll(), "B.kv") }, 2*time.Second, "B.kv requested once promoted")
}

func TestCanonicalSourceWithNothingToFetchIsReadyWithoutAPeer(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry) bool { return e.Name != "A.kv" }))
	require.NoError(t, o.SetCanonicalSource(func() []*snapshot.FileEntry {
		return []*snapshot.FileEntry{fe("A.kv", snapshot.DomainCommitment, 0, 1, 0xA1)}
	}))
	ready := InitialStateReadyChannel(bus)
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("InitialStateReady never fired")
	}
}
