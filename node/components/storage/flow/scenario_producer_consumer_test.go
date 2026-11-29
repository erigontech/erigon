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
	"encoding/hex"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// scenario is a producer/consumer test harness that ignores actual file
// content and just exercises the announce/request/cancel mechanism.
// A producer publishes PeerManifestReceived and PeerDeparted; the
// consumer's Orchestrator drives DownloadRequested and DownloadSuperseded
// which the harness captures for assertion.
type scenario struct {
	t                 *testing.T
	o                 *Orchestrator
	bus               event.EventBus
	requests, cancels func() []string
}

func newScenario(t *testing.T) *scenario {
	t.Helper()
	o, bus := canonicalTestOrch(t, 20*time.Millisecond)
	return &scenario{
		t:        t,
		o:        o,
		bus:      bus,
		requests: captureRequests(t, bus),
		cancels:  captureSuperseded(t, bus),
	}
}

// producer records that peer P advertises the named files at the given
// hash seed. Every filename in one call carries the same hash byte, so
// two producers with the same hashSeed agree.
func (s *scenario) producer(peerID string, hashSeed byte, names ...string) {
	s.producerCovering(peerID, hashSeed, [2]uint64{}, names...)
}

// producerCovering is producer with a declared step range. A publisher is a
// voter only on the ranges it declares it serves, so a scenario where one
// publisher's silence must remove a file has to say that it serves that
// file's range. A zero span declares nothing and leaves the orchestrator to
// read coverage off the advertised entries.
func (s *scenario) producerCovering(peerID string, hashSeed byte, span [2]uint64, names ...string) {
	entries := make([]*snapshot.FileEntry, len(names))
	for i, n := range names {
		entries[i] = fe(n, snapshot.DomainCommitment, uint64(i), uint64(i+1), hashSeed)
	}
	e := PeerManifestReceived{
		PeerID: peerID,
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: entries,
		},
	}
	if span != [2]uint64{} {
		e.Coverage = map[snapshot.Domain][2]uint64{snapshot.DomainCommitment: span}
	}
	s.bus.Publish(e)
}

// producerDivergent records that peer P advertises a name with a
// different hash than the shared hash seed — the divergence-rejection
// scenario.
func (s *scenario) producerDivergent(peerID string, sharedHash, ownHash byte, sharedName, divergentName string) {
	s.bus.Publish(PeerManifestReceived{
		PeerID: peerID,
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{
			snapshot.DomainCommitment: {
				fe(sharedName, snapshot.DomainCommitment, 0, 1, sharedHash),
				fe(divergentName, snapshot.DomainCommitment, 1, 2, ownHash),
			},
		},
	})
}

func (s *scenario) peerDepart(peerID string) {
	s.bus.Publish(PeerDeparted{PeerID: peerID})
}

func (s *scenario) waitForCanonical(names ...string) {
	s.t.Helper()
	waitUntil(s.t, func() bool {
		c := s.o.Offered()
		if len(c) != len(names) {
			return false
		}
		for _, n := range names {
			if _, ok := c[n]; !ok {
				return false
			}
		}
		return true
	}, 2*time.Second, "offered settles at expected set")
}

func (s *scenario) waitForRequest(name string) {
	s.t.Helper()
	waitUntil(s.t, func() bool { return slices.Contains(s.requests(), name) }, 2*time.Second, "requested "+name)
}

func (s *scenario) waitForCancel(name string) {
	s.t.Helper()
	waitUntil(s.t, func() bool { return slices.Contains(s.cancels(), name) }, 2*time.Second, "cancelled "+name)
}

// --- Scenarios ---

// SCENARIO: publisher-rotation producing the verify12 stall. Two
// publishers advertise a narrow file X. Consumer starts fetching X.
// Both publishers rotate their manifest — X is no longer advertised
// by either. Consumer must cancel X's download, not retry forever.
func TestScenario_PublisherRotation_ConsumerCancelsRetired(t *testing.T) {
	s := newScenario(t)

	s.producer("master", 0xA1, "A.kv", "X.kv")
	s.producer("archive", 0xA1, "A.kv", "X.kv")

	s.waitForCanonical("A.kv", "X.kv")
	s.waitForRequest("A.kv")
	s.waitForRequest("X.kv")

	// Both publishers rotate: X.kv retired, gone from their advertisements.
	s.producer("master", 0xA1, "A.kv")
	s.producer("archive", 0xA1, "A.kv")

	s.waitForCanonical("A.kv")
	s.waitForCancel("X.kv")
}

// SCENARIO: only ONE publisher rotates; the other still advertises the old
// file. The file is still served, so the fetch continues — intersecting the
// connected publishers would cancel a download that one of them would have
// completed.
func TestScenario_PartialRotation_RemainingPublisherKeepsItOffered(t *testing.T) {
	s := newScenario(t)

	s.producer("master", 0xA1, "A.kv", "X.kv")
	s.producer("archive", 0xA1, "A.kv", "X.kv")
	s.waitForCanonical("A.kv", "X.kv")
	s.waitForRequest("X.kv")

	// Only master rotates; archive still advertises X.
	s.producerCovering("master", 0xA1, [2]uint64{0, 2}, "A.kv")

	time.Sleep(150 * time.Millisecond)
	require.Contains(t, s.o.Offered(), "X.kv", "archive still serves X")
	require.NotContains(t, s.cancels(), "X.kv")
}

// SCENARIO: bootstrap. Consumer starts with 0 peers → nothing offered. The
// first peer joins with {A, B} and both are fetched. A second peer joining
// with {A} alone adds nothing and takes nothing away — B is still served.
func TestScenario_Bootstrap_SecondPeerAddsNothingAndRemovesNothing(t *testing.T) {
	s := newScenario(t)

	require.Empty(t, s.o.Offered(), "start: nothing offered")

	s.producer("P1", 0xA1, "A.kv", "B.kv")
	s.waitForCanonical("A.kv", "B.kv")
	s.waitForRequest("A.kv")
	s.waitForRequest("B.kv")

	s.producerCovering("P2", 0xA1, [2]uint64{0, 2}, "A.kv")

	time.Sleep(150 * time.Millisecond)
	s.waitForCanonical("A.kv", "B.kv")
	require.NotContains(t, s.cancels(), "B.kv")
}

// SCENARIO: content divergence. Two publishers advertise one filename with
// different bytes. The ledger decides which binding is the chain's, so the
// copy it names is the one fetched — even when the other publisher claimed
// the name first.
func TestScenario_ContentDivergence_LedgerPicksTheBinding(t *testing.T) {
	s := newScenario(t)

	canonicalX := fe("X.kv", snapshot.DomainCommitment, 1, 2, 0xC2)
	s.o.SetCanonicalOracle(func(name, hash string) bool {
		if name != "X.kv" {
			return true
		}
		return hash == hex.EncodeToString(canonicalX.TorrentHash[:])
	})

	// master claims X first, with the bytes the ledger does not accept.
	s.producerDivergent("master", 0xA1, 0xC1, "A.kv", "X.kv")
	s.producerDivergent("archive", 0xA1, 0xC2, "A.kv", "X.kv")

	s.waitForRequest("A.kv")
	waitUntil(t, func() bool {
		x := s.o.Offered()["X.kv"]
		return x != nil && x.TorrentHash == canonicalX.TorrentHash
	}, 2*time.Second, "the ledger's binding for X is the one offered")
}

// SCENARIO: peer departure orphans a pending file that only that peer
// advertised. Canonical drops it; consumer cancels — closes the
// long-standing "pending forever after last advertiser leaves" gap.
func TestScenario_PeerDeparture_OrphanedPendingCancelled(t *testing.T) {
	s := newScenario(t)

	s.producer("master", 0xA1, "A.kv")
	s.waitForRequest("A.kv")

	s.peerDepart("master")

	s.waitForCancel("A.kv")
}

// SCENARIO: merge-transition. Publishers advertise narrower files
// {N1, N2}. Publishers rotate to a merged wider file {W} whose range
// contains N1 and N2. Consumer's canonical loses N1, N2 and gains W;
// merge-transition detection fires; N1 and N2 requests get cancelled.
func TestScenario_MergeTransition_NarrowerToWider(t *testing.T) {
	s := newScenario(t)

	// Publishers advertise narrower files.
	narrower := func(peer string) {
		s.bus.Publish(PeerManifestReceived{
			PeerID: peer,
			Domains: map[snapshot.Domain][]*snapshot.FileEntry{
				snapshot.DomainCommitment: {
					fe("v2.2-commitment.310-311.kv", snapshot.DomainCommitment, 310, 311, 0xA1),
					fe("v2.2-commitment.311-312.kv", snapshot.DomainCommitment, 311, 312, 0xA1),
				},
			},
		})
	}
	narrower("master")
	narrower("archive")

	s.waitForCanonical("v2.2-commitment.310-311.kv", "v2.2-commitment.311-312.kv")
	s.waitForRequest("v2.2-commitment.310-311.kv")
	s.waitForRequest("v2.2-commitment.311-312.kv")

	// Publishers rotate to the wider merged file.
	wider := func(peer string) {
		s.bus.Publish(PeerManifestReceived{
			PeerID: peer,
			Domains: map[snapshot.Domain][]*snapshot.FileEntry{
				snapshot.DomainCommitment: {
					fe("v2.2-commitment.310-312.kv", snapshot.DomainCommitment, 310, 312, 0xB2),
				},
			},
		})
	}
	wider("master")
	wider("archive")

	s.waitForCanonical("v2.2-commitment.310-312.kv")
	s.waitForCancel("v2.2-commitment.310-311.kv")
	s.waitForCancel("v2.2-commitment.311-312.kv")
	s.waitForRequest("v2.2-commitment.310-312.kv")
}

// SCENARIO: peer flap. Publisher goes offline (canonical shrinks), then
// re-appears with the same manifest. Consumer's canonical rebuilds and
// pending files are re-requested — no phantom-cancel state that would
// permanently reject the file.
func TestScenario_PeerFlap_ReconvergesCleanly(t *testing.T) {
	s := newScenario(t)

	s.producer("master", 0xA1, "A.kv")
	s.producer("archive", 0xA1, "A.kv")
	s.waitForCanonical("A.kv")
	s.waitForRequest("A.kv")

	// master flaps: gone then back with same manifest.
	s.peerDepart("master")
	s.waitForCanonical("A.kv") // archive alone → single-peer canonical still {A}
	s.producer("master", 0xA1, "A.kv")
	s.waitForCanonical("A.kv")

	require.Contains(t, s.o.Offered(), "A.kv",
		"re-connection restores full quorum with same canonical")
}
