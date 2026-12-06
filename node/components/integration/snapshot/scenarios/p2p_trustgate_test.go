//go:build p2p_integration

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

package scenarios_test

import (
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/manifest_exchange"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// devGate is the trust configuration a node in this swarm runs: the gate
// every production consumer runs, rooted at the development identity so no
// per-node wiring is needed between harness nodes.
func devGate(t *testing.T) *manifest_exchange.TrustConfig {
	t.Helper()
	root, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	resolved, err := snapshotauth.ResolveTrustRoots([]snapshotauth.TrustRoot{root}, nil)
	require.NoError(t, err)
	ratchet := snapshotauth.NewLogRatchet()
	require.NoError(t, snapshotauth.SeedFloors(ratchet, resolved))
	return &manifest_exchange.TrustConfig{
		Verifier:        snapshotauth.NewVerifier(resolved),
		RequiredCommand: snapshotauth.CommandAdvertise,
		Ratchet:         ratchet,
	}
}

// The trust gate has only ever run in unit tests against mocked sidecar
// fetchers. This is it on a real wire: two nodes, a real RLPx handshake, the
// publisher's proof bundle and attestation fetched over BitTorrent, and a
// consumer that refuses anything it cannot walk to its configured root.
func TestP2P_TrustGate_IdentifiedPublisherIsAccepted(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.StreamHandler(os.Stderr, log.TerminalFormat()))

	seeder := harness.NewP2PNodeWithTrust(t, logger, devGate(t))
	leecher := harness.NewP2PNodeWithTrust(t, logger, devGate(t))

	identity := seeder.PublishUnderIdentity()
	require.NotEmpty(t, identity.DID)

	fixture := multiPieceFixtureBytes("trustgate-A", 2<<20)
	seeder.SeedFile("v1.0-accounts.0-2048.kv", fixture, snapshot.DomainAccounts, 0, 2048)
	seeder.PublishAndAdvertise()

	leecher.AddSeederPeer(seeder)

	var accepted atomic.Int32
	require.NoError(t, leecher.Bus.Subscribe(func(flow.PeerManifestReceived) {
		accepted.Add(1)
	}))

	leecher.AddDevP2PPeer(seeder.DevP2PSelf())

	require.Eventually(t, func() bool { return accepted.Load() > 0 }, 90*time.Second, time.Second,
		"a publisher that claims an identity and carries a grant to the configured root is accepted")
}

// The same publisher, publishing anonymously: no identity claimed, no bundle,
// no attestation. Under trust that is refused, because a grant is addressed
// to an identity and there is no audience to match without one.
func TestP2P_TrustGate_AnonymousPublisherIsRefused(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.StreamHandler(os.Stderr, log.TerminalFormat()))

	seeder := harness.NewP2PNode(t, logger)
	leecher := harness.NewP2PNodeWithTrust(t, logger, devGate(t))

	fixture := multiPieceFixtureBytes("trustgate-B", 2<<20)
	seeder.SeedFile("v1.0-accounts.0-2048.kv", fixture, snapshot.DomainAccounts, 0, 2048)
	seeder.PublishAndAdvertise()

	leecher.AddSeederPeer(seeder)

	var accepted atomic.Int32
	require.NoError(t, leecher.Bus.Subscribe(func(flow.PeerManifestReceived) {
		accepted.Add(1)
	}))

	leecher.AddDevP2PPeer(seeder.DevP2PSelf())

	// Give it as long as the accepting case needs before concluding.
	time.Sleep(30 * time.Second)
	require.Zero(t, accepted.Load(),
		"an anonymous publisher has nothing the gate can hold it to")
}

// In transition the same anonymous publisher is a supplier: it cannot vote,
// but what it serves is checked against the canonical info-hash, so the gate
// has no reason to turn it away.
func TestP2P_TrustGate_InTransitionAnAnonymousPublisherSupplies(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.StreamHandler(os.Stderr, log.TerminalFormat()))

	gate := devGate(t)
	gate.Transition = true
	seeder := harness.NewP2PNode(t, logger)
	leecher := harness.NewP2PNodeWithTrust(t, logger, gate)

	fixture := multiPieceFixtureBytes("trustgate-C", 2<<20)
	seeder.SeedFile("v1.0-accounts.0-2048.kv", fixture, snapshot.DomainAccounts, 0, 2048)
	seeder.PublishAndAdvertise()

	leecher.AddSeederPeer(seeder)

	var accepted atomic.Int32
	require.NoError(t, leecher.Bus.Subscribe(func(flow.PeerManifestReceived) {
		accepted.Add(1)
	}))

	leecher.AddDevP2PPeer(seeder.DevP2PSelf())

	require.Eventually(t, func() bool { return accepted.Load() > 0 }, 90*time.Second, time.Second,
		"an anonymous publisher's manifest is used in transition")
}
