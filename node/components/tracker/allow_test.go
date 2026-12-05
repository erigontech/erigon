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

package tracker

import (
	"context"
	"net/netip"
	"testing"
	"time"

	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/anacrolix/torrent/tracker/udp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An open tracker tells a stranger which info-hashes this swarm holds, just
// as a DHT announce would. Who may announce is the node's choice.
func TestRegistry_RefusesAnAnnounceFromADisallowedAddress(t *testing.T) {
	r := NewRegistry(time.Minute)
	r.Allow = func(a netip.Addr) bool { return a == netip.MustParseAddr("203.0.113.7") }

	req := udp.AnnounceRequest{InfoHash: docA, Port: 42069, Event: shared.Started}
	require.Error(t, r.TrackAnnounce(context.Background(), req, addr("198.51.100.1:51000")))
	require.NoError(t, r.TrackAnnounce(context.Background(), req, addr("203.0.113.7:51000")))

	assert.Equal(t, []netip.AddrPort{addr("203.0.113.7:42069")}, peers(t, r, docA, "203.0.113.7:51000"))
}

// A refused announce must leave nothing behind, or refusing it would still
// have told the stranger's address to everyone else.
func TestRegistry_ARefusedAnnounceIsNotRecorded(t *testing.T) {
	r := NewRegistry(time.Minute)
	r.Allow = func(netip.Addr) bool { return false }

	req := udp.AnnounceRequest{InfoHash: docA, Port: 42069, Event: shared.Started}
	require.Error(t, r.TrackAnnounce(context.Background(), req, addr("198.51.100.1:51000")))
	assert.Empty(t, peers(t, r, docA, "203.0.113.7:1"))
}

// A scrape is a disclosure too: it says how many hold a given info-hash.
func TestRegistry_ScrapeTellsADisallowedAskerNothing(t *testing.T) {
	r := NewRegistry(time.Minute)
	req := udp.AnnounceRequest{InfoHash: docA, Port: 42069, Event: shared.Started}
	require.NoError(t, r.TrackAnnounce(context.Background(), req, addr("203.0.113.7:51000")))

	r.Allow = func(netip.Addr) bool { return false }
	res := r.GetPeers(context.Background(), docA, trackerServer.GetPeersOpts{}, addr("198.51.100.1:1"))
	assert.Empty(t, res.Peers, "a disallowed asker learns nothing")
}

// No predicate means an open tracker, which is the right default for a public
// chain and is what the port flag alone gives.
func TestRegistry_OpenWithoutAPredicate(t *testing.T) {
	r := NewRegistry(time.Minute)
	req := udp.AnnounceRequest{InfoHash: docA, Port: 42069, Event: shared.Started}
	require.NoError(t, r.TrackAnnounce(context.Background(), req, addr("198.51.100.1:51000")))
	assert.Len(t, peers(t, r, docA, "203.0.113.7:1"), 1)
}
