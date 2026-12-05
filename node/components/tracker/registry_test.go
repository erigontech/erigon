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

	"github.com/anacrolix/generics"
	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/anacrolix/torrent/tracker/udp"
	"github.com/anacrolix/torrent/types/infohash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	docA = infohash.T{0xaa}
	docB = infohash.T{0xbb}
)

func addr(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func announce(t *testing.T, r *Registry, ih infohash.T, from string, port uint16, left int64, event shared.AnnounceEvent) {
	t.Helper()
	req := udp.AnnounceRequest{InfoHash: ih, Port: port, Left: left, Event: event}
	require.NoError(t, r.TrackAnnounce(context.Background(), req, addr(from)))
}

func peers(t *testing.T, r *Registry, ih infohash.T, asker string) []netip.AddrPort {
	t.Helper()
	res := r.GetPeers(context.Background(), ih, trackerServer.GetPeersOpts{}, addr(asker))
	require.NoError(t, res.Err)
	got := make([]netip.AddrPort, 0, len(res.Peers))
	for _, p := range res.Peers {
		got = append(got, p.AnnounceAddr)
	}
	return got
}

func TestRegistry_AnnounceMakesAPeerFindable(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)

	assert.Equal(t, []netip.AddrPort{addr("203.0.113.7:42069")}, peers(t, r, docA, "198.51.100.1:1234"))
}

// The announce carries the peer's listen port; the source port is whatever
// ephemeral socket it announced from and is no use to a dialer.
func TestRegistry_TracksTheAnnouncedPortNotTheSourcePort(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)

	got := peers(t, r, docA, "198.51.100.1:1234")
	require.Len(t, got, 1)
	assert.Equal(t, uint16(42069), got[0].Port())
}

func TestRegistry_SeparatesInfoHashes(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)

	assert.Empty(t, peers(t, r, docB, "198.51.100.1:1234"))
}

func TestRegistry_ReannounceDoesNotDuplicate(t *testing.T) {
	r := NewRegistry(time.Minute)
	for range 3 {
		announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.None)
	}
	assert.Len(t, peers(t, r, docA, "198.51.100.1:1234"), 1)
}

func TestRegistry_StoppedRemovesThePeer(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Stopped)

	assert.Empty(t, peers(t, r, docA, "198.51.100.1:1234"))
}

// A tracker that never forgets points dialers at nodes that have gone.
func TestRegistry_ForgetsAStaleAnnounce(t *testing.T) {
	r := NewRegistry(time.Minute)
	r.now = func() time.Time { return time.Unix(1000, 0) }
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)

	r.now = func() time.Time { return time.Unix(1000, 0).Add(61 * time.Second) }
	assert.Empty(t, peers(t, r, docA, "198.51.100.1:1234"))
}

// Two nodes on one host share an IP and differ only by listen port, which is
// how we run a publisher and a consumer. Filtering on IP would hide them from
// each other, so the swarm is returned whole and a client drops its own
// address.
func TestRegistry_ReturnsPeersSharingAnIP(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "127.0.0.1:51000", 42069, 0, shared.Started)
	announce(t, r, docA, "127.0.0.1:52000", 42070, 0, shared.Started)

	got := peers(t, r, docA, "127.0.0.1:51000")
	assert.ElementsMatch(t, []netip.AddrPort{addr("127.0.0.1:42069"), addr("127.0.0.1:42070")}, got)
}

func TestRegistry_HonoursMaxCount(t *testing.T) {
	r := NewRegistry(time.Minute)
	for i := range 5 {
		announce(t, r, docA, netip.AddrPortFrom(addr("203.0.113.1:0").Addr(), uint16(51000+i)).String(), uint16(42069+i), 0, shared.Started)
	}
	res := r.GetPeers(context.Background(), docA, trackerServer.GetPeersOpts{MaxCount: maxCount(2)}, addr("198.51.100.1:1"))
	require.NoError(t, res.Err)
	assert.Len(t, res.Peers, 2)
}

// left == 0 is a peer that holds the whole thing, which is what a dialer
// wants to know.
func TestRegistry_ScrapeCountsSeedersAndLeechers(t *testing.T) {
	r := NewRegistry(time.Minute)
	announce(t, r, docA, "203.0.113.7:51000", 42069, 0, shared.Started)
	announce(t, r, docA, "203.0.113.8:51000", 42069, 500, shared.Started)

	out, err := r.Scrape(context.Background(), []infohash.T{docA, docB})
	require.NoError(t, err)
	require.Len(t, out, 2)
	assert.Equal(t, int32(1), out[0].Seeders)
	assert.Equal(t, int32(1), out[0].Leechers)
	assert.Equal(t, int32(0), out[1].Seeders)
}

func maxCount(n uint) generics.Option[uint] { return generics.Some(n) }
