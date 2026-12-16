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

package p2p

import (
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

func connectedHeads(pids ...peer.ID) (*PeerHeads, peersNetwork) {
	net := peersNetwork{connected: map[peer.ID]bool{}}
	for _, pid := range pids {
		net.connected[pid] = true
	}
	return NewPeerHeads(net), net
}

func TestPeerHeadsStoreReplaceAndDelete(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c")
	h.Observe("b", h.StartRequest("b"), 500, true)
	h.Observe("c", h.StartRequest("c"), 500, true)

	h.Observe("a", h.StartRequest("a"), 500, true)
	require.True(t, h.MostPeersAheadOf(slot))

	h.Observe("a", h.StartRequest("a"), 50, true)
	h.Observe("b", h.StartRequest("b"), 50, true)
	require.False(t, h.MostPeersAheadOf(slot), "a lower slot replaces a higher one")

	h.Observe("a", h.StartRequest("a"), 500, true)
	require.True(t, h.MostPeersAheadOf(slot))
	h.Observe("a", h.StartRequest("a"), 0, false)
	require.False(t, h.MostPeersAheadOf(slot), "a failed observation deletes the sample")
}

func TestPeerHeadsForgetsAPeerOnlyWhenItsLastConnectionCloses(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a", "b", "c")
	c := remoteConn{remote: "a"}
	h.Observe("a", h.StartRequest("a"), 500, true)
	h.Observe("b", h.StartRequest("b"), 500, true)
	h.Observe("c", h.StartRequest("c"), 500, true)

	h.Disconnected(net, c)
	require.True(t, h.MostPeersAheadOf(slot))

	net.connected["a"] = false
	h.Disconnected(net, c)
	require.NotContains(t, h.sessions, peer.ID("a"), "the session does not outlive the last connection")
	net.connected["a"] = true
	require.False(t, h.MostPeersAheadOf(slot), "the sample does not outlive the last connection")

	net.connected["a"] = false
	h.Observe("a", h.StartRequest("a"), 500, true)
	net.connected["a"] = true
	require.False(t, h.MostPeersAheadOf(slot), "a result for a disconnected peer is dropped")
}

func TestPeerHeadsMajorityRule(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c", "d", "e", "f")
	require.False(t, h.MostPeersAheadOf(slot), "no samples")

	h.Observe("a", h.StartRequest("a"), 200, true)
	h.Observe("b", h.StartRequest("b"), 200, true)
	h.Observe("c", h.StartRequest("c"), 100, true)
	h.Observe("d", h.StartRequest("d"), 100, true)
	require.False(t, h.MostPeersAheadOf(slot), "2 of 4 is not a majority")

	h.Observe("c", h.StartRequest("c"), 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 4")

	h.Observe("e", h.StartRequest("e"), 0, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 5")
	h.Observe("f", h.StartRequest("f"), 0, true)
	require.False(t, h.MostPeersAheadOf(slot), "3 of 6 is not a majority")
}

func TestPeerHeadsNeedsSamplesFromHalfOfTheConnectedPeers(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c", "d", "e", "f", "g")
	for _, pid := range []peer.ID{"a", "b", "c"} {
		h.Observe(pid, h.StartRequest(pid), 200, true)
	}
	require.False(t, h.MostPeersAheadOf(slot), "3 samples among 7 connected peers")

	h.Observe("d", h.StartRequest("d"), 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "4 samples among 7 connected peers")
}

func TestPeerHeadsIgnoresSamplesOfPeersThatAreNoLongerConnected(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a", "b", "c", "d", "e")
	for pid, slot := range map[peer.ID]uint64{"a": 200, "b": 200, "c": 200, "d": 100, "e": 100} {
		h.Observe(pid, h.StartRequest(pid), slot, true)
	}
	require.True(t, h.MostPeersAheadOf(slot))

	net.connected["a"] = false
	net.connected["b"] = false
	require.False(t, h.MostPeersAheadOf(slot), "the disconnect notifications have not run yet")
}

func TestPeerHeadsCountsOnlyDialedPeers(t *testing.T) {
	newHost := func() host.Host {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = h.Close() })
		return h
	}
	local := newHost()
	heads := NewPeerHeads(local.Network())
	for range 3 {
		dialed := newHost()
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: dialed.ID(), Addrs: dialed.Addrs()}))
		heads.Observe(dialed.ID(), heads.StartRequest(dialed.ID()), 1000, true)
	}
	inboundPeers := make([]peer.ID, 3)
	for i := range inboundPeers {
		inbound := newHost()
		inboundPeers[i] = inbound.ID()
		require.NoError(t, inbound.Connect(t.Context(), peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}))
		require.Eventually(t, func() bool { return len(local.Network().ConnsToPeer(inbound.ID())) > 0 }, 5*time.Second, time.Millisecond)
		heads.Observe(inbound.ID(), heads.StartRequest(inbound.ID()), 2000, true)
	}
	require.False(t, heads.MostPeersAheadOf(1032), "inbound peers have no vote")

	for _, pid := range inboundPeers {
		heads.Observe(pid, heads.StartRequest(pid), 0, false)
	}
	require.True(t, heads.MostPeersAheadOf(999), "unsampled inbound peers do not count against the quorum")
}

func TestPeerHeadsNeedsAMinimumNumberOfDialedSamples(t *testing.T) {
	newHost := func() host.Host {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = h.Close() })
		return h
	}
	local := newHost()
	heads := NewPeerHeads(local.Network())
	dialed := newHost()
	require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: dialed.ID(), Addrs: dialed.Addrs()}))
	heads.Observe(dialed.ID(), heads.StartRequest(dialed.ID()), 1000, true)
	for range 10 {
		inbound := newHost()
		require.NoError(t, inbound.Connect(t.Context(), peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}))
		require.Eventually(t, func() bool { return len(local.Network().ConnsToPeer(inbound.ID())) > 0 }, 5*time.Second, time.Millisecond)
	}
	require.False(t, heads.MostPeersAheadOf(100), "one dialed peer must not decide alone")
}

func TestPeerHeadsIgnoresAResultOlderThanTheAppliedOne(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c")
	h.Observe("b", h.StartRequest("b"), 500, true)
	h.Observe("c", h.StartRequest("c"), 500, true)
	older, newer, newest := h.StartRequest("a"), h.StartRequest("a"), h.StartRequest("a")

	h.Observe("a", newer, 0, false)
	h.Observe("a", older, 500, true)
	require.False(t, h.MostPeersAheadOf(slot), "an older success does not bring a deleted sample back")

	h.Observe("a", newest, 500, true)
	require.True(t, h.MostPeersAheadOf(slot))
	h.Observe("a", older, 0, false)
	require.True(t, h.MostPeersAheadOf(slot), "an older failure does not delete a newer sample")
}

type overlapNetwork struct {
	network.Network
	conns map[peer.ID][]network.Conn
}

func (n overlapNetwork) Peers() []peer.ID {
	pids := make([]peer.ID, 0, len(n.conns))
	for pid := range n.conns {
		pids = append(pids, pid)
	}
	return pids
}

func (n overlapNetwork) ConnsToPeer(pid peer.ID) []network.Conn { return n.conns[pid] }

type numberedConn struct {
	outboundConn
	n int
}

func (numberedConn) RemotePeer() peer.ID { return "a" }

func TestPeerHeadsKeepsTheSampleAndRequestsAcrossOverlappingConnections(t *testing.T) {
	const slot = 100
	first, second := numberedConn{n: 1}, numberedConn{n: 2}
	net := overlapNetwork{conns: map[peer.ID][]network.Conn{"a": {first}, "b": {numberedConn{n: 3}}, "c": {numberedConn{n: 4}}}}
	h := NewPeerHeads(net)
	for _, pid := range []peer.ID{"a", "b", "c"} {
		h.Observe(pid, h.StartRequest(pid), 500, true)
	}
	inFlight := h.StartRequest("a")

	net.conns["a"] = []network.Conn{first, second}
	h.Connected(net, second)
	net.conns["a"] = []network.Conn{second}
	h.Disconnected(net, first)
	require.True(t, h.MostPeersAheadOf(slot), "the sample survives the overlap")

	h.Observe("a", inFlight, 0, false)
	require.False(t, h.MostPeersAheadOf(slot), "the request started before the overlap still applies")
}

// closingNetwork closes the connection to closing after the next time it is read.
type closingNetwork struct {
	overlapNetwork
	closing *peer.ID
}

func (n closingNetwork) ConnsToPeer(pid peer.ID) []network.Conn {
	conns := n.conns[pid]
	if pid == *n.closing {
		delete(n.conns, pid)
	}
	return conns
}

func TestPeerHeadsCountsAPeerAndItsSampleFromOneSnapshot(t *testing.T) {
	conns := make(map[peer.ID][]network.Conn)
	for i, pid := range []peer.ID{"a", "b", "c", "level", "e", "f", "g"} {
		conns[pid] = []network.Conn{numberedConn{n: i}}
	}
	net := closingNetwork{overlapNetwork: overlapNetwork{conns: conns}, closing: new(peer.ID)}
	h := NewPeerHeads(net)
	for pid, slot := range map[peer.ID]uint64{"a": 500, "b": 500, "c": 500, "level": 100} {
		h.Observe(pid, h.StartRequest(pid), slot, true)
	}

	*net.closing = "level"
	require.True(t, h.MostPeersAheadOf(100), "4 samples among 7 connected peers")
	require.True(t, h.MostPeersAheadOf(100), "3 samples among 6 connected peers")
}
