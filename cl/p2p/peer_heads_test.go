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
	h, _ := connectedHeads("a")

	h.Observe("a", 500, true)
	require.True(t, h.MostPeersAheadOf(slot))

	h.Observe("a", 50, true)
	require.False(t, h.MostPeersAheadOf(slot), "a lower slot replaces a higher one")

	h.Observe("a", 500, true)
	require.True(t, h.MostPeersAheadOf(slot))
	h.Observe("a", 0, false)
	require.False(t, h.MostPeersAheadOf(slot), "a failed observation deletes the sample")
}

func TestPeerHeadsForgetsAPeerOnlyWhenItsLastConnectionCloses(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a")
	c := remoteConn{remote: "a"}
	h.Observe("a", 500, true)

	h.Disconnected(net, c)
	require.True(t, h.MostPeersAheadOf(slot))

	net.connected["a"] = false
	h.Disconnected(net, c)
	net.connected["a"] = true
	require.False(t, h.MostPeersAheadOf(slot), "the sample does not outlive the last connection")

	net.connected["a"] = false
	h.Observe("a", 500, true)
	net.connected["a"] = true
	require.False(t, h.MostPeersAheadOf(slot), "a result for a disconnected peer is dropped")
}

func TestPeerHeadsMajorityRule(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c", "d", "e", "f")
	require.False(t, h.MostPeersAheadOf(slot), "no samples")

	h.Observe("a", 200, true)
	h.Observe("b", 200, true)
	h.Observe("c", 100, true)
	h.Observe("d", 100, true)
	require.False(t, h.MostPeersAheadOf(slot), "2 of 4 is not a majority")

	h.Observe("c", 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 4")

	h.Observe("e", 0, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 5")
	h.Observe("f", 0, true)
	require.False(t, h.MostPeersAheadOf(slot), "3 of 6 is not a majority")
}

func TestPeerHeadsNeedsSamplesFromHalfOfTheConnectedPeers(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c")
	h.Observe("a", 200, true)
	require.False(t, h.MostPeersAheadOf(slot), "1 sample among 3 connected peers")

	h, _ = connectedHeads("a", "b", "c", "d")
	h.Observe("a", 200, true)
	h.Observe("b", 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "2 samples among 4 connected peers")
}

func TestPeerHeadsIgnoresSamplesOfPeersThatAreNoLongerConnected(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a", "b", "c")
	h.Observe("a", 200, true)
	h.Observe("b", 200, true)
	h.Observe("c", 100, true)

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
	for range 2 {
		dialed := newHost()
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: dialed.ID(), Addrs: dialed.Addrs()}))
		heads.Observe(dialed.ID(), 1000, true)
	}
	inboundPeers := make([]peer.ID, 3)
	for i := range inboundPeers {
		inbound := newHost()
		inboundPeers[i] = inbound.ID()
		require.NoError(t, inbound.Connect(t.Context(), peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}))
		require.Eventually(t, func() bool { return len(local.Network().ConnsToPeer(inbound.ID())) > 0 }, 5*time.Second, time.Millisecond)
		heads.Observe(inbound.ID(), 2000, true)
	}
	require.False(t, heads.MostPeersAheadOf(1032), "inbound peers have no vote")

	for _, pid := range inboundPeers {
		heads.Observe(pid, 0, false)
	}
	require.True(t, heads.MostPeersAheadOf(999), "unsampled inbound peers do not count against the quorum")
}
