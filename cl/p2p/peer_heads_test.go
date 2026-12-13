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

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

var headsEpoch = time.Unix(1000, 0)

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

	h.Observe("a", headsEpoch, 500, true)
	require.True(t, h.MostPeersAheadOf(slot))

	h.Observe("a", headsEpoch.Add(time.Second), 50, true)
	require.False(t, h.MostPeersAheadOf(slot), "a lower slot replaces a higher one")

	h.Observe("a", headsEpoch.Add(2*time.Second), 500, true)
	require.True(t, h.MostPeersAheadOf(slot))
	h.Observe("a", headsEpoch.Add(3*time.Second), 0, false)
	require.False(t, h.MostPeersAheadOf(slot), "a failed observation deletes the sample")
}

func TestPeerHeadsIgnoresAnOlderResult(t *testing.T) {
	const slot = 100
	t.Run("old success after new success", func(t *testing.T) {
		h, _ := connectedHeads("a")
		h.Observe("a", headsEpoch.Add(time.Second), 500, true)
		h.Observe("a", headsEpoch, 50, true)
		require.True(t, h.MostPeersAheadOf(slot))
	})
	t.Run("old success after new failure", func(t *testing.T) {
		h, _ := connectedHeads("a")
		h.Observe("a", headsEpoch.Add(time.Second), 0, false)
		h.Observe("a", headsEpoch, 500, true)
		require.False(t, h.MostPeersAheadOf(slot))
	})
	t.Run("old failure after new success", func(t *testing.T) {
		h, _ := connectedHeads("a")
		h.Observe("a", headsEpoch.Add(time.Second), 500, true)
		h.Observe("a", headsEpoch, 0, false)
		require.True(t, h.MostPeersAheadOf(slot))
	})
	t.Run("a result with the same start time applies", func(t *testing.T) {
		h, _ := connectedHeads("a")
		h.Observe("a", headsEpoch.Add(time.Second), 0, false)
		h.Observe("a", headsEpoch, 0, false)
		h.Observe("a", headsEpoch.Add(time.Second), 500, true)
		require.True(t, h.MostPeersAheadOf(slot), "a result as new as the last one still applies")
	})
}

func TestPeerHeadsAcceptsAResultBeforeAnyConnectedNotification(t *testing.T) {
	h, _ := connectedHeads("a")
	h.Observe("a", headsEpoch, 500, true)
	require.True(t, h.MostPeersAheadOf(100))
}

func TestPeerHeadsDropsAResultForAPeerThatIsNotConnected(t *testing.T) {
	h, _ := connectedHeads("a")
	h.Observe("b", headsEpoch, 500, true)
	require.False(t, h.MostPeersAheadOf(100))
}

func TestPeerHeadsForgetsAPeerOnlyWhenItsLastConnectionCloses(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a")
	c := remoteConn{remote: "a"}
	h.Observe("a", headsEpoch.Add(time.Second), 500, true)

	h.Disconnected(net, c)
	require.True(t, h.MostPeersAheadOf(slot))

	net.connected["a"] = false
	h.Disconnected(net, c)
	require.False(t, h.MostPeersAheadOf(slot))

	h.Observe("a", headsEpoch.Add(2*time.Second), 500, true)
	require.False(t, h.MostPeersAheadOf(slot), "a result for a disconnected peer is dropped")

	net.connected["a"] = true
	h.Observe("a", headsEpoch, 500, true)
	require.True(t, h.MostPeersAheadOf(slot), "the ordering state of the old connection is gone")
}

func TestPeerHeadsMajorityRule(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c", "d", "e", "f")
	require.False(t, h.MostPeersAheadOf(slot), "no samples")

	h.Observe("a", headsEpoch, 200, true)
	h.Observe("b", headsEpoch, 200, true)
	h.Observe("c", headsEpoch, 100, true)
	h.Observe("d", headsEpoch, 100, true)
	require.False(t, h.MostPeersAheadOf(slot), "2 of 4 is not a majority")

	h.Observe("c", headsEpoch.Add(2*time.Second), 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 4")

	h.Observe("e", headsEpoch, 0, true)
	require.True(t, h.MostPeersAheadOf(slot), "3 of 5")
	h.Observe("f", headsEpoch, 0, true)
	require.False(t, h.MostPeersAheadOf(slot), "3 of 6 is not a majority")
}

func TestPeerHeadsNeedsSamplesFromHalfOfTheConnectedPeers(t *testing.T) {
	const slot = 100
	h, _ := connectedHeads("a", "b", "c")
	h.Observe("a", headsEpoch, 200, true)
	require.False(t, h.MostPeersAheadOf(slot), "1 sample among 3 connected peers")

	h, _ = connectedHeads("a", "b", "c", "d")
	h.Observe("a", headsEpoch, 200, true)
	h.Observe("b", headsEpoch, 200, true)
	require.True(t, h.MostPeersAheadOf(slot), "2 samples among 4 connected peers")
}

func TestPeerHeadsIgnoresSamplesOfPeersThatAreNoLongerConnected(t *testing.T) {
	const slot = 100
	h, net := connectedHeads("a", "b", "c")
	h.Observe("a", headsEpoch, 200, true)
	h.Observe("b", headsEpoch, 200, true)
	h.Observe("c", headsEpoch, 100, true)

	net.connected["a"] = false
	net.connected["b"] = false
	require.False(t, h.MostPeersAheadOf(slot), "the disconnect notifications have not run yet")
}
