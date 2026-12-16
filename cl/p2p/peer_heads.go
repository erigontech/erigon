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
	"slices"
	"sync"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// minSampledPeers is the least number of sampled dialed peers that can decide: a majority of three
// needs two independent peers.
const minSampledPeers = 3

// PeerHeads keeps the latest valid head slot each connected peer reported in a status reply.
type PeerHeads struct {
	network.NoopNotifiee
	net       network.Network
	mu        sync.Mutex
	headSlots map[peer.ID]uint64
	requests  uint64
	applied   map[peer.ID]uint64 // newest request number applied per connected peer
}

func NewPeerHeads(net network.Network) *PeerHeads {
	return &PeerHeads{net: net, headSlots: make(map[peer.ID]uint64), applied: make(map[peer.ID]uint64)}
}

// StartRequest numbers a status request. Call it before sending the request.
func (h *PeerHeads) StartRequest() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.requests++
	return h.requests
}

// Observe applies the result of the status request with the given number: a valid head replaces the
// sample, a failure deletes it. A result older than one already applied for the peer, and a result
// for a peer that is not connected, are ignored.
func (h *PeerHeads) Observe(pid peer.ID, request, headSlot uint64, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.net.Connectedness(pid) != network.Connected || request < h.applied[pid] {
		return
	}
	h.applied[pid] = request
	if ok {
		h.headSlots[pid] = headSlot
	} else {
		delete(h.headSlots, pid)
	}
}

// MostPeersAheadOf reports whether more than half of the sampled peers have a head above slot,
// given that at least minSampledPeers and at least half of the connected peers are sampled. Only
// peers we dialed count: inbound peers choose us, so they could form a majority on their own.
func (h *PeerHeads) MostPeersAheadOf(slot uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	connected, sampled, ahead := 0, 0, 0
	for _, pid := range h.net.Peers() {
		if !IsDialedPeer(h.net, pid) {
			continue
		}
		connected++
		headSlot, ok := h.headSlots[pid]
		if !ok {
			continue
		}
		sampled++
		if headSlot > slot {
			ahead++
		}
	}
	return 2*ahead > sampled && sampled >= minSampledPeers && 2*sampled >= connected
}

// PeerIsInbound reports whether the peer, which has open connections, dialed us.
func PeerIsInbound(conns []network.Conn) bool {
	return len(conns) > 0 && conns[0].Stat().Direction != network.DirOutbound
}

// OpenConns leaves out connections that are closed but not yet removed from the network.
func OpenConns(n network.Network, pid peer.ID) []network.Conn {
	return slices.DeleteFunc(n.ConnsToPeer(pid), network.Conn.IsClosed)
}

// IsDialedPeer reports whether we dialed the connected peer.
func IsDialedPeer(n network.Network, pid peer.ID) bool {
	conns := OpenConns(n, pid)
	return len(conns) > 0 && !PeerIsInbound(conns)
}

func (h *PeerHeads) Disconnected(n network.Network, c network.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n.Connectedness(c.RemotePeer()) != network.Connected {
		delete(h.headSlots, c.RemotePeer())
		delete(h.applied, c.RemotePeer())
	}
}
