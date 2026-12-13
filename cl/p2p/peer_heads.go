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
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

type peerHead struct {
	headSlot uint64
	sampled  bool
	// appliedAt is the start time of the newest request whose result was applied.
	appliedAt time.Time
}

// PeerHeads keeps the latest valid head slot each connected peer reported in a status reply.
// A peer has an entry only while it has an open connection.
type PeerHeads struct {
	net   network.Network
	mu    sync.Mutex
	peers map[peer.ID]*peerHead
}

func NewPeerHeads(net network.Network) *PeerHeads {
	return &PeerHeads{net: net, peers: make(map[peer.ID]*peerHead)}
}

// Observe applies the result of a status request that started at startedAt: a valid head replaces
// the sample, a failure deletes it. A result for a peer that is not connected, or older than the
// last applied one, is ignored.
func (h *PeerHeads) Observe(pid peer.ID, startedAt time.Time, headSlot uint64, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.net.Connectedness(pid) != network.Connected {
		return
	}
	p, found := h.peers[pid]
	if !found {
		p = &peerHead{}
		h.peers[pid] = p
	}
	if startedAt.Before(p.appliedAt) {
		return
	}
	p.appliedAt = startedAt
	p.headSlot, p.sampled = headSlot, ok
}

// MostPeersAheadOf reports whether more than half of the sampled peers have a head above slot,
// given that at least half of the connected peers are sampled.
func (h *PeerHeads) MostPeersAheadOf(slot uint64) bool {
	connected := 0
	for _, pid := range h.net.Peers() {
		if h.net.Connectedness(pid) == network.Connected {
			connected++
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sampled, ahead := 0, 0
	for pid, p := range h.peers {
		if !p.sampled || h.net.Connectedness(pid) != network.Connected {
			continue
		}
		sampled++
		if p.headSlot > slot {
			ahead++
		}
	}
	return 2*ahead > sampled && 2*sampled >= connected
}

func (h *PeerHeads) Disconnected(n network.Network, c network.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n.Connectedness(c.RemotePeer()) != network.Connected {
		delete(h.peers, c.RemotePeer())
	}
}

func (h *PeerHeads) Connected(network.Network, network.Conn)   {}
func (h *PeerHeads) Listen(network.Network, ma.Multiaddr)      {}
func (h *PeerHeads) ListenClose(network.Network, ma.Multiaddr) {}
