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

// PeerHeads keeps the latest valid head slot each connected peer reported in a status reply.
type PeerHeads struct {
	network.NoopNotifiee
	net       network.Network
	mu        sync.Mutex
	headSlots map[peer.ID]uint64
}

func NewPeerHeads(net network.Network) *PeerHeads {
	return &PeerHeads{net: net, headSlots: make(map[peer.ID]uint64)}
}

// Observe applies the result of a status request: a valid head replaces the sample, a failure
// deletes it. A result for a peer that is not connected is ignored.
func (h *PeerHeads) Observe(pid peer.ID, headSlot uint64, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !ok {
		delete(h.headSlots, pid)
		return
	}
	if h.net.Connectedness(pid) == network.Connected {
		h.headSlots[pid] = headSlot
	}
}

// MostPeersAheadOf reports whether more than half of the sampled peers have a head above slot,
// given that at least half of the connected peers are sampled. Only peers we dialed count: inbound
// peers choose us, so they could form a majority on their own.
func (h *PeerHeads) MostPeersAheadOf(slot uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	connected, sampled, ahead := 0, 0, 0
	for _, pid := range h.net.Peers() {
		if !slices.ContainsFunc(h.net.ConnsToPeer(pid), isOpenOutbound) {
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
	return 2*ahead > sampled && 2*sampled >= connected
}

func isOpenOutbound(c network.Conn) bool {
	return !c.IsClosed() && c.Stat().Direction == network.DirOutbound
}

func (h *PeerHeads) Disconnected(n network.Network, c network.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n.Connectedness(c.RemotePeer()) != network.Connected {
		delete(h.headSlots, c.RemotePeer())
	}
}
