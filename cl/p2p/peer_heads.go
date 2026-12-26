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

// session is the period in which a peer had open connections without a gap: its head sample and
// the status requests started in it belong together.
type session struct {
	conns    []network.Conn
	headSlot uint64
	sampled  bool
	applied  uint64 // newest request number applied
}

// Request ties a status request to the session it started in.
type Request struct {
	session *session
	number  uint64
}

// PeerHeads keeps the latest valid head slot each connected peer reported in a status reply.
type PeerHeads struct {
	network.NoopNotifiee
	net      network.Network
	mu       sync.Mutex
	requests uint64
	sessions map[peer.ID]*session
}

func NewPeerHeads(net network.Network) *PeerHeads {
	return &PeerHeads{net: net, sessions: make(map[peer.ID]*session)}
}

// current returns the peer's session, or nil if it has no open connection. The session carries over
// only while an open connection is one it already knew; libp2p runs notifiees in no fixed order, so
// every entry point must call it. open is the result of OpenConns, read with mu held.
func (h *PeerHeads) current(pid peer.ID, open []network.Conn) *session {
	if len(open) == 0 {
		delete(h.sessions, pid)
		return nil
	}
	s := h.sessions[pid]
	if s == nil || !slices.ContainsFunc(open, func(c network.Conn) bool { return slices.Contains(s.conns, c) }) {
		s = &session{}
		h.sessions[pid] = s
	}
	s.conns = open
	return s
}

// StartRequest numbers a status request to the peer. Call it before sending the request.
func (h *PeerHeads) StartRequest(pid peer.ID) Request {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.requests++
	return Request{session: h.current(pid, OpenConns(h.net, pid)), number: h.requests}
}

// Observe applies the result of a status request: a valid head replaces the sample, a failure
// deletes it. A result from an earlier session of the peer, or older than one already applied, is
// ignored.
func (h *PeerHeads) Observe(pid peer.ID, request Request, headSlot uint64, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.current(pid, OpenConns(h.net, pid))
	if s == nil || s != request.session || request.number < s.applied {
		return
	}
	s.applied = request.number
	s.headSlot, s.sampled = headSlot, ok
}

// MostPeersAheadOf reports whether more than half of the sampled peers have a head above slot,
// given that at least minSampledPeers and at least half of the connected peers are sampled. Only
// peers we dialed count: inbound peers choose us, so they could form a majority on their own.
func (h *PeerHeads) MostPeersAheadOf(slot uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	connected, sampled, ahead := 0, 0, 0
	for _, pid := range h.net.Peers() {
		open := OpenConns(h.net, pid)
		if len(open) == 0 || PeerIsInbound(open) {
			continue
		}
		connected++
		s := h.current(pid, open)
		if !s.sampled {
			continue
		}
		sampled++
		if s.headSlot > slot {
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

func (h *PeerHeads) Connected(_ network.Network, c network.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.current(c.RemotePeer(), OpenConns(h.net, c.RemotePeer()))
}

func (h *PeerHeads) Disconnected(_ network.Network, c network.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.current(c.RemotePeer(), OpenConns(h.net, c.RemotePeer()))
}
