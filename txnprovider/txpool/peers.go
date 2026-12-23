// Copyright 2024 The Erigon Authors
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

package txpool

import (
	"sync"

	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type PeerID *typesproto.H512

// recentlyConnectedPeers buffers newly connected peers, so the new-peer sync reaches them all at once. A peer is listed
// per sentry and leaves the list when it disconnects or that sentry's peer event stream ends.
type recentlyConnectedPeers struct {
	peers map[fetchPeer]struct{}
	lock  sync.Mutex
}

// AddPeer lists a peer once per sentry, so a reconnect while the peer waits does not list it again.
func (l *recentlyConnectedPeers) AddPeer(sentry sentryproto.SentryClient, p PeerID) {
	l.lock.Lock()
	defer l.lock.Unlock()
	if l.peers == nil {
		l.peers = make(map[fetchPeer]struct{})
	}
	l.peers[fetchPeer{sentry, gointerfaces.ConvertH512ToHash(p)}] = struct{}{}
}

func (l *recentlyConnectedPeers) RemovePeer(sentry sentryproto.SentryClient, p PeerID) {
	l.lock.Lock()
	defer l.lock.Unlock()
	delete(l.peers, fetchPeer{sentry, gointerfaces.ConvertH512ToHash(p)})
}

func (l *recentlyConnectedPeers) RemoveSentry(sentry sentryproto.SentryClient) {
	l.lock.Lock()
	defer l.lock.Unlock()
	for p := range l.peers {
		if p.sentry == sentry {
			delete(l.peers, p)
		}
	}
}

func (l *recentlyConnectedPeers) Len() int {
	l.lock.Lock()
	defer l.lock.Unlock()
	return len(l.peers)
}

// Take returns the listed peers and empties the list.
func (l *recentlyConnectedPeers) Take() map[fetchPeer]struct{} {
	l.lock.Lock()
	defer l.lock.Unlock()
	peers := l.peers
	l.peers = nil
	return peers
}

// distinctPeerIDs returns each peer ID once, also for a peer listed through several sentries.
func distinctPeerIDs(listed map[fetchPeer]struct{}) []PeerID {
	ids := make(map[[64]byte]struct{}, len(listed))
	for peer := range listed {
		ids[peer.peerID] = struct{}{}
	}
	peers := make([]PeerID, 0, len(ids))
	for id := range ids {
		peers = append(peers, gointerfaces.ConvertHashToH512(id))
	}
	return peers
}
