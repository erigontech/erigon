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
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type PeerID *typesproto.H512

// recentlyConnectedPeers buffers the IDs of newly connected peers, so the new-peer sync reaches them all at once. It
// does not track disconnects: a peer that has left is skipped when the sync sends.
type recentlyConnectedPeers struct {
	peers  []PeerID
	listed map[[64]byte]struct{}
	lock   sync.Mutex
}

// AddPeer skips a peer that is already listed, so a peer that reconnects while it waits gets one sync.
func (l *recentlyConnectedPeers) AddPeer(p PeerID) {
	l.lock.Lock()
	defer l.lock.Unlock()
	id := gointerfaces.ConvertH512ToHash(p)
	if _, ok := l.listed[id]; ok {
		return
	}
	if l.listed == nil {
		l.listed = make(map[[64]byte]struct{})
	}
	l.listed[id] = struct{}{}
	l.peers = append(l.peers, p)
}

func (l *recentlyConnectedPeers) GetAndClean() []PeerID {
	l.lock.Lock()
	defer l.lock.Unlock()
	peers := l.peers
	l.peers, l.listed = nil, nil
	return peers
}
