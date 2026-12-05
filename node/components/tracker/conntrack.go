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
	"sync"
	"time"

	"github.com/anacrolix/torrent/tracker/udp"
	udpserver "github.com/anacrolix/torrent/tracker/udp/server"
)

// ConnectionIDTTL is how long an issued connection id stays usable. BEP 15
// puts it at two minutes.
const ConnectionIDTTL = 2 * time.Minute

var _ udpserver.ConnectionTracker = (*Connections)(nil)

type connKey struct {
	addr udpserver.ConnectionTrackerAddr
	id   udp.ConnectionId
}

// Connections remembers the connection ids this tracker issued and to whom.
//
// An id is only good from the address it was issued to. Without that binding a
// spoofed source address could announce, which turns the tracker into a
// reflector pointed at whoever was named.
type Connections struct {
	ttl time.Duration
	now func() time.Time

	mu     sync.Mutex
	issued map[connKey]time.Time
}

func NewConnections(ttl time.Duration) *Connections {
	if ttl <= 0 {
		ttl = ConnectionIDTTL
	}
	return &Connections{ttl: ttl, now: time.Now, issued: map[connKey]time.Time{}}
}

func (c *Connections) Add(_ context.Context, addr udpserver.ConnectionTrackerAddr, id udp.ConnectionId) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Issuing never stops, so shed on the way in: an open UDP port would
	// otherwise be an unbounded allocation.
	c.expireLocked()
	c.issued[connKey{addr: addr, id: id}] = c.now()
	return nil
}

func (c *Connections) Check(_ context.Context, addr udpserver.ConnectionTrackerAddr, id udp.ConnectionId) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.issued[connKey{addr: addr, id: id}]
	if !ok {
		return false, nil
	}
	if at.Before(c.now().Add(-c.ttl)) {
		delete(c.issued, connKey{addr: addr, id: id})
		return false, nil
	}
	return true, nil
}

// Len is how many ids are on the books, for tests and for a gauge.
func (c *Connections) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.issued)
}

func (c *Connections) expireLocked() {
	cutoff := c.now().Add(-c.ttl)
	for key, at := range c.issued {
		if at.Before(cutoff) {
			delete(c.issued, key)
		}
	}
}
