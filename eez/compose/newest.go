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

package compose

import (
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
)

// ticketIn is a ticket as this process took it: from sequencer process
// Sequencer, due by Deadline on this process's clock, counted from its
// arrival.
type ticketIn struct {
	Ticket    *composepb.Ticket
	Sequencer Instance
	Deadline  time.Time
}

// NewestTicket holds the newest ticket the producer has not taken. The
// sequencer closes a ticket when it issues the next, so a later ticket
// takes the place of one not taken.
type NewestTicket struct {
	mu      sync.Mutex
	waiting *ticketIn
	// arrived has a value after each put.
	arrived chan struct{}
}

// NewNewestTicket returns an empty place for a ticket.
func NewNewestTicket() *NewestTicket { return &NewestTicket{arrived: make(chan struct{}, 1)} }

// put puts t in place of the ticket waiting, and returns that one,
// superseded.
func (n *NewestTicket) put(t *ticketIn) *ticketIn {
	n.mu.Lock()
	old := n.waiting
	n.waiting = t
	n.mu.Unlock()
	select {
	case n.arrived <- struct{}{}:
	default:
	}
	return old
}

// peek returns the ticket waiting, nil for none; it stays.
func (n *NewestTicket) peek() *ticketIn {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.waiting
}

// take takes t if it is still the ticket waiting.
func (n *NewestTicket) take(t *ticketIn) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if t == nil || n.waiting != t {
		return false
	}
	n.waiting = nil
	return true
}

// superseded logs t, which gets no answer: ticket later arrived after it,
// so the sequencer has closed it.
func superseded(logger log.Logger, t *ticketIn, later uint64) {
	logger.Info("[eez] ticket superseded, not answered", "event", "eez.composer.ticket.superseded",
		"ticket", t.Ticket.GetId(), "kind", kindName(t.Ticket), "supersededBy", later)
}
