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
	"encoding/hex"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/compose/composepb"
)

const (
	// MaxComposers bounds the composer processes served at once, the
	// sequencer's own aside.
	MaxComposers = 8
	// StrikeTickets is the number of tickets after a strike for which its
	// composer's blocks rank last.
	StrikeTickets = 32
	// NewlyJoinedTickets is the number of tickets, from a session's first,
	// for which its composer's blocks rank behind those of established
	// sessions.
	NewlyJoinedTickets = 32
	// ticketQueue bounds the tickets queued for one subscriber's writer.
	ticketQueue = 4
	// frameQueue bounds the outcome and dispose frames queued for it.
	frameQueue = 16
	// maxNameChars bounds a composer's name in the logs.
	maxNameChars = 64
)

// Instance names a composer process: the first 16 bytes of the keccak256 of
// the secret it chose when it started, so that only its holder acts in its
// session.
type Instance [16]byte

// InstanceOf returns the instance of secret.
func InstanceOf(secret []byte) Instance {
	var i Instance
	copy(i[:], crypto.Keccak256(secret))
	return i
}

func (i Instance) String() string { return "0x" + hex.EncodeToString(i[:]) }

// ticketOut is a ticket on its way to one session's writer, which sends it
// right after the head of its parent, unless deadline has passed by then.
type ticketOut struct {
	// ticket lacks its time left, which the writer sets.
	ticket   *composepb.Ticket
	deadline time.Time
}

// Standing is where a composer's blocks rank against the others', best
// first.
type Standing uint8

const (
	// Established is a session that joined over NewlyJoinedTickets tickets
	// ago, without a strike.
	Established Standing = iota
	// NewlyJoined is a session that joined within the last
	// NewlyJoinedTickets tickets, without a strike.
	NewlyJoined
	// Struck is a session a strike ranks last.
	Struck
)

// pace is a composer's pace on one kind of ticket: block tickets, or rich
// Sync ones.
type pace struct {
	// behind: it gave no usable answer in time to ticket setBy. A ticket of
	// this kind waits for it only while no block has arrived.
	behind bool
	// setBy is the newest ticket of this kind whose answer, or lack of one,
	// set behind; an older one's result does not change it.
	setBy uint64
}

// subscription is an open subscription of a session.
type subscription struct {
	id      uint64
	tickets chan ticketOut
	// frames are the outcome and dispose frames to write once, in order.
	frames chan *composepb.Frame
	// end takes the reason the subscription ends for, once.
	end chan string
}

// close ends the subscription's stream with reason.
func (s *subscription) close(reason string) {
	select {
	case s.end <- reason:
	default:
	}
}

// session is one composer process the sequencer serves, known by its
// instance.
type session struct {
	// id is unique within the sequencer process: a composer process whose
	// session was dropped comes back under another.
	id       uint64
	instance Instance
	// name is for the logs.
	name string
	// sub is the latest subscription, while it is open.
	sub *subscription
	// strikeUntil is the last ticket for which a strike ranks its blocks
	// last.
	strikeUntil uint64
	// firstTicket is the id of the next ticket when the session was created:
	// its blocks rank behind those of established sessions for the
	// NewlyJoinedTickets tickets from it. A reconnect keeps it.
	firstTicket         uint64
	blockPace, richPace pace
}

func (s *session) connected() bool { return s.sub != nil }

// queue queues out for the session's writer.
func (s *session) queue(out ticketOut) string {
	if s.sub == nil {
		return "the composer's subscription ended"
	}
	select {
	case s.sub.tickets <- out:
		return ""
	default:
		return "the composer's ticket queue is full"
	}
}

// queueFrame queues f for the session's writer, which sends it once, and says
// why when it cannot.
func (s *session) queueFrame(f *composepb.Frame) string {
	if s.sub == nil {
		return "the composer is disconnected"
	}
	select {
	case s.sub.frames <- f:
		return ""
	default:
		return "the composer's frame queue is full"
	}
}

// end ends its subscription, if one is open, with reason.
func (s *session) end(reason string) {
	if s.sub != nil {
		s.sub.close(reason)
		s.sub = nil
	}
}

// sessions are the composer processes served, oldest first, at most
// MaxComposers and own. The caller serializes access.
type sessions struct {
	table []*session
	// own is the composer in the sequencer's process, which always has a
	// place; nil for none.
	own              *Instance
	nextSubscription uint64
	// lastSession is the id of the last session created.
	lastSession uint64
}

// joined is a subscription subscribe took.
type joined struct {
	id                   uint64
	name                 string
	session, firstTicket uint64
	tickets              <-chan ticketOut
	frames               <-chan *composepb.Frame
	ended                <-chan string
	// fresh: the process got a new session.
	fresh bool
	// replaced is its older subscription, which this one ends; evicted the
	// disconnected session dropped to make room.
	replaced *subscription
	evicted  *session
}

// subscribe serves composer process instance, named name, on a new
// subscription in its own session, which keeps its id and first ticket, or in
// a new one whose first ticket is nextTicket, taking the place of the oldest
// disconnected one when the table is full. It fails RESOURCE_EXHAUSTED while
// MaxComposers sessions are connected; own neither counts nor leaves.
func (s *sessions) subscribe(instance Instance, name string, nextTicket uint64) (joined, error) {
	existing := s.get(instance)
	var evicted *session
	others := len(s.table)
	if s.own != nil && s.get(*s.own) != nil {
		others--
	}
	if existing == nil && !s.isOwn(instance) && others >= MaxComposers {
		i := slices.IndexFunc(s.table, func(t *session) bool { return !t.connected() && !s.isOwn(t.instance) })
		if i < 0 {
			return joined{}, status.Errorf(codes.ResourceExhausted, "the table of composers is full: %d are connected", MaxComposers)
		}
		evicted = s.table[i]
		s.table = slices.Delete(s.table, i, i+1)
	}
	sub := &subscription{id: s.nextSubscription, tickets: make(chan ticketOut, ticketQueue), frames: make(chan *composepb.Frame, frameQueue), end: make(chan string, 1)}
	s.nextSubscription++
	j := joined{id: sub.id, tickets: sub.tickets, frames: sub.frames, ended: sub.end, fresh: existing == nil, evicted: evicted}
	if existing != nil {
		existing.name = logName(name, instance)
		j.replaced, existing.sub = existing.sub, sub
	} else {
		s.lastSession++
		existing = &session{id: s.lastSession, instance: instance, name: logName(name, instance), sub: sub, firstTicket: nextTicket}
		s.table = append(s.table, existing)
	}
	j.name, j.session, j.firstTicket = existing.name, existing.id, existing.firstTicket
	return j, nil
}

func (s *sessions) isOwn(instance Instance) bool { return s.own != nil && *s.own == instance }

func (s *sessions) get(instance Instance) *session {
	for _, t := range s.table {
		if t.instance == instance {
			return t
		}
	}
	return nil
}

// in returns the session id of instance, nil once it is gone, also when the
// process came back in a new session.
func (s *sessions) in(instance Instance, id uint64) *session {
	if t := s.get(instance); t != nil && t.id == id {
		return t
	}
	return nil
}

// current returns the session whose open subscription is id.
func (s *sessions) current(id uint64) *session {
	for _, t := range s.table {
		if t.sub != nil && t.sub.id == id {
			return t
		}
	}
	return nil
}

// unsubscribe ends subscription id; its session stays, disconnected.
func (s *sessions) unsubscribe(id uint64) {
	if t := s.current(id); t != nil {
		t.sub = nil
	}
}

// connected returns the connected sessions, oldest first.
func (s *sessions) connected() []*session {
	var out []*session
	for _, t := range s.table {
		if t.connected() {
			out = append(out, t)
		}
	}
	return out
}

// keptUp records that instance gave a usable answer in time to ticket id,
// rich or not: it is not behind on tickets of that kind, unless a newer one
// set that pace.
func (s *sessions) keptUp(instance Instance, id uint64, rich bool) {
	if p, _ := s.paced(instance, id, rich); p != nil {
		p.behind = false
	}
}

// fellBehind records that instance gave no usable answer in time to ticket
// id: it is behind on tickets of that kind, unless a newer one set that
// pace. It returns the session's name when it was not behind on them until
// now.
func (s *sessions) fellBehind(instance Instance, id uint64, rich bool) (string, bool) {
	p, name := s.paced(instance, id, rich)
	if p == nil || p.behind {
		return "", false
	}
	p.behind = true
	return name, true
}

// paced returns the pace of instance on the kind of ticket id, which that
// ticket sets unless a newer one of the kind set it, with the session's
// name.
func (s *sessions) paced(instance Instance, id uint64, rich bool) (*pace, string) {
	t := s.get(instance)
	if t == nil {
		return nil, ""
	}
	p := &t.blockPace
	if rich {
		p = &t.richPace
	}
	if id < p.setBy {
		return nil, ""
	}
	p.setBy = id
	return p, t.name
}

// strike ranks the blocks of instance last for the StrikeTickets tickets
// after ticket.
func (s *sessions) strike(instance Instance, ticket uint64) {
	if t := s.get(instance); t != nil {
		t.strikeUntil = ticket + StrikeTickets
	}
}

// standing returns where the blocks of instance rank for ticket. A composer
// whose session was dropped after it answered ranks as newly joined: nothing
// records how long it has been served.
func (s *sessions) standing(instance Instance, ticket uint64) Standing {
	t := s.get(instance)
	switch {
	case t == nil:
		return NewlyJoined
	case ticket <= t.strikeUntil:
		return Struck
	case ticket < t.firstTicket+NewlyJoinedTickets:
		return NewlyJoined
	}
	return Established
}

// logName returns the name the logs show for composer process instance:
// name, capped and cleaned, or its instance's first four bytes.
func logName(name string, instance Instance) string {
	if strings.TrimSpace(name) == "" {
		return hex.EncodeToString(instance[:4])
	}
	return logText(name, maxNameChars)
}

// logText returns text a composer sent as the logs show it: its first
// maxChars characters, control characters replaced.
func logText(text string, maxChars int) string {
	var b strings.Builder
	for i, r := range []rune(text) {
		if i == maxChars {
			break
		}
		if unicode.IsControl(r) {
			r = utf8.RuneError
		}
		b.WriteRune(r)
	}
	return b.String()
}
