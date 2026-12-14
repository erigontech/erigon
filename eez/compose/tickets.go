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
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/execution/types"
)

// How the sequencer chooses a ticket's block: Submit checks each answer, and
// one that fails is refused and never ranked. rank orders the blocks that
// pass: those of composers with a strike last; before them, those of
// sessions within their first NewlyJoinedTickets tickets; then the most gas
// used, as the composer claims it; then the earlier answer. takeBest imports
// them in that order, with no fork choice, and takes the first the node
// accepts: the first is tried always, each other only before the ticket's
// deadline. The same block from several composers is imported once. A block
// the node refuses strikes the composer of each answer tried that carries
// it: its blocks rank last for the StrikeTickets tickets after, but a strike
// never excludes them.

// closedMax bounds the closed tickets remembered, each until its deadline:
// an answer in time still says whether its composer keeps up.
const closedMax = 1024

// answerKind is what a checked answer carries.
type answerKind uint8

const (
	answerBlock answerKind = iota
	// answerNothing: no Sync block with cross-chain effects.
	answerNothing
	answerNotReady
	answerFailed
	answerRefused
)

// checked is a composer's answer to a ticket, checked.
type checked struct {
	kind answerKind
	// block is the block it carries and bytes the size of its encoding;
	// rich, of a rich Sync block, the answer, and digest that of its whole
	// message.
	block  *types.Block
	bytes  int
	rich   *composepb.RichSyncBlock
	digest common.Hash
	// reason is why it carries none.
	reason string
}

// usable reports a block that passed the checks, or "nothing to compose".
func (c checked) usable() bool { return c.kind == answerBlock || c.kind == answerNothing }

// received is one composer's answer to a ticket, checked.
type received struct {
	composer Instance
	// numbering is that of the composer's session when it arrived, which
	// its outcome is sent in.
	numbering uint64
	name      string
	// arrival is its place among the ticket's answers, from 0.
	arrival uint32
	gasUsed uint64
	answer  checked
}

// collected is what came of a ticket by the time it closed.
type collected struct {
	// answers in the order they arrived.
	answers []received
	// silent names each composer that gave no answer, and why.
	silent [][2]string
	// ranToDeadline: it closed at its deadline, not early on its answers.
	ranToDeadline bool
}

// answering is where a composer stands on the open ticket.
type answering uint8

const (
	awaited answering = iota
	// checking: its answer arrived in time and is being checked.
	checking
	recorded
	// sessionEnded: its session ended during the checks of its answer.
	sessionEnded
)

// target is one composer a ticket went to.
type target struct {
	composer Instance
	name     string
	// waited: it was not behind on tickets of this kind at the issue, so
	// the ticket waits for its answer.
	waited bool
	// unqueued is why the ticket was not queued for its writer.
	unqueued  string
	answering answering
}

// openTicket is the ticket open for answers, at most one.
type openTicket struct {
	ticket *composepb.Ticket
	rich   bool
	// inputs are the header inputs of the block asked for.
	inputs   deriver.HeaderInputs
	deadline time.Time
	// allowed is the time from its issue to its deadline.
	allowed time.Duration
	targets []*target
	answers []received
	// arrived counts the answers arrived, checked or not.
	arrived uint32
	// notify wakes the collector when a target moves on.
	notify chan struct{}
}

// wake wakes the ticket's collector.
func (o *openTicket) wake() {
	select {
	case o.notify <- struct{}{}:
	default:
	}
}

// awaits reports whether the ticket stays open: an answer is being checked,
// or a composer it reached may still answer and either it waits for that
// one or no block has arrived. "Nothing to compose" closes no ticket early.
func (o *openTicket) awaits() bool {
	mayAnswer := func(t *target) bool { return t.answering == awaited && t.unqueued == "" }
	block := slices.ContainsFunc(o.answers, func(r received) bool { return r.answer.kind == answerBlock })
	for _, t := range o.targets {
		if t.answering == checking || (mayAnswer(t) && (t.waited || !block)) {
			return true
		}
	}
	return false
}

// closedTicket is a closed ticket, the composers it went to and those that
// answered it.
type closedTicket struct {
	ticket   *composepb.Ticket
	rich     bool
	inputs   deriver.HeaderInputs
	deadline time.Time
	targets  []Instance
	answered []Instance
}

// closed returns the ticket closed with deadline.
func (o *openTicket) closed(deadline time.Time) closedTicket {
	c := closedTicket{ticket: o.ticket, rich: o.rich, inputs: o.inputs, deadline: deadline}
	for _, t := range o.targets {
		c.targets = append(c.targets, t.composer)
		if t.answering != awaited {
			c.answered = append(c.answered, t.composer)
		}
	}
	return c
}

// arrived is an answer whose arrival was taken, to be checked.
type arrived struct {
	ticket    *composepb.Ticket
	rich      bool
	inputs    deriver.HeaderInputs
	composer  Instance
	numbering uint64
	name      string
	arrival   uint32
	// closedEarly is why it is late: its ticket closed early, so it only
	// says whether its composer keeps up.
	closedEarly string
}

// kindName names the kind of ticket t.
func kindName(t *composepb.Ticket) string {
	switch t.GetKind().(type) {
	case *composepb.Ticket_Future:
		return "future"
	case *composepb.Ticket_SyncPlain:
		return "sync_plain"
	case *composepb.Ticket_Sync:
		return "sync"
	}
	return "live"
}

// rank orders answers best first: by the standing of their composers, then
// the most gas used, then the earlier answer.
func rank(answers []received, standing func(Instance) Standing) {
	slices.SortStableFunc(answers, func(a, b received) int {
		return cmp.Or(cmp.Compare(standing(a.composer), standing(b.composer)), cmp.Compare(b.gasUsed, a.gasUsed), cmp.Compare(a.arrival, b.arrival))
	})
}

// describe joins the composers' reasons in one line.
func describe(reasons [][2]string) string {
	if len(reasons) == 1 {
		return reasons[0][1]
	}
	lines := make([]string, len(reasons))
	for i, r := range reasons {
		lines[i] = r[0] + ": " + r[1]
	}
	return strings.Join(lines, "; ")
}

// issue queues t, of the block whose header inputs are in, for every
// connected composer and opens it under the next id until deadline, allowed
// after its issue; the reason when it went to no composer.
func (r *Remote) issueTicket(t *composepb.Ticket, rich bool, in deriver.HeaderInputs, deadline time.Time, allowed time.Duration) (*openTicket, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := r.lastTicket + 1
	t.Id = &id
	o := &openTicket{ticket: t, rich: rich, inputs: in, deadline: deadline, allowed: allowed, notify: make(chan struct{}, 1)}
	for _, s := range r.sessions.connected() {
		p := s.blockPace
		if rich {
			p = s.richPace
		}
		o.targets = append(o.targets, &target{composer: s.instance, name: s.name, waited: !p.behind, unqueued: s.queue(ticketOut{ticket: t, deadline: deadline})})
	}
	if !slices.ContainsFunc(o.targets, func(t *target) bool { return t.unqueued == "" }) {
		if len(o.targets) == 0 {
			return nil, "no composer is connected"
		}
		reasons := make([][2]string, len(o.targets))
		for i, t := range o.targets {
			reasons[i] = [2]string{t.name, t.unqueued}
		}
		return nil, describe(reasons)
	}
	r.lastTicket = id
	// The sequencer asks for one block at a time: a ticket still open lost
	// its collector.
	if r.openTicket != nil {
		r.logger.Warn("[eez] ticket still open when the next was issued; closed it", "event", "eez.sequencer.ticket.abandoned",
			"ticket", r.openTicket.ticket.GetId(), "kind", kindName(r.openTicket.ticket), "next", id)
		r.close(r.openTicket.closed(time.Now()))
	}
	r.openTicket = o
	return o, ""
}

// gather waits until o's deadline or until it awaits no more, then closes it.
func (r *Remote) gather(o *openTicket) collected {
	timer := time.NewTimer(time.Until(o.deadline))
	defer timer.Stop()
	for {
		r.mu.Lock()
		awaits := r.openTicket == o && o.awaits()
		r.mu.Unlock()
		if !awaits {
			break
		}
		select {
		case <-o.notify:
			continue
		case <-timer.C:
		}
		break
	}
	return r.closeTicket(o)
}

// closeTicket closes o and returns the answers recorded and why each other
// composer gave none. A composer it was not queued for, or that gave no
// answer by the deadline, falls behind on tickets of its kind.
func (r *Remote) closeTicket(o *openTicket) collected {
	r.mu.Lock()
	if r.openTicket != o {
		r.mu.Unlock()
		return collected{}
	}
	r.openTicket = nil
	expired := !time.Now().Before(o.deadline)
	r.close(o.closed(o.deadline))
	c := collected{answers: o.answers, ranToDeadline: expired}
	type fell struct {
		composer     Instance
		name, reason string
	}
	var behind []fell
	for _, t := range o.targets {
		var reason string
		switch t.answering {
		case recorded:
			continue
		case checking:
			reason = "its answer was still being checked at the deadline"
		case sessionEnded:
			reason = "its session ended while its answer was checked"
		default:
			switch {
			case t.unqueued != "":
				reason = t.unqueued
			case !expired:
				reason = "the ticket closed early, on another composer's block"
			default:
				reason = fmt.Sprintf("no answer within %d ms", o.allowed.Milliseconds())
			}
			if expired || t.unqueued != "" {
				if name, ok := r.sessions.fellBehind(t.composer, o.ticket.GetId(), o.rich); ok {
					behind = append(behind, fell{t.composer, name, reason})
				}
			}
		}
		c.silent = append(c.silent, [2]string{t.name, reason})
	}
	r.mu.Unlock()
	for _, f := range behind {
		r.fellBehind(o.ticket, o.rich, f.composer, f.name, f.reason)
	}
	return c
}

// close remembers c until its deadline, the newest closedMax at most; r.mu
// is held.
func (r *Remote) close(c closedTicket) {
	now := time.Now()
	r.closed = slices.DeleteFunc(r.closed, func(c closedTicket) bool { return now.After(c.deadline) })
	if len(r.closed) >= closedMax {
		r.closed = r.closed[1:]
	}
	r.closed = append(r.closed, c)
}

// fellBehind logs that composer, named name, fell behind on tickets of
// ticket's kind for reason.
func (r *Remote) fellBehind(ticket *composepb.Ticket, rich bool, composer Instance, name, reason string) {
	tickets, usable := "block", "a block"
	if rich {
		tickets, usable = "rich Sync", "a block or nothing to compose"
	}
	r.logger.Warn("[eez] composer fell behind; until it answers a ticket of the kind in time with "+usable+", one waits for it only while no block has arrived",
		"event", "eez.sequencer.composer.slow", "composer", composer, "name", name, "ticket", ticket.GetId(), "tickets", tickets, "reason", reason)
}

// arrive takes the arrival of a, an answer to a ticket that went to its
// composer and is open, or closed early before its deadline; or returns the
// reply refusing it.
func (r *Remote) arrive(a *composepb.Answer) (arrived, *composepb.SubmitReply) {
	if a.TicketId == nil {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, "ticket_id is missing")
	}
	if a.GetKind() == nil {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, "the answer has no kind")
	}
	var sequencer Instance
	if err := fixed("sequencer_instance", a.GetSequencerInstance(), sequencer[:]); err != nil {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, err.Error())
	}
	if sequencer != r.instance {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_WRONG_SEQUENCER, fmt.Sprintf("a ticket of sequencer process %s; this is %s", sequencer, r.instance))
	}
	var secret common.Hash
	if err := fixed("secret", a.GetSecret(), secret[:]); err != nil {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, err.Error())
	}
	composer, id := InstanceOf(secret[:]), a.GetTicketId()
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sessions.get(composer)
	if s == nil {
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_SESSION, "no session of this sequencer process belongs to the secret")
	}
	in := arrived{composer: composer, numbering: s.outbox.numbering, name: s.name}
	const notATarget = "the ticket did not go to this composer"
	now := time.Now()
	o := r.openTicket
	if o == nil || o.ticket.GetId() != id {
		if id == 0 || id > r.lastTicket {
			return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_TICKET, "no such ticket was issued")
		}
		i := slices.IndexFunc(r.closed, func(c closedTicket) bool { return c.ticket.GetId() == id })
		if i < 0 {
			return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE, "the ticket closed")
		}
		c := &r.closed[i]
		switch {
		case !slices.Contains(c.targets, composer):
			return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_TICKET, notATarget)
		case slices.Contains(c.answered, composer):
			return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_DUPLICATE, "this composer already answered the ticket")
		case now.After(c.deadline):
			return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE, "after the deadline")
		}
		c.answered = append(c.answered, composer)
		in.ticket, in.rich, in.inputs, in.closedEarly = c.ticket, c.rich, c.inputs, "the ticket closed early, on another composer's block"
		return in, nil
	}
	i := slices.IndexFunc(o.targets, func(t *target) bool { return t.composer == composer })
	switch {
	case i < 0:
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_TICKET, notATarget)
	case o.targets[i].answering != awaited:
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_DUPLICATE, "this composer already answered the ticket")
	case now.After(o.deadline):
		return arrived{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE, "after the deadline")
	}
	o.targets[i].answering = checking
	in.ticket, in.rich, in.inputs, in.arrival = o.ticket, o.rich, o.inputs, o.arrived
	o.arrived++
	return in, nil
}

// record records the answer that arrived as in, checked into reply and c,
// and what it says of its composer's pace; it returns the reply for Submit.
// An answer whose ticket closed before it or during its checks is not taken:
// refused LATE if it passed them. One whose composer's session ended, or gave
// way to a new one, during its checks is refused UNKNOWN_SESSION.
func (r *Remote) record(in arrived, reply *composepb.SubmitReply, c checked) *composepb.SubmitReply {
	var gas uint64
	if c.block != nil {
		gas = c.block.GasUsed()
	}
	r.mu.Lock()
	o := r.openTicket
	if in.closedEarly != "" || o == nil || o.ticket.GetId() != in.ticket.GetId() {
		o = nil
	}
	var t *target
	if o != nil {
		if i := slices.IndexFunc(o.targets, func(t *target) bool { return t.composer == in.composer }); i >= 0 {
			t = o.targets[i]
		}
	}
	// An answer counts for the session it arrived in, the only one its
	// outcome reaches.
	if s := r.sessions.get(in.composer); s == nil || s.outbox.numbering != in.numbering {
		if t != nil {
			t.answering = sessionEnded
			o.wake()
		}
		r.mu.Unlock()
		return refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_SESSION, "the composer's session ended while its answer was checked")
	}
	var name string
	var fell bool
	if c.usable() {
		r.sessions.keptUp(in.composer, in.ticket.GetId(), in.rich)
	} else {
		name, fell = r.sessions.fellBehind(in.composer, in.ticket.GetId(), in.rich)
	}
	switch {
	case o != nil:
		if t != nil {
			t.answering = recorded
		}
		o.answers = append(o.answers, received{composer: in.composer, numbering: in.numbering, name: in.name, arrival: in.arrival, gasUsed: gas, answer: c})
		o.wake()
	case reply.GetAccepted() != nil:
		reason := in.closedEarly
		if reason == "" {
			reason = "the deadline passed during the checks"
		}
		reply = refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE, reason)
	}
	r.mu.Unlock()
	if fell {
		r.fellBehind(in.ticket, in.rich, in.composer, name, "it gave no usable answer")
	}
	return reply
}

// sorted is a ticket's answers sorted for the choice of its block.
type sorted struct {
	// blocks are the answers that carry a block, best first.
	blocks []received
	// nothing names the composer of the first "nothing to compose".
	nothing string
	// failed: a composer failed to build its block, or its checks refused
	// it.
	failed bool
	// reasons name why each other composer gave no block.
	reasons       [][2]string
	ranToDeadline bool
}

// sort sorts c, the answers to ticket id: those that carry a block, ranked,
// and why each other composer gave none.
func (r *Remote) sort(id uint64, c collected) sorted {
	var s sorted
	for i := range c.answers {
		a := &c.answers[i]
		var reason string
		switch a.answer.kind {
		case answerBlock:
			s.blocks = append(s.blocks, *a)
			continue
		case answerNothing:
			if s.nothing == "" {
				s.nothing = a.name
			}
			continue
		case answerNotReady:
			reason = "the composer was not ready: " + a.answer.reason
		case answerFailed:
			s.failed, reason = true, "the composer could not build the block: "+a.answer.reason
		case answerRefused:
			s.failed, reason = true, a.answer.reason
		}
		s.reasons = append(s.reasons, [2]string{a.name, reason})
	}
	s.reasons, s.ranToDeadline = append(s.reasons, c.silent...), c.ranToDeadline
	r.mu.Lock()
	standings := map[Instance]Standing{}
	for i := range s.blocks {
		composer := s.blocks[i].composer
		standings[composer] = r.sessions.standing(composer, id)
	}
	r.mu.Unlock()
	rank(s.blocks, func(i Instance) Standing { return standings[i] })
	return s
}

// strike ranks the blocks of composer, named name, last for the
// StrikeTickets tickets after ticket, for block, at fault as outcome says.
func (r *Remote) strike(ticket uint64, composer Instance, name string, block *types.Block, outcome, reason string) {
	r.mu.Lock()
	r.sessions.strike(composer, ticket)
	r.mu.Unlock()
	r.logger.Warn("[eez] composer sent a block at fault; its blocks rank last", "event", "eez.sequencer.composer.strike",
		"composer", composer, "name", name, "ticket", ticket, "number", block.NumberU64(), "hash", block.Hash(),
		"outcome", outcome, "strikeTickets", StrikeTickets, "reason", reason)
}

func refusal(r composepb.SubmitRefusal, detail string) *composepb.SubmitReply {
	return &composepb.SubmitReply{Outcome: &composepb.SubmitReply_Refused{Refused: r}, Detail: detail}
}

func accepted() *composepb.SubmitReply {
	return &composepb.SubmitReply{Outcome: &composepb.SubmitReply_Accepted{Accepted: &composepb.Unit{}}}
}
