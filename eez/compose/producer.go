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
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

const (
	// notReadyMargin is how long before a ticket's deadline, as this process
	// counts it from the ticket's arrival, "not ready" goes out: about one
	// one-way delay after the sequencer's deadline, so it reaches the
	// sequencer in time only over a round trip under the margin.
	notReadyMargin = 50 * time.Millisecond
	// l1ParentPoll is how often a rich Sync ticket looks again for its L1
	// parent.
	l1ParentPoll = 25 * time.Millisecond
)

// RichComposer composes a composer process's rich Sync blocks.
type RichComposer interface {
	// Ticket answers a rich Sync ticket, releasing first the block answered
	// before and still awaiting its outcome. Outcome and Dispose apply the
	// sequencer's frames; an outcome for a block not awaiting one is
	// logged and left alone.
	Composer
	// AwaitsL1Parent reports whether a rich Sync ticket on p should wait for
	// the L1 node to reach it.
	AwaitsL1Parent(ctx context.Context, p sequencer.L1Ref) bool
	// Release returns the transactions of rich, whose answer the sequencer
	// refused, to the pool uncharged.
	Release(rich *composepb.RichSyncBlock)
	// Requeue returns every held transaction in flight to the pool,
	// uncharged, and counts those of batches L1 settled as spent.
	Requeue() (blocks, txs, spent int)
}

// link is the client side of compose.v1 the producer answers through.
type link interface {
	Submit(ctx context.Context, a *composepb.Answer) (*composepb.SubmitReply, error)
	Acknowledge(ctx context.Context, n FrameNumber)
	// Remember keeps a block the sequencer accepted, which a signed head may
	// name next.
	Remember(b *types.Block)
}

// ProducerConfig is what a Producer builds and composes with.
type ProducerConfig struct {
	// Header returns the stored header with hash, nil for none.
	Header func(ctx context.Context, hash common.Hash) (*types.Header, error)
	// Propose builds the child of parent, the head, at ts, uncommitted.
	Propose  func(ctx context.Context, parent *types.Header, ts uint64) (*types.Block, error)
	Composer RichComposer
	// Refuse refuses txs, of a block on the block numbered parent that the
	// sequencer refused for them, in the blocks this composer builds next.
	Refuse func(txs []common.Hash, parent uint64)
}

// Producer serves the sequencer's requests one at a time: its outcome and
// dispose frames in the order they arrive, and of its tickets only the
// newest, once every frame that arrived before it is applied. For a ticket
// it waits until the head is the ticket's parent, then builds the block, or
// composes a rich Sync block once the L1 node reaches the ticket's L1
// parent. A parent or L1 parent not reached notReadyMargin before the
// deadline is answered "not ready", a failed build "failed"; a later ticket
// ends the wait, unanswered. It never adopts a block itself: the
// sequencer's signed head says which block it took. Answers go out on
// goroutines of their own, so that a round trip holds up no request.
type Producer struct {
	cfg      ProducerConfig
	link     link
	requests <-chan Request
	newest   *NewestTicket
	heads    *HeadWatch
	logger   log.Logger

	// acks holds the newest frame applied, for the acknowledging goroutine.
	acks chan FrameNumber
	// waiting are the frames taken while a ticket waited, oldest first.
	waiting []Request
	// life bounds the answers' round trips, which outlive their tickets.
	life    context.Context
	answers sync.WaitGroup
}

// NewProducer returns the producer of the requests a client passes on in
// requests and newest, answering through l, on the chain whose head heads
// watches.
func NewProducer(cfg ProducerConfig, l link, requests <-chan Request, newest *NewestTicket, heads *HeadWatch, logger log.Logger) *Producer {
	return &Producer{cfg: cfg, link: l, requests: requests, newest: newest, heads: heads, logger: logger, acks: make(chan FrameNumber, 1)}
}

// Run serves the requests until ctx ends.
func (p *Producer) Run(ctx context.Context) {
	p.life = ctx
	var acking sync.WaitGroup
	acking.Go(func() {
		for {
			select {
			case n := <-p.acks:
				p.link.Acknowledge(ctx, n)
			case <-ctx.Done():
				return
			}
		}
	})
	defer acking.Wait()
	defer p.answers.Wait()
	for {
		// The client passes a frame on before it puts the ticket after it:
		// once the ticket is noted, every frame before it is queued.
		noted := p.newest.peek()
		p.drain()
		if len(p.waiting) > 0 {
			r := p.waiting[0]
			p.waiting = p.waiting[1:]
			p.apply(r)
			continue
		}
		if noted != nil && p.newest.take(noted) {
			p.produce(ctx, noted)
			continue
		}
		select {
		case r := <-p.requests:
			p.waiting = append(p.waiting, r)
		case <-p.newest.arrived:
		case <-ctx.Done():
			return
		}
	}
}

// drain queues the frames the client has passed on.
func (p *Producer) drain() {
	for {
		select {
		case r := <-p.requests:
			p.waiting = append(p.waiting, r)
		default:
			return
		}
	}
}

// apply applies one request and acknowledges its frame.
func (p *Producer) apply(r Request) {
	switch {
	case r.Restarted != "":
		blocks, txs, spent := p.cfg.Composer.Requeue()
		p.logger.Warn("[eez] nothing the sequencer sends says what became of the transactions in flight, requeued uncharged", "event", "eez.composer.sequencer.restarted",
			"reason", r.Restarted, "blocks", blocks, "txs", txs, "spent", spent)
		return
	case r.Outcome != nil:
		p.cfg.Composer.Outcome(r.Outcome)
	case r.Dispose != nil:
		p.cfg.Composer.Dispose(r.Dispose)
	}
	// Of frames applied while an acknowledgement is in flight, only the
	// newest goes: it covers those before it.
	select {
	case <-p.acks:
	default:
	}
	p.acks <- r.Frame
}

// produce builds or composes in's block, unless a later ticket arrives
// while it waits.
func (p *Producer) produce(ctx context.Context, in *ticketIn) {
	t := in.Ticket
	now := time.Now()
	if !in.Deadline.After(now) {
		p.notReady(in, "no time was left when the producer took it")
		return
	}
	ready := time.NewTimer(max(time.Until(in.Deadline.Add(-notReadyMargin)), 0))
	defer ready.Stop()
	want := common.BytesToHash(t.GetParent().GetHash())
	for {
		head, moved := p.heads.Watch()
		if head == want {
			break
		}
		switch p.wait(ctx, in, ready.C, moved, nil) {
		case waitTimedOut:
			p.notReady(in, fmt.Sprintf("the parent was not adopted in time; this composer's head is %x", head))
			return
		case waitEnded:
			return
		}
	}
	ctx, cancel := context.WithDeadline(ctx, in.Deadline)
	defer cancel()
	parent, err := p.cfg.Header(ctx, want)
	if err == nil && parent == nil {
		err = fmt.Errorf("parent %x is not stored", want)
	}
	if err != nil {
		p.failed(in, err)
		return
	}
	if s := t.GetSync(); s != nil {
		p.compose(ctx, in, ready.C, s)
		return
	}
	p.build(ctx, in, parent)
}

// waited is how a wait for a ticket's parent or L1 parent ended.
type waited uint8

const (
	// waitWoke is the awaited signal.
	waitWoke waited = iota
	// waitTimedOut is the time to answer "not ready".
	waitTimedOut
	// waitEnded is a later ticket, which supersedes the one waiting, or the
	// end of the producer.
	waitEnded
)

// wait waits for moved or poll, a later ticket or ready. Frames that arrive
// are queued, unapplied, so that the client keeps reading the stream the
// wait depends on.
func (p *Producer) wait(ctx context.Context, in *ticketIn, ready <-chan time.Time, moved <-chan struct{}, poll <-chan time.Time) waited {
	for {
		select {
		case <-moved:
			return waitWoke
		case <-poll:
			return waitWoke
		case <-ready:
			return waitTimedOut
		case r := <-p.requests:
			p.waiting = append(p.waiting, r)
		case <-p.newest.arrived:
			if later := p.newest.peek(); later != nil {
				superseded(p.logger, in, later.Ticket.GetId())
				return waitEnded
			}
		case <-ctx.Done():
			return waitEnded
		}
	}
}

// build answers in, a Live, Future or plain Sync ticket, with the block it
// proposes on parent.
func (p *Producer) build(ctx context.Context, in *ticketIn, parent *types.Header) {
	start := time.Now()
	block, err := p.cfg.Propose(ctx, parent, in.Ticket.GetTimestamp())
	if err != nil {
		p.failed(in, err)
		return
	}
	enc, err := rlp.EncodeToBytes(block)
	if err != nil {
		p.failed(in, err)
		return
	}
	took := time.Since(start)
	p.answer(in, &composepb.Answer{Kind: &composepb.Answer_Block{Block: enc}}, func(reply *composepb.SubmitReply) {
		if reply.GetAccepted() != nil {
			p.link.Remember(block)
			p.logger.Info("[eez] built the block the sequencer asked for", "event", "eez.composer.block.built",
				"ticket", in.Ticket.GetId(), "kind", kindName(in.Ticket), "number", block.NumberU64(), "hash", block.Hash(), "txs", len(block.Transactions()), "build", took)
			return
		}
		p.refuseCarried(in.Ticket.GetId(), reply, block)
	})
}

// refuseCarried refuses the transactions of block that the sequencer refused
// it for; only those it carries.
func (p *Producer) refuseCarried(ticket uint64, reply *composepb.SubmitReply, block *types.Block) {
	if len(reply.GetRefusedTxs()) == 0 {
		return
	}
	carried := make(map[common.Hash]bool, len(block.Transactions()))
	for _, tx := range block.Transactions() {
		carried[tx.Hash()] = true
	}
	var txs []common.Hash
	others := 0
	for _, h := range reply.GetRefusedTxs() {
		if hash := common.BytesToHash(h); len(h) == len(hash) && carried[hash] {
			txs = append(txs, hash)
		} else {
			others++
		}
	}
	if others > 0 {
		p.logger.Warn("[eez] the sequencer refused the block for transactions it does not carry, not refused here", "event", "eez.composer.txs.refused_not_carried",
			"ticket", ticket, "count", others)
	}
	if len(txs) > 0 {
		p.logger.Warn("[eez] the sequencer refused the block for cross-chain transactions of a Sync block it dropped, refused here too", "event", "eez.composer.txs.refused",
			"ticket", ticket, "count", len(txs), "txs", txs)
		p.cfg.Refuse(txs, block.NumberU64()-1)
	}
}

// compose answers in, a rich Sync ticket on s, once the L1 node holds its L1
// parent, or "not ready" at ready.
func (p *Producer) compose(ctx context.Context, in *ticketIn, ready <-chan time.Time, s *composepb.SyncTicket) {
	l1 := s.GetL1Parent()
	ref := sequencer.L1Ref{Number: l1.GetNumber(), Hash: common.BytesToHash(l1.GetHash()), Time: l1.GetTimestamp()}
	poll := time.NewTicker(l1ParentPoll)
	defer poll.Stop()
	for p.cfg.Composer.AwaitsL1Parent(ctx, ref) {
		switch p.wait(ctx, in, ready, nil, poll.C) {
		case waitTimedOut:
			p.notReady(in, fmt.Sprintf("this composer's L1 node has not reached the L1 parent %d %x", ref.Number, ref.Hash))
			return
		case waitEnded:
			return
		}
	}
	a := p.cfg.Composer.Ticket(ctx, in.Ticket)
	rich := a.GetRich()
	if rich == nil {
		p.answer(in, a, nil)
		return
	}
	p.answer(in, a, func(reply *composepb.SubmitReply) {
		if reply.GetAccepted() == nil {
			// A refused answer gets no outcome.
			p.cfg.Composer.Release(rich)
			return
		}
		var b types.Block
		if err := rlp.DecodeBytes(rich.GetBlock(), &b); err == nil {
			p.link.Remember(&b)
		}
		p.logger.Info("[eez] composed the rich Sync block the sequencer asked for", "event", "eez.composer.block.built",
			"ticket", in.Ticket.GetId(), "kind", "sync", "number", b.NumberU64(), "hash", b.Hash(), "held", len(rich.GetTxs()))
	})
}

func (p *Producer) notReady(in *ticketIn, reason string) {
	p.logger.Warn("[eez] not ready for the ticket", "event", "eez.composer.ticket.not_ready",
		"ticket", in.Ticket.GetId(), "kind", kindName(in.Ticket), "parent", in.Ticket.GetParent().GetNumber(), "reason", reason)
	p.answer(in, &composepb.Answer{Kind: &composepb.Answer_NotReady{NotReady: reason}}, nil)
}

func (p *Producer) failed(in *ticketIn, err error) {
	p.logger.Warn("[eez] could not build the ticket's block", "event", "eez.composer.ticket.failed",
		"ticket", in.Ticket.GetId(), "kind", kindName(in.Ticket), "parent", in.Ticket.GetParent().GetNumber(), "err", err)
	p.answer(in, &composepb.Answer{Kind: &composepb.Answer_Failed{Failed: err.Error()}}, nil)
}

// answer sends a, in's answer, on a goroutine of its own, which hands the
// reply to onReply, when set; refusals and failed calls are logged. The
// round trip outlives the ticket's deadline, not the producer.
func (p *Producer) answer(in *ticketIn, a *composepb.Answer, onReply func(*composepb.SubmitReply)) {
	id := in.Ticket.GetId()
	a.TicketId, a.SequencerInstance = &id, slices.Clone(in.Sequencer[:])
	p.answers.Go(func() {
		reply, err := p.link.Submit(p.life, a)
		if err != nil {
			p.logger.Warn("[eez] could not answer the ticket", "event", "eez.composer.ticket.submit_failed", "ticket", id, "err", err)
			return
		}
		if reply.GetAccepted() == nil {
			p.logger.Warn("[eez] the sequencer refused the answer", "event", "eez.composer.ticket.refused",
				"ticket", id, "refusal", reply.GetRefused(), "detail", reply.GetDetail())
		}
		if onReply != nil {
			onReply(reply)
		}
	})
}

// HeadWatch watches the hash of the node's head, which the follower reports
// on every move.
type HeadWatch struct {
	mu      sync.Mutex
	head    common.Hash
	changed chan struct{}
}

// NewHeadWatch returns a watch of a head not yet reported.
func NewHeadWatch() *HeadWatch { return &HeadWatch{changed: make(chan struct{})} }

// Moved reports the head's move to hash; it does not block.
func (w *HeadWatch) Moved(hash common.Hash) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.head = hash
	close(w.changed)
	w.changed = make(chan struct{})
}

// Watch returns the hash of the head last reported and a channel closed at
// the next move.
func (w *HeadWatch) Watch() (common.Hash, <-chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.head, w.changed
}
