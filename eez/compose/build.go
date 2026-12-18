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
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
)

var _ sequencer.BlockBuilder = (*Remote)(nil)

// Build asks every connected composer for the kind child of parent at ts and
// takes the best block among the answers the node accepts. The ticket waits
// the configured timeout, or within when that is shorter. With no block
// taken it fails sequencer.ErrComposerUnavailable, naming why.
func (r *Remote) Build(ctx context.Context, kind sequencer.Kind, parent *types.Header, ts uint64, within time.Duration) (*types.Block, error) {
	allowed := r.cfg.Timeout
	if within > 0 {
		allowed = min(allowed, within)
	}
	started := time.Now()
	deadline := started.Add(allowed)
	n, hash := parent.Number.Uint64(), parent.Hash()
	t := &composepb.Ticket{Parent: &composepb.BlockRef{Number: &n, Hash: hash[:]}, Timestamp: &ts}
	unit := &composepb.Unit{}
	switch kind {
	case sequencer.Future:
		t.Kind = &composepb.Ticket_Future{Future: unit}
	case sequencer.Sync:
		t.Kind = &composepb.Ticket_SyncPlain{SyncPlain: unit}
	default:
		t.Kind = &composepb.Ticket_Live{Live: unit}
	}
	o, reason := r.issueTicket(t, false, r.cfg.Inputs(parent), deadline, allowed)
	if o == nil {
		return nil, fmt.Errorf("%w: %s", sequencer.ErrComposerUnavailable, reason)
	}
	s := r.sort(t.GetId(), r.gather(o))
	taken, refusals, err := r.takeBest(ctx, t, s.blocks, deadline)
	if err != nil {
		return nil, err
	}
	if taken != nil {
		timeAnswer(kindName(t), started)
		r.logger.Info("[eez] composer's block taken", "event", "eez.sequencer.ticket.answered", "ticket", t.GetId(), "kind", kindName(t),
			"composer", taken.name, "number", taken.answer.block.NumberU64(), "hash", taken.answer.block.Hash(),
			"elapsedMs", time.Since(started).Milliseconds(), "ranToDeadline", s.ranToDeadline, "bytes", taken.answer.bytes)
		return taken.answer.block, nil
	}
	s.reasons = append(s.reasons, refusals...)
	if len(s.reasons) == 0 {
		return nil, fmt.Errorf("%w: no composer answered", sequencer.ErrComposerUnavailable)
	}
	return nil, fmt.Errorf("%w: %s", sequencer.ErrComposerUnavailable, describe(s.reasons))
}

// takeBest imports the blocks of answers to ticket, best first, until the
// node accepts one, and returns it; else why each was refused. The first is
// tried always, each other only before until. A block the node refuses
// strikes the composer of each answer carrying it, imported once. An error
// is one the node failed with otherwise.
func (r *Remote) takeBest(ctx context.Context, ticket *composepb.Ticket, answers []received, until time.Time) (*received, [][2]string, error) {
	var refusals [][2]string
	judged := map[common.Hash]string{}
	for i := range answers {
		a := &answers[i]
		if i > 0 && !time.Now().Before(until) {
			for j := i; j < len(answers); j++ {
				refusals = append(refusals, [2]string{answers[j].name, "the ticket's deadline passed before it was imported"})
			}
			r.logger.Info("[eez] ticket past its deadline; the blocks left are not imported", "event", "eez.sequencer.ticket.out_of_time",
				"ticket", ticket.GetId(), "kind", kindName(ticket), "left", len(answers)-i)
			return nil, refusals, nil
		}
		b := a.answer.block
		reason, ok := judged[b.Hash()]
		if !ok {
			err := r.cfg.Import(ctx, b)
			if err == nil {
				return a, refusals, nil
			}
			if !errors.Is(err, deriver.ErrRejected) {
				return nil, nil, err
			}
			reason = fmt.Sprintf("this sequencer refused block %x: %v", b.Hash(), err)
			judged[b.Hash()] = reason
		}
		r.strike(ticket.GetId(), a.composer, a.name, b, "block_refused", reason)
		refusals = append(refusals, [2]string{a.name, reason})
	}
	return nil, refusals, nil
}

// answer takes a composer's answer: checked outside the lock, then recorded
// for the ticket's collector. Every refusal is logged.
func (r *Remote) answer(a *composepb.Answer) *composepb.SubmitReply {
	in, reply := r.arrive(a)
	if reply == nil {
		var c checked
		reply, c = r.check(a, in)
		reply = r.record(in, reply, c)
	}
	if reply.GetAccepted() == nil {
		r.logger.Warn("[eez] composer's answer refused", "event", "eez.sequencer.ticket.refused",
			"ticket", a.GetTicketId(), "refusal", reply.GetRefused(), "detail", reply.GetDetail())
	}
	return reply
}

// check checks a, an answer that arrived as in: the reply for Submit and
// what its collector takes.
func (r *Remote) check(a *composepb.Answer, in arrived) (*composepb.SubmitReply, checked) {
	refuse := func(reply *composepb.SubmitReply) (*composepb.SubmitReply, checked) {
		return reply, checked{kind: answerRefused, reason: fmt.Sprintf("the composer's answer was refused, %s: %s", reply.GetRefused(), reply.GetDetail())}
	}
	switch k := a.GetKind().(type) {
	case *composepb.Answer_NotReady:
		return accepted(), checked{kind: answerNotReady, reason: logText(k.NotReady, maxReasonChars)}
	case *composepb.Answer_Failed:
		return accepted(), checked{kind: answerFailed, reason: logText(k.Failed, maxReasonChars)}
	case *composepb.Answer_Block:
		if !in.rich {
			b, reply := r.checkBlock(k.Block, in)
			if reply != nil {
				return refuse(reply)
			}
			return accepted(), checked{kind: answerBlock, block: b, bytes: len(k.Block)}
		}
	case *composepb.Answer_Nothing:
		if in.rich {
			return accepted(), checked{kind: answerNothing}
		}
	case *composepb.Answer_Rich:
		if in.rich {
			b, digest, reply := r.checkRich(k.Rich, in)
			if reply != nil {
				return refuse(reply)
			}
			return accepted(), checked{kind: answerBlock, block: b, bytes: len(k.Rich.GetBlock()), rich: k.Rich, digest: digest}
		}
	}
	return refuse(refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf("the answer does not fit a %s ticket", kindName(in.ticket))))
}

// maxReasonChars bounds the reason of a "not ready" or "failed" answer in
// the logs.
const maxReasonChars = 512

// checkBlock checks enc, a block answering a Live, Future or plain Sync
// ticket that arrived as in, before it is ranked. It must decode with a body
// that matches its header's roots (MALFORMED); carry the number, parent,
// timestamp, gas limit and prevRandao the sequencer's header rule gives it
// (INVALID); carry no system transaction and transactions within the DA
// budget, over which its slot could not settle (INVALID); and no transaction the
// sequencer refuses, a cross-chain user transaction of a Sync block it
// dropped (REFUSED_TXS, the reply naming each): with no system transaction
// it would run as a plain L2 call and spend the nonce its cross-chain retry
// needs. The beneficiary and the extra data are the builder's choice; what
// execution yields is checked by the import.
func (r *Remote) checkBlock(enc []byte, in arrived) (*types.Block, *composepb.SubmitReply) {
	b, reply := r.decodeBlock(enc, in)
	if reply != nil {
		return nil, reply
	}
	var refused [][]byte
	var hashes []common.Hash
	da := 0
	for i, tx := range b.Transactions() {
		if systemtx.IsSystem(tx) {
			return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf("transaction %d is a system transaction", i))
		}
		if budget := r.cfg.DABudget; budget > 0 {
			size := sequencer.DASize(tx)
			if size > budget-da {
				return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf("the block's transactions take over the %d DA bytes a block may, from transaction %d", budget, i))
			}
			da += size
		}
		if hash := tx.Hash(); r.cfg.Refused != nil && r.cfg.Refused(hash, in.inputs.Number-1) {
			refused, hashes = append(refused, hash[:]), append(hashes, hash)
		}
	}
	if len(refused) > 0 {
		reply := refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_REFUSED_TXS,
			fmt.Sprintf("the block carries %d transactions this sequencer refuses, cross-chain user transactions of Sync blocks it dropped: %x", len(hashes), hashes))
		reply.RefusedTxs = refused
		return nil, reply
	}
	return b, nil
}
