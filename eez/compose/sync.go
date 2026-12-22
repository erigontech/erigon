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
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/holiman/uint256"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

var _ Composer = (*Remote)(nil)

// syncAnswers are the rich Sync answers to one ticket while the settlement
// decides its slot: the answer taken, held, and the others, best first.
type syncAnswers struct {
	ticket   *composepb.Ticket
	deadline time.Time
	// judged is the fault of each block the settlement turned down, by its
	// hash, and of each answer the provers rejected, by its digest.
	judged map[common.Hash]SyncOutcome
	held   received
	rest   []received
}

// batchBuilder is the composer process that built a staged batch.
type batchBuilder struct {
	composer Instance
	session  uint64
	name     string
	number   uint64
}

// Ticket asks every connected composer for the rich Sync block of t, within
// its time left, and answers the best: rich, held until its outcome;
// nothing when no composer composed one; failed when none said "nothing to
// compose" and one failed or was refused. A rich Sync block's answers left
// unanswered by the settlement are released first.
func (r *Remote) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	a := &composepb.Answer{TicketId: t.Id}
	nothing := func() *composepb.Answer {
		a.Kind = &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}
		return a
	}
	if t.GetSync() == nil {
		a.Kind = &composepb.Answer_Failed{Failed: "only rich Sync tickets go to remote composers this way"}
		return a
	}
	r.releaseUnanswered()
	left := time.Duration(t.GetTimeLeftMs()) * time.Millisecond
	if left < sequencer.MinTicket {
		r.unavailable(t, fmt.Sprintf("%d ms are left to the Sync block's compose deadline, under the %d ms a ticket gets at least", left.Milliseconds(), sequencer.MinTicket.Milliseconds()))
		return nothing()
	}
	parent, err := r.cfg.Header(ctx, t.GetParent().GetNumber())
	if err == nil && parent.Hash() != common.BytesToHash(t.GetParent().GetHash()) {
		err = fmt.Errorf("block %d is not the ticket's parent", t.GetParent().GetNumber())
	}
	if err != nil {
		a.Kind = &composepb.Answer_Failed{Failed: err.Error()}
		return a
	}
	issued := proto.Clone(t).(*composepb.Ticket)
	issued.Id, issued.TimeLeftMs = nil, nil
	started := time.Now()
	deadline := started.Add(left)
	o, reason := r.issueTicket(issued, true, r.cfg.Inputs(parent), deadline, left)
	if o == nil {
		r.unavailable(t, reason)
		return nothing()
	}
	s := r.sort(issued.GetId(), r.gather(o))
	if len(s.blocks) > 0 {
		r.mu.Lock()
		r.syncAnswers = &syncAnswers{ticket: issued, deadline: deadline, judged: map[common.Hash]SyncOutcome{}, held: s.blocks[0], rest: s.blocks[1:]}
		r.mu.Unlock()
		timeAnswer("sync", started)
		r.logger.Info("[eez] composer's rich Sync block held", "event", "eez.sequencer.ticket.answered", "ticket", issued.GetId(), "kind", "sync",
			"composer", s.blocks[0].name, "number", s.blocks[0].answer.block.NumberU64(), "hash", s.blocks[0].answer.block.Hash(),
			"elapsedMs", time.Since(started).Milliseconds(), "ranToDeadline", s.ranToDeadline, "others", len(s.blocks)-1)
		a.Kind = &composepb.Answer_Rich{Rich: s.blocks[0].answer.rich}
		return a
	}
	if s.nothing != "" {
		r.logger.Info("[eez] composer has nothing to compose", "event", "eez.sequencer.ticket.answered", "ticket", issued.GetId(), "kind", "sync",
			"composer", s.nothing, "answer", "nothing", "elapsedMs", time.Since(started).Milliseconds(), "ranToDeadline", s.ranToDeadline)
		return nothing()
	}
	reason = "no composer answered"
	if len(s.reasons) > 0 {
		reason = describe(s.reasons)
	}
	r.unavailable(t, reason)
	if s.failed {
		a.Kind = &composepb.Answer_Failed{Failed: reason}
		return a
	}
	return nothing()
}

// unavailable logs a rich Sync slot that got no block from a composer.
func (r *Remote) unavailable(t *composepb.Ticket, reason string) {
	r.logger.Warn("[eez] no rich Sync block from a composer", "event", "eez.sequencer.composer.unavailable",
		"parent", t.GetParent().GetNumber(), "timestamp", t.GetTimestamp(), "reason", reason)
}

// Outcome takes what became of the held rich Sync block. Staged records its
// composer as the batch's builder; it, NotPosted or the provers' failure ends
// the slot. NotPosted strikes the composer: were it not the block's fault,
// every block would fail alike and the strike only ranks its composer's
// blocks last for a while. A refused block or a rejection strikes it too, and
// the next answer, unless judged alike, takes its place before the ticket's
// deadline: a rejection turns down an identical answer, a refused block every
// answer carrying it. Only what charges transactions is sent.
func (r *Remote) Outcome(o SyncOutcome) *composepb.RichSyncBlock {
	r.mu.Lock()
	a := r.syncAnswers
	r.syncAnswers = nil
	if a != nil && o.Kind == Staged {
		held := &a.held
		r.batchBuilders[o.Batch] = &batchBuilder{composer: held.composer, session: held.session, name: held.name, number: held.answer.block.NumberU64()}
	}
	r.mu.Unlock()
	if a == nil {
		r.logger.Error("[eez] no rich Sync block awaits this outcome", "event", "eez.sequencer.rich_block.missing", "outcome", o.Kind)
		return nil
	}
	switch held := &a.held; o.Kind {
	case NotPosted:
		r.judge(a.ticket, held, o, "the settlement could not post its batch")
	case ProverFailed:
		r.sendOutcome(a.ticket, held, o)
	case BlockRefused:
		r.judge(a.ticket, held, o, "the settlement could not stage it")
		a.judged[held.answer.block.Hash()] = o
		return r.next(a)
	case Rejected:
		r.judge(a.ticket, held, o, "the settlement could not stage it")
		a.judged[held.answer.digest] = o
		return r.next(a)
	}
	r.release(a.ticket, a.rest, a.judged)
	return nil
}

// next holds and returns the first of a's other answers not judged alike,
// before the ticket's deadline; the rest are released.
func (r *Remote) next(a *syncAnswers) *composepb.RichSyncBlock {
	for i := range a.rest {
		n := &a.rest[i]
		if !time.Now().Before(a.deadline) {
			r.logger.Info("[eez] the Sync ticket is out of time; no rich Sync block left is proven", "event", "eez.sequencer.rich_block.out_of_time",
				"ticket", a.ticket.GetId(), "left", len(a.rest)-i)
			r.release(a.ticket, a.rest[i:], a.judged)
			return nil
		}
		if r.judgedAlike(a.ticket, n, a.judged) {
			continue
		}
		r.mu.Lock()
		r.syncAnswers = &syncAnswers{ticket: a.ticket, deadline: a.deadline, judged: a.judged, held: *n, rest: a.rest[i+1:]}
		r.mu.Unlock()
		return n.answer.rich
	}
	return nil
}

// judgedAlike judges n, an answer to ticket, as judged has its block or an
// identical answer; false when it has neither.
func (r *Remote) judgedAlike(ticket *composepb.Ticket, n *received, judged map[common.Hash]SyncOutcome) bool {
	o, ok := judged[n.answer.block.Hash()]
	if !ok {
		o, ok = judged[n.answer.digest]
	}
	if ok {
		r.judge(ticket, n, o, "it carries a block or answer already turned down")
	}
	return ok
}

// releaseUnanswered releases the rich Sync answers the settlement left
// undecided.
func (r *Remote) releaseUnanswered() {
	r.mu.Lock()
	a := r.syncAnswers
	r.syncAnswers = nil
	r.mu.Unlock()
	if a == nil {
		return
	}
	r.logger.Warn("[eez] rich Sync block got no outcome before the next Sync ticket; released", "event", "eez.sequencer.rich_block.unanswered",
		"ticket", a.ticket.GetId(), "number", a.held.answer.block.NumberU64(), "composer", a.held.name)
	r.release(a.ticket, a.rest, a.judged)
}

// release leaves answers to ticket untaken. One judged alike gets its fault;
// the composer of another reads from the chain that its block did not join.
func (r *Remote) release(ticket *composepb.Ticket, answers []received, judged map[common.Hash]SyncOutcome) {
	for i := range answers {
		n := &answers[i]
		if r.judgedAlike(ticket, n, judged) {
			continue
		}
		r.logger.Debug("[eez] composer's rich Sync block not chosen", "event", "eez.sequencer.composer.not_chosen",
			"composer", n.composer, "name", n.name, "ticket", ticket.GetId(), "number", n.answer.block.NumberU64())
	}
}

// judge strikes the composer of n, its answer to ticket, and sends it o.
func (r *Remote) judge(ticket *composepb.Ticket, n *received, o SyncOutcome, reason string) {
	r.sendOutcome(ticket, n, o)
	r.strike(ticket.GetId(), n.composer, n.name, n.answer.block, o.Kind.String(), reason)
}

// sendOutcome sends the composer of n, in the session it answered in, o, if
// it charges the transactions of its block answering ticket.
func (r *Remote) sendOutcome(ticket *composepb.Ticket, n *received, o SyncOutcome) {
	b := n.answer.block
	if f := o.Frame(ticket.GetId(), seqsig.BlockID{Number: b.NumberU64(), Hash: b.Hash()}); f != nil {
		r.sendFrame(n.composer, n.session, &composepb.Frame{Kind: &composepb.Frame_Outcome{Outcome: f}})
	}
}

// Dispose sends b, if it charges a transaction, to the composer that built its
// batch, in the session it answered in, and strikes that composer; either way
// the builder is forgotten.
func (r *Remote) Dispose(b *composepb.BatchDisposition) {
	id := common.BytesToHash(b.GetBatchId())
	reason, failed := failureOnL1(b)
	r.mu.Lock()
	builder := r.batchBuilders[id]
	delete(r.batchBuilders, id)
	ticket, struck := r.lastTicket, false
	if builder != nil && failed && r.sessions.in(builder.composer, builder.session) != nil {
		r.sessions.strike(builder.composer, ticket)
		struck = true
	}
	r.mu.Unlock()
	switch {
	case !failed:
		return
	case builder == nil:
		r.logger.Warn("[eez] charges dropped: no composer is recorded as their batch's builder", "event", "eez.sequencer.composer.dispose_dropped",
			"batch", id)
		return
	case struck:
		r.logger.Warn("[eez] composer's batch failed on L1; its blocks rank last", "event", "eez.sequencer.composer.strike",
			"composer", builder.composer, "name", builder.name, "ticket", ticket, "number", builder.number, "outcome", "failed_on_l1",
			"strikeTickets", StrikeTickets, "reason", reason)
	}
	r.sendFrame(builder.composer, builder.session, &composepb.Frame{Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{b}}}})
}

// failureOnL1 says why b's batch failed when b charges or excludes a
// transaction: recovery charges one only when the batch failed on L1, and
// excludes one only for a bundle its target L1 block was built without.
func failureOnL1(b *composepb.BatchDisposition) (string, bool) {
	has := func(d composepb.TxDisposition) bool {
		return slices.ContainsFunc(b.GetTxs(), func(tx *composepb.DisposedTx) bool { return tx.GetDisposition() == d })
	}
	switch {
	case has(composepb.TxDisposition_TX_DISPOSITION_CHARGE):
		return fmt.Sprintf("its batch %x failed on L1", b.GetBatchId()), true
	case has(composepb.TxDisposition_TX_DISPOSITION_EXCLUDE):
		return fmt.Sprintf("its batch %x was not included at its L1 target", b.GetBatchId()), true
	}
	return "", false
}

// checkRich checks rich, a rich Sync block answering the ticket that arrived
// as in: its block decodes and follows the header rule, its L1 context is
// the ticket's, and what it says of its transactions matches their bytes.
// It returns the block and the answer's digest, or the reply refusing it.
func (r *Remote) checkRich(rich *composepb.RichSyncBlock, in arrived) (*types.Block, common.Hash, *composepb.SubmitReply) {
	b, reply := r.decodeBlock(rich.GetBlock(), in)
	if reply != nil {
		return nil, common.Hash{}, reply
	}
	invalid := func(format string, args ...any) (*types.Block, common.Hash, *composepb.SubmitReply) {
		return nil, common.Hash{}, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf(format, args...))
	}
	l1, sync := rich.GetL1Context(), in.ticket.GetSync()
	if !bytes.Equal(l1.GetParentHash(), sync.GetL1Parent().GetHash()) || l1.GetTimestamp() != in.ticket.GetTimestamp() {
		return invalid("L1 context %x at %d, the ticket names %x at %d", l1.GetParentHash(), l1.GetTimestamp(), sync.GetL1Parent().GetHash(), in.ticket.GetTimestamp())
	}
	if err := r.checkTxs(rich, b); err != nil {
		return invalid("%v", err)
	}
	enc, err := proto.MarshalOptions{Deterministic: true}.Marshal(rich)
	if err != nil {
		return invalid("%v", err)
	}
	return b, crypto.Keccak256Hash(enc), nil
}

// checkTxs checks that each user transaction of b follows a table load, as
// the provers require; that rich's outbound user transactions are b's, in
// order; that each inbound L1 transaction decodes, its signer recovers, it
// names no chain or the L1's, and none is carried twice; that rich's held
// transactions list each one carried once, with the hash, sender, direction
// and nonce of its bytes, which recovery reads; and that the compositions
// name the inbound L1 transactions, one each, in their order. What an
// inbound L1 transaction does on L1 needs L1 execution, which this
// sequencer does not run: a bundle that fails there strikes its builder.
func (r *Remote) checkTxs(rich *composepb.RichSyncBlock, b *types.Block) error {
	txs := b.Transactions()
	l2 := types.LatestSignerForChainID(uint256.NewInt(r.cfg.L2ChainID))
	carried := map[common.Hash]*composepb.BatchTx{}
	var users [][]byte
	carry := func(tx types.Transaction, signer *types.Signer, direction composepb.Direction) (common.Hash, error) {
		sender, err := tx.Sender(*signer)
		if err != nil {
			return common.Hash{}, err
		}
		hash, from, nonce := tx.Hash(), sender.Value(), tx.GetNonce()
		if carried[hash] != nil {
			return common.Hash{}, fmt.Errorf("transaction %x is carried twice", hash)
		}
		carried[hash] = &composepb.BatchTx{Hash: hash[:], Sender: from[:], Direction: direction, Nonce: &nonce}
		return hash, nil
	}
	for i, tx := range txs {
		if systemtx.IsSystem(tx) {
			continue
		}
		if i == 0 || !systemtx.Loads(txs[i-1]) {
			return fmt.Errorf("user transaction %x at position %d follows no table load", tx.Hash(), i)
		}
		var enc bytes.Buffer
		if err := tx.MarshalBinary(&enc); err != nil {
			return err
		}
		users = append(users, enc.Bytes())
		if _, err := carry(tx, l2, composepb.Direction_DIRECTION_OUTBOUND); err != nil {
			return fmt.Errorf("user transaction %d: %w", i, err)
		}
	}
	if !slices.EqualFunc(rich.GetOutboundUserTxs(), users, bytes.Equal) {
		return fmt.Errorf("the outbound user transactions are not the block's user transactions")
	}
	l1 := types.LatestSignerForChainID(uint256.NewInt(r.cfg.L1ChainID))
	var inbound []common.Hash
	for i, raw := range rich.GetInboundL1Txs() {
		tx, err := types.UnmarshalTransactionFromBinary(raw, false)
		if err != nil {
			return fmt.Errorf("inbound L1 transaction %d: %w", i, err)
		}
		if id := tx.GetChainID(); tx.Protected() && !id.IsZero() && id.Uint64() != r.cfg.L1ChainID {
			return fmt.Errorf("inbound L1 transaction %d, %x, is signed for chain %d, not the L1's, %d", i, tx.Hash(), id.Uint64(), r.cfg.L1ChainID)
		}
		hash, err := carry(tx, l1, composepb.Direction_DIRECTION_INBOUND)
		if err != nil {
			return fmt.Errorf("inbound L1 transaction %d: %w", i, err)
		}
		inbound = append(inbound, hash)
	}
	listed := len(carried)
	for _, tx := range rich.GetTxs() {
		hash := common.BytesToHash(tx.GetHash())
		want := carried[hash]
		if want == nil {
			return fmt.Errorf("transaction %x is not among those the answer carries, or is listed twice", hash)
		}
		if !proto.Equal(want, tx) {
			return fmt.Errorf("transaction %x is %v by its bytes, the answer says %v", hash, want, tx)
		}
		delete(carried, hash)
	}
	for hash := range carried {
		return fmt.Errorf("transaction %x of the %d the answer carries is not listed", hash, listed)
	}
	for i, c := range rich.GetCompositions() {
		if i >= len(inbound) {
			return fmt.Errorf("the compositions do not name the inbound L1 transactions in their order: composition %d has no inbound L1 transaction", i)
		}
		if common.BytesToHash(c.GetHeldTx()) != inbound[i] {
			return fmt.Errorf("the compositions do not name the inbound L1 transactions in their order: composition %d names %x, inbound L1 transaction %d is %x", i, c.GetHeldTx(), i, inbound[i])
		}
	}
	if n := len(rich.GetCompositions()); n < len(inbound) {
		return fmt.Errorf("the compositions do not name the inbound L1 transactions in their order: inbound L1 transaction %d, %x, has no composition", n, inbound[n])
	}
	return nil
}

// decodeBlock decodes enc, a block answering the ticket that arrived as in,
// and checks it against the header rule: MALFORMED when it does not decode
// with a body that matches its header, INVALID over the size a block may
// have, which fails its import as a fault of this node, or off the header
// rule.
func (r *Remote) decodeBlock(enc []byte, in arrived) (*types.Block, *composepb.SubmitReply) {
	b := new(types.Block)
	if err := rlp.DecodeBytes(enc, b); err != nil {
		return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, "the block: "+err.Error())
	}
	if err := b.Body().MatchesHeader(b.Header()); err != nil {
		return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED, "the block: "+err.Error())
	}
	if len(enc) > params.MaxRlpBlockSize {
		return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf("the block takes %d bytes, over the %d one may", len(enc), params.MaxRlpBlockSize))
	}
	h, want := b.Header(), in.inputs
	for _, f := range []struct {
		name      string
		got, want any
	}{
		{"number", h.Number.Uint64(), want.Number},
		{"parent hash", h.ParentHash, want.ParentHash},
		{"timestamp", h.Time, want.Time},
		{"gas limit", h.GasLimit, want.GasLimit},
		{"prevRandao", h.MixDigest, want.MixDigest},
	} {
		if f.got != f.want {
			return nil, refusal(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, fmt.Sprintf("the block's %s is %v, not %v", f.name, f.got, f.want))
		}
	}
	return b, nil
}
