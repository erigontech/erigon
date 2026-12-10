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

package telemetry

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

const (
	// Proposal duties and merge sequences are forgotten this many slots after their slot.
	proposalKeepSlots = 64
	// A validator client may ask for several blocks of one slot; the newest candidates are kept.
	candidateLimit = 4
)

// Message names a gossip message.
type Message struct {
	Topic, GossipID string
}

type SlotClaims struct {
	Slot, Claims uint64
}

// Selection is one block candidate built for a proposal. Its proof identifies it when a block is published.
type Selection struct {
	ParentRoot common.Hash
	Proof      []byte
	// Set when no proof was packed: empty or unavailable, and the reason.
	Outcome, Reason string
	// The local operation or the gossip message the proof comes from.
	Operations []string
	Reused     []Message
	Records    int
	Claims     []SlotClaims
	at         time.Time
}

// ProposalDuty is one local proposal, from the time the node learns of it to the block publication. A nil ProposalDuty
// records nothing.
type ProposalDuty struct {
	pq   *PQ
	id   string
	slot uint64

	mu         sync.Mutex
	candidates []Selection
	done       bool
}

// ScheduleProposal returns the proposal duty of slot. The first call for a slot records when the node learned of it.
func (p *PQ) ScheduleProposal(slot uint64, proposal time.Time) *ProposalDuty {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if d, ok := p.proposals[slot]; ok {
		return d
	}
	maps.DeleteFunc(p.proposals, func(s uint64, _ *ProposalDuty) bool { return s+proposalKeepSlots < slot })
	now := time.Now()
	d := &ProposalDuty{pq: p, id: p.nextID("proposal-" + strconv.FormatUint(slot, 10)), slot: slot}
	p.proposals[slot] = d
	p.em.Emit("pq.duty_scheduled", now, pqContextID, "",
		p.ref("pq.duty", d.id),
		attribute.Int("pq.revision", 0),
		attribute.String("pq.kind", "proposal"),
		wireInteger("pq.slot", slot),
		p.point("pq.known", now),
		attribute.String("pq.scheduled_publish_unix_ns", strconv.FormatInt(proposal.UnixNano(), 10)),
	)
	return d
}

// Select records a block candidate. The duty is closed by the publication of one of them.
func (d *ProposalDuty) Select(s Selection) {
	if d == nil {
		return
	}
	s.at = time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return
	}
	if len(d.candidates) == candidateLimit {
		d.candidates = d.candidates[1:]
	}
	d.candidates = append(d.candidates, s)
}

// SubmitBlock starts the publication of a block for the proposal duty of slot. It returns a nil Publication when the
// node has no duty for the slot. The one publish call on the block topic made with the returned context claims it, also
// when the context already carries the CL publication of the block.
func (p *PQ) SubmitBlock(ctx context.Context, slot uint64, parentRoot common.Hash, proof []byte) (context.Context, *Publication) {
	if p == nil {
		return ctx, nil
	}
	p.mu.Lock()
	d := p.proposals[slot]
	p.mu.Unlock()
	if d == nil {
		return ctx, nil
	}
	return newPublication(ctx, gossip.TopicNameBeaconBlock, "", p.chain.SlotDuration, func(pub *Publication, _ time.Time, outcome, _, _ string) {
		d.published(parentRoot, proof, pub.invoked, outcome)
	})
}

// published closes the duty with the publication result of a block. A duplicate does not show that the block went out
// from this node, and a pending publication may still go out, so both leave the duty open.
func (d *ProposalDuty) published(parentRoot common.Hash, proof []byte, invoked time.Time, result string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done || result == "pending" || result == "duplicate_suppressed" {
		return
	}
	d.done = true
	var chosen *Selection
	for i := len(d.candidates) - 1; i >= 0; i-- {
		if c := &d.candidates[i]; c.ParentRoot == parentRoot && bytes.Equal(c.Proof, proof) {
			chosen = c
			break
		}
	}
	// The candidates hold whole proofs, which a closed duty does not need.
	defer func() { d.candidates = nil }()
	outcome, reason := "published", "none"
	switch {
	case result != "accepted":
		outcome, reason = result, "other"
	case chosen != nil && chosen.Outcome != "":
		outcome, reason = chosen.Outcome, chosen.Reason
	}
	p := d.pq
	now := time.Now()
	attrs := []attribute.KeyValue{
		p.ref("pq.duty", d.id),
		attribute.Int("pq.revision", 0),
		attribute.String("pq.kind", "proposal"),
		wireInteger("pq.slot", d.slot),
		p.point("pq.terminal", now),
		attribute.String("pq.outcome", outcome),
		attribute.String("pq.reason", reason),
	}
	operations, reused := []attribute.Value{}, []attribute.Value{}
	if chosen == nil {
		// The block was built by another node, or before the duty was known.
		attrs = append(attrs, attribute.KeyValue{Key: "pq.selection_time", Value: missing("not_exposed")})
	} else {
		for _, id := range chosen.Operations {
			operations = append(operations, p.em.Ref(id))
		}
		for _, m := range chosen.Reused {
			reused = append(reused, pqMessage(m.Topic, m.GossipID).Value)
		}
		attrs = append(attrs, p.point("pq.selection_time", chosen.at), attribute.String("pq.parent_root", hexBytes(chosen.ParentRoot[:])))
		if chosen.Outcome == "" {
			claims := make([]attribute.Value, 0, len(chosen.Claims))
			for _, c := range chosen.Claims {
				claims = append(claims, attribute.MapValue(wireInteger("slot", c.Slot), wireInteger("claims", c.Claims)))
			}
			attrs = append(attrs, attribute.Int("pq.attestation_records", chosen.Records), attribute.Slice("pq.claims_by_slot", claims...))
		}
	}
	attrs = append(attrs, attribute.Slice("pq.selected_operations", operations...), attribute.Slice("pq.reused_messages", reused...))
	if outcome == "published" {
		attrs = append(attrs, p.point("pq.published_at", invoked))
	}
	errorType := ""
	if outcome == "failed" || outcome == "unavailable" {
		errorType = reason
	}
	p.em.Emit("pq.duty_completed", now, pqContextID, errorType, attrs...)
}

// Merge is one request to merge proofs.
type Merge struct {
	// Nil for a slot proof that any later proposal can use.
	Duty      *ProposalDuty
	VoteSlots []uint64
	// The operation of the earlier result this merge may replace; that result is not an input.
	Previous string
}

// MergePlan is one merge request, which makes one leanVM call or several. Each call is one operation; the last one is
// closed when its proof is installed for its consumer. One goroutine at a time records it. A nil MergePlan records nothing.
type MergePlan struct {
	pq       *PQ
	merge    Merge
	id       string
	sequence string
	slot     uint64
	queued   time.Time
	calls    []*mergeOperation
}

type mergeOperation struct {
	id                string
	identity          []attribute.KeyValue
	started, finished time.Time
	// ready is when the proof bytes of a successful call were made.
	ready time.Time
	bytes int
	err   error
}

type sequenceAttempts struct {
	slot, attempts uint64
}

// AdmitMerge fixes the inputs of a merge. The time of this call is the queued point of its first leanVM call.
func (p *PQ) AdmitMerge(m Merge) *MergePlan {
	if p == nil {
		return nil
	}
	m.VoteSlots = slices.Compact(slices.Sorted(slices.Values(m.VoteSlots)))
	plan := &MergePlan{pq: p, merge: m, id: p.nextID("plan"), queued: time.Now()}
	switch {
	case m.Duty != nil:
		plan.sequence, plan.slot = "pq-sequence-proposal-"+strconv.FormatUint(m.Duty.slot, 10), m.Duty.slot
	case len(m.VoteSlots) > 0:
		plan.sequence, plan.slot = "pq-sequence-voteslot-"+strconv.FormatUint(m.VoteSlots[0], 10), m.VoteSlots[0]
	}
	return plan
}

// CallStarted admits the leanVM call that is about to start. The call before it was an intermediate one.
func (pl *MergePlan) CallStarted(inputs, messages int) {
	if pl == nil {
		return
	}
	p := pl.pq
	now := time.Now()
	queued := pl.queued
	if n := len(pl.calls); n > 0 {
		queued = now
		pl.completeCall(pl.calls[n-1], now, "intermediate", 0, nil)
	}
	p.mu.Lock()
	maps.DeleteFunc(p.sequences, func(_ string, s sequenceAttempts) bool { return s.slot+proposalKeepSlots < pl.slot })
	attempt := p.sequences[pl.sequence].attempts + 1
	p.sequences[pl.sequence] = sequenceAttempts{slot: pl.slot, attempts: attempt}
	p.mu.Unlock()

	slots := make([]attribute.Value, 0, len(pl.merge.VoteSlots))
	for _, s := range pl.merge.VoteSlots {
		slots = append(slots, attribute.Int64Value(int64(min(s, uint64(maxWireInteger)))))
	}
	workload := []attribute.KeyValue{
		attribute.String("kind", "merge"),
		attribute.Slice("vote_slots", slots...),
		attribute.Int("input_proofs", inputs),
		attribute.Int("raw_signatures", 0),
		attribute.Int("input_messages", max(messages, 1)),
		{Key: "sequence", Value: p.em.Ref(pl.sequence)},
		attribute.Int64("attempt_index", int64(attempt)),
		{Key: "plan", Value: p.em.Ref(pl.id)},
		attribute.Int("plan_call_index", len(pl.calls)+1),
	}
	if pl.merge.Previous != "" {
		workload = append(workload, attribute.KeyValue{Key: "previous_retained_result", Value: p.em.Ref(pl.merge.Previous)})
	}
	call := &mergeOperation{id: p.nextID("merge"), started: now}
	call.identity = []attribute.KeyValue{p.ref("pq.operation", call.id)}
	if d := pl.merge.Duty; d != nil {
		workload = append(workload, attribute.String("purpose", "proposal_preparation"), wireInteger("proposal_slot", d.slot))
		call.identity = append(call.identity, p.ref("pq.duty", d.id), attribute.Int("pq.duty_revision", 0))
	} else {
		workload = append(workload, attribute.String("purpose", "reusable_preparation"))
	}
	call.identity = append(call.identity, attribute.Map("pq.workload", workload...), p.point("pq.queued", queued))
	pl.calls = append(pl.calls, call)
	p.em.Emit("pq.operation_admitted", queued, pqContextID, "", call.identity...)
}

// CallFinished takes the result of the running call: the time it returned and the size of the proof it made.
func (pl *MergePlan) CallFinished(returned time.Time, proofBytes int, err error) {
	if pl == nil || len(pl.calls) == 0 {
		return
	}
	call := pl.calls[len(pl.calls)-1]
	call.finished, call.bytes, call.err = returned, proofBytes, err
	if err == nil {
		call.ready = time.Now()
	}
}

// ID is the operation of the last call, empty when the merge needed none.
func (pl *MergePlan) ID() string {
	if pl == nil || len(pl.calls) == 0 {
		return ""
	}
	return pl.calls[len(pl.calls)-1].id
}

// Complete closes the last call once its proof is installed for its consumer, or with the error that ended the plan.
// claims is the number of unique claims of the proof.
func (pl *MergePlan) Complete(claims uint64, err error) {
	if pl == nil || len(pl.calls) == 0 {
		return
	}
	kind := "reusable"
	if pl.merge.Duty != nil {
		kind = "proposal"
	}
	pl.completeCall(pl.calls[len(pl.calls)-1], time.Now(), kind, claims, err)
}

// Discard closes the last call, whose proof came after the proposal stopped waiting for it.
func (pl *MergePlan) Discard() {
	if pl == nil || len(pl.calls) == 0 {
		return
	}
	pl.completeCall(pl.calls[len(pl.calls)-1], time.Now(), "", 0, nil)
}

// completeCall records the end of call. An empty kind is a proof that was never installed.
func (pl *MergePlan) completeCall(call *mergeOperation, now time.Time, kind string, claims uint64, err error) {
	p := pl.pq
	attrs := append(slices.Clone(call.identity),
		p.point("pq.started", call.started),
		p.pointOr("pq.backend_finished", call.finished, "not_reached"),
		p.point("pq.terminal", now),
		attribute.String("pq.timing_scope", "backend"),
	)
	last := kind != "intermediate"
	outcome, reason := "success", "none"
	switch {
	case call.err != nil:
		outcome, reason = "failed", "backend_error"
	case err != nil:
		outcome, reason = "failed", "other"
	case kind == "":
		outcome, reason = "discarded_late", "deadline"
	}
	if outcome != "success" {
		attrs = append(attrs, attribute.KeyValue{Key: "pq.ready", Value: missing("not_reached")},
			attribute.KeyValue{Key: "pq.plan_ready", Value: missing("not_reached")})
	} else {
		ready := call.ready
		if last {
			ready = now
			attrs = append(attrs, p.point("pq.plan_ready", now))
		}
		attrs = append(attrs, p.point("pq.ready", ready), attribute.String("pq.ready_kind", kind), attribute.Int("pq.output_proof_bytes", call.bytes))
		if last {
			attrs = append(attrs, attribute.Map("pq.claims",
				wireInteger("input_sum", claims),
				wireInteger("input_unique", claims),
				attribute.Int("baseline_unique", 0),
				wireInteger("output_unique", claims),
				wireInteger("added_unique", claims),
			))
		}
	}
	attrs = append(attrs, attribute.String("pq.outcome", outcome), attribute.String("pq.reason", reason))
	errorType := ""
	if outcome == "failed" {
		errorType = reason
	}
	p.em.Emit("pq.operation_completed", now, pqContextID, errorType, attrs...)
}
