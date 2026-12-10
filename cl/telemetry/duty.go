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
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// CommitteeSchedule is the schedule of one local aggregation duty: Collection is the aggregation cutoff of its position,
// Broadcast the time its aggregate is due.
type CommitteeSchedule struct {
	Slot, CommitteeIndex, Position, Members, CommitteesPerSlot uint64
	Collection, Broadcast                                      time.Time
}

// CommitteeDuty is one local aggregation duty, from its registration to its outcome. A nil CommitteeDuty records nothing.
type CommitteeDuty struct {
	pq       *PQ
	id       string
	schedule CommitteeSchedule

	mu               sync.Mutex
	collectionClosed time.Time
	// The counts of the local aggregation.
	signersKnown        bool
	available, selected int
	// The signer count of the aggregate the validator client signed, which may come from another position.
	submittedKnown, sameVote bool
	submitted                int
	// What the local aggregation ended with when it produced nothing.
	unserved, unservedReason string
	done                     bool
}

// DutyLink ties an aggregate the validator client submits to the duty of its aggregator and to the local operation
// that proved it. Either can be missing.
type DutyLink struct {
	Duty      *CommitteeDuty
	Operation string
}

// ScheduleCommittee records a new aggregation duty.
func (p *PQ) ScheduleCommittee(s CommitteeSchedule) *CommitteeDuty {
	if p == nil || s.Members == 0 || s.CommitteesPerSlot == 0 {
		return nil
	}
	now := time.Now()
	d := &CommitteeDuty{pq: p, id: p.nextID("committee-" + strconv.FormatUint(s.Slot, 10)), schedule: s}
	p.em.Emit("pq.duty_scheduled", now, pqContextID, "",
		p.ref("pq.duty", d.id),
		attribute.Int("pq.revision", 0),
		attribute.String("pq.kind", "committee"),
		wireInteger("pq.slot", s.Slot),
		p.point("pq.known", now),
		attribute.String("pq.collection_unix_ns", strconv.FormatInt(s.Collection.UnixNano(), 10)),
		attribute.String("pq.scheduled_publish_unix_ns", strconv.FormatInt(s.Broadcast.UnixNano(), 10)),
		wireInteger("pq.aggregator_position", s.Position),
		wireInteger("pq.committee_index", s.CommitteeIndex),
		wireInteger("pq.committee_members", s.Members),
		wireInteger("pq.committees_per_slot", s.CommitteesPerSlot),
	)
	return d
}

func (d *CommitteeDuty) CollectionClosed() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.collectionClosed = time.Now()
}

// Signers gives the signers available for the chosen vote and the signers of the local aggregate.
func (d *CommitteeDuty) Signers(available, selected int) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.signersKnown, d.available, d.selected = true, available, selected
}

// Submitted gives the signer count of the aggregate the validator client signed, and whether it has the vote of the
// local aggregate.
func (d *CommitteeDuty) Submitted(signers int, sameVote bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.submittedKnown, d.submitted, d.sameVote = true, signers, sameVote
}

// Unserved notes that the local aggregation produced nothing. The validator client can still publish an aggregate of
// another position, so the duty stays open until it expires.
func (d *CommitteeDuty) Unserved(outcome, reason string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.unserved, d.unservedReason = outcome, reason
}

// Expire is called when the node forgets the duty. An unserved duty ends with what the aggregation ended with; any other
// stays unfinished.
func (d *CommitteeDuty) Expire() {
	if d == nil {
		return
	}
	d.mu.Lock()
	outcome, reason := d.unserved, d.unservedReason
	d.mu.Unlock()
	if outcome != "" {
		d.Complete(outcome, reason)
	}
}

func (d *CommitteeDuty) Complete(outcome, reason string) {
	d.complete(outcome, reason, "", time.Time{})
}

// published closes the duty with the result of the publication of its aggregate. A pending publication leaves it open,
// also past its expiry: the aggregate may have been published.
func (d *CommitteeDuty) published(publication string, invoked time.Time, result string) {
	switch result {
	case "pending":
		if d != nil {
			d.mu.Lock()
			d.unserved = ""
			d.mu.Unlock()
		}
	case "accepted":
		d.complete("published", "none", publication, invoked)
	case "duplicate_suppressed":
		d.complete("suppressed", "duplicate_suppressed", publication, time.Time{})
	case "failed", "cancelled":
		d.complete(result, "other", publication, time.Time{})
	}
}

func (d *CommitteeDuty) complete(outcome, reason, publication string, publishedAt time.Time) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return
	}
	d.done = true
	p := d.pq
	now := time.Now()
	attrs := []attribute.KeyValue{
		p.ref("pq.duty", d.id),
		attribute.Int("pq.revision", 0),
		attribute.String("pq.kind", "committee"),
		wireInteger("pq.slot", d.schedule.Slot),
		p.point("pq.terminal", now),
		attribute.String("pq.outcome", outcome),
		attribute.String("pq.reason", reason),
		p.pointOr("pq.collection_closed", d.collectionClosed, "not_reached"),
	}
	switch {
	case d.submittedKnown:
		// The local count describes the submitted aggregate only when both are for the same vote.
		if d.signersKnown && d.sameVote && d.submitted <= d.available {
			attrs = append(attrs, attribute.Int("pq.available_signers", d.available))
		}
		attrs = append(attrs, attribute.Int("pq.selected_signers", d.submitted))
	case d.signersKnown:
		attrs = append(attrs, attribute.Int("pq.available_signers", d.available), attribute.Int("pq.selected_signers", d.selected))
	}
	if publication != "" {
		attrs = append(attrs, p.ref("pq.publication", publication))
	}
	if !publishedAt.IsZero() {
		attrs = append(attrs, p.point("pq.published_at", publishedAt))
	}
	errorType := ""
	if outcome == "failed" {
		errorType = reason
	}
	p.em.Emit("pq.duty_completed", now, pqContextID, errorType, attrs...)
}

// Operation is one committee proving request with at most one leanVM call. One goroutine records it. A nil Operation
// records nothing.
type Operation struct {
	pq         *PQ
	id         string
	identity   []attribute.KeyValue
	signatures int

	started, finished time.Time
}

// Prove admits the proof of the duty's aggregate over signatures signatures, right before the proving call.
func (d *CommitteeDuty) Prove(signatures int) *Operation {
	if d == nil {
		return nil
	}
	p := d.pq
	now := time.Now()
	o := &Operation{pq: p, id: p.nextID("prove"), signatures: signatures}
	o.identity = []attribute.KeyValue{
		p.ref("pq.operation", o.id),
		p.ref("pq.duty", d.id),
		attribute.Int("pq.duty_revision", 0),
		attribute.Map("pq.workload",
			attribute.String("kind", "committee"),
			attribute.String("purpose", "committee_duty"),
			wireInteger("vote_slot", d.schedule.Slot),
			wireInteger("committee_index", d.schedule.CommitteeIndex),
			wireInteger("committees_per_slot", d.schedule.CommitteesPerSlot),
			wireInteger("committee_members", d.schedule.Members),
			attribute.Int("signatures", signatures),
		),
		p.point("pq.queued", now),
	}
	p.em.Emit("pq.operation_admitted", now, pqContextID, "", o.identity...)
	return o
}

func (o *Operation) ID() string {
	if o == nil {
		return ""
	}
	return o.id
}

func (o *Operation) BackendStarted() {
	if o != nil {
		o.started = time.Now()
	}
}

func (o *Operation) BackendFinished() {
	if o != nil {
		o.finished = time.Now()
	}
}

// Complete closes the operation once its aggregate is installed for the validator client, or with the error that
// ended it. It returns the reason of a failure.
func (o *Operation) Complete(proofBytes int, err error) string {
	if o == nil {
		return ""
	}
	p := o.pq
	now := time.Now()
	attrs := append(slices.Clone(o.identity),
		p.pointOr("pq.started", o.started, "not_reached"),
		p.pointOr("pq.backend_finished", o.finished, "not_reached"),
		p.point("pq.terminal", now),
		attribute.String("pq.timing_scope", "backend"),
	)
	if err != nil {
		reason := "backend_error"
		if o.started.IsZero() {
			reason = "other"
		}
		attrs = append(attrs,
			attribute.KeyValue{Key: "pq.ready", Value: missing("not_reached")},
			attribute.String("pq.outcome", "failed"),
			attribute.String("pq.reason", reason),
		)
		p.em.Emit("pq.operation_completed", now, pqContextID, reason, attrs...)
		return reason
	}
	attrs = append(attrs,
		p.point("pq.ready", now),
		attribute.String("pq.outcome", "success"),
		attribute.String("pq.reason", "none"),
		attribute.String("pq.ready_kind", "committee"),
		attribute.Int("pq.output_proof_bytes", proofBytes),
		attribute.Map("pq.claims",
			attribute.Int("input_sum", o.signatures),
			attribute.Int("input_unique", o.signatures),
			attribute.Int("baseline_unique", 0),
			attribute.Int("output_unique", o.signatures),
			attribute.Int("added_unique", o.signatures),
		),
	)
	p.em.Emit("pq.operation_completed", now, pqContextID, "", attrs...)
	return ""
}
