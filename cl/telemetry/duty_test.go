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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/gossip"
)

func testSchedule() CommitteeSchedule {
	slotStart := time.Unix(1800000000, 0)
	return CommitteeSchedule{
		Slot:              33,
		CommitteeIndex:    2,
		Position:          1,
		Members:           10,
		CommitteesPerSlot: 4,
		Collection:        slotStart.Add(4800 * time.Millisecond),
		Broadcast:         slotStart.Add(7200 * time.Millisecond),
	}
}

func TestCommitteeDutyPublished(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)

	duty := pq.ScheduleCommittee(testSchedule())
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.duty_scheduled", records[0].event)
	requireData(t, e, `{
		"duty": "ref:pq-committee-33-1",
		"revision": 0,
		"kind": "committee",
		"slot": 33,
		"known": "<point>",
		"collection_unix_ns": "1800000004800000000",
		"scheduled_publish_unix_ns": "1800000007200000000",
		"aggregator_position": 1,
		"committee_index": 2,
		"committee_members": 10,
		"committees_per_slot": 4
	}`, records[0])

	duty.CollectionClosed()
	duty.Signers(3, 3)
	op := duty.Prove(3)
	op.BackendStarted()
	op.BackendFinished()
	op.Complete(1000, nil)
	require.Equal(t, "pq-prove-2", op.ID())
	records = exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "pq.operation_admitted", records[0].event)
	identity := `"operation": "ref:pq-prove-2",
		"duty": "ref:pq-committee-33-1",
		"duty_revision": 0,
		"workload": {"kind": "committee", "purpose": "committee_duty", "vote_slot": 33, "committee_index": 2, "committees_per_slot": 4, "committee_members": 10, "signatures": 3},
		"queued": "<point>"`
	requireData(t, e, `{`+identity+`}`, records[0])
	require.Equal(t, "pq.operation_completed", records[1].event)
	require.Empty(t, records[1].errorType)
	requireData(t, e, `{`+identity+`,
		"started": "<point>",
		"backend_finished": "<point>",
		"ready": "<point>",
		"terminal": "<point>",
		"timing_scope": "backend",
		"outcome": "success",
		"reason": "none",
		"ready_kind": "committee",
		"output_proof_bytes": 1000,
		"claims": {"input_sum": 3, "input_unique": 3, "baseline_unique": 0, "output_unique": 3, "added_unique": 3}
	}`, records[1])

	duty.Submitted(3, true)
	signed, _ := testAggregate(t)
	ctx, _ := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{Duty: duty, Operation: op.ID()})
	claimed := Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 1234)
	claimed.Validated("\x0a\x0b")
	claimed.Returned(ctx, nil, noDeliveredID)
	// A later outcome does not close the duty again.
	duty.Complete("failed", "other")

	records = exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "pq.aggregate_publication", records[0].event)
	require.Equal(t, map[string]any{"process_id": e.processID, "id": "pq-committee-33-1"}, records[0].data["duty"])
	require.Equal(t, int64(0), records[0].data["duty_revision"])
	require.Equal(t, map[string]any{"process_id": e.processID, "id": "pq-prove-2"}, records[0].data["operation"])
	require.Equal(t, "pq.duty_completed", records[1].event)
	require.Equal(t, records[0].data["invoked"], records[1].data["published_at"])
	requireData(t, e, `{
		"duty": "ref:pq-committee-33-1",
		"revision": 0,
		"kind": "committee",
		"slot": 33,
		"terminal": "<point>",
		"outcome": "published",
		"reason": "none",
		"collection_closed": "<point>",
		"available_signers": 3,
		"selected_signers": 3,
		"publication": "ref:pq-pub-3",
		"published_at": "<point>"
	}`, records[1])
}

func TestCommitteeDutyPublicationResults(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	signed, _ := testAggregate(t)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name            string
		ctx             context.Context
		err             error
		validated       bool
		outcome, reason string
	}{
		{name: "duplicate", ctx: context.Background(), outcome: "suppressed", reason: "duplicate_suppressed"},
		{name: "failed", ctx: context.Background(), err: errors.New("no peers"), validated: true, outcome: "failed", reason: "other"},
		{name: "cancelled", ctx: cancelled, err: context.Canceled, validated: true, outcome: "cancelled", reason: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exporter.take(t, e)
			duty := pq.ScheduleCommittee(testSchedule())
			ctx, _ := pq.SubmitAggregate(tc.ctx, signed, aggregateTopic, DutyLink{Duty: duty})
			claimed := Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 10)
			if tc.validated {
				claimed.Validated("\x01")
			}
			claimed.Returned(ctx, tc.err, func() string { return "\x01" })
			records := exporter.take(t, e)
			require.Len(t, records, 3)
			require.NotContains(t, records[1].data, "operation")
			completed := records[2]
			require.Equal(t, "pq.duty_completed", completed.event)
			require.Equal(t, tc.outcome, completed.data["outcome"])
			require.Equal(t, tc.reason, completed.data["reason"])
			require.Equal(t, map[string]any{"missing": "not_reached"}, completed.data["collection_closed"])
			require.Contains(t, completed.data, "publication")
			require.NotContains(t, completed.data, "published_at")
			require.NotContains(t, completed.data, "available_signers")
		})
	}
}

func TestCommitteeDutySignerCounts(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	for _, tc := range []struct {
		name                string
		submitted, sameVote bool
		available, selected any
	}{
		{name: "local only", available: int64(3), selected: int64(2)},
		{name: "same vote", submitted: true, sameVote: true, available: int64(3), selected: int64(1)},
		{name: "other vote", submitted: true, selected: int64(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exporter.take(t, e)
			duty := pq.ScheduleCommittee(testSchedule())
			duty.Signers(3, 2)
			if tc.submitted {
				duty.Submitted(1, tc.sameVote)
			}
			duty.Complete("suppressed", ReasonAlreadyCovered)
			completed := exporter.take(t, e)[1].data
			require.Equal(t, tc.available, completed["available_signers"])
			require.Equal(t, tc.selected, completed["selected_signers"])
		})
	}
}

func TestCommitteeDutyUnservedEndsAtExpiry(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)

	open := pq.ScheduleCommittee(testSchedule())
	open.Expire()
	require.Len(t, exporter.take(t, e), 1, "a duty with no result stays unfinished")

	duty := pq.ScheduleCommittee(testSchedule())
	duty.CollectionClosed()
	duty.Unserved("no_inputs", "no_inputs")
	require.Len(t, exporter.take(t, e), 1, "the validator client can still publish an aggregate")
	duty.Expire()
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.duty_completed", records[0].event)
	require.Equal(t, "no_inputs", records[0].data["outcome"])
	require.Equal(t, "no_inputs", records[0].data["reason"])
	require.Empty(t, records[0].errorType)

	failed := pq.ScheduleCommittee(testSchedule())
	failed.Unserved("failed", "backend_error")
	failed.Expire()
	records = exporter.take(t, e)
	require.Equal(t, "backend_error", records[1].errorType)

	// A publication still pending at its expiry may have published an aggregate, so the duty stays unfinished.
	pending := pq.ScheduleCommittee(testSchedule())
	pending.Unserved("no_inputs", "no_inputs")
	signed, _ := testAggregate(t)
	ctx, _ := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{Duty: pending})
	Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 10).expire()
	pending.Expire()
	records = exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "pq.aggregate_publication", records[1].event)
}

func TestCommitteeProofFailed(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	duty := pq.ScheduleCommittee(testSchedule())
	exporter.take(t, e)

	op := duty.Prove(3)
	op.BackendStarted()
	op.BackendFinished()
	op.Complete(0, errors.New("leanVM"))
	// Inputs rejected before the backend call.
	early := duty.Prove(3)
	early.Complete(0, errors.New("signature length"))

	records := exporter.take(t, e)
	require.Len(t, records, 4)
	for i, reason := range map[int]string{1: "backend_error", 3: "other"} {
		completed := records[i]
		require.Equal(t, "pq.operation_completed", completed.event)
		require.Equal(t, reason, completed.errorType)
		require.Equal(t, "failed", completed.data["outcome"])
		require.Equal(t, reason, completed.data["reason"])
		require.Equal(t, map[string]any{"missing": "not_reached"}, completed.data["ready"])
		for _, field := range []string{"ready_kind", "output_proof_bytes", "claims"} {
			require.NotContains(t, completed.data, field)
		}
	}
	require.NotEqual(t, map[string]any{"missing": "not_reached"}, records[1].data["backend_finished"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, records[3].data["started"])
}

func TestCommitteeDutyOfANilPQ(t *testing.T) {
	var pq *PQ
	duty := pq.ScheduleCommittee(testSchedule())
	require.Nil(t, duty)
	duty.CollectionClosed()
	duty.Signers(1, 1)
	duty.Submitted(1, true)
	op := duty.Prove(1)
	require.Nil(t, op)
	op.BackendStarted()
	op.BackendFinished()
	op.Complete(1, nil)
	require.Empty(t, op.ID())
	duty.Unserved("no_inputs", "no_inputs")
	duty.Expire()
	duty.Complete("published", "none")
}
