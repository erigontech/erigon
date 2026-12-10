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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

var testParentRoot = common.Hash{0x44}

// publishBlock runs the publication of a block on ctx as the gossip manager does, with the given result.
func publishBlock(ctx context.Context, err error) {
	claimed := Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 100)
	if err == nil {
		claimed.Validated("\x01")
	}
	claimed.Returned(ctx, err, noDeliveredID)
}

func TestProposalDutyPublished(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)

	slotStart := time.Unix(1800000024, 0)
	duty := pq.ScheduleProposal(40, slotStart)
	require.Same(t, duty, pq.ScheduleProposal(40, slotStart.Add(time.Second)), "a proposal is scheduled once")
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.duty_scheduled", records[0].event)
	requireData(t, e, `{
		"duty": "ref:pq-proposal-40-1",
		"revision": 0,
		"kind": "proposal",
		"slot": 40,
		"known": "<point>",
		"scheduled_publish_unix_ns": "1800000024000000000"
	}`, records[0])

	plan := pq.AdmitMerge(Merge{Duty: duty, VoteSlots: []uint64{38, 37, 38}})
	plan.CallStarted(2, 2)
	plan.CallFinished(time.Now(), 500, nil)
	plan.Complete(6, nil)
	require.Equal(t, "pq-merge-3", plan.ID())
	records = exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "pq.operation_admitted", records[0].event)
	identity := `"operation": "ref:pq-merge-3",
		"duty": "ref:pq-proposal-40-1",
		"duty_revision": 0,
		"workload": {"kind": "merge", "purpose": "proposal_preparation", "proposal_slot": 40, "vote_slots": [37, 38],
			"input_proofs": 2, "raw_signatures": 0, "input_messages": 2, "sequence": "ref:pq-sequence-proposal-40",
			"attempt_index": 1, "plan": "ref:pq-plan-2", "plan_call_index": 1},
		"queued": "<point>"`
	requireData(t, e, `{`+identity+`}`, records[0])
	requireData(t, e, `{`+identity+`,
		"started": "<point>",
		"backend_finished": "<point>",
		"ready": "<point>",
		"plan_ready": "<point>",
		"terminal": "<point>",
		"timing_scope": "backend",
		"outcome": "success",
		"reason": "none",
		"ready_kind": "proposal",
		"output_proof_bytes": 500,
		"claims": {"input_sum": 6, "input_unique": 6, "baseline_unique": 0, "output_unique": 6, "added_unique": 6}
	}`, records[1])

	duty.Select(Selection{ParentRoot: common.Hash{0x99}, Proof: []byte{9}})
	duty.Select(Selection{
		ParentRoot: testParentRoot, Proof: []byte{1, 2}, Operations: []string{plan.ID()},
		Records: 2, Claims: []SlotClaims{{Slot: 37, Claims: 2}, {Slot: 38, Claims: 4}},
	})
	require.Empty(t, exporter.take(t, e))

	// The block publication also carries the CL record of the block when that family runs.
	var clOutcome string
	ctx, _ := newPublication(context.Background(), gossip.TopicNameBeaconBlock, "", time.Hour, func(_ *Publication, _ time.Time, outcome, _, _ string) {
		clOutcome = outcome
	})
	ctx, _ = pq.SubmitBlock(ctx, 40, testParentRoot, []byte{1, 2})
	publishBlock(ctx, nil)
	require.Equal(t, "accepted", clOutcome)
	records = exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.duty_completed", records[0].event)
	require.Empty(t, records[0].errorType)
	requireData(t, e, `{
		"duty": "ref:pq-proposal-40-1",
		"revision": 0,
		"kind": "proposal",
		"slot": 40,
		"terminal": "<point>",
		"outcome": "published",
		"reason": "none",
		"selection_time": "<point>",
		"parent_root": "0x4400000000000000000000000000000000000000000000000000000000000000",
		"selected_operations": ["ref:pq-merge-3"],
		"reused_messages": [],
		"attestation_records": 2,
		"claims_by_slot": [{"slot": 37, "claims": 2}, {"slot": 38, "claims": 4}],
		"published_at": "<point>"
	}`, records[0])

	// A closed duty is not closed again, and a slot with no duty has nothing to publish.
	ctx, _ = pq.SubmitBlock(context.Background(), 40, testParentRoot, []byte{1, 2})
	publishBlock(ctx, nil)
	_, publication := pq.SubmitBlock(context.Background(), 41, testParentRoot, nil)
	require.Nil(t, publication)
	require.Empty(t, exporter.take(t, e))
}

func TestProposalDutyOutcomes(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	for _, tc := range []struct {
		name            string
		selection       *Selection
		err             error
		outcome, reason string
		published       bool
	}{
		{name: "no proof ready", selection: &Selection{ParentRoot: testParentRoot, Outcome: "unavailable", Reason: "no_inputs"}, outcome: "unavailable", reason: "no_inputs"},
		{name: "reused message", selection: &Selection{ParentRoot: testParentRoot, Proof: []byte{1}, Reused: []Message{{Topic: aggregateTopic, GossipID: "\x0a"}}, Records: 1}, outcome: "published", reason: "none", published: true},
		{name: "built elsewhere", outcome: "published", reason: "none", published: true},
		{name: "publish failed", selection: &Selection{ParentRoot: testParentRoot, Proof: []byte{1}}, err: errors.New("no peers"), outcome: "failed", reason: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pq.proposals = map[uint64]*ProposalDuty{}
			exporter.take(t, e)
			duty := pq.ScheduleProposal(50, time.Now())
			proof := []byte{1}
			if tc.selection != nil {
				duty.Select(*tc.selection)
				proof = tc.selection.Proof
			}
			ctx, _ := pq.SubmitBlock(context.Background(), 50, testParentRoot, proof)
			publishBlock(ctx, tc.err)
			records := exporter.take(t, e)
			require.Len(t, records, 2)
			completed := records[1].data
			require.Equal(t, tc.outcome, completed["outcome"])
			require.Equal(t, tc.reason, completed["reason"])
			require.Equal(t, tc.published, completed["published_at"] != nil)
			switch {
			case tc.selection == nil:
				require.Equal(t, map[string]any{"missing": "not_exposed"}, completed["selection_time"])
				require.NotContains(t, completed, "parent_root")
			case tc.selection.Outcome != "":
				require.NotContains(t, completed, "attestation_records")
				require.NotContains(t, completed, "claims_by_slot")
			}
			if tc.selection != nil && len(tc.selection.Reused) > 0 {
				reused, err := json.Marshal(completed["reused_messages"])
				require.NoError(t, err)
				require.JSONEq(t, `[{"topic": "`+aggregateTopic+`", "transport": "gossipsub", "gossip_message_id": "0x0a"}]`, string(reused))
			}
			if tc.outcome == "failed" {
				require.Equal(t, "other", records[1].errorType)
			}
		})
	}

	// A duplicate publication does not show that the block went out from this node, so the duty stays open.
	exporter.take(t, e)
	pq.ScheduleProposal(51, time.Now())
	ctx, _ := pq.SubmitBlock(context.Background(), 51, testParentRoot, nil)
	Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 10).Returned(ctx, nil, func() string { return "\x01" })
	require.Len(t, exporter.take(t, e), 1)
}

func TestProposalDutiesAreForgottenAfterTwoEpochs(t *testing.T) {
	pq, _, _ := newTestPQ(t, 0)
	old := pq.ScheduleProposal(10, time.Now())
	pq.ScheduleProposal(10+proposalKeepSlots, time.Now())
	require.Same(t, old, pq.ScheduleProposal(10, time.Now()))
	pq.ScheduleProposal(11+proposalKeepSlots, time.Now())
	require.NotSame(t, old, pq.ScheduleProposal(10, time.Now()))
}

func TestMergePlanOfSeveralCalls(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)

	plan := pq.AdmitMerge(Merge{VoteSlots: []uint64{5}, Previous: "pq-merge-0"})
	for range 3 {
		plan.CallStarted(2, 1)
		plan.CallFinished(time.Now(), 100, nil)
	}
	plan.Complete(4, nil)
	records := exporter.take(t, e)
	require.Len(t, records, 6)
	for i, r := range records {
		call := int64(i/2 + 1)
		workload := r.data["workload"].(map[string]any)
		require.Equal(t, call, workload["plan_call_index"])
		require.Equal(t, call, workload["attempt_index"])
		require.Equal(t, "reusable_preparation", workload["purpose"])
		require.Equal(t, map[string]any{"process_id": e.processID, "id": "pq-merge-0"}, workload["previous_retained_result"])
		require.Equal(t, map[string]any{"process_id": e.processID, "id": "pq-sequence-voteslot-5"}, workload["sequence"])
		require.NotContains(t, workload, "proposal_slot")
		require.NotContains(t, r.data, "duty")
		if i%2 == 0 {
			require.Equal(t, "pq.operation_admitted", r.event)
			continue
		}
		require.Equal(t, "pq.operation_completed", r.event)
		require.Equal(t, "success", r.data["outcome"])
		if call < 3 {
			require.Equal(t, "intermediate", r.data["ready_kind"])
			require.NotContains(t, r.data, "plan_ready")
			require.NotContains(t, r.data, "claims")
			continue
		}
		require.Equal(t, "reusable", r.data["ready_kind"])
		require.Contains(t, r.data, "plan_ready")
		require.Equal(t, int64(4), r.data["claims"].(map[string]any)["output_unique"])
	}

	// A later plan of the sequence counts its attempts on.
	next := pq.AdmitMerge(Merge{VoteSlots: []uint64{5}})
	next.CallStarted(2, 1)
	next.CallFinished(time.Now(), 100, nil)
	next.Complete(4, nil)
	records = exporter.take(t, e)
	workload := records[0].data["workload"].(map[string]any)
	require.Equal(t, int64(4), workload["attempt_index"])
	require.Equal(t, int64(1), workload["plan_call_index"])
	require.NotContains(t, workload, "previous_retained_result")
}

func TestMergePlanEnds(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	for _, tc := range []struct {
		name            string
		backendErr      error
		end             func(*MergePlan)
		outcome, reason string
	}{
		{name: "backend error", backendErr: errors.New("leanVM"), end: func(p *MergePlan) { p.Complete(0, errors.New("leanVM")) }, outcome: "failed", reason: "backend_error"},
		{name: "too large", end: func(p *MergePlan) { p.Complete(0, errors.New("too large")) }, outcome: "failed", reason: "other"},
		{name: "late", end: (*MergePlan).Discard, outcome: "discarded_late", reason: "deadline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pq.proposals = map[uint64]*ProposalDuty{}
			exporter.take(t, e)
			duty := pq.ScheduleProposal(60, time.Now())
			plan := pq.AdmitMerge(Merge{Duty: duty, VoteSlots: []uint64{58}})
			plan.CallStarted(2, 1)
			plan.CallFinished(time.Now(), 0, tc.backendErr)
			tc.end(plan)
			records := exporter.take(t, e)
			require.Len(t, records, 3)
			completed := records[2]
			require.Equal(t, "pq.operation_completed", completed.event)
			require.Equal(t, tc.outcome, completed.data["outcome"])
			require.Equal(t, tc.reason, completed.data["reason"])
			require.Equal(t, map[string]any{"missing": "not_reached"}, completed.data["ready"])
			require.Equal(t, map[string]any{"missing": "not_reached"}, completed.data["plan_ready"])
			for _, field := range []string{"ready_kind", "output_proof_bytes", "claims"} {
				require.NotContains(t, completed.data, field)
			}
			if tc.outcome == "failed" {
				require.Equal(t, tc.reason, completed.errorType)
			}
		})
	}

	// A merge of one proof makes no call, so the plan records nothing.
	exporter.take(t, e)
	plan := pq.AdmitMerge(Merge{VoteSlots: []uint64{7}})
	plan.Complete(1, nil)
	require.Empty(t, plan.ID())
	require.Empty(t, exporter.take(t, e))
}

func TestProposalOfANilPQ(t *testing.T) {
	var pq *PQ
	duty := pq.ScheduleProposal(1, time.Now())
	require.Nil(t, duty)
	duty.Select(Selection{})
	ctx := context.Background()
	got, publication := pq.SubmitBlock(ctx, 1, testParentRoot, nil)
	require.Equal(t, ctx, got)
	require.Nil(t, publication)
	plan := pq.AdmitMerge(Merge{})
	require.Nil(t, plan)
	plan.CallStarted(2, 1)
	plan.CallFinished(time.Now(), 1, nil)
	plan.Complete(1, nil)
	plan.Discard()
	require.Empty(t, plan.ID())
}
