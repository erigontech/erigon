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

package pq_aggregator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/common"
)

const testAggregateTopic = "/eth2/e0770090/beacon_aggregate_and_proof/ssz_snappy"

var testParentRoot = common.Hash{0x77}

// publish packs a block at the slot of s and publishes it as the block endpoint and the gossip manager do, and returns
// the duty_completed record of its proposal.
func publish(t *testing.T, b *BlockProofs, pq *telemetry.PQ, em *telemetry.Emitter, exporter *eventExporter, s *state.CachingBeaconState, deadline time.Time) (event, []*solid.Attestation) {
	t.Helper()
	attestations, proof, err := b.Pack(s, testParentRoot, deadline)
	require.NoError(t, err)
	ctx, _ := pq.SubmitBlock(context.Background(), s.Slot(), testParentRoot, proof)
	claimed := telemetry.Invoke(ctx, gossip.TopicNameBeaconBlock, "/eth2/e0770090/beacon_block/ssz_snappy", 10)
	claimed.Validated("\x01")
	claimed.Returned(ctx, nil, nil)
	events := exporter.take(t, em)
	require.NotEmpty(t, events)
	completed := events[len(events)-1]
	require.Equal(t, "pq.duty_completed", completed.name)
	return completed, attestations
}

func refIDs(v attribute.Value) []string {
	ids := []string{}
	for _, item := range v.AsSlice() {
		ids = append(ids, refID(item))
	}
	return ids
}

func claimsBySlot(v attribute.Value) map[int64]int64 {
	claims := map[int64]int64{}
	for _, item := range v.AsSlice() {
		var slot, count int64
		for _, kv := range item.AsMap() {
			switch kv.Key {
			case "slot":
				slot = kv.Value.AsInt64()
			case "claims":
				count = kv.Value.AsInt64()
			}
		}
		claims[slot] = count
	}
	return claims
}

func workloadField(e event, key string) attribute.Value {
	for _, kv := range e.fields["workload"].AsMap() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

func TestBlockProofsRecordTheProposalsAndTheirMerges(t *testing.T) {
	f := newFixture(t)
	slot2 := f.slotKeys(t, 2)
	other := &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x03}, Target: f.data.Target}
	later := &solid.AttestationData{Slot: 2, BeaconBlockRoot: common.Hash{0x04}, Target: f.data.Target}
	f.addAggregate(t, f.data, f.committee, 0, 1)
	f.addAggregate(t, other, f.committee, 1)
	f.addAggregate(t, later, slot2, 0)
	pq, em, exporter := newTestTelemetry(t)
	b := f.blockProofs(t, func(uint64) bool { return true })
	b.SetTelemetry(pq)

	// The proposals the slot proof of slot 1 is prepared for are known from then on; the first build runs at once.
	delay := f.cfg.MinAttestationInclusionDelayPQ
	f.clock.set(f.ethClock.GetSlotTime(1 + delay))
	b.prepare(1)
	events := exporter.take(t, em)
	proposals := lookbackSlots - delay + 1
	require.Len(t, events, int(proposals)+2)
	for i, e := range events[:proposals] {
		require.Equal(t, "pq.duty_scheduled", e.name)
		require.Equal(t, "proposal", e.fields["kind"].AsString())
		require.Equal(t, int64(1+delay)+int64(i), e.fields["slot"].AsInt64())
	}
	admitted, completed := events[proposals], events[proposals+1]
	require.Equal(t, "pq.operation_admitted", admitted.name)
	require.Equal(t, "pq.operation_completed", completed.name)
	require.Equal(t, "reusable_preparation", workloadField(completed, "purpose").AsString())
	require.Equal(t, []int64{1}, sliceInts(workloadField(completed, "vote_slots")))
	require.Equal(t, int64(2), workloadField(completed, "input_proofs").AsInt64())
	require.Equal(t, int64(2), workloadField(completed, "input_messages").AsInt64())
	require.Equal(t, "success", completed.fields["outcome"].AsString())
	require.Equal(t, "reusable", completed.fields["ready_kind"].AsString())
	require.Equal(t, int64(len(b.slotProof(1).proof)), completed.fields["output_proof_bytes"].AsInt64())
	slot1Operation := refID(completed.fields["operation"])

	// A slot proof of one aggregate is that aggregate's proof: no call, and the proposal names its message.
	require.NoError(t, b.build(2))
	require.Empty(t, exporter.take(t, em))

	s := f.proposalState(t, 1+delay)
	deadline := f.clock.Now().Add(time.Minute)
	done, attestations := publish(t, b, pq, em, exporter, s, deadline)
	require.Len(t, attestations, 2)
	require.Equal(t, "published", done.fields["outcome"].AsString())
	require.Equal(t, []string{slot1Operation}, refIDs(done.fields["selected_operations"]))
	require.Empty(t, done.fields["reused_messages"].AsSlice())
	require.Equal(t, int64(2), done.fields["attestation_records"].AsInt64())
	require.Equal(t, map[int64]int64{1: 3}, claimsBySlot(done.fields["claims_by_slot"]))
	require.Equal(t, "0x"+common.Bytes2Hex(testParentRoot[:]), done.fields["parent_root"].AsString())

	// The join of two slot proofs is one merge for the proposal.
	s = f.proposalState(t, 2+delay)
	attestations, proof, err := b.Pack(s, testParentRoot, deadline)
	require.NoError(t, err)
	require.Len(t, attestations, 3)
	events = exporter.take(t, em)
	require.Len(t, events, 2)
	join := events[1]
	require.Equal(t, "proposal_preparation", workloadField(join, "purpose").AsString())
	require.Equal(t, int64(2+delay), workloadField(join, "proposal_slot").AsInt64())
	require.Equal(t, []int64{1, 2}, sliceInts(workloadField(join, "vote_slots")))
	require.Equal(t, "proposal", join.fields["ready_kind"].AsString())
	require.Equal(t, int64(len(proof)), join.fields["output_proof_bytes"].AsInt64())
	require.Contains(t, join.fields, "duty")

	// A join that misses the deadline is discarded, and the best slot proof goes alone.
	attestations, _, err = b.Pack(s, testParentRoot, f.clock.Now().Add(time.Nanosecond))
	require.NoError(t, err)
	require.Len(t, attestations, 2)
	var late []event
	require.Eventually(t, func() bool {
		late = append(late, exporter.take(t, em)...)
		return len(late) == 2
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, "discarded_late", late[1].fields["outcome"].AsString())

	// Votes of slot 1 are on chain, so the slot 2 proof goes alone with the message it came in.
	for _, index := range f.committee {
		s.SetEpochParticipationForValidatorIndex(true, int(index), 0b111)
	}
	done, attestations = publish(t, b, pq, em, exporter, s, deadline)
	require.Len(t, attestations, 1)
	require.Empty(t, done.fields["selected_operations"].AsSlice())
	reused := done.fields["reused_messages"].AsSlice()
	require.Len(t, reused, 1)
	require.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("topic", testAggregateTopic),
		attribute.String("transport", "gossipsub"),
		attribute.String("gossip_message_id", "0x32"),
	}, reused[0].AsMap())
	require.Equal(t, map[int64]int64{2: 1}, claimsBySlot(done.fields["claims_by_slot"]))

	// Every vote is on chain: the block is empty.
	for _, index := range slot2 {
		s.SetEpochParticipationForValidatorIndex(true, int(index), 0b111)
	}
	require.NoError(t, s.SetSlot(s.Slot()+1))
	done, attestations = publish(t, b, pq, em, exporter, s, deadline)
	require.Empty(t, attestations)
	require.Equal(t, "empty", done.fields["outcome"].AsString())
	require.Equal(t, telemetry.ReasonAlreadyCovered, done.fields["reason"].AsString())

	// No slot proof at all.
	require.NoError(t, s.SetSlot(s.Slot()+1))
	done, _ = publish(t, f.blockProofsWith(t, pq), pq, em, exporter, s, deadline)
	require.Equal(t, "unavailable", done.fields["outcome"].AsString())
	require.Equal(t, "no_inputs", done.fields["reason"].AsString())
}

func (f *fixture) blockProofsWith(t *testing.T, pq *telemetry.PQ) *BlockProofs {
	t.Helper()
	b := f.blockProofs(t, func(uint64) bool { return true })
	b.SetTelemetry(pq)
	return b
}

func sliceInts(v attribute.Value) []int64 {
	var out []int64
	for _, item := range v.AsSlice() {
		out = append(out, item.AsInt64())
	}
	return out
}
