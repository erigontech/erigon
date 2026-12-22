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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

const aggregateTopic = "/eth2/e0770090/beacon_aggregate_and_proof/ssz_snappy"

func newTestPQ(t *testing.T, threads int) (*PQ, *Emitter, *recordingExporter) {
	t.Helper()
	exporter := &recordingExporter{}
	e := newTestEmitter(t, exporter)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	pq := NewPQ(e, PQContext{
		Network:       "testnet",
		Chain:         Chain{GenesisValidatorsRoot: common.Hash{1}, GenesisTime: time.Unix(1799999000, 0), SlotDuration: 12 * time.Second},
		ProverThreads: threads,
	})
	require.NotNil(t, pq)
	return pq, e, exporter
}

// testAggregate has 10 aggregation bits with signers at positions 0, 3 and 9, for committee 2 of slot 33.
func testAggregate(t *testing.T) (*cltypes.SignedAggregateAndProof, string) {
	t.Helper()
	committeeBits := solid.NewBitVector(16)
	require.NoError(t, committeeBits.SetBitAt(2, true))
	data := &solid.AttestationData{Slot: 33, BeaconBlockRoot: common.Hash{7}, Target: solid.Checkpoint{Epoch: 1, Root: common.Hash{8}}}
	proof := solid.NewByteListSSZ(1 << 20)
	require.NoError(t, proof.SetBytes([]byte{1, 2, 3, 4, 5}))
	signed := &cltypes.SignedAggregateAndProof{
		Message: &cltypes.AggregateAndProof{
			AggregatorIndex: 4,
			Aggregate:       &solid.Attestation{AggregationBits: solid.BitlistFromBytes([]byte{0x09, 0x06}, 2048), Data: data, CommitteeBits: committeeBits},
			Proof:           proof,
		},
		XMSSSignature: make([]byte, 2404),
	}
	signed.SetVersion(clparams.IzarVersion)
	root, err := data.HashSSZ()
	require.NoError(t, err)
	return signed, hexBytes(root[:])
}

func TestPQNeedsTheFamily(t *testing.T) {
	require.Nil(t, NewPQ(nil, PQContext{}))
	exporter := &recordingExporter{}
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	e, err := New(context.Background(), Config{Events: FamilyCL, Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	defer func() { _ = e.Shutdown(context.Background()) }()
	pq := NewPQ(e, PQContext{Chain: Chain{SlotDuration: time.Second}})
	require.Nil(t, pq)
	a := pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "id", 10)
	require.Nil(t, a)
	signed, _ := testAggregate(t)
	a.Decoded(signed)
	a.Validating()
	a.Pooled(true, nil)
	a.Retry().End(Accepted)
	require.Empty(t, exporter.take(t, e))
}

func TestPQContext(t *testing.T) {
	_, e, exporter := newTestPQ(t, 0)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.context", records[0].event)
	data := records[0].data
	require.Equal(t, "testnet", data["network"])
	require.Equal(t, "0x0100000000000000000000000000000000000000000000000000000000000000", data["genesis_root"])
	require.Equal(t, "1799999000000000000", data["genesis_unix_ns"])
	require.Equal(t, "12000000000", data["slot_ns"])
	require.Equal(t, "deployment/node-1", data["hardware_ref"])
	require.Equal(t, "node-1", data["metrics_node_ref"])
	require.Equal(t, "chain-config/testnet", data["schedule_ref"])
	for _, field := range []string{"client_commit", "instrumentation_revision"} {
		require.NotEmpty(t, data[field])
	}
	require.Contains(t, data["unavailable"], "effective_prover_threads")
	require.Contains(t, data["unavailable"], "proof_parameters")
	require.NotContains(t, data, "effective_prover_threads")

	gossipsub := data["aggregate_transports"].(map[string]any)["gossipsub"].(map[string]any)
	require.NotEmpty(t, gossipsub["identity_rule"])
	receipt := gossipsub["receipt"].(map[string]any)
	require.Equal(t, "before", receipt["decompression"])
	require.Equal(t, "before", receipt["deduplication"])
	require.Equal(t, "not_applicable", gossipsub["incomplete_receive"].(map[string]any)["coverage"])
	publish := gossipsub["publish"].(map[string]any)
	require.Contains(t, []any{"unknown", "not_applicable", "peer_queue", "origin_admission"}, publish["acceptance"])
	require.Contains(t, publish["code_location"], "PostEthV1ValidatorAggregatesAndProof")

	hooks := data["hooks"].(map[string]any)
	require.Equal(t, "individual", hooks["validation_batching"])
	for _, hook := range []string{"validation_start", "validation_finish", "usable", "backend_start", "backend_finish", "backend_scope", "caller_scope", "proof_verify_scope", "validation_batch"} {
		require.NotEmpty(t, hooks[hook], hook)
	}
}

func TestPQContextProverThreads(t *testing.T) {
	_, e, exporter := newTestPQ(t, 4)
	data := exporter.take(t, e)[0].data
	require.Equal(t, int64(4), data["effective_prover_threads"])
	require.NotContains(t, data["unavailable"], "effective_prover_threads")
}

func TestPQReceiveOnlyAggregates(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	require.Nil(t, pq.ReceiveAggregate(gossip.TopicNameBeaconBlock, blockTopic, "id", 10))
	require.Empty(t, exporter.take(t, e))
}

func TestPQAggregateAcceptedAndPooled(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	signed, dataRoot := testAggregate(t)
	a := pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x0a\x0b", 1234)
	a.Decoded(signed)
	a.Validating()
	a.Committee(10)
	a.ProofVerified(15 * time.Millisecond)
	a.Pooled(true, nil)
	a.End(Accepted)

	records := exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "pq.aggregate_received", records[0].event)
	requireData(t, e, `{
		"message": {"topic": "`+aggregateTopic+`", "transport": "gossipsub", "gossip_message_id": "0x0a0b"},
		"attempt": "ref:pq-attempt-1",
		"received": "<point>"
	}`, records[0])
	require.Equal(t, "pq.aggregate_processed", records[1].event)
	require.Empty(t, records[1].errorType)
	requireData(t, e, `{
		"message": {"topic": "`+aggregateTopic+`", "transport": "gossipsub", "gossip_message_id": "0x0a0b"},
		"attempt": "ref:pq-attempt-1",
		"receipt_attempt": "ref:pq-attempt-1",
		"submitted": {"missing": "not_applicable"},
		"admission": {"outcome": "not_applicable"},
		"started": "<point>",
		"finished": "<point>",
		"usable": "<point>",
		"outcome": "accepted",
		"pool_outcome": "inserted",
		"reason": "none",
		"decision_stage": "validation",
		"metadata_status": "decoded",
		"vote": {
			"slot": 33,
			"committee_index": 2,
			"attestation_data_root": "`+dataRoot+`",
			"signers": 3,
			"aggregation_bits": {"bit_length": 10, "ssz": "0x0906"},
			"committee": {"members": 10, "state_root": {"missing": "not_exposed"}}
		},
		"sizes": {"ssz_bytes": `+strconv.Itoa(signed.EncodingSizeSSZ())+`, "compressed_payload_bytes": 1234, "proof_bytes": 5},
		"proof_verify_ns": "15000000",
		"proof_verify_scope": "caller",
		"closed": {"at": "<point>", "cause": "resolved"}
	}`, records[1])
}

func TestPQAggregateMalformed(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	a := pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x01", 7)
	a.DecodeFailed()
	a.End(Rejected)
	records := exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "decode_error", records[1].errorType)
	requireData(t, e, `{
		"message": {"topic": "`+aggregateTopic+`", "transport": "gossipsub", "gossip_message_id": "0x01"},
		"attempt": "ref:pq-attempt-1",
		"receipt_attempt": "ref:pq-attempt-1",
		"submitted": {"missing": "not_applicable"},
		"admission": {"outcome": "not_applicable"},
		"started": {"missing": "not_reached"},
		"finished": {"missing": "not_reached"},
		"usable": {"missing": "not_reached"},
		"outcome": "rejected",
		"pool_outcome": "not_applicable",
		"reason": "decode_error",
		"decision_stage": "decode",
		"metadata_status": "malformed",
		"closed": {"at": "<point>", "cause": "resolved"}
	}`, records[1])
}

func TestPQAggregateDecisions(t *testing.T) {
	signed, _ := testAggregate(t)
	for _, tc := range []struct {
		name string
		run  func(a *AggregateAttempt)
		// Fields of the processed record; every other field is checked only for presence.
		want      map[string]any
		errorType string
	}{
		{
			name: "ignored before decoding",
			run:  func(a *AggregateAttempt) { a.End(Ignored) },
			want: map[string]any{
				"outcome": "ignored", "reason": "other", "decision_stage": "precheck", "metadata_status": "not_decoded",
				"started": map[string]any{"missing": "not_reached"}, "usable": map[string]any{"missing": "not_reached"},
			},
		},
		{
			name: "superset seen before validation",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Note(ReasonAlreadyCovered)
				a.End(Ignored)
			},
			want: map[string]any{
				"outcome": "ignored", "reason": "already_covered", "decision_stage": "precheck", "pool_outcome": "not_applicable",
				"metadata_status": "decoded", "started": map[string]any{"missing": "not_reached"},
			},
		},
		{
			name: "rejected in validation",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Validating()
				a.End(Rejected)
			},
			want: map[string]any{
				"outcome": "rejected", "reason": "invalid", "decision_stage": "validation", "pool_outcome": "not_applicable",
				"usable": map[string]any{"missing": "not_reached"},
			},
			errorType: "invalid",
		},
		{
			name: "superset pooled while verifying",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Validating()
				a.Pooled(false, nil)
				a.End(Ignored)
			},
			want: map[string]any{
				"outcome": "ignored", "reason": "already_covered", "decision_stage": "validation", "pool_outcome": "not_inserted",
				"pool_reason": "already_covered", "usable": map[string]any{"missing": "not_reached"},
			},
		},
		{
			name: "pool error",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Validating()
				a.Pooled(false, context.Canceled)
				a.End(Rejected)
			},
			want: map[string]any{
				"outcome": "accepted", "reason": "none", "decision_stage": "validation", "pool_outcome": "error",
				"pool_reason": "pool_error", "usable": map[string]any{"missing": "not_reached"},
			},
			errorType: "pool_error",
		},
		{
			name: "deferred until the block arrives",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Deferred(true)
				a.End(Ignored)
			},
			want: map[string]any{
				"outcome": "deferred", "reason": "missing_state", "decision_stage": "precheck", "pool_outcome": "not_applicable",
				"submitted": "<point>", "admission": map[string]any{"outcome": "accepted", "at": "<point>"},
				"started": map[string]any{"missing": "not_reached"}, "finished": map[string]any{"missing": "not_reached"},
			},
		},
		{
			name: "block arrival queue full",
			run: func(a *AggregateAttempt) {
				a.Decoded(signed)
				a.Deferred(false)
				a.End(Ignored)
			},
			want: map[string]any{
				"outcome": "not_reached", "reason": "none", "pool_outcome": "not_applicable", "submitted": "<point>",
				"admission": map[string]any{"outcome": "rejected", "at": "<point>", "reason": "queue_full"},
				"started":   map[string]any{"missing": "not_reached"}, "finished": map[string]any{"missing": "not_reached"},
			},
			errorType: "queue_full",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pq, e, exporter := newTestPQ(t, 0)
			exporter.take(t, e)
			tc.run(pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x02", 9))
			records := exporter.take(t, e)
			require.Len(t, records, 2)
			processed := records[1]
			require.Equal(t, "pq.aggregate_processed", processed.event)
			require.Equal(t, tc.errorType, processed.errorType)
			data := normalize(t, e, processed.data).(map[string]any)
			for field, value := range tc.want {
				require.Equal(t, value, data[field], field)
			}
			_, hasStage := data["decision_stage"]
			require.Equal(t, data["outcome"] != "not_reached", hasStage)
			_, hasVote := data["vote"]
			require.Equal(t, data["metadata_status"] == "decoded", hasVote)
			_, hasPoolReason := tc.want["pool_reason"]
			_, gotPoolReason := data["pool_reason"]
			require.Equal(t, hasPoolReason, gotPoolReason)
		})
	}
}

func TestPQAggregateRetrySharesTheReceipt(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	signed, _ := testAggregate(t)
	a := pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x03", 9)
	a.Decoded(signed)
	a.Deferred(true)
	a.End(Ignored)
	retry := a.Retry()
	retry.Decoded(signed)
	retry.Validating()
	retry.Pooled(true, nil)
	retry.End(Accepted)

	records := exporter.take(t, e)
	require.Len(t, records, 3)
	require.Equal(t, []string{"pq.aggregate_received", "pq.aggregate_processed", "pq.aggregate_processed"},
		[]string{records[0].event, records[1].event, records[2].event})
	first := normalize(t, e, records[1].data).(map[string]any)
	second := normalize(t, e, records[2].data).(map[string]any)
	require.Equal(t, "ref:pq-attempt-1", second["receipt_attempt"])
	require.NotEqual(t, first["attempt"], second["attempt"])
	require.Equal(t, "accepted", second["outcome"])
	require.Equal(t, map[string]any{"missing": "not_applicable"}, second["submitted"])
	require.Equal(t, int64(9), second["sizes"].(map[string]any)["compressed_payload_bytes"])
}

func TestPQAggregateRedeliveryKeepsTheFirstReceipt(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x04", 9).End(Ignored)
	pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, "\x04", 9).End(Ignored)
	records := exporter.take(t, e)
	require.Equal(t, []string{"pq.aggregate_received", "pq.aggregate_processed", "pq.aggregate_processed"},
		[]string{records[0].event, records[1].event, records[2].event})
	require.Equal(t, records[1].data["attempt"], records[2].data["receipt_attempt"])
	require.NotEqual(t, records[1].data["attempt"], records[2].data["attempt"])
}

func TestPQAggregationBits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		raw     []byte
		bits    map[string]any
		signers any
	}{
		{name: "empty list", raw: []byte{0x01}, bits: map[string]any{"bit_length": int64(0), "ssz": "0x01"}, signers: int64(0)},
		{name: "full byte", raw: []byte{0xff, 0x01}, bits: map[string]any{"bit_length": int64(8), "ssz": "0xff01"}, signers: int64(8)},
		{name: "no delimiter", raw: []byte{0x00}, bits: map[string]any{"missing": "not_exposed"}, signers: map[string]any{"missing": "not_exposed"}},
		{name: "over the export limit", raw: append(make([]byte, 2049/8), 0x02+0x01), bits: map[string]any{"bit_length": int64(2049), "missing": "limit_exceeded"}, signers: int64(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signers, bits := aggregationBits(solid.BitlistFromBytes(tc.raw, 1<<17))
			require.Equal(t, tc.signers, plain(signers.Value))
			require.Equal(t, tc.bits, plain(bits.Value))
		})
	}
}
