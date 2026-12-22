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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/gossip"
)

func noDeliveredID() string { panic("the publish call ran the validator") }

func TestPQAggregatePublicationAccepted(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	signed, dataRoot := testAggregate(t)

	ctx, p := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{})
	require.Nil(t, Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1), "a publication is claimed by its own topic only")
	claimed := Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 1234)
	require.Same(t, p, claimed)
	claimed.Validated("\x0a\x0b")
	claimed.Returned(ctx, nil, noDeliveredID)
	p.Abandon()

	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "pq.aggregate_publication", records[0].event)
	require.Empty(t, records[0].errorType)
	requireData(t, e, `{
		"message": {"topic": "`+aggregateTopic+`", "transport": "gossipsub", "gossip_message_id": "0x0a0b"},
		"publication": "ref:pq-pub-1",
		"handoff": "<point>",
		"invoked": "<point>",
		"origin_dispatch": {"missing": "not_exposed"},
		"result": {"outcome": "accepted", "stage": "network", "at": "<point>", "reason": "none"},
		"closed": {"at": "<point>", "cause": "resolved"},
		"metadata_status": "decoded",
		"vote": {
			"slot": 33,
			"committee_index": 2,
			"attestation_data_root": "`+dataRoot+`",
			"signers": 3,
			"aggregation_bits": {"bit_length": 10, "ssz": "0x0906"},
			"committee": {"missing": "not_exposed"}
		},
		"sizes": {"ssz_bytes": `+strconv.Itoa(signed.EncodingSizeSSZ())+`, "compressed_payload_bytes": 1234, "proof_bytes": {"missing": "not_exposed"}}
	}`, records[0])
}

func TestPQAggregatePublicationResults(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	signed, _ := testAggregate(t)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now())
	defer cancelExpired()
	notCreated := map[string]any{"topic": aggregateTopic, "transport": "gossipsub", "missing": "not_created"}

	for _, tc := range []struct {
		name      string
		ctx       context.Context
		validated bool
		err       error
		result    map[string]any
		errorType string
		message   any
		dispatch  string
	}{
		{
			name: "suppressed duplicate", ctx: context.Background(),
			result:   map[string]any{"outcome": "duplicate_suppressed", "stage": "network", "at": "<point>", "reason": "duplicate"},
			message:  map[string]any{"topic": aggregateTopic, "transport": "gossipsub", "gossip_message_id": "0x0c0d"},
			dispatch: "not_reached",
		},
		{
			name: "failed", ctx: context.Background(), err: errors.New("closed topic"),
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "other"}, errorType: "other",
			message: notCreated, dispatch: "not_reached",
		},
		{
			name: "failed after validation", ctx: context.Background(), validated: true, err: errors.New("pubsub closed"),
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "other"}, errorType: "other",
			message:  map[string]any{"topic": aggregateTopic, "transport": "gossipsub", "gossip_message_id": "0x01"},
			dispatch: "not_reached",
		},
		{
			name: "cancelled", ctx: cancelled, err: context.Canceled,
			result:  map[string]any{"outcome": "cancelled", "stage": "network", "at": "<point>", "reason": "cancelled"},
			message: notCreated, dispatch: "not_reached",
		},
		{
			name: "timeout", ctx: expired, err: context.DeadlineExceeded,
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "timeout"}, errorType: "timeout",
			message: notCreated, dispatch: "not_reached",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := pq.SubmitAggregate(tc.ctx, signed, aggregateTopic, DutyLink{})
			p := Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 100)
			if tc.validated {
				p.Validated("\x01")
			}
			p.Returned(ctx, tc.err, func() string { return "\x0c\x0d" })
			records := exporter.take(t, e)
			require.Len(t, records, 1)
			require.Equal(t, tc.errorType, records[0].errorType)
			data := normalize(t, e, records[0].data).(map[string]any)
			require.Equal(t, tc.result, data["result"])
			require.Equal(t, tc.message, data["message"])
			require.Equal(t, "<point>", data["invoked"])
			require.Equal(t, map[string]any{"missing": tc.dispatch}, data["origin_dispatch"])
			require.Equal(t, "decoded", data["metadata_status"])
		})
	}
}

func TestPQAggregatePublicationAbandonedBeforeThePublishCall(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	signed, _ := testAggregate(t)
	_, p := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{})
	p.Abandon()
	p.Abandon()

	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "other", records[0].errorType)
	data := normalize(t, e, records[0].data).(map[string]any)
	require.Equal(t, map[string]any{"outcome": "failed", "stage": "local", "at": "<point>", "reason": "other"}, data["result"])
	require.Equal(t, map[string]any{"topic": aggregateTopic, "transport": "gossipsub", "missing": "not_created"}, data["message"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, data["invoked"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, data["origin_dispatch"])
	require.Equal(t, "<point>", data["handoff"])
	require.Equal(t, map[string]any{"missing": "not_exposed"}, data["sizes"].(map[string]any)["compressed_payload_bytes"])
}

func TestPQAggregatePublicationExpires(t *testing.T) {
	exporter := &recordingExporter{}
	e := newTestEmitter(t, exporter)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	pq := NewPQ(e, PQContext{Chain: Chain{SlotDuration: 10 * time.Millisecond}})
	exporter.take(t, e)
	signed, _ := testAggregate(t)
	ctx, _ := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{})
	p := Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 100)
	p.Validated("\x01")
	var published []record
	require.Eventually(t, func() bool {
		published = append(published, exporter.take(t, e)...)
		return len(published) > 0
	}, 5*time.Second, 5*time.Millisecond)
	p.Returned(ctx, nil, noDeliveredID)
	require.Empty(t, exporter.take(t, e), "an expired publication is closed once")

	require.Len(t, published, 1)
	data := normalize(t, e, published[0].data).(map[string]any)
	require.Equal(t, map[string]any{"outcome": "pending"}, data["result"])
	require.Equal(t, map[string]any{"at": "<point>", "cause": "expired"}, data["closed"])
	require.Equal(t, map[string]any{"missing": "not_exposed"}, data["origin_dispatch"])
}

func TestPQAggregatePublicationOfANilPQ(t *testing.T) {
	var pq *PQ
	signed, _ := testAggregate(t)
	ctx, p := pq.SubmitAggregate(context.Background(), signed, aggregateTopic, DutyLink{})
	require.Nil(t, p)
	require.Equal(t, context.Background(), ctx)
	require.Nil(t, Invoke(ctx, gossip.TopicNameBeaconAggregateAndProof, aggregateTopic, 1))
}
