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
	"github.com/erigontech/erigon/common"
)

func noDeliveredID() string { panic("delivered ID requested") }

func TestCLPublicationOfABuiltBlock(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	block := testBlock().Block
	cl.Built(83, common.Hash{9})

	ctx, p := cl.SubmitBlock(context.Background(), block, common.Hash{9})
	require.Nil(t, Invoke(ctx, gossip.TopicNameExecutionPayload, envelopeTopic, 1), "a publication is claimed by its own topic only")
	claimed := Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1)
	require.Same(t, p, claimed)
	require.Nil(t, Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1), "a publication is claimed once")
	claimed.Validated("\xab\xcd")
	claimed.Returned(ctx, nil, noDeliveredID)
	p.Abandon()

	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "eth.cl.object_publication", records[0].event)
	require.Empty(t, records[0].errorType)
	publication := normalize(t, e, records[0].data["publication"]).(string)
	requireData(t, e, `{
		"publication": "`+publication+`",
		"object_kind": "beacon_block",
		"object": {"kind": "beacon_block", "slot": 83, "proposer_index": 4, "beacon_block_root": "0x0900000000000000000000000000000000000000000000000000000000000000"},
		"message": {"topic": "`+blockTopic+`", "gossip_id": "0xabcd"},
		"role": "originator",
		"origin": {"basis": "local_duty", "reference": "built/beacon_block/83"},
		"handoff": "<point>",
		"invoked": "<point>",
		"result": {"outcome": "accepted", "stage": "network", "at": "<point>", "reason": "none"},
		"closed": {"at": "<point>", "cause": "resolved"}
	}`, records[0])
}

func TestCLPublicationRoleOfAnEnvelope(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	envelope := testEnvelope().Message
	publish := func() map[string]any {
		ctx, _ := cl.SubmitEnvelope(context.Background(), envelope)
		p := Invoke(ctx, gossip.TopicNameExecutionPayload, envelopeTopic, 1)
		p.Validated("\x01")
		p.Returned(ctx, nil, noDeliveredID)
		records := exporter.take(t, e)
		require.Len(t, records, 1)
		return records[0].data
	}

	data := publish()
	require.Equal(t, "api_submission", data["role"])
	require.Equal(t, map[string]any{"basis": "unknown"}, data["origin"])
	require.Equal(t, KindEnvelope, data["object_kind"])
	require.Equal(t, "0x0200000000000000000000000000000000000000000000000000000000000000", data["object"].(map[string]any)["beacon_block_root"])

	cl.Built(83, envelope.BeaconBlockRoot)
	data = publish()
	require.Equal(t, "originator", data["role"])
	require.Equal(t, map[string]any{"basis": "local_duty", "reference": "built/execution_payload_envelope/83"}, data["origin"])

	// The envelope of an external builder is not built by the proposer's node.
	envelope.BuilderIndex = 7
	require.Equal(t, "api_submission", publish()["role"])
}

func TestCLPublicationResults(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now())
	defer cancelExpired()

	for _, tc := range []struct {
		name      string
		ctx       context.Context
		validated bool
		err       error
		result    map[string]any
		errorType string
		message   any
	}{
		{
			name: "suppressed duplicate", ctx: context.Background(),
			result:  map[string]any{"outcome": "duplicate_suppressed", "stage": "network", "at": "<point>", "reason": "duplicate"},
			message: map[string]any{"topic": blockTopic, "gossip_id": "0x0c0d"},
		},
		{
			name: "failed", ctx: context.Background(), err: errors.New("closed topic"),
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "other"}, errorType: "other",
			message: map[string]any{"missing": "not_exposed"},
		},
		{
			name: "failed after validation", ctx: context.Background(), validated: true, err: errors.New("pubsub closed"),
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "other"}, errorType: "other",
			message: map[string]any{"topic": blockTopic, "gossip_id": "0x01"},
		},
		{
			name: "cancelled", ctx: cancelled, err: context.Canceled,
			result:  map[string]any{"outcome": "cancelled", "stage": "network", "at": "<point>", "reason": "cancelled"},
			message: map[string]any{"missing": "not_exposed"},
		},
		{
			name: "timeout", ctx: expired, err: context.DeadlineExceeded,
			result: map[string]any{"outcome": "failed", "stage": "network", "at": "<point>", "reason": "timeout"}, errorType: "timeout",
			message: map[string]any{"missing": "not_exposed"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := cl.SubmitBlock(tc.ctx, testBlock().Block, common.Hash{9})
			p := Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1)
			if tc.validated {
				p.Validated("\x01")
			}
			p.Returned(ctx, tc.err, func() string { return "\x0c\x0d" })
			records := exporter.take(t, e)
			require.Len(t, records, 1)
			require.Equal(t, tc.errorType, records[0].errorType)
			require.Equal(t, tc.result, normalize(t, e, records[0].data["result"]))
			require.Equal(t, tc.message, records[0].data["message"])
			require.Equal(t, "<point>", normalize(t, e, records[0].data["invoked"]))
			require.Equal(t, "api_submission", records[0].data["role"])
		})
	}
}

func TestCLPublicationAbandonedBeforeThePublishCall(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	_, p := cl.SubmitBlock(context.Background(), testBlock().Block, common.Hash{9})
	p.Abandon()
	p.Abandon()

	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "other", records[0].errorType)
	data := normalize(t, e, records[0].data).(map[string]any)
	require.Equal(t, map[string]any{"outcome": "failed", "stage": "local", "at": "<point>", "reason": "other"}, data["result"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, data["invoked"])
	require.Equal(t, map[string]any{"missing": "not_applicable"}, data["message"])
	require.Equal(t, map[string]any{"at": "<point>", "cause": "resolved"}, data["closed"])
}

func TestCLPublicationExpires(t *testing.T) {
	cl, e, exporter := newTestCL(t, 10*time.Millisecond)
	exporter.take(t, e)
	ctx, _ := cl.SubmitBlock(context.Background(), testBlock().Block, common.Hash{9})
	p := Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1)
	var published []record
	require.Eventually(t, func() bool {
		published = append(published, exporter.take(t, e)...)
		return len(published) > 0
	}, 5*time.Second, 5*time.Millisecond)
	p.Validated("\x01")
	p.Returned(ctx, nil, noDeliveredID)
	require.Empty(t, exporter.take(t, e), "an expired publication is closed once")

	require.Len(t, published, 1)
	require.Empty(t, published[0].errorType)
	data := normalize(t, e, published[0].data).(map[string]any)
	require.Equal(t, map[string]any{"outcome": "pending"}, data["result"])
	require.Equal(t, map[string]any{"at": "<point>", "cause": "expired"}, data["closed"])
	require.Equal(t, "<point>", data["invoked"])
}

func TestCLPublicationOfANilCL(t *testing.T) {
	var cl *CL
	cl.Built(1, common.Hash{})
	ctx, p := cl.SubmitBlock(context.Background(), testBlock().Block, common.Hash{})
	require.Nil(t, p)
	require.Equal(t, context.Background(), ctx)
	_, p = cl.SubmitEnvelope(context.Background(), testEnvelope().Message)
	require.Nil(t, p)
	p = Invoke(ctx, gossip.TopicNameBeaconBlock, blockTopic, 1)
	require.Nil(t, p)
	p.Validated("\x01")
	p.Returned(ctx, nil, noDeliveredID)
	p.Abandon()
}
