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
	"fmt"
	"strconv"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/stretchr/testify/require"
)

func newTestTraffic(t *testing.T) (*AggregateTraffic, *Emitter, *recordingExporter) {
	t.Helper()
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	return newAggregateTraffic(pq), e, exporter
}

func (t *AggregateTraffic) observe(topic string, rx bool, payload int, offset time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.record(topic, rx, payload, offset)
}

func trafficCounts(v any) string {
	m := v.(map[string]any)
	if reason, ok := m["missing"]; ok {
		return reason.(string)
	}
	return fmt.Sprintf("%d/%d", m["payload_bytes"], m["message_copies"])
}

// renderBuckets renders each bucket as "rx tx", a count as bytes/copies.
func renderBuckets(t *testing.T, r record) []string {
	t.Helper()
	require.Equal(t, "pq.aggregate_traffic", r.event)
	buckets := r.data["buckets"].([]any)
	require.Len(t, buckets, 10)
	out := make([]string, 0, len(buckets))
	for _, b := range buckets {
		bucket := b.(map[string]any)
		out = append(out, trafficCounts(bucket["rx"])+" "+trafficCounts(bucket["tx"]))
	}
	return out
}

func requireWindowStart(t *testing.T, e *Emitter, r record, offset time.Duration) {
	t.Helper()
	start := r.data["window_start"].(map[string]any)
	require.Equal(t, strconv.FormatInt(offset.Nanoseconds(), 10), start["mono_ns"])
	require.Equal(t, strconv.FormatInt(e.origin.Add(offset).UnixNano(), 10), start["unix_ns"])
}

func TestAggregateTrafficWindows(t *testing.T) {
	traffic, e, exporter := newTestTraffic(t)
	traffic.join(aggregateTopic, 1250*time.Millisecond)
	traffic.join(blockTopic, 1250*time.Millisecond)
	traffic.observe(aggregateTopic, true, 100, 1300*time.Millisecond)
	traffic.observe(aggregateTopic, true, 50, 1390*time.Millisecond)
	traffic.observe(blockTopic, true, 500, 1390*time.Millisecond)
	traffic.observe(aggregateTopic, false, 70, 1950*time.Millisecond)
	traffic.observe(aggregateTopic, true, 0, 2000*time.Millisecond)

	traffic.flush(2500 * time.Millisecond)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	r := records[0]
	require.Equal(t, aggregateTopic, r.data["topic"])
	require.Equal(t, "100000000", r.data["bucket_ns"])
	requireWindowStart(t, e, r, time.Second)
	require.Equal(t, map[string]any{"code_location": rxTrafficHook, "payload_encoding": "compressed", "copy_basis": "all_received_copies"}, r.data["rx_scope"])
	require.Equal(t, map[string]any{"code_location": txTrafficHook, "payload_encoding": "compressed", "copy_basis": "per_recipient"}, r.data["tx_scope"])
	require.Equal(t, []string{
		"not_observed not_observed", "not_observed not_observed", "not_observed not_observed",
		"150/2 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 70/1",
	}, renderBuckets(t, r))

	traffic.flush(3000 * time.Millisecond)
	records = exporter.take(t, e)
	require.Len(t, records, 1)
	requireWindowStart(t, e, records[0], 2*time.Second)
	require.Equal(t, []string{"0/1 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0", "0/0 0/0"}, renderBuckets(t, records[0]))
}

func TestAggregateTrafficLeaveDropsTheUnfinishedWindow(t *testing.T) {
	traffic, e, exporter := newTestTraffic(t)
	traffic.join(aggregateTopic, 0)
	traffic.observe(aggregateTopic, true, 10, 500*time.Millisecond)
	traffic.observe(aggregateTopic, true, 10, 1500*time.Millisecond)
	traffic.leave(aggregateTopic, 1600*time.Millisecond)
	traffic.observe(aggregateTopic, true, 10, 1700*time.Millisecond)

	traffic.flush(5 * time.Second)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	requireWindowStart(t, e, records[0], 0)
	require.Equal(t, "10/1 0/0", renderBuckets(t, records[0])[5])
}

func TestAggregateTrafficBoundsTheBacklog(t *testing.T) {
	traffic, e, exporter := newTestTraffic(t)
	lost := observationLosses.WithLabelValues(aggregateTrafficEvent, lossCapacity)
	before := lost.GetValue()
	traffic.join(aggregateTopic, 0)

	traffic.flush(40 * time.Second)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	requireWindowStart(t, e, records[0], 0)
	require.Equal(t, before+39, lost.GetValue())

	traffic.flush(41 * time.Second)
	records = exporter.take(t, e)
	require.Len(t, records, 1)
	requireWindowStart(t, e, records[0], 40*time.Second)
}

func publishRPC(entries map[string][]byte) *pubsub.RPC {
	rpc := &pubsub.RPC{}
	for topic, data := range entries {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &topic, Data: data})
	}
	return rpc
}

func TestAggregateTrafficTracer(t *testing.T) {
	traffic, e, exporter := newTestTraffic(t)
	// The bucket of a join is only partly observed, so the topic is joined at the origin.
	traffic.join(aggregateTopic, 0)
	traffic.Join(blockTopic)
	duplicate := publishRPC(map[string][]byte{aggregateTopic: make([]byte, 30), blockTopic: make([]byte, 7)})
	traffic.RecvRPC(duplicate)
	traffic.RecvRPC(duplicate)
	traffic.RecvRPC(&pubsub.RPC{})
	traffic.SendRPC(publishRPC(map[string][]byte{aggregateTopic: make([]byte, 20)}), "peer")
	traffic.DropRPC(publishRPC(map[string][]byte{aggregateTopic: make([]byte, 20)}), "peer")

	traffic.flush(time.Since(e.origin) + 2*time.Second)
	var rx, tx [2]int64
	for _, r := range exporter.take(t, e) {
		require.Equal(t, aggregateTopic, r.data["topic"])
		for _, b := range r.data["buckets"].([]any) {
			bucket := b.(map[string]any)
			for counts, total := range map[string]*[2]int64{"rx": &rx, "tx": &tx} {
				if c, ok := bucket[counts].(map[string]any)["payload_bytes"]; ok {
					total[0] += c.(int64)
					total[1] += bucket[counts].(map[string]any)["message_copies"].(int64)
				}
			}
		}
	}
	require.Equal(t, [2]int64{60, 2}, rx)
	require.Equal(t, [2]int64{20, 1}, tx)
}

func TestAggregateTrafficStopFlushesCompletedWindows(t *testing.T) {
	pq, e, exporter := newTestPQ(t, 0)
	exporter.take(t, e)
	e.origin = e.origin.Add(-5 * time.Second)
	traffic := NewAggregateTraffic(pq)
	traffic.join(aggregateTopic, 3*time.Second)
	traffic.Stop()
	stopped := time.Since(e.origin)

	// Windows 3 and 4 are complete; a slow run may complete more, but never the one Stop interrupted.
	records := exporter.take(t, e)
	require.GreaterOrEqual(t, len(records), 2)
	require.LessOrEqual(t, len(records), int(stopped/time.Second)-3)
	for i, r := range records {
		requireWindowStart(t, e, r, time.Duration(3+i)*time.Second)
	}

	require.Nil(t, NewAggregateTraffic(nil))
}
