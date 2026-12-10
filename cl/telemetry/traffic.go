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
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/gossip"
)

const (
	aggregateTrafficEvent = "pq.aggregate_traffic"

	trafficBucket  = 100 * time.Millisecond
	trafficWindow  = time.Second
	trafficBuckets = int(trafficWindow / trafficBucket)
	// Completed windows kept per topic while the flush loop is behind.
	trafficBacklog = 30

	rxTrafficHook = "cl/telemetry AggregateTraffic.RecvRPC, the gossipsub raw tracer: every publish entry of an incoming RPC on a joined aggregate topic, before deduplication and before any validation. Frames the stream reader rejects (too large, not decodable) are not counted"
	txTrafficHook = "cl/telemetry AggregateTraffic.SendRPC, the gossipsub raw tracer: every publish entry of an RPC the outbound queue of a peer accepted, for publishing, forwarding and IWANT answers. An RPC dropped on a full queue is not counted"
)

type trafficCount struct {
	bytes  int64
	copies int64
}

type trafficSlice struct {
	index int64
	rx    [trafficBuckets]trafficCount
	tx    [trafficBuckets]trafficCount
}

type topicTraffic struct {
	observedFrom time.Duration
	current      trafficSlice
	completed    []trafficSlice
}

type closedWindow struct {
	topic        string
	observedFrom time.Duration
	slice        trafficSlice
}

// AggregateTraffic counts the payload copies of the joined aggregate topics in 100 ms buckets and emits one record per
// topic and second. It is a gossipsub raw tracer. Windows start at the emitter origin and advance by exactly one
// monotonic second, so the wall time of a boundary is the origin wall time plus its offset.
type AggregateTraffic struct {
	pq     *PQ
	mu     sync.Mutex
	topics map[string]*topicTraffic
	// Completed windows of topics left before the next flush.
	left []closedWindow
	quit chan struct{}
	done chan struct{}
}

var _ pubsub.RawTracer = (*AggregateTraffic)(nil)

// NewAggregateTraffic starts the flush loop. It returns nil when the pq family is off.
func NewAggregateTraffic(p *PQ) *AggregateTraffic {
	t := newAggregateTraffic(p)
	if t != nil {
		go t.run()
	}
	return t
}

func newAggregateTraffic(p *PQ) *AggregateTraffic {
	if p == nil {
		return nil
	}
	observationLosses.WithLabelValues(aggregateTrafficEvent, lossCapacity)
	return &AggregateTraffic{pq: p, topics: make(map[string]*topicTraffic), quit: make(chan struct{}), done: make(chan struct{})}
}

// Stop emits the completed windows; the unfinished ones stay unknown. It returns once they are handed to the emitter.
func (t *AggregateTraffic) Stop() {
	close(t.quit)
	<-t.done
}

func (t *AggregateTraffic) run() {
	defer close(t.done)
	for {
		// The window of a copy comes from its own offset, so a late wake-up does not move it.
		wait := trafficWindow - t.offset()%trafficWindow + trafficBucket/2
		select {
		case <-time.After(wait):
			t.flush(t.offset())
		case <-t.quit:
			t.flush(t.offset())
			return
		}
	}
}

func (t *AggregateTraffic) offset() time.Duration {
	return time.Since(t.pq.em.origin)
}

func (t *AggregateTraffic) join(topic string, offset time.Duration) {
	if gossip.ExtractTopicName(topic) != gossip.TopicNameBeaconAggregateAndProof {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.topics[topic]; ok {
		return
	}
	t.topics[topic] = &topicTraffic{observedFrom: offset, current: trafficSlice{index: int64(offset / trafficWindow)}}
}

func (t *AggregateTraffic) leave(topic string, offset time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tt, ok := t.topics[topic]
	if !ok {
		return
	}
	tt.advance(offset)
	t.left = append(t.left, tt.closed(topic)...)
	delete(t.topics, topic)
}

// The caller holds the lock and reads the offset under it, so no copy lands in a window that was already closed.
func (t *AggregateTraffic) record(topic string, rx bool, payload int, offset time.Duration) {
	tt, ok := t.topics[topic]
	if !ok {
		return
	}
	tt.advance(offset)
	bucket := (offset % trafficWindow) / trafficBucket
	c := &tt.current.tx[bucket]
	if rx {
		c = &tt.current.rx[bucket]
	}
	c.bytes += int64(payload)
	c.copies++
}

func (t *AggregateTraffic) observeRPC(rpc *pubsub.RPC, rx bool) {
	if len(rpc.Publish) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	offset := t.offset()
	for _, m := range rpc.Publish {
		t.record(m.GetTopic(), rx, len(m.Data), offset)
	}
}

// advance runs on copies as well as on flushes, so a late flush cannot put a copy into the wrong window.
func (tt *topicTraffic) advance(offset time.Duration) {
	index := int64(offset / trafficWindow)
	for tt.current.index < index {
		if len(tt.completed) < trafficBacklog {
			tt.completed = append(tt.completed, tt.current)
		} else {
			observationLosses.WithLabelValues(aggregateTrafficEvent, lossCapacity).Inc()
		}
		next := tt.current.index + 1
		// A gap longer than the backlog is not built window by window: all of it stays unknown and is counted as lost.
		if skipped := index - next; skipped > trafficBacklog {
			observationLosses.WithLabelValues(aggregateTrafficEvent, lossCapacity).Add(float64(skipped))
			next = index
		}
		tt.current = trafficSlice{index: next}
	}
}

func (tt *topicTraffic) closed(topic string) []closedWindow {
	out := make([]closedWindow, 0, len(tt.completed))
	for i := range tt.completed {
		out = append(out, closedWindow{topic: topic, observedFrom: tt.observedFrom, slice: tt.completed[i]})
	}
	tt.completed = tt.completed[:0]
	return out
}

func (t *AggregateTraffic) flush(offset time.Duration) {
	t.mu.Lock()
	closed := t.left
	t.left = nil
	for topic, tt := range t.topics {
		tt.advance(offset)
		closed = append(closed, tt.closed(topic)...)
	}
	t.mu.Unlock()
	for i := range closed {
		t.emit(&closed[i])
	}
}

func trafficValue(c trafficCount) attribute.Value {
	return attribute.MapValue(attribute.Int64("payload_bytes", c.bytes), attribute.Int64("message_copies", c.copies))
}

func (t *AggregateTraffic) emit(w *closedWindow) {
	p := t.pq
	start := time.Duration(w.slice.index) * trafficWindow
	buckets := make([]attribute.Value, 0, trafficBuckets)
	for i := range trafficBuckets {
		rx, tx := trafficValue(w.slice.rx[i]), trafficValue(w.slice.tx[i])
		// A bucket that began before the topic was joined is not a measured zero.
		if start+time.Duration(i)*trafficBucket < w.observedFrom {
			rx, tx = missing("not_observed"), missing("not_observed")
		}
		buckets = append(buckets, attribute.MapValue(attribute.KeyValue{Key: "rx", Value: rx}, attribute.KeyValue{Key: "tx", Value: tx}))
	}
	origin := p.em.origin
	p.em.Emit(aggregateTrafficEvent, origin.Add(start+trafficWindow), pqContextID, "",
		attribute.String("pq.topic", w.topic),
		p.point("pq.window_start", origin.Add(start)),
		attribute.String("pq.bucket_ns", "100000000"),
		attribute.Map("pq.rx_scope",
			attribute.String("code_location", rxTrafficHook),
			attribute.String("payload_encoding", "compressed"),
			attribute.String("copy_basis", "all_received_copies"),
		),
		attribute.Map("pq.tx_scope",
			attribute.String("code_location", txTrafficHook),
			attribute.String("payload_encoding", "compressed"),
			attribute.String("copy_basis", "per_recipient"),
		),
		attribute.Slice("pq.buckets", buckets...),
	)
}

func (t *AggregateTraffic) Join(topic string) { t.join(topic, t.offset()) }

func (t *AggregateTraffic) Leave(topic string) { t.leave(topic, t.offset()) }

func (t *AggregateTraffic) RecvRPC(rpc *pubsub.RPC) { t.observeRPC(rpc, true) }

func (t *AggregateTraffic) SendRPC(rpc *pubsub.RPC, _ peer.ID) { t.observeRPC(rpc, false) }

func (*AggregateTraffic) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*AggregateTraffic) OnClosedOutboundStream(peer.ID)           {}
func (*AggregateTraffic) Graft(peer.ID, string)                    {}
func (*AggregateTraffic) Prune(peer.ID, string)                    {}
func (*AggregateTraffic) ValidateMessage(*pubsub.Message)          {}
func (*AggregateTraffic) DeliverMessage(*pubsub.Message)           {}
func (*AggregateTraffic) RejectMessage(*pubsub.Message, string)    {}
func (*AggregateTraffic) DuplicateMessage(*pubsub.Message)         {}
func (*AggregateTraffic) ThrottlePeer(peer.ID)                     {}
func (*AggregateTraffic) DropRPC(*pubsub.RPC, peer.ID)             {}
func (*AggregateTraffic) UndeliverableMessage(*pubsub.Message)     {}
