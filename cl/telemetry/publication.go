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
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

const (
	roleOriginator = "originator"
	roleSubmission = "api_submission"
)

// Built marks a block this node produced. Its publication, and that of its self-build envelope, is an originator one.
func (c *CL) Built(slot uint64, root common.Hash) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for r, s := range c.built {
		if s+clDedupSlots < slot {
			delete(c.built, r)
		}
	}
	c.built[root] = slot
}

func (c *CL) wasBuilt(root common.Hash) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.built[root]
	return ok
}

// SubmitBlock starts the publication of a signed block. The one publish call on the block topic made with the returned
// context claims it.
func (c *CL) SubmitBlock(ctx context.Context, block *cltypes.BeaconBlock, root common.Hash) (context.Context, *Publication) {
	if c == nil {
		return ctx, nil
	}
	return c.submit(ctx, KindBlock, blockObject(block, attribute.StringValue(hexBytes(root[:]))), block.Slot, c.wasBuilt(root))
}

// SubmitEnvelope starts the publication of a signed envelope, as SubmitBlock does.
func (c *CL) SubmitEnvelope(ctx context.Context, envelope *cltypes.ExecutionPayloadEnvelope) (context.Context, *Publication) {
	if c == nil || envelope == nil || envelope.Payload == nil {
		return ctx, nil
	}
	slot := envelope.Payload.SlotNumber
	built := envelope.BuilderIndex == clparams.BuilderIndexSelfBuild && c.wasBuilt(envelope.BeaconBlockRoot)
	return c.submit(ctx, KindEnvelope, envelopeObject(envelope), slot, built)
}

func (c *CL) submit(ctx context.Context, kind string, object attribute.Value, slot uint64, built bool) (context.Context, *Publication) {
	p := &Publication{cl: c, kind: kind, object: object, role: roleSubmission, handoff: time.Now()}
	if built {
		p.role = roleOriginator
		p.reference = "built/" + kind + "/" + strconv.FormatUint(slot, 10)
	}
	p.mu.Lock()
	p.timer = time.AfterFunc(clSummaryTimeoutSlots*c.chain.SlotDuration, p.expire)
	p.mu.Unlock()
	return context.WithValue(ctx, publicationKey{}, p), p
}

type publicationKey struct{}

// Publication is the publication of one signed object handed to this node. A nil Publication records nothing.
type Publication struct {
	cl        *CL
	kind      string
	object    attribute.Value
	role      string
	reference string
	handoff   time.Time
	timer     *time.Timer

	// The expiry timer reads what the publish call writes.
	mu       sync.Mutex
	claimed  bool
	topic    string
	gossipID string
	invoked  time.Time
	closed   bool
}

// Invoke claims the publication of ctx for the publish call on the topic of its kind, right before the call.
func Invoke(ctx context.Context, topicName, topic string) *Publication {
	p, _ := ctx.Value(publicationKey{}).(*Publication)
	if p == nil || kindOfTopic(topicName) != p.kind {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.claimed {
		return nil
	}
	p.claimed, p.topic, p.invoked = true, topic, time.Now()
	return p
}

// Validated takes the message ID of the publish call. Gossipsub runs the topic validator inside the call, and only for a
// message it has not delivered before.
func (p *Publication) Validated(gossipID string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gossipID = gossipID
}

// Returned closes the publication with the result of the publish call.
func (p *Publication) Returned(ctx context.Context, err error) {
	if p == nil {
		return
	}
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	outcome, reason := "accepted", "none"
	switch {
	case err == nil && p.gossipID == "":
		outcome, reason = "duplicate_suppressed", "duplicate"
	case err == nil:
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		outcome, reason = "cancelled", "cancelled"
	case errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil:
		outcome, reason = "failed", "timeout"
	default:
		outcome, reason = "failed", "other"
	}
	p.close(now, outcome, "network", reason)
}

// Abandon closes a publication that no publish call claimed as a local failure. It does nothing after a publish call.
func (p *Publication) Abandon() {
	if p == nil {
		return
	}
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.claimed {
		p.close(now, "failed", "local", "other")
	}
}

// expire closes a publication still open two slots after the handoff; the publish call goes on.
func (p *Publication) expire() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.close(time.Now(), "pending", "", "")
}

// close emits the record; an empty stage closes it by expiry with no result yet.
func (p *Publication) close(now time.Time, outcome, stage, reason string) {
	if p.closed {
		return
	}
	p.closed = true
	p.timer.Stop()
	c := p.cl
	msg := attribute.KeyValue{Key: "eth.cl.message", Value: missing("not_exposed")}
	switch {
	case !p.claimed:
		msg.Value = missing("not_applicable")
	case p.gossipID != "":
		msg = message(p.topic, p.gossipID)
	}
	origin := attribute.Map("eth.cl.origin", attribute.String("basis", "unknown"))
	if p.role == roleOriginator {
		origin = attribute.Map("eth.cl.origin", attribute.String("basis", "local_duty"), attribute.String("reference", p.reference))
	}
	result, cause := attribute.Map("eth.cl.result", attribute.String("outcome", outcome)), "expired"
	if stage != "" {
		result, cause = attribute.Map("eth.cl.result",
			attribute.String("outcome", outcome),
			attribute.String("stage", stage),
			attribute.KeyValue{Key: "at", Value: c.em.Point(now)},
			attribute.String("reason", reason),
		), "resolved"
	}
	errorType := ""
	if outcome == "failed" {
		errorType = reason
	}
	c.emit("eth.cl.object_publication", now, errorType,
		attribute.KeyValue{Key: "eth.cl.publication", Value: c.em.Ref(c.nextID("pub"))},
		attribute.String("eth.cl.object_kind", p.kind),
		attribute.KeyValue{Key: "eth.cl.object", Value: p.object},
		msg,
		attribute.String("eth.cl.role", p.role),
		origin,
		c.point("eth.cl.handoff", p.handoff),
		c.pointOr("eth.cl.invoked", p.invoked, "not_reached"),
		result,
		attribute.Map("eth.cl.closed", attribute.KeyValue{Key: "at", Value: c.em.Point(now)}, attribute.String("cause", cause)),
	)
}
