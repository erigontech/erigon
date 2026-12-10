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
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

const (
	StageImport           = "import"
	StageDataAvailability = "data_availability"
	StageExecution        = "execution"
)

// owner is the gossip attempt, or local production, that started the work a stage result belongs to.
type owner struct {
	kind     string
	receipt  string
	attempt  string
	topic    string
	gossipID string
	local    bool
}

type ownerKey struct{}

// Linked marks the work done with ctx as owned by this attempt.
func (a *Attempt) Linked(ctx context.Context) context.Context {
	if a == nil {
		return ctx
	}
	return context.WithValue(ctx, ownerKey{}, &owner{kind: a.kind, receipt: a.receipt, attempt: a.id, topic: a.topic, gossipID: a.gossipID})
}

// CarryOwner gives work that runs with dst the owner of the work of src.
func CarryOwner(dst, src context.Context) context.Context {
	if o, ok := src.Value(ownerKey{}).(*owner); ok {
		return context.WithValue(dst, ownerKey{}, o)
	}
	return dst
}

// Local marks the work done with ctx as local production, which has no receipt.
func Local(ctx context.Context) context.Context {
	return context.WithValue(ctx, ownerKey{}, &owner{local: true})
}

// BlockImported records the import result of a block. Blocks before Gloas carry their payload and are not recorded.
func (c *CL) BlockImported(ctx context.Context, block *cltypes.BeaconBlock, root common.Hash, outcome, reason string) {
	if c == nil || block.Version() < clparams.GloasVersion {
		return
	}
	c.stage(ctx, KindBlock, blockObject(block, attribute.StringValue(hexBytes(root[:]))), StageImport, outcome, reason)
}

// EnvelopeStage records an import or data availability result of an envelope.
func (c *CL) EnvelopeStage(ctx context.Context, stage string, envelope *cltypes.ExecutionPayloadEnvelope, outcome, reason string) {
	if c == nil {
		return
	}
	c.stage(ctx, KindEnvelope, envelopeObject(envelope), stage, outcome, reason)
}

func (c *CL) stage(ctx context.Context, kind string, object attribute.Value, stage, outcome, reason string) {
	if object.Type() != attribute.MAP {
		return
	}
	now := time.Now()
	msg := attribute.KeyValue{Key: "eth.cl.message", Value: missing("not_exposed")}
	receipt, attempt := missing("not_exposed"), missing("not_exposed")
	switch o, _ := ctx.Value(ownerKey{}).(*owner); {
	case o == nil:
	case o.local:
		receipt, attempt = missing("not_applicable"), missing("not_applicable")
	case o.kind == kind:
		msg = message(o.topic, o.gossipID)
		attempt = c.em.Ref(o.attempt)
		if o.receipt != "" {
			receipt = c.em.Ref(o.receipt)
		}
	}
	errorType := ""
	if outcome == "invalid" || outcome == "error" {
		errorType = reason
	}
	c.emit("eth.cl.object_stage", now, errorType,
		attribute.KeyValue{Key: "eth.cl.stage_id", Value: c.em.Ref(c.nextID("stage"))},
		attribute.String("eth.cl.object_kind", kind),
		attribute.KeyValue{Key: "eth.cl.object", Value: object},
		msg,
		attribute.KeyValue{Key: "eth.cl.related_receipt", Value: receipt},
		attribute.KeyValue{Key: "eth.cl.related_attempt", Value: attempt},
		attribute.String("eth.cl.stage", stage),
		c.point("eth.cl.observed", now),
		attribute.String("eth.cl.outcome", outcome),
		attribute.String("eth.cl.reason", reason),
	)
}

// engineCall is filled by the code that calls newPayload, so a cached verdict or a wait that ends before the call is no result.
type engineCall struct {
	called bool
	status string
}

type engineCallKey struct{}

// WithEngineCall prepares ctx to collect one newPayload call.
func (c *CL) WithEngineCall(ctx context.Context) context.Context {
	if c == nil {
		return ctx
	}
	return context.WithValue(ctx, engineCallKey{}, &engineCall{})
}

func EngineCalled(ctx context.Context) {
	if call, ok := ctx.Value(engineCallKey{}).(*engineCall); ok {
		call.called = true
	}
}

// EngineAnswered takes the status of an Engine API answer, which tells SYNCING from ACCEPTED and INVALID from INVALID_BLOCK_HASH.
func EngineAnswered(ctx context.Context, status string) {
	if call, ok := ctx.Value(engineCallKey{}).(*engineCall); ok {
		call.status = status
	}
}

// Executed records the execution result of the newPayload call collected in ctx. fallback is the status mapped from the
// result of a client that gives no Engine API answer.
func (c *CL) Executed(ctx context.Context, envelope *cltypes.ExecutionPayloadEnvelope, fallback string, err error) {
	call, ok := ctx.Value(engineCallKey{}).(*engineCall)
	if c == nil || !ok || !call.called {
		return
	}
	status := call.status
	if status == "" {
		status = fallback
	}
	outcome, reason := "error", "other"
	switch status {
	case "VALID":
		outcome, reason = "valid", "none"
	case "SYNCING":
		outcome, reason = "syncing", "none"
	case "ACCEPTED":
		outcome, reason = "accepted", "none"
	case "INVALID":
		outcome, reason = "invalid", "invalid_object"
	case "INVALID_BLOCK_HASH":
		outcome, reason = "invalid", "invalid_block_hash"
	case "":
		switch {
		case err == nil:
			return
		case errors.Is(err, context.Canceled):
			outcome, reason = "cancelled", "cancelled"
		case errors.Is(err, context.DeadlineExceeded):
			reason = "timeout"
		default:
			reason = "rpc_error"
		}
	}
	c.stage(ctx, KindEnvelope, envelopeObject(envelope), StageExecution, outcome, reason)
}
