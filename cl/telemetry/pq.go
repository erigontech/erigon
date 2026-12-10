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
	"cmp"
	"context"
	"fmt"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/db/version"
)

const (
	pqContextID              = "pq-ctx-1"
	pqInstrumentationVersion = "erigon-pq-telemetry/1"
	leanVMModule             = "leanvm.org/go"
	// The identity rule is part of the key that joins a message across clients, so the text is the one the other clients use.
	pqGossipIdentityRule = "ethereum-altair:sha256(domain4||topic_len_le_u64||topic||uncompressed_ssz)[0..20]"
	maxExportedBits      = 2048

	ReasonDuplicate      = "duplicate"
	ReasonAlreadyCovered = "already_covered"
)

type PQContext struct {
	Network string
	Chain   Chain
	// Zero when leanVM chooses the count.
	ProverThreads int
}

// PQ records the pq family. A nil PQ records nothing.
type PQ struct {
	em       *Emitter
	ids      atomic.Uint64
	receipts *receiptWindow
}

// NewPQ publishes the context record. It returns nil when the pq family is off.
func NewPQ(em *Emitter, c PQContext) *PQ {
	if !em.Enabled(FamilyPQ) {
		return nil
	}
	p := &PQ{em: em, receipts: newReceiptWindow(c.Chain, "pq.aggregate_received")}
	p.emitContext(c)
	return p
}

func (p *PQ) nextID(prefix string) string {
	return "pq-" + prefix + "-" + strconv.FormatUint(p.ids.Add(1), 10)
}

func (p *PQ) point(name string, t time.Time) attribute.KeyValue {
	return attribute.KeyValue{Key: attribute.Key(name), Value: p.em.Point(t)}
}

func (p *PQ) pointOr(name string, t time.Time, reason string) attribute.KeyValue {
	if t.IsZero() {
		return attribute.KeyValue{Key: attribute.Key(name), Value: missing(reason)}
	}
	return p.point(name, t)
}

func (p *PQ) ref(name, id string) attribute.KeyValue {
	return attribute.KeyValue{Key: attribute.Key(name), Value: p.em.Ref(id)}
}

// ReceiveAggregate starts the attempt of a gossip delivery. It returns nil for topics other than aggregates.
func (p *PQ) ReceiveAggregate(topicName, topic, gossipID string, compressed int) *AggregateAttempt {
	if p == nil || topicName != gossip.TopicNameBeaconAggregateAndProof {
		return nil
	}
	now := time.Now()
	a := &AggregateAttempt{pq: p, topic: topic, gossipID: gossipID, id: p.nextID("attempt"), compressed: compressed}
	var first bool
	// The first attempt of a message is its receipt.
	a.receipt, first = p.receipts.observe(topic+gossipID, now, func() string { return a.id })
	if first {
		p.em.Emit("pq.aggregate_received", now, pqContextID, "", a.message(), p.ref("pq.attempt", a.id), p.point("pq.received", now))
	}
	return a
}

// AggregateAttempt is one validation of a gossip aggregate. One goroutine records it; Retry, which can run on another
// goroutine, reads only the fields set at creation. A nil AggregateAttempt records nothing.
type AggregateAttempt struct {
	pq         *PQ
	topic      string
	gossipID   string
	id         string
	receipt    string
	compressed int

	decodeFailed bool
	// Nil until the aggregate is decoded.
	vote      []attribute.KeyValue
	sizes     attribute.KeyValue
	committee attribute.Value
	started   time.Time
	verified  bool
	verify    time.Duration
	reason    string
	// The block arrival queue: handoff time, and whether it took the aggregate.
	submitted time.Time
	deferred  bool
	pool      string
	usable    time.Time
	ended     bool
}

func (a *AggregateAttempt) message() attribute.KeyValue {
	return attribute.Map("pq.message",
		attribute.String("topic", a.topic),
		attribute.String("transport", "gossipsub"),
		attribute.String("gossip_message_id", hexBytes([]byte(a.gossipID))),
	)
}

func (a *AggregateAttempt) DecodeFailed() {
	if a != nil {
		a.decodeFailed = true
	}
}

// Decoded takes the claims of the decoded aggregate. The caller has checked that its fields are not nil.
func (a *AggregateAttempt) Decoded(signed *cltypes.SignedAggregateAndProof) {
	if a == nil {
		return
	}
	aggregate := signed.Message.Aggregate
	committeeIndex := attribute.KeyValue{Key: "committee_index", Value: missing("invalid_committee_bits")}
	if aggregate.CommitteeBits != nil {
		if indices := aggregate.CommitteeBits.GetOnIndices(); len(indices) == 1 {
			committeeIndex = attribute.Int("committee_index", indices[0])
		}
	}
	dataRoot := attribute.KeyValue{Key: "attestation_data_root", Value: missing("not_exposed")}
	if root, err := aggregate.Data.HashSSZ(); err == nil {
		dataRoot = attribute.String("attestation_data_root", hexBytes(root[:]))
	}
	signers, bits := aggregationBits(aggregate.AggregationBits)
	a.vote = []attribute.KeyValue{wireInteger("slot", aggregate.Data.Slot), committeeIndex, dataRoot, signers, bits}
	a.committee = missing("not_checked")
	proof := attribute.KeyValue{Key: "proof_bytes", Value: missing("not_exposed")}
	if signed.Message.Proof != nil {
		proof = attribute.Int("proof_bytes", signed.Message.Proof.Len())
	}
	a.sizes = attribute.Map("pq.sizes",
		attribute.Int("ssz_bytes", signed.EncodingSizeSSZ()),
		attribute.Int("compressed_payload_bytes", a.compressed),
		proof,
	)
}

func wireInteger(key string, v uint64) attribute.KeyValue {
	if v > maxWireInteger {
		return attribute.KeyValue{Key: attribute.Key(key), Value: missing("not_exposed")}
	}
	return attribute.Int64(key, int64(v))
}

// aggregationBits gives the signer count and the canonical SSZ bitlist, with its delimiter.
func aggregationBits(list *solid.BitList) (signers, bits attribute.KeyValue) {
	raw, n := list.Bytes(), list.Bits()
	if len(raw) == 0 || raw[n/8]&(1<<(n%8)) == 0 {
		return attribute.KeyValue{Key: "signers", Value: missing("not_exposed")}, attribute.KeyValue{Key: "aggregation_bits", Value: missing("not_exposed")}
	}
	canonical := raw[:n/8+1]
	signers = attribute.Int("signers", utils.BitsOnCount(canonical)-1)
	if n > maxExportedBits {
		return signers, attribute.Map("aggregation_bits", attribute.Int("bit_length", n), attribute.String("missing", "limit_exceeded"))
	}
	return signers, attribute.Map("aggregation_bits", attribute.Int("bit_length", n), attribute.String("ssz", hexBytes(canonical)))
}

// Validating marks the start of validation, right before the committee lookup.
func (a *AggregateAttempt) Validating() {
	if a != nil {
		a.started = time.Now()
		a.committee = missing("not_exposed")
	}
}

// Committee gives the size of the beacon committee the validation consulted.
func (a *AggregateAttempt) Committee(members int) {
	if a != nil {
		a.committee = attribute.MapValue(attribute.Int("members", members), attribute.KeyValue{Key: "state_root", Value: missing("not_exposed")})
	}
}

func (a *AggregateAttempt) ProofVerified(d time.Duration) {
	if a != nil {
		a.verified, a.verify = true, d
	}
}

// Note gives the reason of an ignore or a rejection that is more exact than the default.
func (a *AggregateAttempt) Note(reason string) {
	if a != nil {
		a.reason = reason
	}
}

// Deferred records the handoff to the block arrival queue, which took the aggregate or was full.
func (a *AggregateAttempt) Deferred(admitted bool) {
	if a != nil {
		a.submitted, a.deferred = time.Now(), admitted
	}
}

// Pooled records the insert into the PQ attestation pool: added, or not added because a superset is there.
func (a *AggregateAttempt) Pooled(added bool, err error) {
	if a == nil {
		return
	}
	switch {
	case err != nil:
		a.pool = "error"
	case added:
		a.pool, a.usable = "inserted", time.Now()
	default:
		a.pool = "not_inserted"
	}
}

// Retry starts the attempt that validates the aggregate again, on the receipt of this one.
func (a *AggregateAttempt) Retry() *AggregateAttempt {
	if a == nil {
		return nil
	}
	return &AggregateAttempt{pq: a.pq, topic: a.topic, gossipID: a.gossipID, id: a.pq.nextID("attempt"), receipt: a.receipt, compressed: a.compressed}
}

// End closes the attempt with the validation result. The pool insert and the block arrival queue decide over it.
func (a *AggregateAttempt) End(result Outcome) {
	if a == nil || a.ended {
		return
	}
	a.ended = true
	p := a.pq
	now := time.Now()
	outcome, reason, pool, poolReason := "accepted", "none", "not_applicable", ""
	usable := missing("not_applicable")
	admission := attribute.Map("pq.admission", attribute.String("outcome", "not_applicable"))
	switch {
	case !a.submitted.IsZero() && !a.deferred:
		outcome, usable = "not_reached", missing("not_reached")
		admission = attribute.Map("pq.admission", attribute.String("outcome", "rejected"),
			attribute.KeyValue{Key: "at", Value: p.em.Point(a.submitted)}, attribute.String("reason", "queue_full"))
	case a.deferred:
		outcome, reason, usable = "deferred", "missing_state", missing("not_reached")
		admission = attribute.Map("pq.admission", attribute.String("outcome", "accepted"), attribute.KeyValue{Key: "at", Value: p.em.Point(a.submitted)})
	case a.pool == "inserted":
		pool, usable = a.pool, p.em.Point(a.usable)
	case a.pool == "error":
		pool, poolReason, usable = a.pool, "pool_error", missing("not_reached")
	case a.pool == "not_inserted":
		outcome, reason, pool, poolReason, usable = "ignored", ReasonAlreadyCovered, a.pool, ReasonAlreadyCovered, missing("not_reached")
	case a.decodeFailed:
		outcome, reason, usable = "rejected", "decode_error", missing("not_reached")
	case result == Rejected:
		outcome, reason, usable = "rejected", cmp.Or(a.reason, "invalid"), missing("not_reached")
	case result == Ignored:
		outcome, reason, usable = "ignored", cmp.Or(a.reason, "other"), missing("not_reached")
	}
	status := "not_decoded"
	switch {
	case a.decodeFailed:
		status = "malformed"
	case a.vote != nil:
		status = "decoded"
	}
	finished := time.Time{}
	if !a.started.IsZero() {
		finished = now
	}
	receipt := missing("not_exposed")
	if a.receipt != "" {
		receipt = p.em.Ref(a.receipt)
	}
	attrs := []attribute.KeyValue{
		a.message(),
		p.ref("pq.attempt", a.id),
		{Key: "pq.receipt_attempt", Value: receipt},
		p.pointOr("pq.submitted", a.submitted, "not_applicable"),
		admission,
		p.pointOr("pq.started", a.started, "not_reached"),
		p.pointOr("pq.finished", finished, "not_reached"),
		{Key: "pq.usable", Value: usable},
		attribute.String("pq.outcome", outcome),
		attribute.String("pq.pool_outcome", pool),
		attribute.String("pq.reason", reason),
		attribute.String("pq.metadata_status", status),
		attribute.Map("pq.closed", attribute.KeyValue{Key: "at", Value: p.em.Point(now)}, attribute.String("cause", "resolved")),
	}
	if outcome != "not_reached" {
		stage := "precheck"
		switch {
		case a.decodeFailed:
			stage = "decode"
		case !a.started.IsZero():
			stage = "validation"
		}
		attrs = append(attrs, attribute.String("pq.decision_stage", stage))
	}
	if poolReason != "" {
		attrs = append(attrs, attribute.String("pq.pool_reason", poolReason))
	}
	if status == "decoded" {
		attrs = append(attrs, attribute.Map("pq.vote", append(a.vote, attribute.KeyValue{Key: "committee", Value: a.committee})...), a.sizes)
	}
	if a.verified {
		attrs = append(attrs,
			attribute.String("pq.proof_verify_ns", strconv.FormatInt(a.verify.Nanoseconds(), 10)),
			attribute.String("pq.proof_verify_scope", "caller"),
		)
	}
	errorType := ""
	switch {
	case outcome == "rejected":
		errorType = reason
	case outcome == "not_reached":
		errorType = "queue_full"
	case pool == "error":
		errorType = poolReason
	}
	p.em.Emit("pq.aggregate_processed", now, pqContextID, errorType, attrs...)
}

type aggregateAttemptKey struct{}

func WithAggregateAttempt(ctx context.Context, a *AggregateAttempt) context.Context {
	if a == nil {
		return ctx
	}
	return context.WithValue(ctx, aggregateAttemptKey{}, a)
}

func AggregateAttemptFrom(ctx context.Context) *AggregateAttempt {
	a, _ := ctx.Value(aggregateAttemptKey{}).(*AggregateAttempt)
	return a
}

func proverRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, dep := range info.Deps {
		if dep.Path == leanVMModule {
			return dep.Path + "@" + dep.Version
		}
	}
	return ""
}

const (
	pqReceiptHook        = "cl/phase1/network/gossip GossipManager.newPubsubValidator, the gossipsub topic validator callback, after the topic name is parsed and before the fork digest gate, the topic conditions and decoding. Gossipsub has already decompressed the payload once to compute the message ID and dropped copies it has seen. The first attempt of a message is its receipt, kept for %d slots and at most %d messages; a later delivery of the same message (after gossipsub forgot it) is a new attempt on that receipt. Only aggregates from other peers are covered: aggregates this node publishes are accepted before this point"
	pqPublishNotRecorded = "Not exposed: publications of aggregates are not recorded"
	pqValidation         = "cl/phase1/network/services aggregateAndProofService.ProcessMessage, right before the beacon committee lookup, after SSZ decoding and the cheap gates (fork digest, committee bits, the seen aggregator and superset checks, the epoch range, the target epoch, the block lookup). Validation runs inline in the gossipsub validator callback with no application queue, so submitted and admission are not_applicable. The one queue is the block arrival queue for an aggregate whose block is unknown: that attempt carries submitted at the handoff and admission at the answer; accepted ends the attempt as deferred with reason missing_state, a full queue is a rejected admission. The replay after the block arrives is a new attempt on the same receipt"
	pqBackendScope       = "One synchronous cgo call of leanpq.AggregateSignatures in leanvm.org/go, with the native conversion and internal waiting it does. Signature and claim conversion in Go and the process-wide prover lock are before started. A merge of more than 16 proofs makes several calls. No prover queue counters are exposed"
	pqVerifyScope        = "caller: elapsed in pqcrypto.VerifyAggregates inside verifyPQAggregate, which decodes the aggregate proof and verifies it with leanVM. The aggregation committee lookup, the aggregator XMSS signature check and the statement building run before it and are not included; an attempt that ends in them has no value. Not CPU time"
)

func (p *PQ) emitContext(c PQContext) {
	nodeID := p.em.nodeID
	attrs := []attribute.KeyValue{
		attribute.String("pq.network", c.Network),
		attribute.String("pq.genesis_root", hexBytes(c.Chain.GenesisValidatorsRoot[:])),
		attribute.String("pq.genesis_unix_ns", strconv.FormatInt(c.Chain.GenesisTime.UnixNano(), 10)),
		attribute.String("pq.slot_ns", strconv.FormatInt(c.Chain.SlotDuration.Nanoseconds(), 10)),
		attribute.String("pq.client_commit", "erigon@"+version.VersionWithCommit(version.GitCommit)),
		attribute.String("pq.hardware_ref", "deployment/"+nodeID),
		attribute.String("pq.metrics_node_ref", nodeID),
		attribute.String("pq.schedule_ref", "chain-config/"+c.Network),
		attribute.String("pq.instrumentation_revision", pqInstrumentationVersion),
		attribute.Map("pq.aggregate_transports",
			attribute.Map("gossipsub",
				attribute.String("identity_rule", pqGossipIdentityRule),
				attribute.Map("receipt",
					attribute.String("code_location", fmt.Sprintf(pqReceiptHook, dedupSlots, maxReceipts)),
					attribute.String("decompression", "before"),
					attribute.String("deduplication", "before"),
				),
				attribute.Map("incomplete_receive",
					attribute.String("coverage", "not_applicable"),
					attribute.String("code_location", "Not applicable: gossipsub delivers a complete payload or nothing, there is no tracking before delivery"),
				),
				attribute.Map("publish",
					attribute.String("code_location", pqPublishNotRecorded),
					attribute.String("acceptance", "unknown"),
					attribute.String("origin_dispatch", pqPublishNotRecorded),
				),
			),
		),
		attribute.Map("pq.hooks",
			attribute.String("validation_start", pqValidation),
			attribute.String("validation_finish", "The return of aggregateAndProofService.ProcessMessage to the gossipsub validator callback, or to the block arrival queue for a replay"),
			attribute.String("usable", "pool.PQAttestationPool.AddAggregate return with a new entry, inside ProcessMessage after the proof verification"),
			attribute.String("backend_start", "cl/utils/pqcrypto aggregate, after the process-wide prover lock and immediately before leanpq.AggregateSignatures, for ProveAggregates and each call of MergeProofs"),
			attribute.String("backend_finish", "cl/utils/pqcrypto aggregate, when leanpq.AggregateSignatures returns"),
			attribute.String("backend_scope", pqBackendScope),
			attribute.String("caller_scope", "Not exposed: proving is synchronous on the calling goroutine and has no async adapter"),
			attribute.String("proof_verify_scope", pqVerifyScope),
			attribute.String("validation_batching", "individual"),
			attribute.String("validation_batch", "Not applicable: every PQ aggregate is verified by its own pqcrypto.VerifyAggregates call"),
		),
	}
	var unavailable []string
	if revision := proverRevision(); revision != "" {
		attrs = append(attrs, attribute.String("pq.prover_revision", revision))
	} else {
		unavailable = append(unavailable, "prover_revision")
	}
	if c.ProverThreads > 0 {
		attrs = append(attrs, attribute.Int("pq.effective_prover_threads", c.ProverThreads))
	} else {
		unavailable = append(unavailable, "effective_prover_threads")
	}
	unavailable = append(unavailable, "proof_parameters")
	attrs = append(attrs, attribute.StringSlice("pq.unavailable", unavailable))
	p.em.Emit("pq.context", time.Now(), pqContextID, "", attrs...)
}
