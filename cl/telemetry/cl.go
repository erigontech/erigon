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
	"encoding/hex"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/version"
)

const (
	KindBlock    = "beacon_block"
	KindEnvelope = "execution_payload_envelope"

	clContextID              = "cl-ctx-1"
	clInstrumentationVersion = "erigon-cl-telemetry/1"
	clDedupSlots             = 64
	clMaxReceipts            = 4096
	clSummaryTimeoutSlots    = 2
	// Larger integers do not survive a JSON number; a peer can claim any value in an unvalidated object.
	maxWireInteger = 1<<53 - 1

	gossipIDRule = "consensus-specs 66f143ec specs/altair/p2p-interface.md message-id, 20 bytes as 0x hex"
)

// Outcome is the gossip validation result of an attempt.
type Outcome int

const (
	Accepted Outcome = iota
	Ignored
	Rejected
)

type Chain struct {
	GenesisValidatorsRoot common.Hash
	GenesisTime           time.Time
	SlotDuration          time.Duration
}

// CL records the cl family for gossip blocks and envelopes. A nil CL records nothing.
type CL struct {
	em    *Emitter
	chain Chain
	ids   atomic.Uint64

	mu sync.Mutex
	// Receipt of each gossip message by topic and message ID; an empty receipt marks a withheld one.
	observations map[string]*observation
	lastSlot     uint64
	// After a delivery found the budget full, a copy seen before this slot may not be the first one.
	withheldUntil uint64
	// Slot of each block root this node produced.
	built map[common.Hash]uint64
}

type observation struct {
	receipt string
	slot    uint64
}

// NewCL publishes the context record. It returns nil when the cl family is off.
func NewCL(em *Emitter, chain Chain) *CL {
	if !em.Enabled(FamilyCL) {
		return nil
	}
	observationLosses.WithLabelValues("eth.cl.object_received", lossCapacity)
	c := &CL{em: em, chain: chain, observations: make(map[string]*observation), built: make(map[common.Hash]uint64)}
	c.emitContext()
	return c
}

func (c *CL) nextID(prefix string) string {
	return "cl-" + prefix + "-" + strconv.FormatUint(c.ids.Add(1), 10)
}

func (c *CL) emit(event string, at time.Time, errorType string, attrs ...attribute.KeyValue) {
	c.em.Emit(event, at, clContextID, errorType, attrs...)
}

func (c *CL) point(name string, t time.Time) attribute.KeyValue {
	return attribute.KeyValue{Key: attribute.Key(name), Value: c.em.Point(t)}
}

func (c *CL) pointOr(name string, t time.Time, reason string) attribute.KeyValue {
	if t.IsZero() {
		return attribute.KeyValue{Key: attribute.Key(name), Value: missing(reason)}
	}
	return c.point(name, t)
}

func missing(reason string) attribute.Value {
	return attribute.MapValue(attribute.String("missing", reason))
}

func hexBytes(b []byte) string {
	return "0x" + hex.EncodeToString(b)
}

func message(topic, gossipID string) attribute.KeyValue {
	return attribute.Map("eth.cl.message", attribute.String("topic", topic), attribute.String("gossip_id", hexBytes([]byte(gossipID))))
}

func kindOfTopic(name string) string {
	switch name {
	case gossip.TopicNameBeaconBlock:
		return KindBlock
	case gossip.TopicNameExecutionPayload:
		return KindEnvelope
	}
	return ""
}

// slotAt is the slot on this node's clock; it never goes back.
func (c *CL) slotAt(now time.Time) uint64 {
	var slot uint64
	if since := now.Sub(c.chain.GenesisTime); since > 0 && c.chain.SlotDuration > 0 {
		slot = uint64(since / c.chain.SlotDuration)
	}
	return max(slot, c.lastSlot)
}

// observe gives the receipt of a delivery and whether it is the first delivery of its message in the window.
func (c *CL) observe(key string, now time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	slot := c.slotAt(now)
	if slot > c.lastSlot {
		c.lastSlot = slot
		for k, o := range c.observations {
			if slot >= o.slot+clDedupSlots {
				delete(c.observations, k)
			}
		}
	}
	o := c.observations[key]
	switch {
	case o != nil && o.receipt != "":
		return o.receipt, false
	case o != nil:
		o.slot = slot
	case len(c.observations) >= clMaxReceipts:
		c.withheldUntil = max(c.withheldUntil, slot+clDedupSlots)
		observationLosses.WithLabelValues("eth.cl.object_received", lossCapacity).Inc()
	case slot < c.withheldUntil:
		c.observations[key] = &observation{slot: slot}
	default:
		receipt := c.nextID("recv")
		c.observations[key] = &observation{receipt: receipt, slot: slot}
		return receipt, true
	}
	return "", false
}

// Receive starts the attempt of a gossip delivery. It returns nil for topics other than blocks and envelopes.
func (c *CL) Receive(topicName, topic, gossipID string) *Attempt {
	kind := kindOfTopic(topicName)
	if c == nil || kind == "" {
		return nil
	}
	now := time.Now()
	a := &Attempt{cl: c, kind: kind, topic: topic, gossipID: gossipID, id: c.nextID("attempt")}
	var first bool
	a.receipt, first = c.observe(topic+gossipID, now)
	if first {
		c.emit("eth.cl.object_received", now, "",
			attribute.KeyValue{Key: "eth.cl.receipt", Value: c.em.Ref(a.receipt)},
			attribute.String("eth.cl.object_kind", kind),
			message(topic, gossipID),
			attribute.String("eth.cl.source", "gossip"),
			c.point("eth.cl.received", now),
		)
	}
	a.timer = time.AfterFunc(clSummaryTimeoutSlots*c.chain.SlotDuration, a.expire)
	return a
}

// Attempt is one validation of a gossip delivery. A nil Attempt records nothing.
type Attempt struct {
	cl       *CL
	kind     string
	topic    string
	gossipID string
	receipt  string
	id       string
	timer    *time.Timer

	// The expiry timer reads what the validator writes.
	mu                sync.Mutex
	decodeStarted     time.Time
	decodeFinished    time.Time
	validationStarted time.Time
	decodeFailed      bool
	object            attribute.Value
	closed            bool
}

func (a *Attempt) DecodeStarted() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.decodeStarted = time.Now()
}

func (a *Attempt) DecodeFinished(err error) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.decodeFinished = time.Now()
	a.decodeFailed = err != nil
}

// Validating marks the start of validation and takes the identity claimed by the decoded message.
func (a *Attempt) Validating(msg any) {
	if a == nil {
		return
	}
	object := objectOf(msg)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.validationStarted = time.Now()
	a.object = object
}

func objectOf(msg any) attribute.Value {
	switch msg := msg.(type) {
	case *cltypes.SignedBeaconBlock:
		// The validation hashes the signed block, not its message; hashing it again only for telemetry is not worth it.
		return blockObject(msg.Block, missing("not_exposed"))
	case *cltypes.SignedExecutionPayloadEnvelope:
		return envelopeObject(msg.Message)
	}
	return missing("not_exposed")
}

func blockObject(b *cltypes.BeaconBlock, root attribute.Value) attribute.Value {
	if b.Slot > maxWireInteger || b.ProposerIndex > maxWireInteger {
		return missing("not_exposed")
	}
	return attribute.MapValue(
		attribute.String("kind", KindBlock),
		attribute.Int64("slot", int64(b.Slot)),
		attribute.KeyValue{Key: "beacon_block_root", Value: root},
		attribute.Int64("proposer_index", int64(b.ProposerIndex)),
	)
}

func envelopeObject(e *cltypes.ExecutionPayloadEnvelope) attribute.Value {
	if e == nil || e.Payload == nil || e.Payload.SlotNumber > maxWireInteger {
		return missing("not_exposed")
	}
	return attribute.MapValue(
		attribute.String("kind", KindEnvelope),
		attribute.Int64("slot", int64(e.Payload.SlotNumber)),
		attribute.String("beacon_block_root", hexBytes(e.BeaconBlockRoot[:])),
		attribute.String("builder_index", strconv.FormatUint(e.BuilderIndex, 10)),
		attribute.String("execution_block_hash", hexBytes(e.Payload.BlockHash[:])),
		attribute.KeyValue{Key: "signed_envelope_root", Value: missing("not_exposed")},
	)
}

// End closes the attempt with the validation result, unless it has expired.
func (a *Attempt) End(result Outcome) {
	if a == nil {
		return
	}
	a.timer.Stop()
	a.mu.Lock()
	defer a.mu.Unlock()
	outcome, reason := "accepted", "none"
	switch {
	case a.decodeFailed:
		outcome, reason = "decode_error", "decode_error"
	case result == Rejected:
		outcome, reason = "rejected", "invalid"
	case result == Ignored:
		outcome, reason = "ignored", "other"
	}
	now := time.Now()
	finished := time.Time{}
	if !a.validationStarted.IsZero() {
		finished = now
	}
	a.close(now, finished, outcome, reason, "resolved")
}

// expire closes an attempt still open two slots after the delivery; the validation goes on.
func (a *Attempt) expire() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.close(time.Now(), time.Time{}, "pending", "none", "expired")
}

func (a *Attempt) close(now, validationFinished time.Time, outcome, reason, cause string) {
	if a.closed {
		return
	}
	a.closed = true
	c := a.cl
	object := a.object
	switch {
	case a.decodeFailed:
		object = missing("not_decoded")
	case object.Type() == attribute.EMPTY:
		object = missing("not_exposed")
	}
	receipt := missing("not_exposed")
	if a.receipt != "" {
		receipt = c.em.Ref(a.receipt)
	}
	errorType := ""
	if outcome == "rejected" || outcome == "decode_error" {
		errorType = reason
	}
	c.emit("eth.cl.object_processed", now, errorType,
		attribute.KeyValue{Key: "eth.cl.attempt", Value: c.em.Ref(a.id)},
		attribute.KeyValue{Key: "eth.cl.receipt", Value: receipt},
		attribute.String("eth.cl.object_kind", a.kind),
		attribute.KeyValue{Key: "eth.cl.object", Value: object},
		message(a.topic, a.gossipID),
		c.pointOr("eth.cl.decode_started", a.decodeStarted, "not_reached"),
		c.pointOr("eth.cl.decode_finished", a.decodeFinished, "not_reached"),
		c.pointOr("eth.cl.validation_started", a.validationStarted, "not_reached"),
		c.pointOr("eth.cl.validation_finished", validationFinished, "not_reached"),
		attribute.String("eth.cl.outcome", outcome),
		attribute.String("eth.cl.reason", reason),
		attribute.KeyValue{Key: "eth.cl.submitted", Value: missing("not_applicable")},
		attribute.Map("eth.cl.admission", attribute.String("outcome", "not_applicable")),
		attribute.Map("eth.cl.closed", attribute.KeyValue{Key: "at", Value: c.em.Point(now)}, attribute.String("cause", cause)),
	)
}

func hook(name, status, description string) attribute.KeyValue {
	return attribute.Map(name, attribute.String("status", status), attribute.String("description", description))
}

const (
	handoff        = " Role originator with basis local_duty for a Gloas or later self-build block that this node produced in the beacon API produce endpoint, and for the envelope of such a block; every other object, also a block produced here before Gloas or with an external builder, is api_submission. A failure between the handoff and the publish call (encoding, sidecars, the equivocation check, an unsubscribed topic) is a local failed result with reason other. Envelopes relayed after they waited for their block, and other republications, are not covered"
	networkResult  = "cl/phase1/network/gossip GossipManager.PublishToForkDigest around the gossipsub Topic.Publish call: invoked right before the call, the result at its return. Gossipsub runs the topic validator inside the call for a message it has not delivered before, and that validator takes the message ID. A nil return after the validator ran is accepted: the message was handed to the router, which says nothing about peers. A nil return without the validator run is duplicate_suppressed: gossipsub had already delivered the message, for example a copy received from a peer. Gossipsub marks a message delivered in its event loop after the call returns, so a repeat publish right after the first one runs the validator again and is reported as accepted. An error is cancelled, failed with timeout for an ended context, or failed with other. A publication still open two slots after the handoff is closed as pending with cause expired"
	receiptHook    = "cl/phase1/network/gossip GossipManager.newPubsubValidator, the gossipsub topic validator callback, after the topic name is parsed and before the fork digest gate, the topic conditions and decoding. Gossipsub has already decompressed the payload once to compute the message ID (cl/p2p msgId), dropped copies it has seen and passed the message through its validation queue. gossip_id is the 20-byte consensus-specs message-id, SHA256(MESSAGE_DOMAIN_VALID_SNAPPY + uint_to_bytes(uint64(len(topic))) + topic + snappy_decompress(data))[:20], with the invalid snappy domain and the raw data when decompression fails, as 0x hex. Only gossip from other peers is covered: messages this node published are accepted before this point, and req/resp by range or by root, the beacon API and the HTTP sync fallback are not covered"
	decodeHook     = "cl/phase1/network/gossip GossipManager.newPubsubValidator around gossip.DecompressMessage and the service DecodeGossipMessage, snappy and SSZ together. A nil payload is rejected before decoding"
	validationEnd  = "The call runs inline in the gossipsub validator callback, so submitted and admission are not_applicable. A nil error is accepted, an error marked IGNORE (also not synced and already seen) is ignored with reason other, any other error is rejected with reason invalid. The summary closes at the return. One still open two slots after the delivery is closed as pending with cause expired, and the call goes on"
	stageless      = "Not applicable: on the split envelope profile a block carries no payload, data availability and execution results belong to the envelope"
	stageRefs      = " The related refs are those of the gossip attempt whose validator call runs the work, not_applicable for local production and not_exposed on other paths"
	blockImport    = "cl/phase1/forkchoice ForkChoiceStore.OnBlock and OnBlockWithEquivocationCheck, for Gloas and later blocks from every path (gossip, req/resp sync, the beacon API, retries of waiting blocks). success right after the block and its post-state are in the fork choice store, before the block event and the database index write. error with invalid_object for a block that fork choice rejects as invalid, timeout or cancelled for an ended context. A known block, a block that waits (future slot, missing segment, parent envelope, data columns) and other errors give no result." + stageRefs
	envelopeImport = "cl/phase1/forkchoice ForkChoiceStore.applyEnvelope (gossip, req/resp sync, the beacon API, envelopes that waited for their block or columns) and applyLocalSelfBuildEnvelope (local production), at the return after the envelope is stored and the store lock is released. success when it was applied; error with invalid_object, or storage_error for a failed envelope write, timeout or cancelled for an ended context. An envelope stored before, or one that waits for its block, its state or its columns, gives no result. A gossip envelope is imported in a background goroutine that keeps the refs of its attempt; an envelope that waited for its block has refs not_exposed." + stageRefs
	availability   = "cl/phase1/forkchoice applyEnvelopeCoordinated, at the return of checkDataAvailability: the PeerDAS check of the custody columns for the blob commitments of the committed bid, after the envelope state transition and before newPayload, with the store lock held. success also for no blobs; error with other when the check fails. Missing columns give no result: the envelope waits, and the retry that finds them reports success (data last). Each check that runs, also on a retry after a failed newPayload, gives its own result. Paths that import without the blob check (some sync calls, local production) give no result." + stageRefs
	execution      = "cl/phase1/forkchoice validatePayloadWithEL, around the newPayload call made under the payload validation admission, for envelope import and the beacon API envelope check. The Engine API client gives the status of its answer (VALID, INVALID, INVALID_BLOCK_HASH, SYNCING, ACCEPTED). The embedded EL client gives no status: its result maps to valid, invalid, and syncing for not validated. A failed call is rpc_error, an ended context timeout or cancelled. A cached verdict and a wait for admission that ends before the call give no result. Batch revalidation of stored envelopes in forward sync and chain tip sync is not covered." + stageRefs
)

func (c *CL) emitContext() {
	coverage := func(kind string, hooks ...attribute.KeyValue) attribute.Value {
		return attribute.MapValue(
			attribute.String("object_kind", kind),
			attribute.Map("hooks", hooks...),
			attribute.String("receipt_after_decompression", "yes"),
			attribute.String("receipt_after_deduplication", "yes"),
			attribute.String("receipt_after_validation_queue", "yes"),
			attribute.Slice("receive_sources", attribute.StringValue("gossip")),
			attribute.Slice("publication_roles", attribute.StringValue(roleOriginator), attribute.StringValue(roleSubmission)),
		)
	}
	block := coverage(KindBlock,
		hook("handoff", "available", "cl/beacon/handler ApiHandler.broadcastBlockWithIntegrationWaitAndPublication, for every block POST (full and blinded), after the gossip or consensus validation and right before the SSZ encoding of the signed block."+handoff),
		hook("network_result", "available", networkResult),
		hook("receipt", "available", receiptHook),
		hook("decode", "available", decodeHook+". beacon_block_root is not exposed: the validation hashes the signed block, not its message"),
		hook("validation", "available", "cl/phase1/network/services blockService.ProcessMessage, from its first check to its return. It runs the gossip checks (seen and finalized gates, the parent lookup, the proposer index and signature, the bid checks) and then the import (state transition, fork choice insertion and database write), so the interval includes the import. A block that waits for its parent envelope or its data columns is scheduled for a later import and accepted. "+validationEnd),
		hook("import", "available", blockImport),
		hook("payload_available", "not_applicable", stageless),
		hook("execution_validation", "not_applicable", stageless),
	)
	envelope := coverage(KindEnvelope,
		hook("handoff", "available", "cl/beacon/handler ApiHandler.postEthV1BeaconExecutionPayloadEnvelope, at each of its two publish points (before or after the local import), after validation and right before the SSZ encoding of the signed envelope."+handoff),
		hook("network_result", "available", networkResult),
		hook("receipt", "available", receiptHook),
		hook("decode", "available", decodeHook+". signed_envelope_root is not exposed"),
		hook("validation", "available", "cl/phase1/network/services executionPayloadService.ProcessMessage, from its first check to its return. It runs the gossip checks (finalized and future slot gates, the block lookup, the seen check, the bid consistency checks, the builder signature) and then the import or its hand-off to a background import, so the interval can include the import. An envelope whose block is unknown is kept in the pending store and ignored with reason other; its later import reports no attempt. "+validationEnd),
		hook("import", "available", envelopeImport),
		hook("payload_available", "available", availability),
		hook("execution_validation", "available", execution),
	)
	c.emit("eth.cl.context", time.Now(), "",
		attribute.Map("eth.cl.chain",
			attribute.String("genesis_validators_root", hexBytes(c.chain.GenesisValidatorsRoot[:])),
			attribute.Int64("genesis_time_unix_seconds", c.chain.GenesisTime.Unix()),
			attribute.String("slot_duration_ns", strconv.FormatInt(c.chain.SlotDuration.Nanoseconds(), 10)),
		),
		attribute.String("eth.cl.client_revision", "erigon@"+version.VersionWithCommit(version.GitCommit)),
		attribute.String("eth.cl.instrumentation_revision", clInstrumentationVersion),
		attribute.String("eth.cl.protocol", "gossipsub"),
		attribute.String("eth.cl.protocol_variant", "control"),
		attribute.String("eth.cl.gossip_id_rule", gossipIDRule),
		attribute.String("eth.cl.deployment_ref", "deployment/"+c.em.nodeID),
		attribute.Map("eth.cl.clock",
			attribute.String("source_process_id", c.em.processID),
			attribute.String("wall_resolution_ns", "1"),
			attribute.String("monotonic_resolution_ns", "1"),
			attribute.String("monotonic_origin", "process-start"),
		),
		attribute.Slice("eth.cl.coverage", block, envelope),
		attribute.Map("eth.cl.limits",
			attribute.Int("dedup_slots", clDedupSlots),
			attribute.Int("max_tracked_receipts", clMaxReceipts),
			attribute.Int("summary_timeout_slots", clSummaryTimeoutSlots),
		),
	)
}
