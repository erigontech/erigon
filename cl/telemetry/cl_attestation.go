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
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/version"
)

const (
	KindSingleAttestation = "single_attestation"

	clAttContextID              = "cl-att-ctx-1"
	clAttInstrumentationVersion = "erigon-cl-attestation-telemetry/1"
	clAttDedupSlots             = 4
	clAttMaxReceipts            = 16384

	attHandoffHook       = "cl/beacon/handler ApiHandler.PostEthV2BeaconPoolAttestations, after validation and right before gossip publish for sampled vote slots. role is api_submission with unknown origin"
	attReceiptHook       = "cl/phase1/network/gossip GossipManager.newPubsubValidator captures the timestamp after topic parsing and before decode, then checks vote slot sampling and emits eth.cl.object_received after decoding SingleAttestation and before application validation"
	attDecodeHook        = "cl/phase1/network/gossip GossipManager.newPubsubValidator around gossip.DecompressMessage and attestationService.DecodeGossipMessage. signed_vote_root is not_exposed"
	attSubscriptionHook  = "cl/phase1/network/gossip TopicSubscriptions observes effective local subscription transitions after libp2p Subscribe succeeds or an active subscription is cancelled. Emits an initial snapshot per fork digest, a snapshot at the first observation in each new epoch, and single-subnet subscribe/unsubscribe changes"
	attNotApplicableHook = "Not applicable to the cl-attestation single-attestation profile"
)

type CLAttestationConfig struct {
	Chain         Chain
	SlotsPerEpoch uint64
	// Empty means every slot offset 0..SlotsPerEpoch-1 is sampled.
	SlotPositions []uint64
}

type forkSubState struct {
	seq       uint64
	snapEpoch uint64
	hasSnap   bool
}

// CLAttestation records the cl-attestation family on sampled vote slots plus continuous subnet subscription history.
type CLAttestation struct {
	em            *Emitter
	chain         Chain
	slotsPerEpoch uint64
	slotPositions []uint64
	sampled       uint64
	ids           atomic.Uint64
	receipts      *receiptWindow

	subMu sync.Mutex
	subs  map[common.Bytes4]*forkSubState
}

// NewCLAttestation emits a separate eth.cl.context for single_attestation. It returns nil when cl-attestation is off.
func NewCLAttestation(em *Emitter, cfg CLAttestationConfig) *CLAttestation {
	if !em.Enabled(FamilyCLAttestation) {
		return nil
	}
	spe := cfg.SlotsPerEpoch
	if spe == 0 || spe > maxSlotsPerEpoch {
		spe = 32
	}
	positions := slices.Clone(cfg.SlotPositions)
	if len(positions) == 0 {
		positions = make([]uint64, spe)
		for i := range spe {
			positions[i] = i
		}
	} else {
		slices.Sort(positions)
		positions = slices.Compact(positions)
	}
	var mask uint64
	for _, pos := range positions {
		if pos < spe {
			mask |= 1 << pos
		}
	}
	a := &CLAttestation{
		em:            em,
		chain:         cfg.Chain,
		slotsPerEpoch: spe,
		slotPositions: positions,
		sampled:       mask,
		receipts:      newReceiptWindow(cfg.Chain, "eth.cl.object_received", clAttDedupSlots, clAttMaxReceipts),
		subs:          make(map[common.Bytes4]*forkSubState),
	}
	a.emitContext()
	return a
}

func (a *CLAttestation) nextID(prefix string) string {
	return "cl-att-" + prefix + "-" + strconv.FormatUint(a.ids.Add(1), 10)
}

func (a *CLAttestation) IsSampled(slot uint64) bool {
	if a == nil {
		return false
	}
	return a.sampled&(1<<(slot%a.slotsPerEpoch)) != 0
}

func (a *CLAttestation) emit(event string, at time.Time, errorType string, attrs ...attribute.KeyValue) {
	a.em.Emit(event, at, clAttContextID, errorType, attrs...)
}

func (a *CLAttestation) point(name string, t time.Time) attribute.KeyValue {
	return attribute.KeyValue{Key: attribute.Key(name), Value: a.em.Point(t)}
}

func (a *CLAttestation) pointOr(name string, t time.Time, reason string) attribute.KeyValue {
	if t.IsZero() {
		return attribute.KeyValue{Key: attribute.Key(name), Value: missing(reason)}
	}
	return a.point(name, t)
}

func singleAttestationObject(forkDigest *common.Bytes4, single *solid.SingleAttestation) attribute.Value {
	if single == nil || single.Data == nil || single.Data.Slot > maxWireInteger {
		return missing("not_exposed")
	}
	fd := missing("not_exposed")
	if forkDigest != nil {
		fd = attribute.StringValue(hexBytes(forkDigest[:]))
	}
	return attribute.MapValue(
		attribute.String("kind", KindSingleAttestation),
		attribute.KeyValue{Key: "fork_digest", Value: fd},
		attribute.Int64("slot", int64(single.Data.Slot)),
		attribute.String("committee_index", strconv.FormatUint(single.CommitteeIndex, 10)),
		attribute.String("attester_index", strconv.FormatUint(single.AttesterIndex, 10)),
		attribute.String("beacon_block_root", hexBytes(single.Data.BeaconBlockRoot[:])),
		attribute.KeyValue{Key: "signed_vote_root", Value: missing("not_exposed")},
	)
}

func subnetAttr(subnet *uint64) attribute.KeyValue {
	if subnet == nil || *subnet >= maxSlotsPerEpoch {
		return attribute.KeyValue{Key: "eth.cl.attestation_subnet", Value: missing("not_exposed")}
	}
	return attribute.Int64("eth.cl.attestation_subnet", int64(*subnet))
}

// Receive emits eth.cl.object_received for a decoded single attestation on a sampled slot.
// The caller captures receivedAt before decoding.
func (a *CLAttestation) Receive(topic, gossipID string, forkDigest common.Bytes4, subnet *uint64, single *solid.SingleAttestation, receivedAt time.Time) {
	if a == nil || single == nil || single.Data == nil || !a.IsSampled(single.Data.Slot) {
		return
	}
	if receivedAt.IsZero() {
		receivedAt = time.Now()
	}
	receipt, first := a.receipts.observe(topic+gossipID, receivedAt, func() string { return a.nextID("recv") })
	if !first {
		return
	}
	a.emit("eth.cl.object_received", receivedAt, "",
		attribute.KeyValue{Key: "eth.cl.receipt", Value: a.em.Ref(receipt)},
		attribute.String("eth.cl.object_kind", KindSingleAttestation),
		attribute.KeyValue{Key: "eth.cl.object", Value: singleAttestationObject(&forkDigest, single)},
		message(topic, gossipID),
		attribute.String("eth.cl.source", "gossip"),
		a.point("eth.cl.received", receivedAt),
		subnetAttr(subnet),
	)
}

// Submit starts publication tracking for a single attestation on a sampled slot.
// It returns a nil Publication for unsampled slots or a nil receiver.
func (a *CLAttestation) Submit(ctx context.Context, forkDigest common.Bytes4, subnet uint64, single *solid.SingleAttestation) (context.Context, *Publication) {
	if a == nil || single == nil || single.Data == nil || !a.IsSampled(single.Data.Slot) {
		return ctx, nil
	}
	topicName := gossip.TopicNameBeaconAttestation(subnet)
	obj := singleAttestationObject(&forkDigest, single)
	sn := subnet
	return newPublication(ctx, topicName, "", a.chain.SlotDuration, func(p *Publication, now time.Time, outcome, stage, reason string) {
		msg := attribute.KeyValue{Key: "eth.cl.message", Value: missing("not_exposed")}
		switch {
		case !p.claimed:
			msg.Value = missing("not_applicable")
		case p.gossipID != "":
			msg = message(p.topic, p.gossipID)
		}
		a.emit("eth.cl.object_publication", now, publicationErrorType(outcome, reason),
			attribute.KeyValue{Key: "eth.cl.publication", Value: a.em.Ref(a.nextID("pub"))},
			attribute.String("eth.cl.object_kind", KindSingleAttestation),
			attribute.KeyValue{Key: "eth.cl.object", Value: obj},
			msg,
			attribute.String("eth.cl.role", roleSubmission),
			attribute.Map("eth.cl.origin", attribute.String("basis", "unknown")),
			a.point("eth.cl.handoff", p.handoff),
			a.pointOr("eth.cl.invoked", p.invoked, "not_reached"),
			publicationResult(a.em, "eth.cl.result", now, outcome, stage, reason),
			publicationClosed(a.em, "eth.cl.closed", now, stage),
			subnetAttr(&sn),
		)
	})
}

func (a *CLAttestation) epochAt(now time.Time) uint64 {
	if a.slotsPerEpoch == 0 || a.chain.SlotDuration <= 0 {
		return 0
	}
	since := now.Sub(a.chain.GenesisTime)
	if since <= 0 {
		return 0
	}
	return uint64(since/a.chain.SlotDuration) / a.slotsPerEpoch
}

func (a *CLAttestation) emitSubscription(forkDigest common.Bytes4, seq uint64, op string, subnets []uint64, now time.Time) {
	vals := make([]attribute.Value, len(subnets))
	for i, s := range subnets {
		vals[i] = attribute.Int64Value(int64(s))
	}
	a.emit("eth.cl.attestation_subscription", now, "",
		attribute.String("eth.cl.fork_digest", hexBytes(forkDigest[:])),
		attribute.Int64("eth.cl.subscription_seq", int64(seq)),
		attribute.String("eth.cl.operation", op),
		attribute.Slice("eth.cl.subnets", vals...),
		a.point("eth.cl.observed", now),
	)
}

// ObserveSubscriptionChange emits a snapshot if this fork digest has not yet been snapshotted (or entered a new epoch),
// followed by the accepted subscribe/unsubscribe delta.
func (a *CLAttestation) ObserveSubscriptionChange(forkDigest common.Bytes4, subnet uint64, subscribed bool, snapshot []uint64) {
	if a == nil || subnet >= maxSlotsPerEpoch {
		return
	}
	now := time.Now()
	epoch := a.epochAt(now)
	op := "unsubscribe"
	if subscribed {
		op = "subscribe"
	}
	var snapSeq, changeSeq uint64
	needSnap := false
	a.subMu.Lock()
	st := a.subs[forkDigest]
	if st == nil {
		st = &forkSubState{}
		a.subs[forkDigest] = st
	}
	if !st.hasSnap || epoch > st.snapEpoch {
		needSnap = true
		snapSeq = st.seq
		st.seq++
		st.hasSnap = true
		st.snapEpoch = epoch
	}
	changeSeq = st.seq
	st.seq++
	a.subMu.Unlock()
	if needSnap {
		sorted := slices.Clone(snapshot)
		slices.Sort(sorted)
		a.emitSubscription(forkDigest, snapSeq, "snapshot", slices.Compact(sorted), now)
	}
	a.emitSubscription(forkDigest, changeSeq, op, []uint64{subnet}, now)
}

// ObserveSubscriptionSnapshot emits an explicit snapshot of the effective subscribed subnets for forkDigest.
func (a *CLAttestation) ObserveSubscriptionSnapshot(forkDigest common.Bytes4, snapshot []uint64) {
	if a == nil {
		return
	}
	now := time.Now()
	epoch := a.epochAt(now)
	a.subMu.Lock()
	st := a.subs[forkDigest]
	if st == nil {
		st = &forkSubState{}
		a.subs[forkDigest] = st
	}
	seq := st.seq
	st.seq++
	st.hasSnap = true
	st.snapEpoch = epoch
	a.subMu.Unlock()
	sorted := slices.Clone(snapshot)
	slices.Sort(sorted)
	a.emitSubscription(forkDigest, seq, "snapshot", slices.Compact(sorted), now)
}

func (a *CLAttestation) emitContext() {
	positions := make([]attribute.Value, len(a.slotPositions))
	for i, p := range a.slotPositions {
		positions[i] = attribute.Int64Value(int64(p))
	}
	coverage := attribute.MapValue(
		attribute.String("object_kind", KindSingleAttestation),
		attribute.Map("hooks",
			hook("handoff", "available", attHandoffHook),
			hook("network_result", "available", networkResult),
			hook("receipt", "available", attReceiptHook),
			hook("decode", "available", attDecodeHook),
			hook("validation", "not_applicable", attNotApplicableHook),
			hook("import", "not_applicable", attNotApplicableHook),
			hook("payload_available", "not_applicable", attNotApplicableHook),
			hook("execution_validation", "not_applicable", attNotApplicableHook),
		),
		attribute.String("receipt_after_decompression", "yes"),
		attribute.String("receipt_after_deduplication", "yes"),
		attribute.String("receipt_after_validation_queue", "yes"),
		attribute.String("receipt_identity", "gossip_id"),
		attribute.Slice("receive_sources", attribute.StringValue("gossip")),
		attribute.Slice("publication_roles", attribute.StringValue(roleSubmission)),
	)
	a.emit("eth.cl.context", time.Now(), "",
		attribute.Map("eth.cl.chain",
			attribute.String("genesis_validators_root", hexBytes(a.chain.GenesisValidatorsRoot[:])),
			attribute.Int64("genesis_time_unix_seconds", a.chain.GenesisTime.Unix()),
			attribute.String("slot_duration_ns", strconv.FormatInt(a.chain.SlotDuration.Nanoseconds(), 10)),
		),
		attribute.String("eth.cl.client_revision", "erigon@"+version.VersionWithCommit(version.GitCommit)),
		attribute.String("eth.cl.instrumentation_revision", clAttInstrumentationVersion),
		attribute.String("eth.cl.protocol", "gossipsub"),
		attribute.String("eth.cl.protocol_variant", "control"),
		attribute.String("eth.cl.gossip_id_rule", gossipIDRule),
		attribute.String("eth.cl.deployment_ref", "deployment/"+a.em.nodeID),
		attribute.Map("eth.cl.clock",
			attribute.String("source_process_id", a.em.processID),
			attribute.String("wall_resolution_ns", "1"),
			attribute.String("monotonic_resolution_ns", "1"),
			attribute.String("monotonic_origin", "process-start"),
		),
		attribute.Map("eth.cl.attestation_sampling",
			attribute.Int64("slots_per_epoch", int64(a.slotsPerEpoch)),
			attribute.Slice("slot_positions", positions...),
		),
		hook("eth.cl.attestation_subscriptions", "available", attSubscriptionHook),
		attribute.Slice("eth.cl.coverage", coverage),
		attribute.Map("eth.cl.limits",
			attribute.Int("dedup_slots", clAttDedupSlots),
			attribute.Int("max_tracked_receipts", clAttMaxReceipts),
			attribute.Int("summary_timeout_slots", clSummaryTimeoutSlots),
		),
	)
}
