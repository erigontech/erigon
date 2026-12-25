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
	"strconv"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/version"
)

const (
	orbitContextID              = "orbit-ctx-1"
	orbitInstrumentationVersion = "erigon-orbit-telemetry/1"

	orbitDutyHook         = "Not exposed: proposer duty scheduling and signing run in the external validator client"
	orbitPackingHook      = "cl/beacon/handler ApiHandler.computeBlockAttestationsIzar inside produceBeaconBody, bracketing candidate validation, ordering, grouping and output assembly. selection_cut is taken right before reading the pool snapshot. eligible uses scope snapshot after validation, participation and duplicate filters. attester_slashing.reserved is not_applicable because actual slashing signatures are subtracted directly from MaxAttestationSignaturesPerBlock"
	orbitVerificationHook = "cl/transition/impl/eth2 verifyAttestations via state.IsValidIndexedAttestationWithStats and pq.VerifyBatchWithStats for decoded Izar blocks. Timing covers ordinary attestation signature checks only and excludes block queue and unrelated state processing. block_root is not_exposed because ProcessAttestations does not compute the block root"
)

type OrbitContext struct {
	Chain      Chain
	ForkDigest common.Bytes4
	// BeaconConfig supplies the effective signature caps for the Orbit context.
	BeaconConfig *clparams.BeaconChainConfig
}

type OrbitDuty struct {
	ID                     string
	Revision               uint64
	Slot                   uint64
	ProposerIndex          uint64
	Known                  time.Time
	ScheduledPublishUnixNs int64
}

type OrbitDutyCompleted struct {
	Duty            OrbitDuty
	ClosedAt        time.Time
	ClosedCause     string
	Outcome         string
	Reason          string
	ProposalAttempt string
	BlockRoot       *common.Hash
	CLPublication   string
	PublishedAt     time.Time
	DeadlineUnixNs  *int64
}

type OrbitPacking struct {
	SelectionCut    time.Time
	Started         time.Time
	Finished        time.Time
	Outcome         string
	EligibleScope   string
	EligibleCore    uint64
	EligibleOrbit   uint64
	SelectedCore    uint64
	SelectedOrbit   uint64
	SlashingSigs    uint64
	OrdinaryLimit   uint64
	HasSelected     bool
	HasSlashingSigs bool
	HasLimit        bool
}

type OrbitProposalAttempt struct {
	Attempt       string
	DutyID        string
	DutyRevision  uint64
	HasDuty       bool
	Slot          uint64
	ProposerIndex uint64
	ClosedAt      time.Time
	ClosedCause   string
	Outcome       string
	Reason        string
	ParentRoot    *common.Hash
	CandidateRoot *common.Hash
	Packing       OrbitPacking
}

type OrbitBlockVerification struct {
	Attempt        string
	Slot           uint64
	BlockRoot      *common.Hash
	CLProcessing   string
	ClosedAt       time.Time
	ClosedCause    string
	Outcome        string
	Reason         string
	Started        time.Time
	Finished       time.Time
	TimingMissing  string
	CountsCoverage string
	InputSigs      uint64
	Fresh          uint64
	CacheHits      uint64
	HasFresh       bool
	HasCacheHits   bool
}

// Orbit records the eth.orbit event family. A nil Orbit records nothing.
type Orbit struct {
	em  *Emitter
	ids atomic.Uint64
}

// NewOrbit emits eth.orbit.context. It returns nil when the orbit family is disabled.
func NewOrbit(em *Emitter, c OrbitContext) *Orbit {
	if !em.Enabled(FamilyOrbit) {
		return nil
	}
	o := &Orbit{em: em}
	o.emitContext(c)
	return o
}

func (o *Orbit) nextID(prefix string) string {
	return "orbit-" + prefix + "-" + strconv.FormatUint(o.ids.Add(1), 10)
}

func (o *Orbit) point(name string, t time.Time) attribute.KeyValue {
	return attribute.KeyValue{Key: attribute.Key(name), Value: o.em.Point(t)}
}

func (o *Orbit) pointOr(name string, t time.Time, reason string) attribute.KeyValue {
	if t.IsZero() {
		return attribute.KeyValue{Key: attribute.Key(name), Value: missing(reason)}
	}
	return o.point(name, t)
}

func (o *Orbit) emit(event string, at time.Time, errorType string, attrs ...attribute.KeyValue) {
	o.em.Emit(event, at, orbitContextID, errorType, attrs...)
}

func (o *Orbit) refOr(key, id, reason string) attribute.KeyValue {
	if id == "" {
		return attribute.KeyValue{Key: attribute.Key(key), Value: missing(reason)}
	}
	return attribute.KeyValue{Key: attribute.Key(key), Value: o.em.Ref(id)}
}

func rootOr(key string, root *common.Hash, reason string) attribute.KeyValue {
	if root == nil {
		return attribute.KeyValue{Key: attribute.Key(key), Value: missing(reason)}
	}
	return attribute.String(key, hexBytes(root[:]))
}

func orbitCount(key string, v uint64) attribute.KeyValue {
	if v > maxWireInteger {
		return attribute.KeyValue{Key: attribute.Key(key), Value: missing("not_exposed")}
	}
	return attribute.Int64(key, int64(v))
}

func orbitCountOr(key string, v uint64, present bool, reason string) attribute.KeyValue {
	if !present {
		return attribute.KeyValue{Key: attribute.Key(key), Value: missing(reason)}
	}
	return orbitCount(key, v)
}

func (o *Orbit) emitContext(c OrbitContext) {
	var total, orbitCap, slashingCap uint64
	if c.BeaconConfig != nil {
		total = c.BeaconConfig.MaxAttestationSignaturesPerBlock
		orbitCap = c.BeaconConfig.MaxOrbitAttestationSignaturesPerBlock
		slashingCap = c.BeaconConfig.MaxAttesterSlashingSignaturesPerBlock
	}
	o.emit("eth.orbit.context", time.Now(), "",
		attribute.Map("eth.orbit.chain",
			attribute.String("genesis_validators_root", hexBytes(c.Chain.GenesisValidatorsRoot[:])),
			attribute.Int64("genesis_time_unix_seconds", c.Chain.GenesisTime.Unix()),
			attribute.String("slot_duration_ns", strconv.FormatInt(c.Chain.SlotDuration.Nanoseconds(), 10)),
		),
		attribute.String("eth.orbit.fork_digest", hexBytes(c.ForkDigest[:])),
		attribute.String("eth.orbit.client_revision", "erigon@"+version.VersionWithCommit(version.GitCommit)),
		attribute.String("eth.orbit.instrumentation_revision", orbitInstrumentationVersion),
		attribute.String("eth.orbit.deployment_ref", "deployment/"+o.em.nodeID),
		attribute.Map("eth.orbit.clock",
			attribute.String("source_process_id", o.em.processID),
			attribute.String("wall_resolution_ns", "1"),
			attribute.String("monotonic_resolution_ns", "1"),
			attribute.String("monotonic_origin", "process-start"),
		),
		attribute.Map("eth.orbit.hooks",
			hook("duty", "not_exposed", orbitDutyHook),
			hook("packing", "available", orbitPackingHook),
			hook("verification", "available", orbitVerificationHook),
		),
		attribute.Map("eth.orbit.signature_limits",
			orbitCount("total", total),
			orbitCount("orbit", orbitCap),
			orbitCount("attester_slashing", slashingCap),
			attribute.Int("xmss_signature_bytes", clparams.XMSSSignatureSize),
		),
	)
}

func (o *Orbit) DutyScheduled(d OrbitDuty) string {
	if o == nil {
		return ""
	}
	if d.ID == "" {
		d.ID = o.nextID("duty")
	}
	if d.Known.IsZero() {
		d.Known = time.Now()
	}
	o.emit("eth.orbit.duty_scheduled", d.Known, "",
		attribute.KeyValue{Key: "eth.orbit.duty", Value: o.em.Ref(d.ID)},
		orbitCount("eth.orbit.revision", d.Revision),
		orbitCount("eth.orbit.slot", d.Slot),
		orbitCount("eth.orbit.proposer_index", d.ProposerIndex),
		o.point("eth.orbit.known", d.Known),
		attribute.String("eth.orbit.scheduled_publish_unix_ns", strconv.FormatInt(d.ScheduledPublishUnixNs, 10)),
	)
	return d.ID
}

func (o *Orbit) DutyCompleted(c OrbitDutyCompleted) {
	if o == nil {
		return
	}
	if c.ClosedAt.IsZero() {
		c.ClosedAt = time.Now()
	}
	if c.ClosedCause == "" {
		if c.Outcome == "unknown" {
			c.ClosedCause = "expired"
		} else {
			c.ClosedCause = "resolved"
		}
	}
	publishedMissing := "not_reached"
	if c.Outcome == "published" {
		publishedMissing = "not_exposed"
	}
	attrs := []attribute.KeyValue{
		{Key: "eth.orbit.duty", Value: o.em.Ref(c.Duty.ID)},
		orbitCount("eth.orbit.revision", c.Duty.Revision),
		orbitCount("eth.orbit.slot", c.Duty.Slot),
		orbitCount("eth.orbit.proposer_index", c.Duty.ProposerIndex),
		attribute.Map("eth.orbit.closed", attribute.KeyValue{Key: "at", Value: o.em.Point(c.ClosedAt)}, attribute.String("cause", c.ClosedCause)),
		attribute.String("eth.orbit.outcome", c.Outcome),
		attribute.String("eth.orbit.reason", c.Reason),
		o.refOr("eth.orbit.proposal_attempt", c.ProposalAttempt, "not_exposed"),
		rootOr("eth.orbit.block_root", c.BlockRoot, "not_exposed"),
		o.refOr("eth.orbit.cl_publication", c.CLPublication, "not_exposed"),
		o.pointOr("eth.orbit.published_at", c.PublishedAt, publishedMissing),
	}
	if c.Outcome == "missed_deadline" && c.DeadlineUnixNs != nil {
		attrs = append(attrs, attribute.String("eth.orbit.deadline_unix_ns", strconv.FormatInt(*c.DeadlineUnixNs, 10)))
	}
	errorType := ""
	if c.Outcome == "failed" {
		errorType = c.Reason
	}
	o.emit("eth.orbit.duty_completed", c.ClosedAt, errorType, attrs...)
}

func (o *Orbit) ProposalAttempt(a OrbitProposalAttempt) string {
	if o == nil {
		return ""
	}
	if a.Attempt == "" {
		a.Attempt = o.nextID("proposal")
	}
	if a.ClosedAt.IsZero() {
		a.ClosedAt = time.Now()
	}
	if a.ClosedCause == "" {
		if a.Outcome == "unknown" {
			a.ClosedCause = "expired"
		} else {
			a.ClosedCause = "resolved"
		}
	}
	dutyAttr := attribute.KeyValue{Key: "eth.orbit.duty", Value: missing("not_exposed")}
	if a.HasDuty {
		dutyAttr.Value = attribute.MapValue(
			attribute.KeyValue{Key: "duty", Value: o.em.Ref(a.DutyID)},
			orbitCount("revision", a.DutyRevision),
		)
	}
	p := a.Packing
	eligibleScope := p.EligibleScope
	if eligibleScope == "" {
		eligibleScope = "not_exposed"
	}
	eligibleCore := orbitCountOr("core", p.EligibleCore, eligibleScope == "snapshot" || eligibleScope == "examined", eligibleScope)
	eligibleOrbit := orbitCountOr("orbit", p.EligibleOrbit, eligibleScope == "snapshot" || eligibleScope == "examined", eligibleScope)
	selectedMissing := "not_exposed"
	if p.Outcome == "not_reached" || p.Outcome == "failed" || p.Outcome == "cancelled" {
		selectedMissing = "not_reached"
	}
	timingMissing := "not_exposed"
	if p.Outcome == "not_reached" {
		timingMissing = "not_reached"
	}
	errorType := ""
	if a.Outcome == "failed" {
		errorType = a.Reason
	}
	o.emit("eth.orbit.proposal_attempt", a.ClosedAt, errorType,
		attribute.KeyValue{Key: "eth.orbit.attempt", Value: o.em.Ref(a.Attempt)},
		dutyAttr,
		orbitCount("eth.orbit.slot", a.Slot),
		orbitCount("eth.orbit.proposer_index", a.ProposerIndex),
		attribute.Map("eth.orbit.closed", attribute.KeyValue{Key: "at", Value: o.em.Point(a.ClosedAt)}, attribute.String("cause", a.ClosedCause)),
		attribute.String("eth.orbit.outcome", a.Outcome),
		attribute.String("eth.orbit.reason", a.Reason),
		rootOr("eth.orbit.candidate_root", a.CandidateRoot, "not_exposed"),
		rootOr("eth.orbit.parent_root", a.ParentRoot, "not_exposed"),
		attribute.Map("eth.orbit.packing",
			o.pointOr("selection_cut", p.SelectionCut, timingMissing),
			o.pointOr("started", p.Started, timingMissing),
			o.pointOr("finished", p.Finished, timingMissing),
			attribute.String("outcome", p.Outcome),
			attribute.Map("eligible",
				attribute.String("scope", eligibleScope),
				eligibleCore,
				eligibleOrbit,
			),
			attribute.Map("selected",
				orbitCountOr("core", p.SelectedCore, p.HasSelected, selectedMissing),
				orbitCountOr("orbit", p.SelectedOrbit, p.HasSelected, selectedMissing),
			),
			attribute.Map("attester_slashing",
				attribute.KeyValue{Key: "reserved", Value: missing("not_applicable")},
				orbitCountOr("selected", p.SlashingSigs, p.HasSlashingSigs, "not_exposed"),
			),
			orbitCountOr("ordinary_limit", p.OrdinaryLimit, p.HasLimit, "not_exposed"),
		),
	)
	return a.Attempt
}

func (o *Orbit) BlockVerification(v OrbitBlockVerification) string {
	if o == nil {
		return ""
	}
	if v.Attempt == "" {
		v.Attempt = o.nextID("verify")
	}
	if v.ClosedAt.IsZero() {
		v.ClosedAt = time.Now()
	}
	if v.ClosedCause == "" {
		if v.Outcome == "unknown" {
			v.ClosedCause = "expired"
		} else {
			v.ClosedCause = "resolved"
		}
	}
	timingMissing := v.TimingMissing
	if timingMissing == "" {
		if v.Outcome == "not_reached" {
			timingMissing = "not_reached"
		} else {
			timingMissing = "not_exposed"
		}
	}
	countMissing := "not_exposed"
	if v.CountsCoverage == "not_reached" {
		countMissing = "not_reached"
	}
	errorType := ""
	if v.Outcome == "invalid" || v.Outcome == "failed" {
		errorType = v.Reason
	}
	o.emit("eth.orbit.block_verification", v.ClosedAt, errorType,
		attribute.KeyValue{Key: "eth.orbit.attempt", Value: o.em.Ref(v.Attempt)},
		orbitCount("eth.orbit.slot", v.Slot),
		rootOr("eth.orbit.block_root", v.BlockRoot, "not_exposed"),
		o.refOr("eth.orbit.cl_processing", v.CLProcessing, "not_exposed"),
		attribute.Map("eth.orbit.closed", attribute.KeyValue{Key: "at", Value: o.em.Point(v.ClosedAt)}, attribute.String("cause", v.ClosedCause)),
		attribute.String("eth.orbit.outcome", v.Outcome),
		attribute.String("eth.orbit.reason", v.Reason),
		o.pointOr("eth.orbit.started", v.Started, timingMissing),
		o.pointOr("eth.orbit.finished", v.Finished, timingMissing),
		attribute.String("eth.orbit.counts_coverage", v.CountsCoverage),
		orbitCount("eth.orbit.input_signatures", v.InputSigs),
		orbitCountOr("eth.orbit.fresh_verifications", v.Fresh, v.HasFresh, countMissing),
		orbitCountOr("eth.orbit.cache_hits", v.CacheHits, v.HasCacheHits, countMissing),
	)
	return v.Attempt
}
