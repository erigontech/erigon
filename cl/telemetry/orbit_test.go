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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
)

func newTestOrbit(t *testing.T) (*Orbit, *Emitter, *recordingExporter) {
	t.Helper()
	exporter := &recordingExporter{}
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-orbit")
	e, err := New(context.Background(), Config{Events: FamilyOrbit, Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	cfg := clparams.MainnetBeaconConfig
	o := NewOrbit(e, OrbitContext{
		Chain:        Chain{GenesisValidatorsRoot: common.Hash{1}, GenesisTime: time.Unix(1799999000, 0), SlotDuration: 12 * time.Second},
		ForkDigest:   common.Bytes4{0xab, 0xcd, 0x12, 0x34},
		BeaconConfig: &cfg,
	})
	require.NotNil(t, o)
	return o, e, exporter
}

func TestOrbitNeedsTheFamily(t *testing.T) {
	require.Nil(t, NewOrbit(nil, OrbitContext{}))
	exporter := &recordingExporter{}
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	e, err := New(context.Background(), Config{Events: FamilyCL, Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	defer func() { _ = e.Shutdown(context.Background()) }()
	o := NewOrbit(e, OrbitContext{})
	require.Nil(t, o)
	require.Empty(t, o.DutyScheduled(OrbitDuty{Slot: 1}))
	require.Empty(t, o.ProposalAttempt(OrbitProposalAttempt{Slot: 1}))
	require.Empty(t, o.BlockVerification(OrbitBlockVerification{Slot: 1}))
}

func TestOrbitContextAndEvents(t *testing.T) {
	o, e, exporter := newTestOrbit(t)
	now := time.Unix(1800000000, 0)
	parentRoot := common.Hash{2}
	blockRoot := common.Hash{3}
	deadline := now.Add(4 * time.Second).UnixNano()

	dutyID := o.DutyScheduled(OrbitDuty{
		Revision:               0,
		Slot:                   32,
		ProposerIndex:          7,
		Known:                  now,
		ScheduledPublishUnixNs: now.UnixNano(),
	})
	attemptID := o.ProposalAttempt(OrbitProposalAttempt{
		DutyID:        dutyID,
		DutyRevision:  0,
		HasDuty:       true,
		Slot:          32,
		ProposerIndex: 7,
		ClosedAt:      now.Add(10 * time.Millisecond),
		Outcome:       "built",
		Reason:        "none",
		ParentRoot:    &parentRoot,
		CandidateRoot: &blockRoot,
		Packing: OrbitPacking{
			SelectionCut:    now,
			Started:         now,
			Finished:        now.Add(5 * time.Millisecond),
			Outcome:         "completed",
			EligibleScope:   "snapshot",
			EligibleCore:    10,
			EligibleOrbit:   3,
			SelectedCore:    8,
			SelectedOrbit:   2,
			HasSelected:     true,
			SlashingSigs:    4,
			HasSlashingSigs: true,
			OrdinaryLimit:   1020,
			HasLimit:        true,
		},
	})
	o.DutyCompleted(OrbitDutyCompleted{
		Duty:            OrbitDuty{ID: dutyID, Revision: 0, Slot: 32, ProposerIndex: 7},
		ClosedAt:        now.Add(20 * time.Millisecond),
		Outcome:         "published",
		Reason:          "none",
		ProposalAttempt: attemptID,
		BlockRoot:       &blockRoot,
		CLPublication:   "cl-pub-1",
		PublishedAt:     now.Add(15 * time.Millisecond),
	})
	o.DutyCompleted(OrbitDutyCompleted{
		Duty:           OrbitDuty{ID: "orbit-duty-missed", Revision: 0, Slot: 33, ProposerIndex: 8},
		ClosedAt:       now.Add(4 * time.Second),
		Outcome:        "missed_deadline",
		Reason:         "deadline",
		DeadlineUnixNs: &deadline,
	})
	o.BlockVerification(OrbitBlockVerification{
		Slot:           32,
		BlockRoot:      &blockRoot,
		CLProcessing:   "cl-attempt-1",
		ClosedAt:       now.Add(30 * time.Millisecond),
		Outcome:        "valid",
		Reason:         "none",
		Started:        now.Add(25 * time.Millisecond),
		Finished:       now.Add(30 * time.Millisecond),
		CountsCoverage: "complete",
		InputSigs:      10,
		Fresh:          4,
		CacheHits:      6,
		HasFresh:       true,
		HasCacheHits:   true,
	})
	o.BlockVerification(OrbitBlockVerification{
		Slot:           33,
		ClosedAt:       now.Add(35 * time.Millisecond),
		Outcome:        "valid",
		Reason:         "none",
		TimingMissing:  "not_applicable",
		CountsCoverage: "complete",
		InputSigs:      0,
		Fresh:          0,
		CacheHits:      0,
		HasFresh:       true,
		HasCacheHits:   true,
	})

	records := exporter.take(t, e)
	require.Len(t, records, 7)

	ctx := records[0]
	require.Equal(t, "eth.orbit.context", ctx.event)
	require.Equal(t, orbitContextID, ctx.contextID)
	require.Equal(t, "0xabcd1234", ctx.data["fork_digest"])
	require.Equal(t, "deployment/node-orbit", ctx.data["deployment_ref"])
	require.Equal(t, map[string]any{
		"total":                int64(clparams.MainnetBeaconConfig.MaxAttestationSignaturesPerBlock),
		"orbit":                int64(clparams.MainnetBeaconConfig.MaxOrbitAttestationSignaturesPerBlock),
		"attester_slashing":    int64(clparams.MainnetBeaconConfig.MaxAttesterSlashingSignaturesPerBlock),
		"xmss_signature_bytes": int64(clparams.XMSSSignatureSize),
	}, ctx.data["signature_limits"])
	hooks := ctx.data["hooks"].(map[string]any)
	require.Equal(t, "not_exposed", hooks["duty"].(map[string]any)["status"])
	require.Equal(t, "available", hooks["packing"].(map[string]any)["status"])
	require.Equal(t, "available", hooks["verification"].(map[string]any)["status"])

	sched := records[1]
	require.Equal(t, "eth.orbit.duty_scheduled", sched.event)
	require.Equal(t, int64(32), sched.data["slot"])
	require.Equal(t, int64(7), sched.data["proposer_index"])
	require.Equal(t, int64(0), sched.data["revision"])

	prop := records[2]
	require.Equal(t, "eth.orbit.proposal_attempt", prop.event)
	require.Equal(t, "built", prop.data["outcome"])
	require.Equal(t, "none", prop.data["reason"])
	packing := prop.data["packing"].(map[string]any)
	require.Equal(t, "completed", packing["outcome"])
	require.Equal(t, map[string]any{"scope": "snapshot", "core": int64(10), "orbit": int64(3)}, packing["eligible"])
	require.Equal(t, map[string]any{"core": int64(8), "orbit": int64(2)}, packing["selected"])
	require.Equal(t, map[string]any{"reserved": map[string]any{"missing": "not_applicable"}, "selected": int64(4)}, packing["attester_slashing"])
	require.Equal(t, int64(1020), packing["ordinary_limit"])

	pubDone := records[3]
	require.Equal(t, "eth.orbit.duty_completed", pubDone.event)
	require.Equal(t, "published", pubDone.data["outcome"])
	require.Equal(t, "none", pubDone.data["reason"])
	_, hasDeadline := pubDone.data["deadline_unix_ns"]
	require.False(t, hasDeadline)

	missed := records[4]
	require.Equal(t, "eth.orbit.duty_completed", missed.event)
	require.Equal(t, "missed_deadline", missed.data["outcome"])
	require.Equal(t, "deadline", missed.data["reason"])
	require.Contains(t, missed.data, "deadline_unix_ns")
	require.Equal(t, map[string]any{"missing": "not_reached"}, missed.data["published_at"])

	ver := records[5]
	require.Equal(t, "eth.orbit.block_verification", ver.event)
	require.Equal(t, "valid", ver.data["outcome"])
	require.Equal(t, "complete", ver.data["counts_coverage"])
	require.Equal(t, int64(10), ver.data["input_signatures"])
	require.Equal(t, int64(4), ver.data["fresh_verifications"])
	require.Equal(t, int64(6), ver.data["cache_hits"])

	empty := records[6]
	require.Equal(t, "eth.orbit.block_verification", empty.event)
	require.Equal(t, map[string]any{"missing": "not_applicable"}, empty.data["started"])
	require.Equal(t, map[string]any{"missing": "not_applicable"}, empty.data["finished"])
	require.Equal(t, int64(0), empty.data["input_signatures"])
}
