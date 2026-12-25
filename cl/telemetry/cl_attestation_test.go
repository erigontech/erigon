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

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

func newTestCLAttestation(t *testing.T, slots []uint64) (*CLAttestation, *Emitter, *recordingExporter) {
	t.Helper()
	exporter := &recordingExporter{}
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-att")
	e, err := New(context.Background(), Config{Events: FamilyCLAttestation, Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	a := NewCLAttestation(e, CLAttestationConfig{
		Chain:         Chain{GenesisValidatorsRoot: common.Hash{1}, GenesisTime: time.Unix(1799999000, 0), SlotDuration: 12 * time.Second},
		SlotsPerEpoch: 32,
		SlotPositions: slots,
	})
	require.NotNil(t, a)
	return a, e, exporter
}

func TestCLAttestationContextAndSampling(t *testing.T) {
	a, e, exporter := newTestCLAttestation(t, []uint64{24, 4, 16, 8, 4})
	digest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	subnet := uint64(0)
	now := time.Unix(1800000000, 0)

	sampled := &solid.SingleAttestation{CommitteeIndex: 2, AttesterIndex: 9, Data: &solid.AttestationData{Slot: 36, BeaconBlockRoot: common.Hash{5}}}
	unsampled := &solid.SingleAttestation{CommitteeIndex: 2, AttesterIndex: 9, Data: &solid.AttestationData{Slot: 37, BeaconBlockRoot: common.Hash{5}}}

	require.True(t, a.IsSampled(4))
	require.True(t, a.IsSampled(36))
	require.False(t, a.IsSampled(5))
	require.False(t, a.IsSampled(37))

	// Unsampled slot produces no receipt and no publication.
	a.Receive("/eth2/abcd1234/beacon_attestation_0/ssz_snappy", "id-unsampled", digest, &subnet, unsampled, now)
	_, pub := a.Submit(context.Background(), digest, 0, unsampled)
	require.Nil(t, pub)

	// Sampled slot emits one receipt and deduplicates duplicates on the same topic.
	a.Receive("/eth2/abcd1234/beacon_attestation_0/ssz_snappy", "id-1", digest, &subnet, sampled, now)
	a.Receive("/eth2/abcd1234/beacon_attestation_0/ssz_snappy", "id-1", digest, &subnet, sampled, now)
	// Same gossip ID on a different subnet route is preserved separately.
	otherSubnet := uint64(1)
	a.Receive("/eth2/abcd1234/beacon_attestation_1/ssz_snappy", "id-1", digest, &otherSubnet, sampled, now)

	ctx, pub := a.Submit(context.Background(), digest, 0, sampled)
	require.NotNil(t, pub)
	inv := Invoke(ctx, gossip.TopicNameBeaconAttestation(0), "/eth2/abcd1234/beacon_attestation_0/ssz_snappy", 120)
	inv.Validated("id-pub")
	inv.Returned(ctx, nil, func() string { return "id-pub" })

	records := exporter.take(t, e)
	require.Len(t, records, 4)

	ctxRec := records[0]
	require.Equal(t, "eth.cl.context", ctxRec.event)
	require.Equal(t, clAttContextID, ctxRec.contextID)
	require.Equal(t, map[string]any{
		"slots_per_epoch": int64(32),
		"slot_positions":  []any{int64(4), int64(8), int64(16), int64(24)},
	}, ctxRec.data["attestation_sampling"])
	require.Equal(t, int64(4), ctxRec.data["limits"].(map[string]any)["dedup_slots"])
	require.Equal(t, int64(16384), ctxRec.data["limits"].(map[string]any)["max_tracked_receipts"])
	cov := ctxRec.data["coverage"].([]any)
	require.Len(t, cov, 1)
	covMap := cov[0].(map[string]any)
	require.Equal(t, KindSingleAttestation, covMap["object_kind"])
	require.Equal(t, "no", covMap["receipt_after_decompression"])

	require.Equal(t, "eth.cl.object_received", records[1].event)
	require.Equal(t, int64(0), records[1].data["attestation_subnet"])
	require.Equal(t, "eth.cl.object_received", records[2].event)
	require.Equal(t, int64(1), records[2].data["attestation_subnet"])
	require.Equal(t, "eth.cl.object_publication", records[3].event)
	require.Equal(t, int64(0), records[3].data["attestation_subnet"])
	require.Equal(t, KindSingleAttestation, records[3].data["object_kind"])
}

func TestCLAttestationSubscriptions(t *testing.T) {
	a, e, exporter := newTestCLAttestation(t, nil)
	digestA := common.Bytes4{0x01}
	digestB := common.Bytes4{0x02}

	a.ObserveSubscriptionChange(digestA, 0, true, []uint64{0})
	a.ObserveSubscriptionChange(digestA, 2, true, []uint64{2, 0, 2})
	a.ObserveSubscriptionChange(digestA, 0, false, []uint64{2})
	a.ObserveSubscriptionChange(digestB, 1, true, []uint64{1})

	records := exporter.take(t, e)
	require.Len(t, records, 7)

	// digestA: initial snapshot (seq 0), subscribe 0 (seq 1), subscribe 2 (seq 2), unsubscribe 0 (seq 3).
	require.Equal(t, "eth.cl.attestation_subscription", records[1].event)
	require.Equal(t, "snapshot", records[1].data["operation"])
	require.Equal(t, int64(0), records[1].data["subscription_seq"])
	require.Equal(t, "subscribe", records[2].data["operation"])
	require.Equal(t, int64(1), records[2].data["subscription_seq"])
	require.Equal(t, []any{int64(0)}, records[2].data["subnets"])
	require.Equal(t, "subscribe", records[3].data["operation"])
	require.Equal(t, int64(2), records[3].data["subscription_seq"])
	require.Equal(t, []any{int64(2)}, records[3].data["subnets"])
	require.Equal(t, "unsubscribe", records[4].data["operation"])
	require.Equal(t, int64(3), records[4].data["subscription_seq"])
	require.Equal(t, []any{int64(0)}, records[4].data["subnets"])

	// digestB has its own independent sequence starting at 0.
	require.Equal(t, "snapshot", records[5].data["operation"])
	require.Equal(t, int64(0), records[5].data["subscription_seq"])
	require.Equal(t, "0x02000000", records[5].data["fork_digest"])
	require.Equal(t, "subscribe", records[6].data["operation"])
	require.Equal(t, int64(1), records[6].data["subscription_seq"])
}
