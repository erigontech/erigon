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

package services

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/telemetry"
)

// processedRecorder keeps the attributes of each pq.aggregate_processed record.
type processedRecorder struct {
	mu      sync.Mutex
	records []map[string]attribute.Value
}

func (r *processedRecorder) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "pq.aggregate_processed" {
			continue
		}
		attrs := map[string]attribute.Value{}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			attrs[string(kv.Key)] = kv.Value
			return true
		})
		r.records = append(r.records, attrs)
	}
	return nil
}

func (*processedRecorder) Shutdown(context.Context) error   { return nil }
func (*processedRecorder) ForceFlush(context.Context) error { return nil }

// receiveAggregate starts a telemetry attempt as the gossip validator does and gives the context that carries it.
func receiveAggregate(t *testing.T) (context.Context, *telemetry.AggregateAttempt, func() map[string]attribute.Value) {
	t.Helper()
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	recorder := &processedRecorder{}
	em, err := telemetry.New(t.Context(), telemetry.Config{Events: telemetry.FamilyPQ, Exporter: recorder})
	require.NoError(t, err)
	t.Cleanup(func() { _ = em.Shutdown(context.Background()) })
	pq := telemetry.NewPQ(em, telemetry.PQContext{Network: "testnet", Chain: telemetry.Chain{SlotDuration: 12 * time.Second}})
	attempt := pq.ReceiveAggregate(gossip.TopicNameBeaconAggregateAndProof, "/eth2/e0770090/beacon_aggregate_and_proof/ssz_snappy", "id", 100)
	processed := func() map[string]attribute.Value {
		require.NoError(t, em.Flush(t.Context()))
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		require.Len(t, recorder.records, 1)
		return recorder.records[0]
	}
	return telemetry.WithAggregateAttempt(t.Context(), attempt), attempt, processed
}

func mapField(t *testing.T, v attribute.Value, key string) attribute.Value {
	t.Helper()
	for _, kv := range v.AsMap() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	t.Fatalf("no field %s", key)
	return attribute.Value{}
}
