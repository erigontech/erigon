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

package pq_aggregator

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/erigontech/erigon/cl/telemetry"
)

// event is an exported record: its name and its top-level attributes without the family prefix.
type event struct {
	name   string
	fields map[string]attribute.Value
}

type eventExporter struct {
	mu     sync.Mutex
	events []event
}

func (x *eventExporter) Export(_ context.Context, records []sdklog.Record) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	for i := range records {
		e := event{name: records[i].EventName(), fields: map[string]attribute.Value{}}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			e.fields[string(kv.Key)[len("pq."):]] = kv.Value
			return true
		})
		x.events = append(x.events, e)
	}
	return nil
}

func (*eventExporter) Shutdown(context.Context) error   { return nil }
func (*eventExporter) ForceFlush(context.Context) error { return nil }

// take returns the records emitted so far, without pq.context.
func (x *eventExporter) take(t *testing.T, em *telemetry.Emitter) []event {
	t.Helper()
	require.NoError(t, em.Flush(context.Background()))
	x.mu.Lock()
	defer x.mu.Unlock()
	var out []event
	for _, e := range x.events {
		if e.name != "pq.context" {
			out = append(out, e)
		}
	}
	x.events = nil
	return out
}

func (x *eventExporter) names(t *testing.T, em *telemetry.Emitter) []string {
	t.Helper()
	var names []string
	for _, e := range x.take(t, em) {
		names = append(names, e.name)
	}
	return names
}

func newTestTelemetry(t *testing.T) (*telemetry.PQ, *telemetry.Emitter, *eventExporter) {
	t.Helper()
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &eventExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyPQ, Exporter: exporter})
	require.NoError(t, err)
	t.Cleanup(func() { _ = em.Shutdown(context.Background()) })
	return telemetry.NewPQ(em, telemetry.PQContext{Chain: telemetry.Chain{SlotDuration: 12 * time.Second}}), em, exporter
}

func TestAggregatorRecordsTheDutyAndTheProof(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	pq, em, exporter := newTestTelemetry(t)
	s.SetTelemetry(pq)
	first, second := f.committee[0], f.committee[1]
	require.NoError(t, s.AddDuty(f.data.Slot, 0, first))
	require.NoError(t, s.AddDuty(f.data.Slot, 0, second))
	f.addSingle(t, first)

	scheduled := exporter.take(t, em)
	require.Len(t, scheduled, 2)
	for position, e := range scheduled {
		require.Equal(t, "pq.duty_scheduled", e.name)
		require.Equal(t, int64(position), e.fields["aggregator_position"].AsInt64())
		require.Equal(t, int64(2), e.fields["committee_members"].AsInt64())
		require.Equal(t, int64(1), e.fields["committees_per_slot"].AsInt64())
		require.Equal(t, f.at(f.cfg.AggregationCutoffMs(uint64(position))).UnixNano(), parseNs(t, e.fields["collection_unix_ns"]))
		require.Equal(t, f.at(f.cfg.AggregateDueMsPQ(uint64(position))).UnixNano(), parseNs(t, e.fields["scheduled_publish_unix_ns"]))
	}

	// Position 1 has no new signer, so it reuses the aggregate of position 0 with no proving call.
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(1)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	f.requireValidAggregate(t, aggregate, 0b101)
	operations := exporter.take(t, em)
	require.Len(t, operations, 2)
	require.Equal(t, "pq.operation_admitted", operations[0].name)
	completed := operations[1]
	require.Equal(t, "pq.operation_completed", completed.name)
	require.Equal(t, "success", completed.fields["outcome"].AsString())
	require.Equal(t, int64(len(aggregate.Proof)), completed.fields["output_proof_bytes"].AsInt64())
	require.Equal(t, scheduled[0].fields["duty"], completed.fields["duty"])
	for _, point := range []string{"started", "backend_finished", "ready"} {
		require.Equal(t, attribute.MAP, completed.fields[point].Type(), point)
	}

	// Both aggregators link to the one operation; each submission links to its own duty.
	for position, aggregator := range []uint64{first, second} {
		link := s.Link(aggregator, aggregate.Attestation)
		require.NotNil(t, link.Duty)
		require.Equal(t, refID(completed.fields["operation"]), link.Operation)
		link.Duty.Complete("suppressed", "already_covered")
		done := exporter.take(t, em)
		require.Len(t, done, 1)
		require.Equal(t, scheduled[position].fields["duty"], done[0].fields["duty"])
		require.Equal(t, int64(1), done[0].fields["available_signers"].AsInt64())
		require.Equal(t, int64(1), done[0].fields["selected_signers"].AsInt64())
		require.Equal(t, attribute.MAP, done[0].fields["collection_closed"].Type())
	}
	require.Nil(t, s.Link(f.committee[0]+100, aggregate.Attestation).Duty, "a validator with no duty")
}

func TestAggregatorDutyWithoutInputsEndsAtExpiry(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	pq, em, exporter := newTestTelemetry(t)
	s.SetTelemetry(pq)
	require.NoError(t, s.AddDuty(f.data.Slot, 0, f.committee[0]))
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(0)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Nil(t, aggregate)
	require.Equal(t, []string{"pq.duty_scheduled"}, exporter.names(t, em), "the validator client can still publish an aggregate")

	// A duty of a later slot makes the service forget the old one.
	later := f.data.Slot + 3
	f.clock.set(f.ethClock.GetSlotTime(later))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err = s.Aggregate(ctx, later, 0, f.dataRoot(t))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	done := exporter.take(t, em)
	require.Len(t, done, 1)
	require.Equal(t, "pq.duty_completed", done[0].name)
	require.Equal(t, "no_inputs", done[0].fields["outcome"].AsString())
	require.Equal(t, "no_inputs", done[0].fields["reason"].AsString())
}

func TestAggregatorDutyOfAPositionServedBeforeRegistration(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	pq, em, exporter := newTestTelemetry(t)
	s.SetTelemetry(pq)
	// A request with no registered aggregator makes position 0 with no owner.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err := s.Aggregate(ctx, f.data.Slot, 0, f.dataRoot(t))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, exporter.take(t, em))

	require.NoError(t, s.AddDuty(f.data.Slot, 0, f.committee[0]))
	require.Equal(t, []string{"pq.duty_scheduled"}, exporter.names(t, em))
	f.addSingle(t, f.committee[0])
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(0)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Equal(t, []string{"pq.operation_admitted", "pq.operation_completed"}, exporter.names(t, em))
	require.NotNil(t, s.Link(f.committee[0], aggregate.Attestation).Duty)

	// After the cutoff the position has run without the duty, so a registration then records none.
	late := f.service(t)
	late.SetTelemetry(pq)
	_, err = late.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.NoError(t, late.AddDuty(f.data.Slot, 0, f.committee[0]))
	require.Empty(t, exporter.take(t, em))
	require.Nil(t, late.Link(f.committee[0], aggregate.Attestation).Duty)
}

func TestAggregatorDutyCancelledAtShutdown(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	s := NewService(ctx, f.cfg, f.ethClock, f.syncedData, f.pool)
	s.now, s.waitUntil = f.clock.Now, f.clock.waitUntil
	pq, em, exporter := newTestTelemetry(t)
	s.SetTelemetry(pq)
	require.NoError(t, s.AddDuty(f.data.Slot, 0, f.committee[0]))
	cancel()
	_, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.ErrorIs(t, err, context.Canceled)
	events := exporter.take(t, em)
	require.Len(t, events, 2)
	require.Equal(t, "pq.duty_completed", events[1].name)
	require.Equal(t, "cancelled", events[1].fields["outcome"].AsString())
	require.Equal(t, "shutdown", events[1].fields["reason"].AsString())
}

func parseNs(t *testing.T, v attribute.Value) int64 {
	t.Helper()
	ns, err := strconv.ParseInt(v.AsString(), 10, 64)
	require.NoError(t, err)
	return ns
}

func refID(v attribute.Value) string {
	for _, kv := range v.AsMap() {
		if kv.Key == "id" {
			return kv.Value.AsString()
		}
	}
	return ""
}
