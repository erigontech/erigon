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
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

type recordingExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (r *recordingExporter) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, records...)
	return nil
}

func (*recordingExporter) Shutdown(context.Context) error   { return nil }
func (*recordingExporter) ForceFlush(context.Context) error { return nil }

// record is the normalized form of the contract: the event name and the data without the family prefix.
type record struct {
	event     string
	contextID string
	errorType string
	data      map[string]any
}

func (r *recordingExporter) take(t *testing.T, e *Emitter) []record {
	t.Helper()
	require.NoError(t, e.Flush(context.Background()))
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]record, 0, len(r.records))
	for i := range r.records {
		rec := record{event: r.records[i].EventName(), data: map[string]any{}}
		r.records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			key := string(kv.Key)
			switch key {
			case "error.type":
				rec.errorType = kv.Value.AsString()
			case "eth.telemetry.context_id":
				rec.contextID = kv.Value.AsString()
			}
			for _, family := range []string{"eth.cl.", "eth.orbit."} {
				if field, ok := strings.CutPrefix(key, family); ok {
					rec.data[field] = plain(kv.Value)
				}
			}
			return true
		})
		out = append(out, rec)
	}
	r.records = nil
	return out
}

func plain(v attribute.Value) any {
	switch v.Type() {
	case attribute.MAP:
		m := map[string]any{}
		for _, kv := range v.AsMap() {
			m[string(kv.Key)] = plain(kv.Value)
		}
		return m
	case attribute.SLICE:
		s := []any{}
		for _, item := range v.AsSlice() {
			s = append(s, plain(item))
		}
		return s
	case attribute.STRINGSLICE:
		var s []any
		for _, item := range v.AsStringSlice() {
			s = append(s, item)
		}
		return s
	case attribute.INT64:
		return v.AsInt64()
	}
	return v.AsString()
}

// normalize replaces the timing points and references of this process by placeholders, so a record compares as JSON.
func normalize(t *testing.T, e *Emitter, v any) any {
	t.Helper()
	switch v := v.(type) {
	case map[string]any:
		if v["process_id"] != nil {
			require.Equal(t, e.processID, v["process_id"])
			if id, ok := v["id"]; ok && len(v) == 2 {
				return "ref:" + id.(string)
			}
			require.Len(t, v, 3)
			for _, field := range []string{"unix_ns", "mono_ns"} {
				_, err := strconv.ParseUint(v[field].(string), 10, 64)
				require.NoError(t, err)
			}
			return "<point>"
		}
		out := map[string]any{}
		for k, item := range v {
			out[k] = normalize(t, e, item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = normalize(t, e, v[i])
		}
		return out
	}
	return v
}

func requireData(t *testing.T, e *Emitter, expected string, r record) {
	t.Helper()
	got, err := json.Marshal(normalize(t, e, r.data))
	require.NoError(t, err)
	require.JSONEq(t, expected, string(got))
}

func newTestCL(t *testing.T, slot time.Duration) (*CL, *Emitter, *recordingExporter) {
	t.Helper()
	exporter := &recordingExporter{}
	e := newTestEmitter(t, exporter)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	chain := Chain{GenesisValidatorsRoot: common.Hash{1}, GenesisTime: time.Unix(1799999000, 0), SlotDuration: slot}
	cl := NewCL(e, chain)
	require.NotNil(t, cl)
	return cl, e, exporter
}

const (
	blockTopic    = "/eth2/e0770090/beacon_block/ssz_snappy"
	envelopeTopic = "/eth2/e0770090/execution_payload/ssz_snappy"
)

func TestCLNeedsTheFamily(t *testing.T) {
	require.Nil(t, NewCL(nil, Chain{}))
	exporter := &recordingExporter{}
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	e, err := New(context.Background(), Config{Events: FamilyOrbit, Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	defer func() { _ = e.Shutdown(context.Background()) }()
	cl := NewCL(e, Chain{SlotDuration: time.Second})
	require.Nil(t, cl)
	require.Nil(t, cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "id"))
	require.Empty(t, exporter.take(t, e))
}

func TestCLContext(t *testing.T) {
	_, e, exporter := newTestCL(t, 12*time.Second)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "eth.cl.context", records[0].event)
	data := records[0].data
	require.Equal(t, map[string]any{
		"genesis_validators_root":   "0x0100000000000000000000000000000000000000000000000000000000000000",
		"genesis_time_unix_seconds": int64(1799999000),
		"slot_duration_ns":          "12000000000",
	}, data["chain"])
	require.Equal(t, map[string]any{
		"source_process_id":       e.processID,
		"wall_resolution_ns":      "1",
		"monotonic_resolution_ns": "1",
		"monotonic_origin":        "process-start",
	}, data["clock"])
	require.Equal(t, map[string]any{"dedup_slots": int64(64), "max_tracked_receipts": int64(4096), "summary_timeout_slots": int64(2)}, data["limits"])
	require.Equal(t, "gossipsub", data["protocol"])
	require.Equal(t, "control", data["protocol_variant"])
	require.Equal(t, "deployment/node-1", data["deployment_ref"])
	require.True(t, strings.HasPrefix(data["client_revision"].(string), "erigon@"))
	for _, field := range []string{"instrumentation_revision", "gossip_id_rule"} {
		require.NotEmpty(t, data[field])
	}
	coverage := data["coverage"].([]any)
	require.Len(t, coverage, 2)
	for i, kind := range []string{KindBlock, KindEnvelope} {
		c := coverage[i].(map[string]any)
		require.Equal(t, kind, c["object_kind"])
		require.Equal(t, []any{"gossip"}, c["receive_sources"])
		require.Equal(t, []any{"originator", "api_submission"}, c["publication_roles"])
		hooks := c["hooks"].(map[string]any)
		require.Len(t, hooks, 8)
		for name, hook := range hooks {
			hook := hook.(map[string]any)
			require.Contains(t, []string{"available", "not_exposed", "not_applicable"}, hook["status"], name)
			description := hook["description"].(string)
			require.NotEmpty(t, description, name)
			require.LessOrEqual(t, len(description), 2048, name)
		}
		for _, name := range []string{"handoff", "network_result", "receipt", "decode", "validation", "import"} {
			require.Equal(t, "available", hooks[name].(map[string]any)["status"], name)
		}
	}
	envelopeHooks := coverage[1].(map[string]any)["hooks"].(map[string]any)
	for _, name := range []string{"payload_available", "execution_validation"} {
		require.Equal(t, "available", envelopeHooks[name].(map[string]any)["status"], name)
	}
	require.Len(t, data, 10)
}

func testBlock() *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	block.Block.Slot = 83
	block.Block.ProposerIndex = 4
	return block
}

func testEnvelope() *cltypes.SignedExecutionPayloadEnvelope {
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	envelope.Message.Payload.SlotNumber = 83
	envelope.Message.Payload.BlockHash = common.Hash{3}
	envelope.Message.BeaconBlockRoot = common.Hash{2}
	envelope.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	return envelope
}

func TestCLAcceptedBlock(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)

	a := cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\xab\xcd")
	a.DecodeStarted()
	a.DecodeFinished(nil)
	a.Validating(testBlock())
	a.End(Accepted)

	records := exporter.take(t, e)
	require.Len(t, records, 2)
	require.Equal(t, "eth.cl.object_received", records[0].event)
	receipt := normalize(t, e, records[0].data["receipt"]).(string)
	requireData(t, e, `{
		"receipt": "`+receipt+`",
		"object_kind": "beacon_block",
		"message": {"topic": "`+blockTopic+`", "gossip_id": "0xabcd"},
		"source": "gossip",
		"received": "<point>"
	}`, records[0])
	require.Equal(t, "eth.cl.object_processed", records[1].event)
	require.Empty(t, records[1].errorType)
	attempt := normalize(t, e, records[1].data["attempt"]).(string)
	require.NotEqual(t, receipt, attempt)
	requireData(t, e, `{
		"attempt": "`+attempt+`",
		"receipt": "`+receipt+`",
		"object_kind": "beacon_block",
		"object": {"kind": "beacon_block", "slot": 83, "proposer_index": 4, "beacon_block_root": {"missing": "not_exposed"}},
		"message": {"topic": "`+blockTopic+`", "gossip_id": "0xabcd"},
		"decode_started": "<point>",
		"decode_finished": "<point>",
		"validation_started": "<point>",
		"validation_finished": "<point>",
		"outcome": "accepted",
		"reason": "none",
		"submitted": {"missing": "not_applicable"},
		"admission": {"outcome": "not_applicable"},
		"closed": {"at": "<point>", "cause": "resolved"}
	}`, records[1])
}

func TestCLEnvelopeOutcomes(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)

	a := cl.Receive(gossip.TopicNameExecutionPayload, envelopeTopic, "\x01")
	a.DecodeStarted()
	a.DecodeFinished(nil)
	a.Validating(testEnvelope())
	a.End(Rejected)

	records := exporter.take(t, e)
	require.Len(t, records, 2)
	processed := records[1]
	require.Equal(t, "invalid", processed.errorType)
	require.Equal(t, "rejected", processed.data["outcome"])
	require.Equal(t, "invalid", processed.data["reason"])
	require.Equal(t, map[string]any{
		"kind":                 KindEnvelope,
		"slot":                 int64(83),
		"beacon_block_root":    "0x0200000000000000000000000000000000000000000000000000000000000000",
		"builder_index":        "18446744073709551615",
		"execution_block_hash": "0x0300000000000000000000000000000000000000000000000000000000000000",
		"signed_envelope_root": map[string]any{"missing": "not_exposed"},
	}, processed.data["object"])

	a = cl.Receive(gossip.TopicNameExecutionPayload, envelopeTopic, "\x02")
	a.DecodeStarted()
	a.DecodeFinished(errors.New("bad ssz"))
	a.End(Rejected)
	records = exporter.take(t, e)
	require.Len(t, records, 2)
	processed = records[1]
	require.Equal(t, "decode_error", processed.errorType)
	require.Equal(t, "decode_error", processed.data["outcome"])
	require.Equal(t, "decode_error", processed.data["reason"])
	require.Equal(t, map[string]any{"missing": "not_decoded"}, processed.data["object"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, processed.data["validation_started"])

	// A gate before decoding ends the attempt with neither decode nor validation reached.
	a = cl.Receive(gossip.TopicNameExecutionPayload, envelopeTopic, "\x03")
	a.End(Ignored)
	records = exporter.take(t, e)
	require.Len(t, records, 2)
	processed = records[1]
	require.Empty(t, processed.errorType)
	require.Equal(t, "ignored", processed.data["outcome"])
	require.Equal(t, "other", processed.data["reason"])
	require.Equal(t, map[string]any{"missing": "not_exposed"}, processed.data["object"])
	for _, point := range []string{"decode_started", "decode_finished", "validation_started", "validation_finished"} {
		require.Equal(t, map[string]any{"missing": "not_reached"}, processed.data[point], point)
	}
}

func TestCLOtherTopicsAreNotRecorded(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	a := cl.Receive(gossip.TopicNameVoluntaryExit, "/eth2/e0770090/voluntary_exit/ssz_snappy", "\x01")
	require.Nil(t, a)
	a.DecodeStarted()
	a.DecodeFinished(nil)
	a.Validating(testBlock())
	a.End(Accepted)
	require.Empty(t, exporter.take(t, e))
}

func TestCLCopiesShareTheFirstReceipt(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	for range 2 {
		cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\x07").End(Ignored)
	}
	records := exporter.take(t, e)
	require.Equal(t, []string{"eth.cl.object_received", "eth.cl.object_processed", "eth.cl.object_processed"},
		[]string{records[0].event, records[1].event, records[2].event})
	receipt := records[0].data["receipt"]
	require.Equal(t, receipt, records[1].data["receipt"])
	require.Equal(t, receipt, records[2].data["receipt"])
	require.NotEqual(t, records[1].data["attempt"], records[2].data["attempt"])
}

func TestCLReceiptWindowEnds(t *testing.T) {
	cl, e, exporter := newTestCL(t, time.Millisecond)
	cl.receipts.chain.GenesisTime = time.Now()
	exporter.take(t, e)
	cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\x07").End(Ignored)
	time.Sleep(80 * time.Millisecond) // more than the 64-slot window
	cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\x07").End(Ignored)
	received := 0
	for _, r := range exporter.take(t, e) {
		if r.event == "eth.cl.object_received" {
			received++
		}
	}
	require.Equal(t, 2, received)
}

func TestCLFullReceiptBudgetWithholdsReceipts(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	lossesBefore := observationLosses.WithLabelValues("eth.cl.object_received", lossCapacity).GetValue()
	for i := range maxReceipts {
		cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, strconv.Itoa(i)).End(Ignored)
	}
	exporter.take(t, e)

	cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "one more").End(Ignored)
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "eth.cl.object_processed", records[0].event)
	require.Equal(t, map[string]any{"missing": "not_exposed"}, records[0].data["receipt"])
	require.Equal(t, lossesBefore+1, observationLosses.WithLabelValues("eth.cl.object_received", lossCapacity).GetValue())

	// A copy of a message seen before the budget filled keeps its receipt.
	cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "0").End(Ignored)
	records = exporter.take(t, e)
	require.Len(t, records, 1)
	require.NotContains(t, records[0].data["receipt"], "missing")
}

func TestCLAttemptExpires(t *testing.T) {
	cl, e, exporter := newTestCL(t, 10*time.Millisecond)
	exporter.take(t, e)
	a := cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\x09")
	a.DecodeStarted()
	a.DecodeFinished(nil)
	a.Validating(testBlock())
	var processed []record
	require.Eventually(t, func() bool {
		for _, r := range exporter.take(t, e) {
			if r.event == "eth.cl.object_processed" {
				processed = append(processed, r)
			}
		}
		return len(processed) > 0
	}, 5*time.Second, 5*time.Millisecond)
	a.End(Accepted)
	for _, r := range exporter.take(t, e) {
		require.NotEqual(t, "eth.cl.object_processed", r.event, "an expired attempt is closed once")
	}
	require.Len(t, processed, 1)
	data := processed[0].data
	require.Empty(t, processed[0].errorType)
	require.Equal(t, "pending", data["outcome"])
	require.Equal(t, "none", data["reason"])
	require.Equal(t, "expired", data["closed"].(map[string]any)["cause"])
	require.Equal(t, map[string]any{"missing": "not_reached"}, data["validation_finished"])
	require.NotContains(t, data["validation_started"], "missing")
}
