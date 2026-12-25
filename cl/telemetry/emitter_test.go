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
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	collogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	contextEvent = "eth.orbit.context"
	dataEvent    = "eth.orbit.duty_scheduled"
)

func TestParseFamilies(t *testing.T) {
	families, err := ParseFamilies("orbit,cl,cl-attestation,orbit")
	require.NoError(t, err)
	require.Equal(t, []string{FamilyOrbit, FamilyCL, FamilyCLAttestation}, families)
	for _, bad := range []string{"", "orbit,", ",cl", "ORBIT", "pq", "pq,cl", "bandwidth", "orbit, cl", "*"} {
		_, err := ParseFamilies(bad)
		require.Error(t, err, bad)
	}
}

func TestParseAttestationSlots(t *testing.T) {
	slots, err := ParseAttestationSlots("24,4,16,8", 32)
	require.NoError(t, err)
	require.Equal(t, []uint64{4, 8, 16, 24}, slots)

	slots, err = ParseAttestationSlots("00,07", 8)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 7}, slots)

	for _, bad := range []string{"", "4,", ",4", "4,,8", "4, 8", "-1", "+1", "abc", "32", "4,99", "4,8,4", "04,4"} {
		_, err := ParseAttestationSlots(bad, 32)
		require.Error(t, err, bad)
	}
	_, err = ParseAttestationSlots("0", 0)
	require.Error(t, err)
	_, err = ParseAttestationSlots("0", 65)
	require.Error(t, err)
}

// clearOTELEnv keeps the developer's environment out of a test.
func clearOTELEnv(t *testing.T) {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "INSECURE", "COMPRESSION", "TIMEOUT", "HEADERS", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	t.Setenv("OTEL_SERVICE_NAME", "")
}

func TestReadExporterSettings(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		clearOTELEnv(t)
		s, err := readExporterSettings()
		require.NoError(t, err)
		require.Equal(t, protocolGRPC, s.protocol)
		require.Equal(t, 10*time.Second, s.timeout)
		require.Nil(t, s.tls)
	})
	t.Run("logs variable wins", func(t *testing.T) {
		clearOTELEnv(t)
		t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "http/protobuf")
		t.Setenv("OTEL_EXPORTER_OTLP_TIMEOUT", "2500")
		s, err := readExporterSettings()
		require.NoError(t, err)
		require.Equal(t, protocolHTTP, s.protocol)
		require.Equal(t, 2500*time.Millisecond, s.timeout)
	})
	t.Run("certificate with a plain endpoint", func(t *testing.T) {
		clearOTELEnv(t)
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://collector:4317")
		t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", "/ca.pem")
		_, err := readExporterSettings()
		require.ErrorContains(t, err, "plain")
	})
	for name, env := range map[string][2]string{
		"protocol":         {"OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "http/json"},
		"endpoint scheme":  {"OTEL_EXPORTER_OTLP_ENDPOINT", "collector:4317"},
		"compression":      {"OTEL_EXPORTER_OTLP_COMPRESSION", "zstd"},
		"timeout":          {"OTEL_EXPORTER_OTLP_LOGS_TIMEOUT", "1s"},
		"insecure":         {"OTEL_EXPORTER_OTLP_INSECURE", "yes"},
		"header":           {"OTEL_EXPORTER_OTLP_HEADERS", "authorization"},
		"header name":      {"OTEL_EXPORTER_OTLP_HEADERS", "a b=c"},
		"certificate file": {"OTEL_EXPORTER_OTLP_CERTIFICATE", "/does/not/exist.pem"},
		"client key alone": {"OTEL_EXPORTER_OTLP_CLIENT_KEY", "/does/not/exist.key"},
	} {
		t.Run(name, func(t *testing.T) {
			clearOTELEnv(t)
			t.Setenv(env[0], env[1])
			_, err := readExporterSettings()
			require.Error(t, err)
		})
	}
}

func TestNewNeedsNodeID(t *testing.T) {
	clearOTELEnv(t)
	_, err := New(context.Background(), Config{Events: FamilyOrbit, Exporter: &fakeExporter{}})
	require.ErrorContains(t, err, nodeIDAttribute)
	_, err = New(context.Background(), Config{Events: "", Exporter: &fakeExporter{}})
	require.Error(t, err)
}

type fakeExporter struct {
	mu      sync.Mutex
	calls   [][]string
	fail    int // calls left to fail
	entered chan struct{}
	release chan struct{}
}

func (f *fakeExporter) Export(_ context.Context, records []sdklog.Record) error {
	if f.entered != nil {
		f.entered <- struct{}{}
		<-f.release
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	events := make([]string, len(records))
	for i := range records {
		events[i] = records[i].EventName()
	}
	f.calls = append(f.calls, events)
	if f.fail > 0 {
		f.fail--
		return errors.New("collector down")
	}
	return nil
}

func (f *fakeExporter) seen() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]string(nil), f.calls...)
}

func (*fakeExporter) Shutdown(context.Context) error   { return nil }
func (*fakeExporter) ForceFlush(context.Context) error { return nil }

func newTestEmitter(t *testing.T, exporter sdklog.Exporter) *Emitter {
	t.Helper()
	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	e, err := New(context.Background(), Config{Events: "orbit,cl", Exporter: exporter, flush: time.Hour})
	require.NoError(t, err)
	return e
}

func TestFailedExportKeepsOnlyContextRecords(t *testing.T) {
	exporter := &fakeExporter{fail: 1}
	e := newTestEmitter(t, exporter)
	failedBefore := eventsDropped.WithLabelValues(dataEvent, dropExportFailed).GetValue()
	errorsBefore := exportErrors.GetValue()
	contextBefore := eventsExported.WithLabelValues(contextEvent).GetValue()

	e.Emit(contextEvent, time.Now(), "ctx-1", "")
	e.Emit(dataEvent, time.Now(), "ctx-1", "")
	require.Error(t, e.Flush(context.Background()))
	require.NoError(t, e.Flush(context.Background()))
	require.NoError(t, e.Shutdown(context.Background()))

	require.Equal(t, [][]string{{contextEvent, dataEvent}, {contextEvent}}, exporter.seen())
	require.Equal(t, failedBefore+1, eventsDropped.WithLabelValues(dataEvent, dropExportFailed).GetValue())
	require.Equal(t, errorsBefore+1, exportErrors.GetValue())
	require.Equal(t, contextBefore+1, eventsExported.WithLabelValues(contextEvent).GetValue())
}

func TestFullQueueDropsWithoutBlocking(t *testing.T) {
	exporter := &fakeExporter{entered: make(chan struct{}, 1), release: make(chan struct{})}
	e := newTestEmitter(t, exporter)
	fullBefore := eventsDropped.WithLabelValues(dataEvent, dropQueueFull).GetValue()

	for range maxBatch {
		e.Emit(dataEvent, time.Now(), "ctx-1", "")
	}
	<-exporter.entered // the export loop holds one full batch and waits
	for range queueSize + 1 {
		e.Emit(dataEvent, time.Now(), "ctx-1", "")
	}
	require.Equal(t, fullBefore+1, eventsDropped.WithLabelValues(dataEvent, dropQueueFull).GetValue())

	close(exporter.release)
	go func() {
		for range exporter.entered {
		}
	}()
	require.NoError(t, e.Shutdown(context.Background()))
	sent := 0
	for _, call := range exporter.seen() {
		sent += len(call)
	}
	require.Equal(t, maxBatch+queueSize, sent)
}

// collector is a loopback OTLP logs receiver that answers with the configured partial success.
type collector struct {
	collogpb.UnimplementedLogsServiceServer
	mu       sync.Mutex
	rejected int64
	requests []*collogpb.ExportLogsServiceRequest
}

func (c *collector) Export(_ context.Context, req *collogpb.ExportLogsServiceRequest) (*collogpb.ExportLogsServiceResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, req)
	if c.rejected == 0 {
		return &collogpb.ExportLogsServiceResponse{}, nil
	}
	return &collogpb.ExportLogsServiceResponse{PartialSuccess: &collogpb.ExportLogsPartialSuccess{RejectedLogRecords: c.rejected}}, nil
}

func (c *collector) setRejected(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rejected = n
}

func (c *collector) last() *collogpb.ExportLogsServiceRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requests[len(c.requests)-1]
}

func attributes(kvs []*commonpb.KeyValue) map[string]*commonpb.AnyValue {
	m := make(map[string]*commonpb.AnyValue, len(kvs))
	for _, kv := range kvs {
		m[kv.GetKey()] = kv.GetValue()
	}
	return m
}

// checkExchange emits a context record and checks it on the wire, then a batch the collector rejects in part.
func checkExchange(t *testing.T, e *Emitter, c *collector) {
	t.Helper()
	exportedBefore := eventsExported.WithLabelValues(dataEvent).GetValue()
	rejectedBefore := eventsDropped.WithLabelValues(dataEvent, dropExportRejected).GetValue()
	errorsBefore := exportErrors.GetValue()

	at := time.Unix(1800000000, 5)
	e.Emit(contextEvent, at, "ctx-1", "", attribute.KeyValue{Key: "eth.orbit.at", Value: e.Point(at)})
	require.NoError(t, e.Flush(context.Background()))

	req := c.last()
	require.Len(t, req.GetResourceLogs(), 1)
	resource := attributes(req.GetResourceLogs()[0].GetResource().GetAttributes())
	require.Equal(t, "node-1", resource[nodeIDAttribute].GetStringValue())
	require.Equal(t, DefaultServiceName, resource[serviceAttribute].GetStringValue())
	require.Equal(t, e.processID, resource[instanceIDAttribute].GetStringValue())
	scope := req.GetResourceLogs()[0].GetScopeLogs()[0]
	require.Equal(t, ScopeName, scope.GetScope().GetName())
	require.Len(t, scope.GetLogRecords(), 1)
	record := scope.GetLogRecords()[0]
	require.Equal(t, contextEvent, record.GetEventName())
	require.Equal(t, uint64(at.UnixNano()), record.GetTimeUnixNano())
	require.EqualValues(t, otellog.SeverityInfo, record.GetSeverityNumber())
	attrs := attributes(record.GetAttributes())
	require.Equal(t, SchemaVersion, attrs["eth.telemetry.schema_version"].GetStringValue())
	require.Equal(t, int64(0), attrs["eth.telemetry.event_seq"].GetIntValue())
	require.Equal(t, "ctx-1", attrs["eth.telemetry.context_id"].GetStringValue())
	require.Equal(t, "production", attrs["eth.telemetry.mode"].GetStringValue())
	point := attributes(attrs["eth.orbit.at"].GetKvlistValue().GetValues())
	require.Equal(t, e.processID, point["process_id"].GetStringValue())
	require.Equal(t, "1800000000000000005", point["unix_ns"].GetStringValue())

	c.setRejected(1)
	e.Emit(dataEvent, at, "ctx-1", "")
	e.Emit(dataEvent, at, "ctx-1", "")
	require.NoError(t, e.Flush(context.Background()))
	require.Equal(t, exportedBefore+1, eventsExported.WithLabelValues(dataEvent).GetValue())
	require.Equal(t, rejectedBefore+1, eventsDropped.WithLabelValues(dataEvent, dropExportRejected).GetValue())
	require.Equal(t, errorsBefore, exportErrors.GetValue())
}

func TestGRPCCollector(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	c := &collector{}
	collogpb.RegisterLogsServiceServer(server, c)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://"+listener.Addr().String())
	e, err := New(context.Background(), Config{Events: FamilyOrbit, flush: time.Hour})
	require.NoError(t, err)
	checkExchange(t, e, c)
	require.NoError(t, e.Shutdown(context.Background()))
}

func TestHTTPCollector(t *testing.T) {
	c := &collector{}
	malformed := false
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		var req collogpb.ExportLogsServiceRequest
		if err != nil || proto.Unmarshal(body, &req) != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp, _ := c.Export(r.Context(), &req)
		mu.Lock()
		defer mu.Unlock()
		if malformed {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("ok"))
			return
		}
		out, _ := proto.Marshal(resp)
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(out)
	}))
	t.Cleanup(server.Close)

	clearOTELEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", server.URL+"/v1/logs")
	e, err := New(context.Background(), Config{Events: FamilyOrbit, flush: time.Hour})
	require.NoError(t, err)
	checkExchange(t, e, c)

	// An answer that cannot be decoded is a failed call, whatever the status.
	mu.Lock()
	malformed = true
	mu.Unlock()
	failedBefore := eventsDropped.WithLabelValues(dataEvent, dropExportFailed).GetValue()
	errorsBefore := exportErrors.GetValue()
	e.Emit(dataEvent, time.Now(), "ctx-1", "")
	require.Error(t, e.Flush(context.Background()))
	require.Equal(t, failedBefore+1, eventsDropped.WithLabelValues(dataEvent, dropExportFailed).GetValue())
	require.Equal(t, errorsBefore+1, exportErrors.GetValue())
	require.NoError(t, e.Shutdown(context.Background()))
}
