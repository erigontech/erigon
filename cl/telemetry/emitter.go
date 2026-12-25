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

// Package telemetry exports measurement events as OpenTelemetry log records, following the eth.telemetry 0.6
// contract (github.com/ethDreamer/pq-measurement-spec).
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/erigontech/erigon/common/log/v3"
)

const (
	SchemaVersion      = "eth.telemetry/0.6"
	ScopeName          = "github.com/erigontech/erigon/cl/telemetry"
	ScopeVersion       = "0.6.0"
	DefaultServiceName = "caplin-bn"

	modeProduction = "production"

	nodeIDAttribute     = "eth.node.id"
	instanceIDAttribute = "service.instance.id"
	serviceAttribute    = "service.name"

	queueSize     = 8192
	maxBatch      = 512
	flushInterval = time.Second
)

type Config struct {
	// Value of the telemetry events flag, for example "orbit,cl,cl-attestation".
	Events string
	// Replaces the OTLP exporter built from the environment.
	Exporter sdklog.Exporter
	// Zero for the default.
	flush time.Duration
}

type Emitter struct {
	provider  *sdklog.LoggerProvider
	logger    otellog.Logger
	proc      *processor
	seq       atomic.Int64
	processID string
	nodeID    string
	origin    time.Time
	families  []string
}

// New checks the OTEL environment and builds the exporter. An unreachable collector does not fail it.
func New(ctx context.Context, cfg Config) (*Emitter, error) {
	families, err := ParseFamilies(cfg.Events)
	if err != nil {
		return nil, err
	}
	env, err := resource.New(ctx, resource.WithFromEnv())
	if err != nil {
		return nil, fmt.Errorf("could not read the OpenTelemetry resource attributes: %w", err)
	}
	e := &Emitter{processID: uuid.NewString(), origin: time.Now(), families: families}
	nodeID, service := "", DefaultServiceName
	for _, kv := range env.Attributes() {
		switch string(kv.Key) {
		case nodeIDAttribute:
			nodeID = kv.Value.AsString()
		case serviceAttribute:
			if name := kv.Value.AsString(); name != "" {
				service = name
			}
		case instanceIDAttribute:
			log.Warn("[Telemetry] Ignoring the configured service.instance.id: events use a new one for every process start")
		}
	}
	if nodeID == "" {
		return nil, fmt.Errorf("OTEL_RESOURCE_ATTRIBUTES must set %s when telemetry events are enabled", nodeIDAttribute)
	}
	e.nodeID = nodeID
	res, err := resource.Merge(env, resource.NewSchemaless(
		attribute.String(instanceIDAttribute, e.processID),
		attribute.String(serviceAttribute, service),
	))
	if err != nil {
		return nil, fmt.Errorf("could not build the OpenTelemetry resource: %w", err)
	}
	exporter := cfg.Exporter
	if exporter == nil {
		if exporter, err = newExporter(ctx); err != nil {
			return nil, err
		}
	}
	registerEvents(families)
	if cfg.flush == 0 {
		cfg.flush = flushInterval
	}
	e.proc = newProcessor(exporter, cfg.flush)
	e.provider = sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(e.proc),
		// A truncated record would pass for a complete one, so no limit is taken from the environment.
		sdklog.WithAttributeValueLengthLimit(-1),
		sdklog.WithAttributeCountLimit(-1),
	)
	e.logger = e.provider.Logger(ScopeName, otellog.WithInstrumentationVersion(ScopeVersion))
	return e, nil
}

func newExporter(ctx context.Context) (sdklog.Exporter, error) {
	settings, err := readExporterSettings()
	if err != nil {
		return nil, err
	}
	if settings.protocol == protocolHTTP {
		// With its own client the exporter no longer applies the certificates and the timeout, so they are set here.
		transport := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
			TLSClientConfig:       settings.tls,
		}
		client := &http.Client{Transport: acknowledgingTransport{next: transport}, Timeout: settings.timeout}
		exporter, err := otlploghttp.New(ctx, otlploghttp.WithHTTPClient(client))
		if err != nil {
			return nil, fmt.Errorf("could not create the OTLP HTTP log exporter: %w", err)
		}
		return exporter, nil
	}
	options := []otlploggrpc.Option{otlploggrpc.WithDialOption(grpc.WithChainUnaryInterceptor(acknowledgeUnary))}
	if settings.tls != nil {
		options = append(options, otlploggrpc.WithTLSCredentials(credentials.NewTLS(settings.tls)))
	}
	exporter, err := otlploggrpc.New(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("could not create the OTLP gRPC log exporter: %w", err)
	}
	return exporter, nil
}

// Enabled is false for a nil emitter.
func (e *Emitter) Enabled(family string) bool {
	return e != nil && slices.Contains(e.families, family)
}

// Ref is a reference of the contract to a record of this process.
func (e *Emitter) Ref(id string) attribute.Value {
	return attribute.MapValue(attribute.String("process_id", e.processID), attribute.String("id", id))
}

// Point is a timing point of the contract; its monotonic part counts from the process origin.
func (e *Emitter) Point(t time.Time) attribute.Value {
	return attribute.MapValue(
		attribute.String("process_id", e.processID),
		attribute.String("unix_ns", strconv.FormatInt(t.UnixNano(), 10)),
		attribute.String("mono_ns", strconv.FormatInt(max(t.Sub(e.origin).Nanoseconds(), 0), 10)),
	)
}

// Emit never blocks: a full queue drops the event and counts it.
func (e *Emitter) Emit(event string, at time.Time, contextID, errorType string, attrs ...attribute.KeyValue) {
	var r otellog.Record
	r.SetEventName(event)
	// The exporter sends an empty body when none is set, which is neither absent nor a display string.
	r.SetBody(attribute.StringValue(event))
	r.SetTimestamp(at)
	r.SetSeverity(otellog.SeverityInfo)
	r.AddAttributes(
		attribute.String("eth.telemetry.schema_version", SchemaVersion),
		attribute.Int64("eth.telemetry.event_seq", e.seq.Add(1)-1),
		attribute.String("eth.telemetry.context_id", contextID),
		attribute.String("eth.telemetry.mode", modeProduction),
	)
	if errorType != "" {
		r.AddAttributes(attribute.String("error.type", errorType))
	}
	r.AddAttributes(attrs...)
	eventsGenerated.WithLabelValues(event).Inc()
	e.logger.Emit(context.Background(), r)
}

func (e *Emitter) Flush(ctx context.Context) error {
	return e.provider.ForceFlush(ctx)
}

func (e *Emitter) Shutdown(ctx context.Context) error {
	return e.provider.Shutdown(ctx)
}

// processor batches records itself: the SDK batch processor does not report what it drops by event name.
type processor struct {
	exporter sdklog.Exporter
	queue    chan sdklog.Record
	flush    chan chan error
	stop     chan struct{}
	done     chan struct{}
	interval time.Duration
	// Cancelled when a shutdown runs out of time; the timeout of one export is the exporter's own.
	ctx    context.Context
	cancel context.CancelFunc
	// Held shared by every admission and exclusively to close it, so no event slips in behind the last drain.
	admission sync.RWMutex
	closed    bool
}

func newProcessor(exporter sdklog.Exporter, interval time.Duration) *processor {
	ctx, cancel := context.WithCancel(context.Background())
	p := &processor{
		exporter: exporter,
		queue:    make(chan sdklog.Record, queueSize),
		flush:    make(chan chan error),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		ctx:      ctx,
		cancel:   cancel,
		interval: interval,
	}
	go p.run()
	return p
}

func (*processor) Enabled(context.Context, sdklog.EnabledParameters) bool {
	return true
}

func (p *processor) OnEmit(_ context.Context, r *sdklog.Record) error {
	p.admission.RLock()
	defer p.admission.RUnlock()
	if p.closed {
		eventsDropped.WithLabelValues(r.EventName(), dropShutdown).Inc()
		return nil
	}
	select {
	case p.queue <- r.Clone():
	default:
		eventsDropped.WithLabelValues(r.EventName(), dropQueueFull).Inc()
	}
	return nil
}

func (p *processor) run() {
	defer close(p.done)
	batch := make([]sdklog.Record, 0, maxBatch)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case r := <-p.queue:
			batch = append(batch, r)
			if len(batch) >= maxBatch {
				batch, _ = p.export(batch)
			}
		case <-ticker.C:
			batch, _ = p.export(batch)
		case ack := <-p.flush:
			var err error
			batch, err = p.drain(batch)
			ack <- err
		case <-p.stop:
			unsent, _ := p.drain(batch)
			for i := range unsent {
				abandon(unsent[i].EventName())
			}
			return
		}
	}
}

func (p *processor) drain(batch []sdklog.Record) ([]sdklog.Record, error) {
	var first error
	export := func() {
		var err error
		if batch, err = p.export(batch); first == nil {
			first = err
		}
	}
	for {
		select {
		case r := <-p.queue:
			batch = append(batch, r)
			if len(batch) >= maxBatch {
				export()
			}
		default:
			export()
			return batch, first
		}
	}
}

// export returns the records to send again: the context records of a failed call.
func (p *processor) export(batch []sdklog.Record) ([]sdklog.Record, error) {
	if len(batch) == 0 {
		return batch, nil
	}
	ack := new(acknowledgement)
	err := p.exporter.Export(context.WithValue(p.ctx, acknowledgementKey{}, ack), batch)
	// The response decides: the exporter returns an error for a request the collector answered in part.
	rejected, acknowledged := ack.rejectedOf(len(batch))
	if acknowledged || (err == nil && !ack.observed) {
		acknowledgedBatch(batch, rejected)
		return batch[:0], nil
	}
	if err == nil {
		err = errors.New("the collector answered with an acknowledgement that cannot be used")
	}
	exportErrors.Inc()
	log.Debug("[Telemetry] Could not export events", "events", len(batch), "err", err)
	kept := batch[:0]
	for i := range batch {
		// Every later event refers to its context record, so it stays until a collector takes it.
		if strings.HasSuffix(batch[i].EventName(), ".context") {
			kept = append(kept, batch[i])
			continue
		}
		abandon(batch[i].EventName())
	}
	return kept, err
}

func abandon(event string) {
	eventsDropped.WithLabelValues(event, dropExportFailed).Inc()
}

// acknowledgedBatch counts an answered request. A rejected record is not sent again: the collector answered for all.
func acknowledgedBatch(batch []sdklog.Record, rejected int) {
	if rejected == 0 {
		for i := range batch {
			eventsExported.WithLabelValues(batch[i].EventName()).Inc()
		}
		return
	}
	event := batch[0].EventName()
	for i := range batch {
		if batch[i].EventName() != event {
			event = unknownEvent
			break
		}
	}
	eventsExported.WithLabelValues(event).Add(float64(len(batch) - rejected))
	eventsDropped.WithLabelValues(event, dropExportRejected).Add(float64(rejected))
	log.Debug("[Telemetry] The collector rejected events", "events", len(batch), "rejected", rejected)
}

func (p *processor) ForceFlush(ctx context.Context) error {
	// Buffered so the export loop never waits on a caller that gave up.
	ack := make(chan error, 1)
	select {
	case p.flush <- ack:
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ack:
		if err != nil {
			return fmt.Errorf("telemetry events were not exported: %w", err)
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return p.exporter.ForceFlush(ctx)
}

func (p *processor) Shutdown(ctx context.Context) error {
	p.admission.Lock()
	first := !p.closed
	p.closed = true
	p.admission.Unlock()
	if first {
		close(p.stop)
	}
	select {
	case <-p.done:
		p.cancel()
		return p.exporter.Shutdown(ctx)
	case <-ctx.Done():
	}
	// A stalled collector must not hold the node; what is left in the export is counted as failed.
	p.cancel()
	select {
	case <-p.done:
	case <-time.After(time.Second):
	}
	_ = p.exporter.Shutdown(ctx)
	return fmt.Errorf("telemetry events were still being exported: %w", ctx.Err())
}
