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

package ruletrace

import (
	"context"
	"sync"

	"github.com/erigontech/erigon/common/log/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"
)

// ReportExercised installs the process tracer provider that reports the rules a
// run exercises. Without one the global provider is a no-op, so the spans
// Exercise opens are dropped and the switch names components but reports
// nothing.
//
// A rule earns one report per component however often the node takes the
// decision: the observation is the set a run reaches, and a rule on a hot path
// would otherwise bury that set in its own repetitions.
func ReportExercised(logger log.Logger) {
	otel.SetTracerProvider(reporter(func(rule, component string) {
		logger.Info("[spec] rule exercised", "rule", rule, "component", component)
	}))
}

func reporter(emit func(rule, component string)) trace.TracerProvider {
	return reportProvider{emit: emit, seen: &sync.Map{}}
}

type reportProvider struct {
	embedded.TracerProvider
	emit func(rule, component string)
	seen *sync.Map
}

func (p reportProvider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return reportTracer{provider: p}
}

type reportTracer struct {
	embedded.Tracer
	provider reportProvider
}

func (t reportTracer) Start(ctx context.Context, rule string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	component := ""
	cfg := trace.NewSpanStartConfig(opts...)
	for _, attr := range cfg.Attributes() {
		if attr.Key == componentAttr {
			component = attr.Value.AsString()
		}
	}
	if _, already := t.provider.seen.LoadOrStore(rule+"\x00"+component, struct{}{}); !already {
		t.provider.emit(rule, component)
	}
	return ctx, noop.Span{}
}
