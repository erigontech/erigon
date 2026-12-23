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

// Package ruletracetest records which spec rules a run exercises, so a test can
// assert over the set rather than over one call.
//
// The recorder keeps span names and discards everything else: a rule's id is
// the whole of what rule coverage asks about, so no exporter, collector or SDK
// is involved.
//
// It records whoever took the decision, so a test that calls the claimed code
// directly reports the same set a node run would. Such a test speaks for the
// instrumentation; only a test that drives the component through its production
// entry point speaks for what a running node reaches.
package ruletracetest

import (
	"context"
	"slices"
	"sort"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/erigontech/erigon/spec/traced"
)

// Recorder collects the rules reported while it is installed.
type Recorder struct {
	mu    sync.Mutex
	seen  map[string]int
	order []string
}

// Record installs a recorder as the process tracer provider for the duration of
// the test and restores the previous one afterwards.
//
// The provider is process-wide, so a test using it must not run in parallel
// with another that installs one.
func Record(t *testing.T) *Recorder {
	t.Helper()
	r := &Recorder{seen: map[string]int{}}
	previous := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	otel.SetTracerProvider(provider{rec: r})
	return r
}

// Seen is every rule reported at least once, sorted.
func (r *Recorder) Seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.seen))
	for rule := range r.seen {
		out = append(out, rule)
	}
	sort.Strings(out)
	return out
}

// Exercised reports whether rule was reported at least once.
// Order is every exercise in the order it happened, repeats included. Where one
// rule's answer is the next one's input the sequence is the behaviour, and a
// tally cannot express it.
func (r *Recorder) Order() []traced.Rule {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]traced.Rule, 0, len(r.order))
	for _, rule := range r.order {
		out = append(out, traced.Rule(rule))
	}
	return out
}

// InOrder reports whether the named rules were exercised in this relative order.
// Rules it does not name may fire in between: a caller claims the order of what
// it names, not that nothing else ran.
func (r *Recorder) InOrder(rules ...traced.Rule) bool {
	remaining := r.Order()
	for _, want := range rules {
		at := slices.Index(remaining, want)
		if at < 0 {
			return false
		}
		remaining = remaining[at+1:]
	}
	return true
}

func (r *Recorder) Exercised(rule traced.Rule) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seen[string(rule)] > 0
}

// Missing is every rule in want that was not reported, so a gap is named
// rather than counted.
func (r *Recorder) Missing(want []traced.Rule) []traced.Rule {
	var out []traced.Rule
	for _, rule := range want {
		if !r.Exercised(rule) {
			out = append(out, rule)
		}
	}
	return out
}

func (r *Recorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen[name]++
	r.order = append(r.order, name)
}

type provider struct {
	embedded.TracerProvider
	rec *Recorder
}

func (p provider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return tracer{rec: p.rec}
}

type tracer struct {
	embedded.Tracer
	rec *Recorder
}

func (t tracer) Start(ctx context.Context, name string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.rec.record(name)
	return ctx, noop.Span{}
}
