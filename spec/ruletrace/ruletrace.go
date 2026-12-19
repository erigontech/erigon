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

// Package ruletrace reports which spec rules a running node exercises. A rule
// is reported as an OpenTelemetry span named by its rule id, so the record a
// node produces is the same vocabulary spec/traced generates from the Lean
// spec and spec/trace measures test coverage against.
//
// A tracer belongs to one app component and is carried in that component's
// context, so tracing is turned on per component and a call site needs nothing
// but the ctx it already has.
package ruletrace

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/erigontech/erigon/spec/traced"
)

const scope = "github.com/erigontech/erigon/spec"

// ruleAttr and componentAttr name the two facts a report carries. A reader of
// the trace and the filter that selects it must agree on these keys.
const (
	ruleAttr      = attribute.Key("spec.rule")
	componentAttr = attribute.Key("spec.component")
)

// Tracer reports the rules one component exercises. A nil Tracer reports
// nothing, so a component that was never given one is still safe to call.
type Tracer struct {
	component string
	enabled   bool
	// provider is resolved when a rule is reported, not when the tracer is
	// built: components are constructed early in startup, so a tracer built
	// before the process installs its provider would otherwise report to the
	// no-op one for the rest of the run.
	provider trace.TracerProvider
}

var disabled = &Tracer{}

// ForComponent returns the tracer for component, reporting only if enabled
// names it. See enabledFor for what counts as naming it.
func ForComponent(component string, enabled []string) *Tracer {
	return forComponent(component, enabled, nil)
}

func forComponent(component string, enabled []string, provider trace.TracerProvider) *Tracer {
	return &Tracer{
		component: component,
		enabled:   enabledFor(enabled, component),
		provider:  provider,
	}
}

// enabledFor reports whether any entry names the component, by its full name
// or by the package it lives in. "*" names every component, and an entry
// prefixed with "-" excludes what it names.
//
// An exclusion wins wherever it appears, so "*,-storage" reads the same as
// "-storage,*": order would otherwise be a silent part of the configuration.
func enabledFor(enabled []string, component string) bool {
	component = strings.ToLower(component)
	pkg, _, _ := strings.Cut(component, ".")
	names := func(entry string) bool {
		switch entry {
		case "*", component, pkg:
			return true
		}
		return false
	}

	included := false
	for _, entry := range enabled {
		entry = strings.ToLower(strings.TrimSpace(entry))
		if excluded, isExclusion := strings.CutPrefix(entry, "-"); isExclusion {
			if names(strings.TrimSpace(excluded)) {
				return false
			}
			continue
		}
		if entry != "" && names(entry) {
			included = true
		}
	}
	return included
}

// Component names the component this tracer reports for.
func (t *Tracer) Component() string {
	if t == nil {
		return ""
	}
	return t.component
}

// Enabled reports whether this tracer reports anything.
func (t *Tracer) Enabled() bool {
	return t != nil && t.enabled
}

// Exercise starts a span for the work that carries rule. The caller ends the
// span; a disabled tracer returns its own ctx and a span that records nothing.
func (t *Tracer) Exercise(ctx context.Context, rule traced.Rule) (context.Context, trace.Span) {
	if !t.Enabled() {
		return ctx, noop.Span{}
	}
	provider := t.provider
	if provider == nil {
		provider = otel.GetTracerProvider()
	}
	return provider.Tracer(scope).Start(ctx, string(rule), trace.WithAttributes(
		ruleAttr.String(string(rule)),
		componentAttr.String(t.component),
	))
}

type tracerKey struct{}

// WithTracer carries t to every call reached through ctx.
func WithTracer(ctx context.Context, t *Tracer) context.Context {
	return context.WithValue(ctx, tracerKey{}, t)
}

// FromContext returns the tracer ctx carries, never nil.
func FromContext(ctx context.Context) *Tracer {
	if t, ok := ctx.Value(tracerKey{}).(*Tracer); ok && t != nil {
		return t
	}
	return disabled
}

// Exercise starts a span for rule on whichever tracer ctx carries.
func Exercise(ctx context.Context, rule traced.Rule) (context.Context, trace.Span) {
	return FromContext(ctx).Exercise(ctx, rule)
}
