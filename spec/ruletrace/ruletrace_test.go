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
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/erigontech/erigon/spec/traced"
)

type recordingProvider struct {
	embedded.TracerProvider
	started *[]string
}

func (p recordingProvider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return recordingTracer{started: p.started}
}

type recordingTracer struct {
	embedded.Tracer
	started *[]string
}

func (t recordingTracer) Start(ctx context.Context, name string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	*t.started = append(*t.started, name)
	return ctx, noop.Span{}
}

func TestEnabledForMatchesTheNameOrItsPackage(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enabledFor []string
		component  string
		want       bool
	}{
		{name: "no list traces nothing", enabledFor: nil, component: "storage.Provider", want: false},
		{name: "empty entries are not a wildcard", enabledFor: []string{"", " "}, component: "storage.Provider", want: false},
		{name: "star traces everything", enabledFor: []string{"*"}, component: "storage.Provider", want: true},
		{name: "full name", enabledFor: []string{"storage.Provider"}, component: "storage.Provider", want: true},
		{name: "package alone covers its components", enabledFor: []string{"storage"}, component: "storage.Provider", want: true},
		{name: "case and padding ignored", enabledFor: []string{" Storage.PROVIDER "}, component: "storage.Provider", want: true},
		{name: "another component is not matched", enabledFor: []string{"caplin"}, component: "storage.Provider", want: false},
		{name: "a package is not matched by a prefix of itself", enabledFor: []string{"stor"}, component: "storage.Provider", want: false},
		{name: "one entry of several", enabledFor: []string{"caplin", "storage"}, component: "storage.Provider", want: true},

		{name: "an exclusion takes a component out of the wildcard", enabledFor: []string{"*", "-storage.Provider"}, component: "storage.Provider", want: false},
		{name: "an exclusion by package takes its components out", enabledFor: []string{"*", "-storage"}, component: "storage.Provider", want: false},
		{name: "an exclusion of another component leaves this one in", enabledFor: []string{"*", "-caplin"}, component: "storage.Provider", want: true},
		{name: "an exclusion beats an inclusion whatever the order", enabledFor: []string{"-storage", "storage.Provider"}, component: "storage.Provider", want: false},
		{name: "an exclusion alone includes nothing", enabledFor: []string{"-caplin"}, component: "storage.Provider", want: false},
		{name: "a component may be kept while its package is excluded", enabledFor: []string{"-storage", "*"}, component: "caplin.Service", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, enabledFor(tc.enabledFor, tc.component))
		})
	}
}

func TestADisabledTracerLeavesTheContextAlone(t *testing.T) {
	tracer := ForComponent("storage.Provider", nil)
	require.False(t, tracer.Enabled())

	ctx := context.Background()
	got, span := tracer.Exercise(ctx, traced.Admission_Admitted)
	require.Equal(t, ctx, got)
	require.False(t, span.SpanContext().IsValid())
	span.End()
}

func TestExerciseNamesTheRule(t *testing.T) {
	var started []string
	tracer := forComponent("storage.Provider", []string{"storage"}, recordingProvider{started: &started})
	require.True(t, tracer.Enabled())

	_, span := tracer.Exercise(context.Background(), traced.Admission_Admitted)
	span.End()

	require.Equal(t, []string{string(traced.Admission_Admitted)}, started)
}

// Components are built before the process installs its provider, so the
// tracer must find the provider when it reports, not when it was built.
func TestAnEnabledTracerReportsToTheProviderInstalledLater(t *testing.T) {
	previous := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	tracer := ForComponent("storage.Provider", []string{"*"})
	require.True(t, tracer.Enabled())

	var started []string
	otel.SetTracerProvider(recordingProvider{started: &started})

	_, span := tracer.Exercise(context.Background(), traced.Admission_Admitted)
	span.End()

	require.Equal(t, []string{string(traced.Admission_Admitted)}, started)
}

func TestATracerKnowsItsComponent(t *testing.T) {
	require.Equal(t, "storage.Provider", ForComponent("storage.Provider", nil).Component())
	require.Empty(t, FromContext(context.Background()).Component())
}

func TestWithoutATracerTheContextReportsNothing(t *testing.T) {
	tracer := FromContext(context.Background())
	require.NotNil(t, tracer)
	require.False(t, tracer.Enabled())
}

func TestExerciseReportsThroughTheContextTracer(t *testing.T) {
	var started []string
	ctx := WithTracer(context.Background(), forComponent("storage.Provider", []string{"*"}, recordingProvider{started: &started}))

	_, span := Exercise(ctx, traced.Admission_Anchor)
	span.End()

	require.Equal(t, []string{string(traced.Admission_Anchor)}, started)
}

func TestANilTracerIsSafeToUse(t *testing.T) {
	var tracer *Tracer
	require.False(t, tracer.Enabled())
	ctx := context.Background()
	got, span := tracer.Exercise(ctx, traced.Admission_Admitted)
	require.Equal(t, ctx, got)
	span.End()
}
