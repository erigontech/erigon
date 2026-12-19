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

	"github.com/erigontech/erigon/spec/traced"
)

// A rule on a hot path is exercised on every call, so reporting each occurrence
// would bury the set in its own repetitions. The observed set is what a run
// reaches, so a rule earns one report however often a node takes the decision.
func TestReporter_ARuleIsReportedOnceHoweverOftenItFires(t *testing.T) {
	type report struct{ rule, component string }
	var got []report

	previous := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	otel.SetTracerProvider(reporter(func(rule, component string) {
		got = append(got, report{rule, component})
	}))

	storage := forComponent("storage.Provider", []string{"*"}, nil)
	for range 3 {
		_, span := storage.Exercise(context.Background(), traced.Lookup_recourse)
		span.End()
	}
	_, span := storage.Exercise(context.Background(), traced.Lookup_Recourse)
	span.End()

	require.Equal(t, []report{
		{string(traced.Lookup_recourse), "storage.Provider"},
		{string(traced.Lookup_Recourse), "storage.Provider"},
	}, got)
}

// The component is part of the observation: the same rule reached through two
// components is two facts about what a run covers.
func TestReporter_TheSameRuleFromTwoComponentsIsTwoReports(t *testing.T) {
	var got []string

	previous := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	otel.SetTracerProvider(reporter(func(_, component string) {
		got = append(got, component)
	}))

	for _, name := range []string{"storage.Provider", "flow.Orchestrator", "storage.Provider"} {
		_, span := forComponent(name, []string{"*"}, nil).Exercise(context.Background(), traced.Lookup_recourse)
		span.End()
	}

	require.Equal(t, []string{"storage.Provider", "flow.Orchestrator"}, got)
}
