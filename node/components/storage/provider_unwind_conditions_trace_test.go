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

package storage

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/ruletrace/ruletracetest"
	"github.com/erigontech/erigon/spec/traced"
)

// The report sits at the caller, not at unwindConditions itself: the rule is
// about what the unwind decides, and the predicate is reused by tests that
// decide nothing.
func TestAskingTheUnwindConditionsReportsTheRangeRule(t *testing.T) {
	rec := ruletracetest.Record(t)

	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"storage"}))
	reportUnwindConditions(ctx)

	require.True(t, rec.Exercised(traced.Coordinates_presence_does_not_bound_a_range),
		"an unwind asking what the history covers exercises the range rule")
}

// A component the switch does not name reports nothing, so leaving the
// instrumentation in place costs an untraced node a map lookup and no spans.
func TestAskingTheUnwindConditionsReportsNothingWhenUntraced(t *testing.T) {
	rec := ruletracetest.Record(t)

	reportUnwindConditions(t.Context())

	require.Empty(t, rec.Seen())
}

// An admin RPC's context is the request's and carries no tracer, so an unwind
// entered that way reports nothing unless the component re-attaches its own -
// the entry being the one place that knows which component this is.
func TestAnUnwindEnteredFromOutsideTheComponentStillReports(t *testing.T) {
	rec := ruletracetest.Record(t)

	p := &Provider{spec: ruletrace.ForComponent("storage.Provider", []string{"storage"})}
	reportUnwindConditions(p.specCtx(context.Background()))

	require.True(t, rec.Exercised(traced.Coordinates_presence_does_not_bound_a_range),
		"an unwind reports under the component that runs it, not under its caller")
}

// A Provider built without a component - a tool or a test - has no tracer, and
// must not be made to look like one that reports.
func TestAProviderWithNoTracerReportsNothing(t *testing.T) {
	rec := ruletracetest.Record(t)

	p := &Provider{}
	reportUnwindConditions(p.specCtx(context.Background()))

	require.Empty(t, rec.Seen())
}

// The Provider names itself for the switch, so what a user types has to reach
// it. Moving the type to another package would change that token silently.
func TestTheProviderAnswersToThePackageTokenTheSwitchTakes(t *testing.T) {
	name := reflect.TypeFor[Provider]().String()

	require.True(t, ruletrace.ForComponent(name, []string{"storage"}).Enabled())
	require.False(t, ruletrace.ForComponent(name, []string{"downloader"}).Enabled())
}
