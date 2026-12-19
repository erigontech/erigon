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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/ruletrace/ruletracetest"
	"github.com/erigontech/erigon/spec/traced"
)

// The report sits at the caller, not at unwindConditions itself: the rule is
// about what the unwind decides, and the predicate is reused by tests that
// decide nothing. The call is direct, so this speaks for the instrumentation,
// not for what a node run reaches.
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
