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

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/ruletrace/ruletracetest"
	"github.com/erigontech/erigon/spec/traced"
)

// Pins the whole reporting path: a component tracer in the ctx, a report at the
// decision, and a recorder that answers for the set. The call is direct, so this
// speaks for the instrumentation, not for what a node run reaches.
func TestPersistNamespacesOffReportsTheRecourseItTakes(t *testing.T) {
	rec := ruletracetest.Record(t)
	p := &Provider{ChainDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir()))}

	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"storage"}))
	require.NoError(t, p.persistNamespacesOff(ctx, []string{"rcache"}))

	require.Empty(t, rec.Missing([]traced.Rule{traced.Lookup_Recourse, traced.Lookup_recourse}),
		"seen: %v", rec.Seen())
}

// A component the switch does not name reports nothing, so tracing stays off
// per component rather than per process.
func TestPersistNamespacesOffReportsNothingForAnExcludedComponent(t *testing.T) {
	rec := ruletracetest.Record(t)
	p := &Provider{ChainDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir()))}

	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"*", "-storage"}))
	require.NoError(t, p.persistNamespacesOff(ctx, []string{"rcache"}))

	require.Empty(t, rec.Seen())
}
