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

package ruletracetest_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/ruletrace/ruletracetest"
	"github.com/erigontech/erigon/spec/traced"
)

const (
	first  = traced.Lookup_acquire
	second = traced.Lookup_acquired
)

// A set says which rules ran, never in which order. Where one rule's answer is
// the next one's input, the order is the behaviour, so the recorder has to carry
// the sequence as well as the tally.
func TestTheRecorderCarriesTheOrderRulesWereExercised(t *testing.T) {
	rec := ruletracetest.Record(t)
	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"storage"}))

	ruletrace.Exercise(ctx, second)
	ruletrace.Exercise(ctx, first)

	require.Equal(t, []traced.Rule{second, first}, rec.Order())
}

// A repeat is part of the sequence: a rule reported twice ran twice, which is
// what tells a loop from a single pass.
func TestTheOrderKeepsRepeats(t *testing.T) {
	rec := ruletracetest.Record(t)
	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"storage"}))

	ruletrace.Exercise(ctx, first)
	ruletrace.Exercise(ctx, second)
	ruletrace.Exercise(ctx, first)

	require.Equal(t, []traced.Rule{first, second, first}, rec.Order())
}

// A caller asserts the order of the rules it names. Others firing in between are
// another concern's business, so they must not break the claim.
func TestInOrderIgnoresRulesItDoesNotName(t *testing.T) {
	rec := ruletracetest.Record(t)
	ctx := ruletrace.WithTracer(t.Context(), ruletrace.ForComponent("storage.Provider", []string{"storage"}))

	ruletrace.Exercise(ctx, first)
	ruletrace.Exercise(ctx, traced.Lookup_cheaper)
	ruletrace.Exercise(ctx, second)

	require.True(t, rec.InOrder(first, second))
	require.False(t, rec.InOrder(second, first), "the reverse order is not the same claim")
}
