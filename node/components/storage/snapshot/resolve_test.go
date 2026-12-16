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

package snapshot

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func holding(have ...string) Conditions {
	return Conditions{
		Held:       func(ns string) bool { return slices.Contains(have, ns) },
		Obtainable: func(string) bool { return false },
		OwnHistory: func(string) bool { return false },
	}
}

// A type already held is no work. Resolution answers what to do, so having
// nothing to do is an empty plan rather than a failure.
func TestResolvingAHeldTypeIsNoWork(t *testing.T) {
	t.Parallel()
	plan, ok := Resolve(rcache, holding(rcache))
	require.True(t, ok)
	require.Empty(t, plan)
}

// What a producer reads has to be there before it runs, so the fetch comes
// first. The order is the answer, which is why resolution returns a plan rather
// than whether it is possible.
func TestASourceIsFetchedBeforeWhatReadsItIsProduced(t *testing.T) {
	t.Parallel()
	c := holding()
	c.Obtainable = func(ns string) bool { return ns == NamespaceBlocks }

	plan, ok := Resolve(rcache, c)
	require.True(t, ok)
	require.Len(t, plan, 2)
	require.Equal(t, VerbFetch, plan[0].Verb)
	require.Equal(t, NamespaceBlocks, plan[0].Namespace)
	require.Equal(t, VerbProduce, plan[1].Verb)
	require.Equal(t, []string{rcache}, plan[1].Types)
}

// A source that is held needs no fetch: residency decides whether a fetch is
// needed, never whether the answer exists.
func TestAHeldSourceNeedsNoFetch(t *testing.T) {
	t.Parallel()
	plan, ok := Resolve(rcache, holding(NamespaceBlocks))
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, VerbProduce, plan[0].Verb)
}

// A producer that cannot run is not the end of the question: another producer of
// the same type may be able to. The disjunction is over producers.
func TestATypeWithTwoProducersFallsBackWhenTheFirstCannotRun(t *testing.T) {
	t.Parallel()
	accounts := "accounts"
	require.Greater(t, len(ProducersOf(accounts)), 1, "fixture needs two producers")

	// history-asof needs its own history and does not have it, so the plan has
	// to come from the producer that re-executes blocks instead.
	c := holding(NamespaceBlocks)
	plan, ok := Resolve(accounts, c)
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, "forward-execution", plan[0].Producer)

	// With its own history it runs, and reads nothing.
	c.OwnHistory = func(string) bool { return true }
	plan, ok = Resolve(accounts, holdingOwnHistory(c))
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, "history-asof", plan[0].Producer)
}

func holdingOwnHistory(c Conditions) Conditions {
	c.Held = func(string) bool { return false }
	c.Obtainable = func(string) bool { return false }
	return c
}

// A source neither held nor obtainable, and which nothing can produce, leaves
// the type unresolvable - which is a fault, never a report that the data does
// not exist.
func TestAnUnobtainableSourceMakesTheTypeUnresolvable(t *testing.T) {
	t.Parallel()
	_, ok := Resolve(rcache, holding())
	require.False(t, ok, "nothing held, nothing obtainable, no own history")
}

// Resolution follows the chain bottom-up: a source of a source is fetched before
// anything that reads it is produced.
func TestResolutionIsBottomUp(t *testing.T) {
	t.Parallel()
	c := holding()
	c.Obtainable = func(ns string) bool { return ns == NamespaceBlocks }

	plan, ok := Resolve("accounts", c)
	require.True(t, ok)
	require.Equal(t, VerbFetch, plan[0].Verb, "the source comes first")
	require.Equal(t, NamespaceBlocks, plan[0].Namespace)
	require.Equal(t, VerbProduce, plan[len(plan)-1].Verb)
}

// A producer covering only part of what it emits may fill a range the node only
// reads, and must not fill one the node then offers as whole: the data would
// look present and be quietly short, which is the same defect as reporting an
// unread catalogue as empty.
func TestAPartialProducerIsRefusedForAnOfferedRange(t *testing.T) {
	t.Parallel()
	partial := []Producer{{
		Name:  "partial",
		Reads: []string{NamespaceBlocks},
		Emits: []string{rcache},
	}}

	c := holding(NamespaceBlocks)
	plan, ok := produceVia(partial, rcache, c, map[string]bool{})
	require.True(t, ok, "a partial producer may fill what is only read")
	require.Equal(t, "partial", plan[0].Producer)

	c.Offered = true
	_, ok = produceVia(partial, rcache, c, map[string]bool{})
	require.False(t, ok, "and must not fill what is offered as whole")
}

// Re-executing a range yields every output of that pass, so several types
// wanting it are satisfied by one run and the cost is paid once.
func TestTypesSharingAProducerAreSatisfiedByOneRun(t *testing.T) {
	t.Parallel()
	plan, ok := ResolveAll([]string{receipt, rcache}, holding(NamespaceBlocks))
	require.True(t, ok)
	require.Len(t, plan, 1, "one run, not one per type")
	require.ElementsMatch(t, []string{receipt, rcache}, plan[0].Types)
}

// Coalescing the request is not coalescing the write: a run emits outputs for
// types that already hold the range, and those must not be rewritten.
func TestAnOutputAlreadyHeldIsNotWritten(t *testing.T) {
	t.Parallel()
	plan, ok := ResolveAll([]string{receipt, rcache}, holding(NamespaceBlocks, receipt))
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, []string{rcache}, plan[0].Types, "the held output stays as it is")
}

// What a shared producer reads is fetched once, for the same reason the run is
// shared.
func TestASharedSourceIsFetchedOnce(t *testing.T) {
	t.Parallel()
	c := holding()
	c.Obtainable = func(ns string) bool { return ns == NamespaceBlocks }

	plan, ok := ResolveAll([]string{receipt, rcache}, c)
	require.True(t, ok)
	require.Len(t, plan, 2)
	require.Equal(t, VerbFetch, plan[0].Verb)
	require.Equal(t, NamespaceBlocks, plan[0].Namespace)
	require.ElementsMatch(t, []string{receipt, rcache}, plan[1].Types)
}

// Types that need different producers need different runs: sharing is per
// producer, never per request.
func TestTypesWithDifferentProducersKeepSeparateRuns(t *testing.T) {
	t.Parallel()
	c := holding(NamespaceBlocks)
	c.OwnHistory = func(typ string) bool { return typ == "accounts" }

	plan, ok := ResolveAll([]string{"accounts", rcache}, c)
	require.True(t, ok)
	require.Len(t, plan, 2)
	require.Equal(t, "history-asof", plan[0].Producer)
	require.Equal(t, "forward-execution", plan[1].Producer)
}
