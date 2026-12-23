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

	"github.com/erigontech/erigon/db/kv"
)

// holding is a node holding these namespaces in both forms, as named files.
func holding(have ...string) Conditions {
	return residing(func(r Read) StorageHalf {
		if slices.Contains(have, r.Namespace) {
			return Archived
		}
		return NotHeld
	})
}

func residing(where func(Read) StorageHalf) Conditions {
	return Conditions{
		Resident:   where,
		Obtainable: func(Read) bool { return false },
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
	c.Obtainable = func(r Read) bool { return r.Type == "" }

	plan, ok := Resolve(rcache, c)
	require.True(t, ok)
	require.Len(t, plan, 3)
	require.Equal(t, VerbFetch, plan[0].Verb)
	require.Equal(t, Read{Namespace: NamespaceBlocks}, plan[0].Read)
	require.Equal(t, VerbFetch, plan[1].Verb)
	require.Equal(t, Read{Namespace: NamespaceDomains, History: true}, plan[1].Read)
	require.Equal(t, VerbProduce, plan[2].Verb)
	require.Equal(t, []string{rcache}, plan[2].Types)
}

// A source that is held needs no fetch: residency decides whether a fetch is
// needed, never whether the answer exists.
func TestAHeldSourceNeedsNoFetch(t *testing.T) {
	t.Parallel()
	plan, ok := Resolve(rcache, holding(NamespaceBlocks, NamespaceDomains))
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
	// to come from the producer that extends the frontier instead.
	c := holding(NamespaceBlocks)
	c.AtFrontier = true
	plan, ok := Resolve(accounts, c)
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, "forward-execution", plan[0].Producer)

	// With that history held it runs, and the plan is the one run.
	plan, ok = Resolve(accounts, holdingOwnHistory())
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, "history-asof", plan[0].Producer)
}

func holdingOwnHistory() Conditions {
	c := holding()
	c.Resident = func(r Read) StorageHalf {
		if r.Namespace == NamespaceDomains && r.History {
			return Archived
		}
		return NotHeld
	}
	return c
}

// A producer's own history is a dependency like any other, so an offer answers
// it. Holding it locally only means the fetch is already done, which is what
// makes history-on-demand reachable at a range the node has pruned.
func TestTheOwnHistoryDependencyIsSatisfiedByAnOffer(t *testing.T) {
	t.Parallel()
	accounts := "accounts"
	history := Read{Namespace: QualifyType(accounts).Namespace, History: true, Type: accounts}

	c := holding()
	c.Obtainable = func(r Read) bool { return r == history }

	plan, ok := Resolve(accounts, c)
	require.True(t, ok, "an offered history must let the rebuild run")
	require.Len(t, plan, 2)
	require.Equal(t, VerbFetch, plan[0].Verb)
	require.Equal(t, history, plan[0].Read)
	require.Equal(t, "history-asof", plan[1].Producer)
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
	c.Obtainable = func(r Read) bool { return r.Namespace == NamespaceBlocks }
	c.AtFrontier = true

	plan, ok := Resolve("accounts", c)
	require.True(t, ok)
	require.Equal(t, VerbFetch, plan[0].Verb, "the source comes first")
	require.Equal(t, Read{Namespace: NamespaceBlocks}, plan[0].Read)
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
		Reads: []Read{{Namespace: NamespaceBlocks}},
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
	plan, ok := ResolveAll([]string{receipt, rcache}, holding(NamespaceBlocks, NamespaceDomains))
	require.True(t, ok)
	require.Len(t, plan, 1, "one run, not one per type")
	require.ElementsMatch(t, []string{receipt, rcache}, plan[0].Types)
}

// Coalescing the request is not coalescing the write: a run emits outputs for
// types that already hold the range, and those must not be rewritten.
func TestAnOutputAlreadyHeldIsNotWritten(t *testing.T) {
	t.Parallel()
	plan, ok := ResolveAll([]string{receipt, rcache}, holding(NamespaceBlocks, NamespaceDomains, receipt))
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, []string{rcache}, plan[0].Types, "the held output stays as it is")
}

// What a shared producer reads is fetched once, for the same reason the run is
// shared.
func TestASharedSourceIsFetchedOnce(t *testing.T) {
	t.Parallel()
	c := holding(NamespaceDomains)
	c.Obtainable = func(r Read) bool { return r.Namespace == NamespaceBlocks }

	plan, ok := ResolveAll([]string{receipt, rcache}, c)
	require.True(t, ok)
	require.Len(t, plan, 2)
	require.Equal(t, VerbFetch, plan[0].Verb)
	require.Equal(t, Read{Namespace: NamespaceBlocks}, plan[0].Read)
	require.ElementsMatch(t, []string{receipt, rcache}, plan[1].Types)
}

// Types that need different producers need different runs: sharing is per
// producer, never per request.
func TestTypesWithDifferentProducersKeepSeparateRuns(t *testing.T) {
	t.Parallel()
	// Accounts has its own history and rebuilds from it; rcache does not, so it
	// has to come from the producer that reads the blocks and the state history.
	c := holding()
	c.Resident = func(r Read) StorageHalf {
		switch {
		case r.Type == "accounts" && r.History:
			return Archived
		case r.Type != "":
			return NotHeld
		case r.Namespace == NamespaceBlocks, r.Namespace == NamespaceDomains && r.History:
			return Archived
		}
		return NotHeld
	}

	plan, ok := ResolveAll([]string{"accounts", rcache}, c)
	require.True(t, ok)
	require.Len(t, plan, 2)
	require.Equal(t, "history-asof", plan[0].Producer)
	require.Equal(t, "custom-trace", plan[1].Producer)
}

// Re-executing a past range runs every transaction against the state as of its
// own position, so the producer reads the state history and not only the
// blocks. A node holding every block and every current value still cannot run
// it over a range whose history it does not hold.
func TestReExecutionReadsTheStateHistoryNotOnlyTheBlocks(t *testing.T) {
	t.Parallel()
	backfill := producerNamed(t, "custom-trace")
	require.Contains(t, backfill.Reads, Read{Namespace: NamespaceBlocks})
	require.Contains(t, backfill.Reads, Read{Namespace: NamespaceDomains, History: true})

	c := holdingReads(Read{Namespace: NamespaceBlocks}, Read{Namespace: NamespaceDomains})
	_, ok := produceVia([]Producer{backfill}, rcache, c, map[string]bool{})
	require.False(t, ok, "holding the values is not holding the history")

	c = holdingReads(Read{Namespace: NamespaceBlocks}, Read{Namespace: NamespaceDomains, History: true})
	_, ok = produceVia([]Producer{backfill}, rcache, c, map[string]bool{})
	require.True(t, ok)
}

// A producer that extends its own frontier has no way to stand at the bottom of
// a hole, because standing there means restoring the state the hole is. So it
// is not an answer for an invalidated range below the tip, however many types
// it emits.
func TestAForwardProducerCannotFillAHoleBelowTheTip(t *testing.T) {
	t.Parallel()
	forward := producerNamed(t, "forward-execution")
	require.Equal(t, OwnFrontier, forward.Own)

	c := holdingReads(Read{Namespace: NamespaceBlocks})
	_, ok := produceVia([]Producer{forward}, rcache, c, map[string]bool{})
	require.False(t, ok, "the range is below the tip")

	c.AtFrontier = true
	_, ok = produceVia([]Producer{forward}, rcache, c, map[string]bool{})
	require.True(t, ok, "and reachable at the frontier")
}

func producerNamed(t *testing.T, name string) Producer {
	t.Helper()
	for _, p := range producers {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no producer named %q", name)
	return Producer{}
}

func holdingReads(have ...Read) Conditions {
	return residing(func(r Read) StorageHalf {
		if slices.Contains(have, r) {
			return Archived
		}
		return NotHeld
	})
}

// Storage is local plus archive, and only the archive half carries names. A
// result the node will advertise has to rest on named, verifiable bytes the
// whole way down: a source held only in the local database cannot be supplied
// by anyone else, so an offer built on it is one the node cannot honour.
func TestAnOfferedResultMayNotRestOnLocalData(t *testing.T) {
	t.Parallel()
	localHistory := func(r Read) StorageHalf {
		switch {
		case r.Namespace == NamespaceBlocks:
			return Archived
		case r.Namespace == NamespaceDomains && r.History:
			return LocalOnly
		default:
			return NotHeld
		}
	}

	c := residing(localHistory)
	plan, ok := Resolve(rcache, c)
	require.True(t, ok, "the node may read its own database to produce for itself")
	require.Len(t, plan, 1)

	c.Offered = true
	_, ok = Resolve(rcache, c)
	require.False(t, ok, "but it may not offer what rests on bytes nobody can verify")
}

// The local half is readable, so a plan that stays on this node is free to use
// it. Refusing it would make the node unable to produce from its own database.
func TestAPlanThatIsNotOfferedReadsEitherHalf(t *testing.T) {
	t.Parallel()
	for _, where := range []StorageHalf{LocalOnly, Archived} {
		c := residing(func(Read) StorageHalf { return where })
		plan, ok := Resolve(rcache, c)
		require.True(t, ok, where.String())
		require.Empty(t, plan, "already held in "+where.String())
	}
}

// The commitment recompute walks accounts, storage and code history to build its
// touch set, so a node holding none of it has no source for commitment. A
// producer that declares no reads claims it can run on nothing, and resolution
// then plans a run that cannot happen.
func TestCommitmentHasNoSourceWithoutTheHistoryItWalks(t *testing.T) {
	t.Parallel()
	plan, ok := Resolve(kv.CommitmentDomain.String(), holding())
	require.False(t, ok, "commitment resolved to %v with nothing held", plan)
}

// A read the node already satisfies costs no step, so whether a plan is one run
// does not depend on how many reads its producer declares. Only a requirement on
// the producer's own position is a precondition, and a producer that can be
// aimed at a range has none.
func TestOneRunIsInPlaceEvenWhereItsProducerDeclaresReads(t *testing.T) {
	t.Parallel()
	backfill := producerNamed(t, "custom-trace")
	require.NotEmpty(t, backfill.Reads, "fixture needs a producer that declares reads")
	require.NotEqual(t, OwnFrontier, backfill.Own, "fixture needs a producer with no position requirement")

	plan, ok := Resolve(rcache, holding(NamespaceBlocks, NamespaceDomains))
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, backfill.Name, plan[0].Producer)

	require.True(t, InPlace(plan))
}

// The frontier producer is the one with a position requirement: it reaches only
// the range above where it already stands, so running it is a refill, never a
// regen of the file where it sits.
func TestTheFrontierProducerIsNeverInPlace(t *testing.T) {
	t.Parallel()
	require.Equal(t, OwnFrontier, producerNamed(t, "forward-execution").Own)

	c := holding(NamespaceBlocks)
	c.AtFrontier = true
	plan, ok := Resolve("accounts", c)
	require.True(t, ok)
	require.Len(t, plan, 1)
	require.Equal(t, "forward-execution", plan[0].Producer)

	require.False(t, InPlace(plan))
}

// A plan that still has something to bring about is not one run, whoever its
// producer is: the fetch is a step and the length says so.
func TestAPlanWithAFetchIsNotInPlace(t *testing.T) {
	t.Parallel()
	c := holding()
	c.Obtainable = func(r Read) bool { return r.Type == "" }

	plan, ok := Resolve(rcache, c)
	require.True(t, ok)
	require.Greater(t, len(plan), 1)

	require.False(t, InPlace(plan))
}
