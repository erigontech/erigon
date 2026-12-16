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
	"github.com/erigontech/erigon/db/state/statecfg"
)

// The four log and trace indices are two namespaces: one map-reduce pass over
// traces builds each namespace's types together and a log query needs two of
// them at once. The namespace is where that grouping is said.
func TestTheNamespaceGroupsTheLogAndTraceIndices(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		token, ns, typ string
	}{
		{kv.FileLogAddressIdx, "logs", "addrs"},
		{kv.FileLogTopicsIdx, "logs", "topics"},
		{kv.FileTracesFromIdx, "traces", "from"},
		{kv.FileTracesToIdx, "traces", "to"},
	} {
		q := QualifyType(c.token)
		require.Equal(t, c.ns, q.Namespace, "namespace of %q", c.token)
		require.Equal(t, c.typ, q.Type, "type of %q", c.token)
	}
}

// Core is three namespaces, which the v2 manifest already writes down as its
// three sections. Membership of one is what makes a type non-optional, so the
// core/extension boundary needs no flag beside it.
func TestCoreIsThreeNamespaces(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ token, ns string }{
		{"accounts", NamespaceDomains},
		{"storage", NamespaceDomains},
		{"commitment", NamespaceDomains},
		{"accountsHistory", NamespaceDomains},
		{"headers", NamespaceBlocks},
		{"bodies", NamespaceBlocks},
		{"transactions", NamespaceBlocks},
		{statecfg.TransactionsToBlockIdx, NamespaceBlocks},
		{"beaconblocks", NamespaceConsensus},
	} {
		require.Equal(t, c.ns, QualifyType(c.token).Namespace, "namespace of %q", c.token)
		require.Equal(t, c.token, QualifyType(c.token).Type, "type of %q", c.token)
	}
}

// An optimization is derived from blocks and is not needed to follow the chain,
// so it is not part of the block structure and does not travel in core. Each is
// its own namespace, which is what makes it separately holdable.
func TestAnOptimizationIsItsOwnNamespaceAndNotPartOfBlocks(t *testing.T) {
	t.Parallel()
	for _, token := range []string{kv.FileLogAddressIdx, kv.FileTracesToIdx, "rcache"} {
		ns := QualifyType(token).Namespace
		require.NotEqual(t, NamespaceBlocks, ns, "%q must not travel in blocks", token)
		require.NotEqual(t, NamespaceDomains, ns, "%q must not travel in domains", token)
		require.NotEqual(t, NamespaceConsensus, ns, "%q must not travel in consensus", token)
	}
}

// A type this build does not recognise names a namespace of its own rather than
// joining a core one, so a new type is never silently admitted to core.
func TestAnUnrecognisedTypeIsItsOwnNamespace(t *testing.T) {
	t.Parallel()
	q := QualifyType("somethingnobodyregistered")
	require.Equal(t, "somethingnobodyregistered", q.Namespace)
	require.Equal(t, "somethingnobodyregistered", q.Type)
}

// The grouping has to hold at the decision too: withholding a namespace
// withholds every type in it, or the grouping is undone one file at a time.
func TestWithholdingANamespaceWithholdsEveryTypeInIt(t *testing.T) {
	t.Parallel()
	inv := NewInventory()
	d := DefaultDisposition()
	d.Advertise = NoHorizon
	inv.SetDisposition("logs", d)

	require.False(t, inv.Advertises("v1.0-logaddrs.0-1024.ef"))
	require.False(t, inv.Advertises("v1.0-logtopics.0-1024.ef"),
		"a type not named in the disposition is withheld with its namespace")
	require.True(t, inv.Advertises("v1.0-tracesfrom.0-1024.ef"),
		"withholding one namespace must not withhold another")
}

// A derived namespace says where it reads its data from, because that is what
// bounds how far it can be produced and what makes a holding of it rebuildable.
// Core state is derived too: re-executing blocks is how it is rebuilt.
func TestADerivedNamespaceDeclaresWhatItReadsFrom(t *testing.T) {
	t.Parallel()
	for ns, want := range map[string][]string{
		"logs":             {NamespaceBlocks, NamespaceDomains},
		"traces":           {NamespaceBlocks, NamespaceDomains},
		rcache:             {NamespaceBlocks, NamespaceDomains},
		NamespaceDomains:   {NamespaceBlocks},
		NamespaceBlocks:    nil,
		NamespaceConsensus: nil,
	} {
		require.Equal(t, want, SourcesOf(ns), "sources of %q", ns)
	}
}

// Producing a derived namespace needs its source held at the coordinate, so a
// produce depth beyond what is held of the source is not a policy to honour.
func TestADerivedNamespaceIsNotProducibleWithoutItsSource(t *testing.T) {
	t.Parallel()
	holdsBlocks := func(ns string) bool { return ns == NamespaceBlocks }
	holdsNothing := func(string) bool { return false }

	require.True(t, Producible("logs", holdsBlocks))
	require.False(t, Producible("logs", holdsNothing),
		"an index cannot be built from blocks the node does not hold")
	require.True(t, Producible(NamespaceBlocks, holdsNothing),
		"a source namespace reaches through to nothing")
}

// A cycle makes producibility a question with no answer, so it is refused where
// it is declared rather than discovered by a walk that does not return.
func TestASourceCycleIsRefused(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() {
		validatedSources(map[string][]string{"a": {"b"}, "b": {"a"}})
	}, "two namespaces reading each other")
	require.Panics(t, func() {
		validatedSources(map[string][]string{"a": {"a"}})
	}, "a namespace reading itself")
	require.NotPanics(t, func() {
		validatedSources(map[string][]string{"a": {"b"}, "c": {"b"}})
	}, "two namespaces sharing one source is not a cycle")
}

// Holding something other than what a namespace reads does not make it
// producible: the chain is followed, not guessed at.
func TestProducibilityFollowsTheChain(t *testing.T) {
	t.Parallel()
	holdsOnly := func(want string) func(string) bool {
		return func(ns string) bool { return ns == want }
	}
	require.False(t, Producible("logs", holdsOnly(NamespaceDomains)),
		"holding state does not let a node build log indices")
	require.True(t, Producible(NamespaceDomains, holdsOnly(NamespaceBlocks)),
		"state is rebuilt by re-executing blocks")
	require.False(t, Producible(NamespaceDomains, holdsOnly(NamespaceConsensus)))
}

// A namespace absent from the source declaration is taken for a source, which
// would leave an extension unbounded. An extension is an optimization, so it
// reads something: the obligation is enforced where it can be, not documented.
func TestAnExtensionNamespaceMustDeclareASource(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() {
		requireEveryExtensionDeclaresASource(
			map[string]Qualified{"newidx": {Namespace: "newidx", Type: "newidx"}},
			map[string][]string{},
		)
	}, "an extension with no source must be refused")
	require.NotPanics(t, func() {
		requireEveryExtensionDeclaresASource(
			map[string]Qualified{"newidx": {Namespace: "newidx", Type: "newidx"}},
			map[string][]string{"newidx": {NamespaceBlocks}},
		)
	})
}

// A producer may read more than one namespace, so what a namespace reads is a
// set rather than a single entry. Every member is required: holding some of
// what a producer reads does not let it run.
func TestANamespaceReadingTwoSourcesNeedsBoth(t *testing.T) {
	t.Parallel()
	graph := map[string][]string{"x": {"a", "b"}}
	holds := func(have ...string) func(string) bool {
		return func(ns string) bool { return slices.Contains(have, ns) }
	}

	require.True(t, producibleIn(graph, "x", holds("a", "b")))
	require.False(t, producibleIn(graph, "x", holds("a")),
		"a producer reading two namespaces cannot run on one of them")
	require.False(t, producibleIn(graph, "x", holds("b")),
		"which one is missing does not matter")
}

// A source reached by two paths is a diamond, not a cycle. A walk that records
// what it has seen and never unwinds refuses one, and a diamond is legal.
func TestASourceReachedByTwoPathsIsNotACycle(t *testing.T) {
	t.Parallel()
	require.NotPanics(t, func() {
		validatedSources(map[string][]string{
			"a": {"b", "c"},
			"b": {"d"},
			"c": {"d"},
		})
	}, "two paths to one source is a diamond")
}

// A cycle down one branch is still a cycle, and the branch it hides in must not
// decide whether it is found.
func TestACycleThroughABranchIsRefused(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() {
		validatedSources(map[string][]string{"a": {"b", "c"}, "c": {"a"}})
	}, "a cycle through the second branch")
	require.Panics(t, func() {
		validatedSources(map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"b"}})
	}, "a cycle below the namespace that reaches it")
}

// Execution produces receipts and never reads one back, and a node without them
// answers by re-deriving, so they are a cache for RPC rather than core. They are
// not rcache either: the two are configured independently, so one namespace
// holding both would make half of it unexpressible. What relates them is the
// producer that emits both, which groups by type and not by namespace.
func TestReceiptAndRcacheAreSeparateOptionalNamespaces(t *testing.T) {
	t.Parallel()
	require.Equal(t, "receipt", QualifyType("receipt").Namespace)
	require.Equal(t, rcache, QualifyType(rcache).Namespace)
	require.NotEqual(t, NamespaceDomains, QualifyType("receipt").Namespace,
		"a domain by layout is not core by layout")
	require.Equal(t, "receipt", QualifyType("receiptHistory").Namespace,
		"a history token follows the type it belongs to")
}

// Core is what execution cannot succeed without, which is testable rather than
// declared. A namespace needed only to answer queries is optional however badly
// a node without it serves them.
func TestCoreIsWhatExecutionNeeds(t *testing.T) {
	t.Parallel()
	for _, ns := range []string{NamespaceDomains, NamespaceBlocks, NamespaceConsensus} {
		require.True(t, Core(ns), "%q is required for execution", ns)
	}
	for _, ns := range []string{"receipt", rcache, "logs", "traces"} {
		require.False(t, Core(ns), "%q is a cache or an index, not an execution input", ns)
	}
	require.False(t, Core("somethingnobodyregistered"),
		"an unrecognised namespace is not core")
}

// Every type is made by something or is fetched. A type no producer emits and
// whose namespace is not a source cannot come to exist at all, which is a
// declaration fault rather than a runtime one.
func TestEveryTypeIsProducedOrFetched(t *testing.T) {
	t.Parallel()
	for token := range registry {
		ns := QualifyType(token).Namespace
		if len(SourcesOf(ns)) == 0 {
			continue // a source namespace is obtained, not produced
		}
		require.NotEmpty(t, ProducersOf(token),
			"%q is derived but nothing produces it", token)
	}
}

// A producer reading another namespace declares it; a producer working inside
// one atomic set - rebuilding a primary from that set's own history - reads
// nothing external and says so, because calling it a read would make the
// namespace read itself.
func TestAProducerWorkingInsideOneSetReadsNothingExternal(t *testing.T) {
	t.Parallel()
	byName := func(name string) Producer {
		for _, p := range producers {
			if p.Name == name {
				return p
			}
		}
		t.Fatalf("no producer named %q", name)
		return Producer{}
	}
	require.Empty(t, byName("history-asof").Reads,
		"regenerating from the set's own history reads no other namespace")
	require.Equal(t, OwnHistory, byName("history-asof").Own,
		"it does need its own history to cover the range")
	require.Equal(t, OwnNothing, byName("custom-trace").Own,
		"the backfill producer takes every input from elsewhere")
}

// One run emits several types, so asking for one of them is asking for all of
// them. The outputs are what lets the loop share a run without sharing a write.
func TestOneProducerEmitsSeveralTypes(t *testing.T) {
	t.Parallel()
	for _, token := range []string{receipt, rcache, kv.FileLogAddressIdx, kv.FileTracesToIdx} {
		found := false
		for _, p := range ProducersOf(token) {
			if p.Name == "custom-trace" {
				found = true
			}
		}
		require.True(t, found, "custom-trace emits %q", token)
	}
	require.NotContains(t, ProducerNames(NamespaceDomains), "custom-trace",
		"the backfill producer does not emit state")
}

// A producer naming a type nothing registers is a declaration that cannot be
// honoured, so it is refused where it is written.
func TestAProducerEmittingAnUnknownTypeIsRefused(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() {
		validateProducers([]Producer{{Name: "x", Emits: []string{"nosuchtype"}}}, registry)
	})
	require.NotPanics(t, func() {
		validateProducers([]Producer{{Name: "x", Emits: []string{receipt}}}, registry)
	})
}

// Rebuilding a primary from the set's own history needs history and nothing
// else, so every domain that keeps history can be rebuilt that way - an
// optional domain as much as a core one.
func TestEveryDomainIsRebuildableFromItsOwnHistory(t *testing.T) {
	t.Parallel()
	var asof Producer
	for _, p := range producers {
		if p.Name == "history-asof" {
			asof = p
		}
	}
	for d := range kv.DomainLen {
		require.Contains(t, asof.Emits, kv.Domain(d).String())
	}
}
