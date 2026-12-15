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
	for ns, want := range map[string]string{
		"logs":             NamespaceBlocks,
		"traces":           NamespaceBlocks,
		rcache:             NamespaceBlocks,
		NamespaceDomains:   NamespaceBlocks,
		NamespaceBlocks:    "",
		NamespaceConsensus: "",
	} {
		require.Equal(t, want, SourceOf(ns), "source of %q", ns)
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
		validatedSources(map[string]string{"a": "b", "b": "a"})
	}, "two namespaces reading each other")
	require.Panics(t, func() {
		validatedSources(map[string]string{"a": "a"})
	}, "a namespace reading itself")
	require.NotPanics(t, func() {
		validatedSources(map[string]string{"a": "b", "c": "b"})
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
			map[string]string{},
		)
	}, "an extension with no source must be refused")
	require.NotPanics(t, func() {
		requireEveryExtensionDeclaresASource(
			map[string]Qualified{"newidx": {Namespace: "newidx", Type: "newidx"}},
			map[string]string{"newidx": NamespaceBlocks},
		)
	})
}
