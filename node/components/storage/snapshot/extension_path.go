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

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
)

// The namespaces core travels in, which are the v2 manifest's own three
// sections. A type in one of these is not separately holdable: core is the
// unnarrowed grant, and these are what it is a grant over.
const (
	NamespaceDomains   = "domains"
	NamespaceBlocks    = "blocks"
	NamespaceConsensus = "consensus"
)

// spec:Lookup.Qualified
// spec:Lookup.the_namespace_names_the_document
//
// Qualified is a type token read as the two names it carries.
type Qualified struct {
	// Namespace is the group: the unit that travels in one document, is
	// granted by one capability segment and is held under one horizon.
	Namespace string
	// Type is the type within that namespace.
	Type string
}

// rcache and receipt are both receipt caches for RPC: domains by layout, and by
// what they are for optimizations, so each travels as its own namespace rather
// than in core. Execution writes them and never reads one back, and a node
// holding neither answers by re-deriving. They are configured independently, so
// they do not share a namespace; what relates them is one producer emitting
// both.
var (
	rcache  = kv.RCacheDomain.String()
	receipt = kv.ReceiptDomain.String()
)

// extensionNamespaces is where an extension's grouping is said. A token is a
// flat literal - nothing in it marks where "logaddrs" divides - so the division
// is declared, and only for the tokens that group. Keyed by the same constants
// the file names are built from, so a renamed token fails to compile rather
// than silently un-grouping.
//
// These are optimizations: derived by re-processing transactions and not needed
// to follow the chain, so they are not part of the block structure and do not
// travel in core.
var extensionNamespaces = map[string]Qualified{
	kv.FileLogAddressIdx: {Namespace: "logs", Type: "addrs"},
	kv.FileLogTopicsIdx:  {Namespace: "logs", Type: "topics"},
	kv.FileTracesFromIdx: {Namespace: "traces", Type: "from"},
	kv.FileTracesToIdx:   {Namespace: "traces", Type: "to"},
	rcache:               {Namespace: rcache, Type: rcache},
	receipt:              {Namespace: receipt, Type: receipt},
}

// coreNamespaces is what execution cannot succeed without. Core is not a layout:
// a domain can be a cache and an index can be an execution input, so membership
// is this set and not the shape of the file.
var coreNamespaces = map[string]struct{}{
	NamespaceDomains:   {},
	NamespaceBlocks:    {},
	NamespaceConsensus: {},
}

// spec:Lookup.Core
// spec:Lookup.a_core_namespace_fails_rather_than_narrowing
// spec:Lookup.only_an_optional_namespace_may_be_disabled
//
// Core reports whether execution needs this namespace. Everything else is
// optional, however badly a node without it answers queries.
func Core(ns string) bool {
	_, ok := coreNamespaces[ns]
	return ok
}

// Registration is what one type declares about itself. Type is set only where
// the token splits into two names; where the token is the type it is empty and
// the token answers for it.
type Registration struct {
	Namespace string
	Type      string
}

func (r Registration) qualify(token string) Qualified {
	if r.Type != "" {
		return Qualified(r)
	}
	return Qualified{Namespace: r.Namespace, Type: token}
}

// registry is every type this build knows, and the namespace it travels in.
// Built once from the extension declarations and the type registries, so a type
// travels in core because something registered it there and never because
// nothing else claimed it.
var registry = buildRegistry()

func buildRegistry() map[string]Registration {
	out := map[string]Registration{}
	for token, q := range extensionNamespaces {
		out[token] = Registration(q)
	}
	// A declared extension wins over the grouping a registry would otherwise
	// give it, which is how a domain by layout travels as its own namespace.
	// The guard is for two registries claiming one token by accident.
	declare := func(ns, token string) {
		if _, declared := extensionNamespaces[token]; declared {
			return
		}
		if prev, taken := out[token]; taken {
			if prev.Namespace != ns {
				panic("type " + token + " is registered in both " + prev.Namespace + " and " + ns)
			}
			return
		}
		out[token] = Registration{Namespace: ns}
	}
	declareTypes := func(ns string, types []snaptype.Type) {
		for _, t := range types {
			declare(ns, t.Name())
			for _, idx := range t.Indexes() {
				declare(ns, idx.Name)
			}
		}
	}
	declareTypes(NamespaceBlocks, snaptype2.BlockSnapshotTypes)
	declareTypes(NamespaceConsensus, snaptype.CaplinSnapshotTypes)
	declareTypes(NamespaceConsensus, snaptype.CaplinStateSnapshotTypes)
	for d := range kv.DomainLen {
		declare(NamespaceDomains, d.String())
	}
	return out
}

// spec:Lookup.types_of_one_namespace_share_a_document
//
// QualifyType reads a type token as its namespace and type. A token that groups
// with nothing names a namespace of one, so both names are always present and
// the ungrouped case is not a second kind of answer. A type this build does not
// recognise is its own namespace rather than a core one, so nothing joins core
// by not being listed.
func QualifyType(typ string) Qualified {
	if r, ok := registry[typ]; ok {
		return r.qualify(typ)
	}
	// A history or index token names the same type as the data it belongs to,
	// so it is normalised to that token - which must itself be registered.
	if base := string(domainFromTypeString(typ)); base != "" {
		if r, ok := registry[base]; ok {
			return r.qualify(typ)
		}
	}
	return Qualified{Namespace: typ, Type: typ}
}

// spec:Lookup.documentFor
//
// NamespaceForName is the namespace a snapshot file belongs to, which is what
// every decision about it is keyed by.
func NamespaceForName(name string) string {
	return QualifyType(TypeForName(name)).Namespace
}

// namespaceSources is where a namespace says what it reads. A namespace absent
// from it is a source: it reaches through to nothing, so nothing bounds how far
// it may be produced. A derived namespace must declare, because an undeclared
// dependency cannot be honoured.
// Re-execution reads the state history over the range as well as the blocks,
// so everything it yields reaches through the state too.
var namespaceSources = validatedSources(map[string][]string{
	NamespaceDomains: {NamespaceBlocks},
	"logs":           {NamespaceBlocks, NamespaceDomains},
	"traces":         {NamespaceBlocks, NamespaceDomains},
	rcache:           {NamespaceBlocks, NamespaceDomains},
	receipt:          {NamespaceBlocks, NamespaceDomains},
})

// spec:Lookup.reachesSource
// spec:Lookup.a_namespace_that_reads_itself_never_reaches_a_source
// spec:Lookup.a_cycle_of_two_never_reaches_a_source
//
// validatedSources refuses a declaration whose walks do not end. A cycle makes
// producibility a question with no answer and a walk that does not return, so
// it is refused here, where it is written, rather than guarded at every use.
//
// Because a namespace may read several, the walk branches: only what is on the
// current path is a cycle, so the mark is unwound on the way back out and a
// source reached by two paths stays legal.
func validatedSources(src map[string][]string) map[string][]string {
	onPath, done := map[string]bool{}, map[string]bool{}
	var walk func(string)
	walk = func(ns string) {
		if onPath[ns] {
			panic("namespace sources form a cycle through " + ns)
		}
		if done[ns] {
			return
		}
		onPath[ns] = true
		for _, src := range src[ns] {
			walk(src)
		}
		onPath[ns] = false
		done[ns] = true
	}
	for ns := range src {
		walk(ns)
	}
	return src
}

// spec:Lookup.Source
func init() {
	requireEveryExtensionDeclaresASource(extensionNamespaces, namespaceSources)
	requireCoreReadsCoreOnly(namespaceSources)
}

// spec:Lookup.releasing_a_source_strands_what_reads_it
//
// requireCoreReadsCoreOnly refuses a core namespace that reads an optional one.
// Core is never disabled, so the strand such a release would leave could not be
// honoured by turning the reader off.
func requireCoreReadsCoreOnly(src map[string][]string) {
	for ns, reads := range src {
		if !Core(ns) {
			continue
		}
		for _, read := range reads {
			if !Core(read) {
				panic("core namespace " + ns + " reads optional namespace " + read)
			}
		}
	}
}

// spec:Lookup.releasing_a_source_strands_what_reads_it
//
// WithReaders adds every namespace that reads one already in the set, and what
// reads those. A namespace whose source goes keeps files it can no longer
// rebuild, so releasing a source and releasing what reads it are one decision.
func WithReaders(ns []string) []string { return withReadersIn(namespaceSources, ns) }

func withReadersIn(src map[string][]string, ns []string) []string {
	if len(ns) == 0 {
		return nil
	}
	out := slices.Clone(ns)
	seen := make(map[string]bool, len(out))
	for _, n := range out {
		seen[n] = true
	}
	for i := 0; i < len(out); i++ {
		for reader, reads := range src {
			if !seen[reader] && slices.Contains(reads, out[i]) {
				seen[reader] = true
				out = append(out, reader)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// requireEveryExtensionDeclaresASource refuses an extension that says nothing
// about what it reads. A namespace absent from namespaceSources is taken for a
// source, so forgetting to declare would leave an extension unbounded rather
// than failing.
func requireEveryExtensionDeclaresASource(extensions map[string]Qualified, sources map[string][]string) {
	for _, q := range extensions {
		if len(sources[q.Namespace]) == 0 {
			panic("extension namespace " + q.Namespace + " declares no source")
		}
	}
}

// SourcesOf are the namespaces a derived namespace reads its data from, empty
// for a source.
func SourcesOf(ns string) []string { return namespaceSources[ns] }
