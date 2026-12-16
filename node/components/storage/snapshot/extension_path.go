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

// rcache is the receipt cache: a domain by layout, an optimization by what it
// is for, so it travels as its own namespace rather than in core.
var rcache = kv.RCacheDomain.String()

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
}

// coreNamespaces maps every registered core type, and the accessors built from
// it, to the namespace it travels in. Built from the registries rather than
// listed, so a type added to one is in core without a second place to update.
var coreNamespaces = func() map[string]string {
	out := map[string]string{}
	add := func(ns string, types []snaptype.Type) {
		for _, t := range types {
			out[t.Name()] = ns
			for _, idx := range t.Indexes() {
				out[idx.Name] = ns
			}
		}
	}
	add(NamespaceBlocks, snaptype2.BlockSnapshotTypes)
	add(NamespaceConsensus, snaptype.CaplinSnapshotTypes)
	add(NamespaceConsensus, snaptype.CaplinStateSnapshotTypes)
	return out
}()

// spec:Lookup.types_of_one_namespace_share_a_document
//
// QualifyType reads a type token as its namespace and type. A token that groups
// with nothing names a namespace of one, so both names are always present and
// the ungrouped case is not a second kind of answer. A type this build does not
// recognise is its own namespace rather than a core one, so nothing joins core
// by not being listed.
func QualifyType(typ string) Qualified {
	if q, ok := extensionNamespaces[typ]; ok {
		return q
	}
	if ns, ok := coreNamespaces[typ]; ok {
		return Qualified{Namespace: ns, Type: typ}
	}
	if domainFromTypeString(typ) != "" {
		return Qualified{Namespace: NamespaceDomains, Type: typ}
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
var namespaceSources = validatedSources(map[string][]string{
	NamespaceDomains: {NamespaceBlocks},
	"logs":           {NamespaceBlocks},
	"traces":         {NamespaceBlocks},
	rcache:           {NamespaceBlocks},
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

// spec:Lookup.producible
// spec:Lookup.a_derived_namespace_cannot_be_produced_past_its_source
// spec:Lookup.a_source_namespace_is_always_producible
//
// Producible reports whether this node could build a namespace's files, which
// it can only do where everything that namespace reads is available to it. A
// source namespace is not produced at all - it is obtained - so nothing bounds
// it.
func Producible(ns string, holds func(string) bool) bool {
	return producibleIn(namespaceSources, ns, holds)
}

// producibleIn is Producible against a given declaration. Every source is
// required, so this is a conjunction: holding some of what a producer reads
// does not let it run.
func producibleIn(src map[string][]string, ns string, holds func(string) bool) bool {
	for _, read := range src[ns] {
		if !availableFromIn(src, read, holds) {
			return false
		}
	}
	return true
}

// availableFromIn reports whether a namespace is there to read, either because
// it is held or because it could be rebuilt from what is. Terminates because
// validatedSources refuses a cycle.
func availableFromIn(src map[string][]string, ns string, holds func(string) bool) bool {
	if holds(ns) {
		return true
	}
	return len(src[ns]) > 0 && producibleIn(src, ns, holds)
}
