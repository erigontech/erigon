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
