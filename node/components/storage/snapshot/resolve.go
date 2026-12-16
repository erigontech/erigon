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

import "slices"

// Verb is what one step of a plan does.
type Verb int

const (
	// VerbFetch obtains a namespace from elsewhere.
	VerbFetch Verb = iota
	// VerbProduce runs a producer.
	VerbProduce
)

func (v Verb) String() string {
	if v == VerbFetch {
		return "fetch"
	}
	return "produce"
}

// Step is one action, in the order it must happen.
type Step struct {
	Verb      Verb
	Namespace string // what VerbFetch obtains
	Type      string // what VerbProduce makes
	Producer  string
}

// Conditions are what the node can answer about itself. Held reports residency
// and Obtainable reports whether a fetch would succeed: residency decides
// whether a fetch is needed, never whether the answer exists.
type Conditions struct {
	// Held reports whether a namespace is resident. Holding is a namespace
	// question because a namespace is held and offered whole.
	Held func(ns string) bool
	// Obtainable reports whether a namespace can be fetched.
	Obtainable func(ns string) bool
	// OwnHistory reports whether a type's own history covers what is wanted,
	// which is a precondition of the producers that work inside one set.
	OwnHistory func(typ string) bool
	// Offered says the result will be advertised or attested, which closes the
	// plan to producers that cover only part of what they emit.
	Offered bool
}

// Resolve answers how to bring a type about, as the ordered steps to take. An
// empty plan means there is nothing to do; not ok means no producer can run and
// nothing can be fetched, which is a fault and not a statement that the data
// does not exist.
func Resolve(typ string, c Conditions) ([]Step, bool) {
	return resolveType(typ, c, map[string]bool{})
}

func resolveType(typ string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	if c.Held(QualifyType(typ).Namespace) {
		return nil, true
	}
	return produceVia(ProducersOf(typ), typ, c, onPath)
}

// produceVia takes the first producer that can run, which is the disjunction
// over a type's producers.
//
// spec:Lookup.coverageAdmits
// spec:Lookup.a_partial_producer_is_refused_for_an_offered_range
// spec:Lookup.a_partial_producer_may_fill_what_is_only_read
// spec:Lookup.an_offered_range_needs_some_whole_producer
func produceVia(ps []Producer, typ string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	for _, p := range ps {
		if p.NeedsOwnHistory && !c.OwnHistory(typ) {
			continue
		}
		if c.Offered && !p.Whole {
			continue
		}
		steps, ok := resolveReads(p, c, onPath)
		if !ok {
			continue
		}
		return append(steps, Step{Verb: VerbProduce, Type: typ, Producer: p.Name}), true
	}
	return nil, false
}

// resolveReads brings about everything a producer reads, before it runs. Every
// read is required, so one that cannot be brought about fails the producer.
func resolveReads(p Producer, c Conditions, onPath map[string]bool) ([]Step, bool) {
	var steps []Step
	for _, read := range p.Reads {
		got, ok := resolveNamespace(read, c, onPath)
		if !ok {
			return nil, false
		}
		steps = append(steps, got...)
	}
	return steps, true
}

func resolveNamespace(ns string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	if c.Held(ns) {
		return nil, true
	}
	if c.Obtainable(ns) {
		return []Step{{Verb: VerbFetch, Namespace: ns}}, true
	}
	if onPath[ns] {
		return nil, false
	}
	onPath[ns] = true
	defer delete(onPath, ns)
	for _, typ := range typesOf(ns) {
		if steps, ok := produceVia(ProducersOf(typ), typ, c, onPath); ok {
			return steps, true
		}
	}
	return nil, false
}

// typesOf answers in a stable order, so that one set of conditions always
// resolves to the same plan.
func typesOf(ns string) []string {
	var out []string
	for token := range registry {
		if QualifyType(token).Namespace == ns {
			out = append(out, token)
		}
	}
	slices.Sort(out)
	return out
}
