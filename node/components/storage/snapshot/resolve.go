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

// Step is one action, in the order it must happen. One producer run makes
// several types, so a produce step names every type it is being run for - and
// only those, because an output already held is not rewritten.
type Step struct {
	Verb     Verb
	Read     Read     // what VerbFetch obtains, in the form it is needed in
	Types    []string // what VerbProduce makes
	Producer string
}

// StorageHalf says which half of storage answers a read. Storage is local plus
// archive, and the halves differ in what may be done with the answer: the
// archive carries names, so what one node holds another can verify, fetch and
// be offered, while the local half carries none and nobody else can supply it.
type StorageHalf int

const (
	// NotHeld means neither half answers.
	NotHeld StorageHalf = iota
	// LocalOnly means the database answers. Readable here, never fetchable and
	// never offerable, and gone from whatever range an unwind cuts.
	LocalOnly
	// Archived means a named file answers. Readable, verifiable and offerable.
	Archived
)

func (r StorageHalf) String() string {
	switch r {
	case LocalOnly:
		return "local"
	case Archived:
		return "archived"
	default:
		return "not held"
	}
}

// Conditions are what the node can answer about itself. Resident reports which
// half of storage holds a source and Obtainable reports whether a fetch would
// succeed: residency decides whether a fetch is needed, never whether the
// answer exists.
type Conditions struct {
	// Resident reports where a source is held in the form asked for. Holding is
	// a namespace question because a namespace is held and offered whole, but
	// the form is not: values and history are different constituents.
	Resident func(r Read) StorageHalf
	// Obtainable reports whether a source can be fetched in that form.
	Obtainable func(r Read) bool
	// AtFrontier says the range sits at the tip of what the node already holds,
	// which is the only place a producer that extends its own frontier can
	// reach.
	AtFrontier bool
	// Offered says the result will be advertised or attested, which closes the
	// plan to producers that cover only part of what they emit and to sources
	// held only in the local half.
	Offered bool
}

// satisfies answers whether a read is already met. An offered result must rest
// on the archive half throughout: an offer the node cannot honour from named,
// verifiable bytes is not an offer, and nobody else can supply the local half
// in its place.
func (c Conditions) satisfies(r Read) bool {
	switch c.Resident(r) {
	case Archived:
		return true
	case LocalOnly:
		return !c.Offered
	default:
		return false
	}
}

// Resolve answers how to bring a type about, as the ordered steps to take. An
// empty plan means there is nothing to do; not ok means no producer can run and
// nothing can be fetched, which is a fault and not a statement that the data
// does not exist.
func Resolve(typ string, c Conditions) ([]Step, bool) {
	return resolveType(typ, c, map[string]bool{})
}

// ResolveAll answers for several types at once. Types wanting the same producer
// share one run: re-executing a range yields every output of that pass, so a
// loop that ran it per type would pay for the same result several times.
func ResolveAll(types []string, c Conditions) ([]Step, bool) {
	var steps []Step
	for _, typ := range types {
		got, ok := Resolve(typ, c)
		if !ok {
			return nil, false
		}
		steps = append(steps, got...)
	}
	return shareRuns(steps), true
}

// shareRuns merges the steps that do the same work, keeping each the first time
// it is asked for: a producer is already ordered after everything it reads, so
// merging a later ask into the earlier one cannot move work above its sources.
func shareRuns(steps []Step) []Step {
	out := make([]Step, 0, len(steps))
	at := map[string]int{}
	for _, step := range steps {
		key := step.Verb.String() + " " + step.Read.String() + step.Producer
		i, seen := at[key]
		if !seen {
			at[key] = len(out)
			out = append(out, step)
			continue
		}
		for _, typ := range step.Types {
			if !slices.Contains(out[i].Types, typ) {
				out[i].Types = append(out[i].Types, typ)
			}
		}
	}
	return out
}

func resolveType(typ string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	if c.satisfies(Read{Namespace: QualifyType(typ).Namespace}) {
		return nil, true
	}
	return produceVia(ProducersOf(typ), typ, c, onPath)
}

// produceVia takes the cheapest producer that can run, which is the disjunction
// over a type's producers. Cheapest and not first: a producer whose reads are
// already held asks for nothing, and that is the whole of what holding buys, so
// ranking by what has to be brought about is what keeps a local answer
// preferred without making locality a condition of running at all.
func produceVia(ps []Producer, typ string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	var best []Step
	var bestCost acquisitionCost
	for _, p := range ps {
		if !canBeAimedAtTheRange(p, c) {
			continue
		}
		if c.Offered && !p.Whole {
			continue
		}
		steps, ok := resolveReads(p, typ, c, onPath)
		if !ok {
			continue
		}
		cost := costOf(steps)
		if best != nil && !cost.cheaperThan(bestCost) {
			continue
		}
		plan := make([]Step, 0, len(steps)+1)
		plan = append(plan, steps...)
		plan = append(plan, Step{Verb: VerbProduce, Types: []string{typ}, Producer: p.Name})
		best, bestCost = plan, cost
		if cost == (acquisitionCost{}) {
			break
		}
	}
	return best, best != nil
}

// acquisitionCost is what a producer's reads take to bring about, counted by
// kind rather than summed: running a map over a range costs more than obtaining
// what it would have emitted, so no number of fetches outweighs one production.
type acquisitionCost struct {
	produces int
	fetches  int
}

func costOf(steps []Step) acquisitionCost {
	var cost acquisitionCost
	for _, s := range steps {
		if s.Verb == VerbProduce {
			cost.produces++
			continue
		}
		cost.fetches++
	}
	return cost
}

func (a acquisitionCost) cheaperThan(b acquisitionCost) bool {
	if a.produces != b.produces {
		return a.produces < b.produces
	}
	return a.fetches < b.fetches
}

// canBeAimedAtTheRange answers whether a producer can be pointed at the range at
// all. Only its own position decides that: everything a producer needs from
// elsewhere is a read, and a read is answered by acquiring it.
func canBeAimedAtTheRange(p Producer, c Conditions) bool {
	return p.Own != OwnFrontier || c.AtFrontier
}

// resolveReads brings about everything a producer reads, before it runs. Every
// read is required, so one that cannot be brought about fails the producer. The
// coordinate is not a parameter: a Conditions value is the conditions at one
// range, so asking whether a read is met is asking whether its source covers
// that range.
func resolveReads(p Producer, typ string, c Conditions, onPath map[string]bool) ([]Step, bool) {
	var steps []Step
	for _, read := range readsOf(p, typ) {
		got, ok := resolveRead(read, c, onPath)
		if !ok {
			return nil, false
		}
		steps = append(steps, got...)
	}
	return steps, true
}

// readsOf is every source a producer needs when run for one type, which is its
// declared reads plus - where it rebuilds from its own history - that type's
// history.
func readsOf(p Producer, typ string) []Read {
	if !p.ReadsOwnHistory {
		return p.Reads
	}
	own := Read{Namespace: QualifyType(typ).Namespace, History: true, Type: typ}
	return append(append(make([]Read, 0, len(p.Reads)+1), own), p.Reads...)
}

func resolveRead(r Read, c Conditions, onPath map[string]bool) ([]Step, bool) {
	if c.satisfies(r) {
		return nil, true
	}
	if c.Obtainable(r) {
		return []Step{{Verb: VerbFetch, Read: r}}, true
	}
	if onPath[r.String()] {
		return nil, false
	}
	onPath[r.String()] = true
	defer delete(onPath, r.String())
	// A namespace is held and offered whole, so producing one means producing
	// every type in it: one type short is not a narrower answer to the read, it
	// is an unsound one.
	var steps []Step
	for _, typ := range typesOf(r.Namespace) {
		got, ok := produceVia(ProducersOf(typ), typ, c, onPath)
		if !ok {
			return nil, false
		}
		steps = append(steps, got...)
	}
	return steps, true
}

// typesOf answers in a stable order, so that one set of conditions always
// resolves to the same plan.
// InPlace reports whether a plan runs on what the node already has open: one
// run, by a producer that can be aimed at where the file sits. A read costs a
// step only where it is not already satisfied, so the plan's own length settles
// what had to be brought about, leaving position — the one requirement no
// acquisition can supply — as the only thing left to ask.
func InPlace(plan []Step) bool {
	if len(plan) != 1 || plan[0].Verb != VerbProduce {
		return false
	}
	for _, p := range producers {
		if p.Name == plan[0].Producer {
			return p.Own != OwnFrontier
		}
	}
	return false
}

// TypesOfNamespace answers which types a namespace carries, in a stable order.
// A namespace is held and offered whole, so acting on one means acting on every
// type in it.
func TypesOfNamespace(ns string) []string { return typesOf(ns) }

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
