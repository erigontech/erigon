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
)

// Read names a source and the form it is needed in. A map that runs as of a
// past point reads the history; a map that runs on the state as it stands reads
// the values. Holding one is not holding the other.
type Read struct {
	Namespace string
	History   bool
	// Type narrows the read to one of the namespace's types. Empty asks for the
	// namespace whole, which is how it is held and offered; a named type is the
	// finer question a producer rebuilding from its own history asks, and the
	// two are not the same read even where they spell the same namespace.
	Type string
}

func (r Read) String() string {
	source := r.Namespace
	if r.Type != "" {
		source += "/" + r.Type
	}
	if r.History {
		return source + " history"
	}
	return source
}

// OwnRead is what a producer requires of the set it emits.
type OwnRead int

const (
	// OwnNothing takes its inputs from elsewhere and can be aimed anywhere its
	// sources reach.
	OwnNothing OwnRead = iota
	// OwnFrontier extends the set forward from where it already stands, so it
	// reaches only the range above that point: it has no way to stand at the
	// bottom of a hole, because standing there means restoring the state the
	// hole is.
	OwnFrontier
)

// Producer is one way a type's sets can be made. A type may have several, and
// they differ in what they read and what they cost, not only in how they run.
type Producer struct {
	Name string

	// Reads are the sources this producer needs, all of them, each in the form
	// it is needed in. A set's own history is one of them: holding it is the
	// case where bringing it about takes no step, which is a cost and not a
	// different question, so stating it as a precondition would refuse the
	// ranges an offer answers.
	Reads []Read

	// Own is what a producer requires of its own position rather than of its
	// sources, which is the one requirement no acquisition can supply.
	Own OwnRead

	// ReadsOwnHistory marks a producer that rebuilds a type from that type's own
	// history. It names a read rather than a precondition: the history is held,
	// fetched or absent like any other source, and the type it refers to is
	// whichever one the producer is being run for.
	ReadsOwnHistory bool

	// Emits are the types one run produces. Asking for one is asking for all,
	// which is what lets a run be shared without the writes being shared.
	Emits []string

	// MapVersion names the function that generated the bytes, so the same
	// coordinate produced by two builds can be told apart. Constant until
	// something varies it; carried from the start because adding it later
	// renames everything already published.
	MapVersion int

	// Whole is false where a run covers only part of what it emits. A partial
	// producer must not satisfy a range that is then offered as complete.
	Whole bool

	// Ranged reports whether the producer can be asked for an explicit range
	// rather than continuing from where its outputs already reach.
	Ranged bool
}

var stateTypes = func() []string {
	out := make([]string, 0, len(kv.StateDomains))
	for _, d := range kv.StateDomains {
		out = append(out, d.String())
	}
	return out
}()

// domainTypes is every domain, core or not. Rebuilding a primary from the set's
// own history needs history and nothing else, so it applies to all of them.
var domainTypes = func() []string {
	out := make([]string, 0, kv.DomainLen)
	for d := range kv.DomainLen {
		out = append(out, kv.Domain(d).String())
	}
	return out
}()

var optionalTypes = []string{
	receipt, rcache,
	kv.FileLogAddressIdx, kv.FileLogTopicsIdx,
	kv.FileTracesFromIdx, kv.FileTracesToIdx,
}

// producers is every way this build can make a type. Declared here rather than
// inferred, because what a producer reads and whether it can be aimed at a range
// are facts about the producer that no caller can work out from its output.
var producers = validateProducers([]Producer{
	{
		Name:            "history-asof",
		ReadsOwnHistory: true,
		Emits:           domainTypes,
		Whole:           true,
		Ranged:          true,
	},
	{
		Name: "commitment-branches",
		// The recompute builds its touch set by walking the state history over
		// the range, so that history is an input like any other.
		Reads:  []Read{{Namespace: NamespaceDomains, History: true}},
		Emits:  []string{kv.CommitmentDomain.String()},
		Whole:  true,
		Ranged: true,
	},
	{
		Name:  "forward-execution",
		Own:   OwnFrontier,
		Reads: []Read{{Namespace: NamespaceBlocks}},
		Emits: append(append([]string{}, stateTypes...), optionalTypes...),
		Whole: true,
	},
	{
		Name: "custom-trace",
		// Every transaction is executed against the state as of its own
		// position, so the range's state history is as much an input as the
		// blocks are.
		Reads:  []Read{{Namespace: NamespaceBlocks}, {Namespace: NamespaceDomains, History: true}},
		Emits:  optionalTypes,
		Whole:  true,
		Ranged: true,
	},
}, registry)

// validateProducers refuses a producer that names a type nothing registers. The
// declaration could not be honoured, and the loop would read the missing output
// as already produced.
func validateProducers(ps []Producer, reg map[string]Registration) []Producer {
	for _, p := range ps {
		for _, typ := range p.Emits {
			if _, known := reg[typ]; !known {
				panic("producer " + p.Name + " emits unregistered type " + typ)
			}
		}
	}
	return ps
}

// ProducersOf are the ways this build can make a type.
func ProducersOf(typ string) []Producer {
	var out []Producer
	for _, p := range producers {
		if slices.Contains(p.Emits, typ) {
			out = append(out, p)
		}
	}
	return out
}

// ProducerNames are the producers that emit any type of a namespace.
func ProducerNames(ns string) []string {
	var out []string
	for _, p := range producers {
		for _, emitted := range p.Emits {
			if QualifyType(emitted).Namespace == ns {
				out = append(out, p.Name)
				break
			}
		}
	}
	return out
}
