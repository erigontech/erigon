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

// Producer is one way a type's sets can be made. A type may have several, and
// they differ in what they read and what they cost, not only in how they run.
// spec:Lookup.Producer
type Producer struct {
	Name string

	// Reads are the other namespaces this producer needs, all of them. A
	// producer that works inside one atomic set reads nothing: rebuilding a
	// primary from that set's own history derives nothing from elsewhere, and
	// calling it a read would make a namespace read itself.
	Reads []string

	// NeedsOwnHistory is that internal requirement stated as what it is - a
	// precondition on the set's own constituents rather than a dependency.
	NeedsOwnHistory bool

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
		NeedsOwnHistory: true,
		Emits:           stateTypes,
		Whole:           true,
		Ranged:          true,
	},
	{
		Name:   "commitment-branches",
		Emits:  []string{kv.CommitmentDomain.String()},
		Whole:  true,
		Ranged: true,
	},
	{
		Name:  "forward-execution",
		Reads: []string{NamespaceBlocks},
		Emits: append(append([]string{}, stateTypes...), optionalTypes...),
		Whole: true,
	},
	{
		Name:  "custom-trace",
		Reads: []string{NamespaceBlocks},
		Emits: optionalTypes,
		Whole: true,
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
