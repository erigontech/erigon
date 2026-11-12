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

// Package setmodel is an executable model of a snapshot file set's existence:
// how a set comes into being, how it is read, and how it is destroyed.
//
// It is an oracle, not an implementation. It imports nothing from the storage
// component so that it can say what the component ought to do without being
// able to inherit what it does. Scenarios drawn from observed production
// failures assert that the model refuses each one; the conformance harness
// then asks the same of the real code.
//
// The existing LifecycleState machine covers a file's import — Declared
// through Advertisable — and is monotonic. This model covers what that one
// does not: membership, destruction, replacement and readers.
package setmodel

import (
	"errors"
	"fmt"
	"sort"
)

// Coordinate names the range a set covers. Every member of a set shares it.
type Coordinate struct {
	Type string
	From uint64
	To   uint64
}

func (c Coordinate) String() string { return fmt.Sprintf("%s.%d-%d", c.Type, c.From, c.To) }

// MemberKind is a member's role in its set.
type MemberKind int

const (
	// Primary is the bytes every other member describes.
	Primary MemberKind = iota
	// Accessor is built from the primary's bytes and is useless without them.
	Accessor
	// Metainfo is the hash of one member's bytes. It condemns any other
	// generation, so it belongs to the set as much as the bytes do.
	Metainfo
)

func (k MemberKind) String() string {
	switch k {
	case Primary:
		return "primary"
	case Accessor:
		return "accessor"
	case Metainfo:
		return "metainfo"
	}
	return "unknown"
}

// Member is one file of a set.
type Member struct {
	Kind MemberKind
	Name string
	// Of names the member whose bytes a Metainfo hashes. Every member that
	// has bytes has one: a sidecar left behind condemns the replacement of
	// the file it described, and a sidecar that exists stops a new one being
	// minted, so nothing heals it.
	Of string
}

// State is a set's position in its existence lifecycle.
//
//	Absent -> Establishing -> Complete -> Retiring     -> Absent
//	                       \            \ Invalidating -> Absent
//	                        `-> Invalidating -> Absent
type State int

const (
	// Absent means no member of this set exists.
	Absent State = iota
	// Establishing means members are being created. The set is not readable.
	Establishing
	// Complete means every declared member exists and readers may open it.
	Complete
	// Invalidating means the set's bytes were rejected and are being discarded.
	Invalidating
	// Retiring means the set was superseded and is being discarded.
	Retiring
)

func (s State) String() string {
	switch s {
	case Absent:
		return "Absent"
	case Establishing:
		return "Establishing"
	case Complete:
		return "Complete"
	case Invalidating:
		return "Invalidating"
	case Retiring:
		return "Retiring"
	}
	return "unknown"
}

// Actor is the identity of whoever fires a transition. A transition belongs to
// exactly one kind of actor; an unidentified caller is the defect this model
// exists to name.
type Actor int

const (
	// Builder produces a set from local computation.
	Builder Actor = iota
	// Downloader produces a set from a peer.
	Downloader
	// Merger supersedes sets with a wider one.
	Merger
	// Validator judges a set's bytes.
	Validator
	// Reader consumes a set.
	Reader
	// Sweep observes the directory and may not mutate.
	Sweep
)

func (a Actor) String() string {
	switch a {
	case Builder:
		return "builder"
	case Downloader:
		return "downloader"
	case Merger:
		return "merger"
	case Validator:
		return "validator"
	case Reader:
		return "reader"
	case Sweep:
		return "sweep"
	}
	return "unknown"
}

// Violation reports a rule the model refused, naming the requirement it
// enforces so a scenario failure reads as the invariant it pins.
type Violation struct {
	Requirement string
	Detail      string
}

func (v *Violation) Error() string { return v.Requirement + ": " + v.Detail }

// ErrUnknownSet is returned for an operation naming a coordinate the model has
// never seen.
var ErrUnknownSet = errors.New("no such set")

type set struct {
	coord    Coordinate
	state    State
	gen      uint64
	declared []Member
	present  map[string]uint64 // member name -> the generation that wrote it
	handles  map[int]uint64    // open handle id -> the generation it pinned
}

func (s *set) complete() bool {
	for _, m := range s.declared {
		if _, ok := s.present[m.Name]; !ok {
			return false
		}
	}
	return true
}

func (s *set) missing() []string {
	var out []string
	for _, m := range s.declared {
		if _, ok := s.present[m.Name]; !ok {
			out = append(out, m.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (s *set) declares(name string) bool {
	for _, m := range s.declared {
		if m.Name == name {
			return true
		}
	}
	return false
}

func (s *set) remaining() []string {
	out := make([]string, 0, len(s.present))
	for name := range s.present {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Handle is a reader's hold on one generation of a set.
type Handle struct {
	id    int
	coord Coordinate
	gen   uint64
}

// Model is the state of every set the scenario has touched.
type Model struct {
	sets     map[Coordinate]*set
	nextHdl  int
	strict   bool
	Rejected []string
}

// New returns a model that enforces every rule.
func New() *Model { return &Model{sets: map[Coordinate]*set{}, nextHdl: 1, strict: true} }

// NewPermissive returns a model that records what it would have refused but
// allows it. It exists so a scenario can be shown to be a real interleaving
// before the rule that forbids it is written.
func NewPermissive() *Model { return &Model{sets: map[Coordinate]*set{}, nextHdl: 1} }

func (m *Model) get(c Coordinate) *set {
	s, ok := m.sets[c]
	if !ok {
		s = &set{coord: c, state: Absent, present: map[string]uint64{}, handles: map[int]uint64{}}
		m.sets[c] = s
	}
	return s
}

// State reports a set's current state.
func (m *Model) State(c Coordinate) State { return m.get(c).state }

// Generation reports how many times this coordinate has been established.
func (m *Model) Generation(c Coordinate) uint64 { return m.get(c).gen }

// Present reports the members currently on disk, sorted.
func (m *Model) Present(c Coordinate) []string { return m.get(c).remaining() }
