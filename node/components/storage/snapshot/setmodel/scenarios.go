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

package setmodel

import "fmt"

// Verb is one transition of a set's lifecycle, recorded so a scenario can be
// data rather than a sequence of calls. That is what lets one scenario be
// replayed against the model and against the component the model measures.
type Verb int

const (
	VerbEstablish Verb = iota
	VerbAdd
	VerbPublish
	VerbRetire
	VerbInvalidate
	VerbRemove
	VerbFinish
	VerbOpen
	VerbClose
	VerbRead
	VerbRewrite
)

func (v Verb) String() string {
	switch v {
	case VerbEstablish:
		return "Establish"
	case VerbAdd:
		return "Add"
	case VerbPublish:
		return "Publish"
	case VerbRetire:
		return "Retire"
	case VerbInvalidate:
		return "Invalidate"
	case VerbRemove:
		return "Remove"
	case VerbFinish:
		return "Finish"
	case VerbOpen:
		return "Open"
	case VerbClose:
		return "Close"
	case VerbRead:
		return "Read"
	case VerbRewrite:
		return "Rewrite"
	}
	return "unknown"
}

// Step is one verb applied to one set.
type Step struct {
	Verb     Verb
	Actor    Actor
	Coord    Coordinate
	Member   string
	Declared []Member
}

// Driver is what a scenario is replayed against. A driver keeps its own reader
// handles, so a step never has to name one.
type Driver interface {
	Establish(a Actor, c Coordinate, declared []Member) error
	Add(a Actor, c Coordinate, name string) error
	Publish(a Actor, c Coordinate) error
	Retire(a Actor, c Coordinate) error
	Invalidate(a Actor, c Coordinate) error
	Remove(a Actor, c Coordinate, name string) error
	Finish(a Actor, c Coordinate) error
	Open(c Coordinate) error
	Close(c Coordinate) error
	Read(c Coordinate) error
	Rewrite(a Actor, c Coordinate, name string) error
}

func (s Step) apply(d Driver) error {
	switch s.Verb {
	case VerbEstablish:
		return d.Establish(s.Actor, s.Coord, s.Declared)
	case VerbAdd:
		return d.Add(s.Actor, s.Coord, s.Member)
	case VerbPublish:
		return d.Publish(s.Actor, s.Coord)
	case VerbRetire:
		return d.Retire(s.Actor, s.Coord)
	case VerbInvalidate:
		return d.Invalidate(s.Actor, s.Coord)
	case VerbRemove:
		return d.Remove(s.Actor, s.Coord, s.Member)
	case VerbFinish:
		return d.Finish(s.Actor, s.Coord)
	case VerbOpen:
		return d.Open(s.Coord)
	case VerbClose:
		return d.Close(s.Coord)
	case VerbRead:
		return d.Read(s.Coord)
	case VerbRewrite:
		return d.Rewrite(s.Actor, s.Coord, s.Member)
	}
	return fmt.Errorf("unknown verb %d", s.Verb)
}

// Scenario is one interleaving observed in production and the requirement its
// failure bought.
type Scenario struct {
	Name  string
	Came  string // the commit or defect this interleaving was observed in
	Pins  string
	Steps []Step
}

// Run replays every step and reports the last one's error. The earlier steps
// set the hazard up; only the final verb is the one Pins forbids.
func (s Scenario) Run(d Driver) error {
	var err error
	for _, st := range s.Steps {
		err = st.apply(d)
	}
	return err
}

// ModelDriver replays scenarios against the model itself.
type ModelDriver struct {
	M       *Model
	handles map[Coordinate][]Handle
}

func NewModelDriver(m *Model) *ModelDriver {
	return &ModelDriver{M: m, handles: map[Coordinate][]Handle{}}
}

func (d *ModelDriver) Establish(a Actor, c Coordinate, declared []Member) error {
	return d.M.BeginEstablish(a, c, declared)
}

func (d *ModelDriver) Add(a Actor, c Coordinate, name string) error { return d.M.AddMember(a, c, name) }
func (d *ModelDriver) Publish(a Actor, c Coordinate) error          { return d.M.Publish(a, c) }
func (d *ModelDriver) Retire(a Actor, c Coordinate) error           { return d.M.BeginRetire(a, c) }
func (d *ModelDriver) Invalidate(a Actor, c Coordinate) error       { return d.M.BeginInvalidate(a, c) }

func (d *ModelDriver) Remove(a Actor, c Coordinate, name string) error {
	return d.M.RemoveMember(a, c, name)
}
func (d *ModelDriver) Finish(a Actor, c Coordinate) error { return d.M.Finish(a, c) }
func (d *ModelDriver) Rewrite(a Actor, c Coordinate, name string) error {
	return d.M.Rewrite(a, c, name)
}

func (d *ModelDriver) Open(c Coordinate) error {
	h, err := d.M.Open(c)
	if err != nil {
		return err
	}
	d.handles[c] = append(d.handles[c], h)
	return nil
}

func (d *ModelDriver) Close(c Coordinate) error {
	held := d.handles[c]
	if len(held) == 0 {
		return ErrUnknownSet
	}
	d.handles[c] = held[:len(held)-1]
	return d.M.Close(held[len(held)-1])
}

func (d *ModelDriver) Read(c Coordinate) error {
	held := d.handles[c]
	if len(held) == 0 {
		return ErrUnknownSet
	}
	_, err := d.M.ReadThrough(held[len(held)-1])
	return err
}

// name spells a member the way production spells it, so that one scenario can
// drive both the model and the component it measures.
func (c Coordinate) name(dir, version, ext string) string {
	base := fmt.Sprintf("%s-%s.%d-%d.%s", version, c.Type, c.From, c.To, ext)
	if dir == "" {
		return base
	}
	return dir + "/" + base
}

// withMetainfo gives every member that has bytes the sidecar that hashes it.
func withMetainfo(data []Member) []Member {
	out := append([]Member{}, data...)
	for _, d := range data {
		out = append(out, Member{Kind: Metainfo, Name: d.Name + ".torrent", Of: d.Name})
	}
	return out
}

func domainSet(c Coordinate) []Member {
	return withMetainfo([]Member{
		{Kind: Primary, Name: c.name("domain", "v4.0", "kv")},
		{Kind: Accessor, Name: c.name("domain", "v4.0", "bt")},
		{Kind: Accessor, Name: c.name("domain", "v4.0", "kvei")},
	})
}

// acct is the coordinate of the accounts set the 2026-11-12 soak left orphans
// of, in the txNum spelling v4 files carry.
var acct = Coordinate{Type: "accounts", From: 146093750, To: 146403419}

// segName spells a member the way block snapshots are spelled: a thousand-block
// range rather than a txNum one, and no layout subdirectory.
func (c Coordinate) segName(version, ext string) string {
	return fmt.Sprintf("%s-%06d-%06d-%s.%s", version, c.From/1000, c.To/1000, c.Type, ext)
}

// blockSegmentSet is a block snapshot's set, in the classic spelling
// snaptype.SegmentFileName produces. The v4 spelling a domain uses is a
// different shape, not a different version of this one.
func blockSegmentSet(c Coordinate) []Member {
	return withMetainfo([]Member{
		{Kind: Primary, Name: c.segName("v1.1", "seg")},
		{Kind: Accessor, Name: c.segName("v1.1", "idx")},
	})
}

// blocks is the coordinate of a headers segment. A segment's set is smaller
// than a domain's — one index, not three accessors — which is why the shape is
// a parameter rather than something a scenario hard-codes.
var blocks = Coordinate{Type: "headers", From: 0, To: 1000}

func establishing(a Actor, c Coordinate, members []Member) []Step {
	steps := make([]Step, 0, 1+len(members))
	steps = append(steps, Step{Verb: VerbEstablish, Actor: a, Coord: c, Declared: members})
	for _, m := range members {
		steps = append(steps, Step{Verb: VerbAdd, Actor: a, Coord: c, Member: m.Name})
	}
	return steps
}

func established(a Actor, c Coordinate, members []Member) []Step {
	return append(establishing(a, c, members), Step{Verb: VerbPublish, Actor: a, Coord: c})
}

func removing(a Actor, c Coordinate, names ...string) []Step {
	steps := make([]Step, 0, len(names))
	for _, n := range names {
		steps = append(steps, Step{Verb: VerbRemove, Actor: a, Coord: c, Member: n})
	}
	return steps
}

func namesOf(members []Member, kinds ...MemberKind) []string {
	var out []string
	for _, m := range members {
		for _, k := range kinds {
			if m.Kind == k {
				out = append(out, m.Name)
			}
		}
	}
	return out
}

// Scenarios are the interleavings this model was built from: each one was
// observed in production, and each is refused by a rule that interleaving
// bought. Exported so the component under measurement can be driven through
// the same eleven.
func Scenarios() []Scenario { return scenariosOver(acct, domainSet(acct)) }

// BlockScenarios is the same interleavings over a block segment's set, so the
// segment destruction path can be held to the requirements the domain one is.
func BlockScenarios() []Scenario { return scenariosOver(blocks, blockSegmentSet(blocks)) }

func scenariosOver(coord Coordinate, set []Member) []Scenario {
	kv := set[0].Name
	bt := set[1].Name

	return []Scenario{
		{
			Name: "reader opens a set that is still being established",
			Came: "atomic-set-establishment-needs-state",
			Pins: ReqAtomicEstablish,
			Steps: []Step{
				{Verb: VerbEstablish, Actor: Downloader, Coord: coord, Declared: set},
				{Verb: VerbAdd, Actor: Downloader, Coord: coord, Member: kv},
				{Verb: VerbOpen, Coord: coord},
			},
		},
		{
			Name: "set published before its accessors exist",
			Came: "atomic-set-establishment-needs-state",
			Pins: ReqAtomicEstablish,
			Steps: []Step{
				{Verb: VerbEstablish, Actor: Downloader, Coord: coord, Declared: set},
				{Verb: VerbAdd, Actor: Downloader, Coord: coord, Member: kv},
				{Verb: VerbAdd, Actor: Downloader, Coord: coord, Member: kv + ".torrent"},
				{Verb: VerbPublish, Actor: Downloader, Coord: coord},
			},
		},
		{
			Name: "invalidation discards the data but leaves the metainfo",
			Came: "a1b9721af2",
			Pins: ReqAtomicDestroy,
			Steps: concat(
				established(Downloader, coord, set),
				[]Step{{Verb: VerbInvalidate, Actor: Validator, Coord: coord}},
				removing(Validator, coord, namesOf(set, Primary, Accessor)...),
				[]Step{{Verb: VerbFinish, Actor: Validator, Coord: coord}},
			),
		},
		{
			Name: "merge retires the primary and leaves the accessors",
			Came: "cycle-001-legM 2026-11-12, 8 v4 orphans",
			Pins: ReqAtomicDestroy,
			Steps: concat(
				established(Builder, coord, set),
				[]Step{{Verb: VerbRetire, Actor: Merger, Coord: coord}},
				removing(Merger, coord, kv, kv+".torrent"),
				[]Step{{Verb: VerbFinish, Actor: Merger, Coord: coord}},
			),
		},
		{
			Name: "accessor is written for a primary a merge is retiring",
			Came: "2e9d0a4d56",
			Pins: ReqNoBirthDuringDeath,
			Steps: concat(
				established(Builder, coord, set),
				[]Step{{Verb: VerbRetire, Actor: Merger, Coord: coord}},
				removing(Merger, coord, kv),
				[]Step{{Verb: VerbAdd, Actor: Builder, Coord: coord, Member: bt}},
			),
		},
		{
			Name: "accessor is written for a set that does not exist",
			Came: "Aggregator.BuildKVAccessors — two path strings, no set",
			Pins: ReqNoBirthDuringDeath,
			Steps: []Step{
				{Verb: VerbAdd, Actor: Builder, Coord: coord, Member: bt},
			},
		},
		{
			Name: "member's bytes are rewritten while a reader holds the set",
			Came: "63f5fbda79 / e60cff3e44 / 03200730c4",
			Pins: ReqNoRewriteUnderRead,
			Steps: concat(
				established(Downloader, coord, set),
				[]Step{
					{Verb: VerbOpen, Coord: coord},
					{Verb: VerbRewrite, Actor: Downloader, Coord: coord, Member: kv},
				},
			),
		},
		{
			Name: "set is destroyed while a reader holds it",
			Came: "generation-mixing-primary-accessor",
			Pins: ReqGenerationBinding,
			Steps: concat(
				established(Builder, coord, set),
				[]Step{
					{Verb: VerbOpen, Coord: coord},
					{Verb: VerbRetire, Actor: Merger, Coord: coord},
				},
				removing(Merger, coord, namesOf(set, Primary, Accessor, Metainfo)...),
				[]Step{{Verb: VerbFinish, Actor: Merger, Coord: coord}},
			),
		},
		{
			Name: "a replacement is established over a live generation",
			Came: "generation-mixing-primary-accessor",
			Pins: ReqGenerationBinding,
			Steps: concat(
				established(Builder, coord, set),
				[]Step{{Verb: VerbEstablish, Actor: Builder, Coord: coord, Declared: set}},
			),
		},
		{
			Name: "set is declared without the metainfo that hashes it",
			Came: "invalidation-left-the-metainfo",
			Pins: ReqMetainfoIsMember,
			Steps: []Step{
				{Verb: VerbEstablish, Actor: Builder, Coord: coord, Declared: []Member{
					{Kind: Primary, Name: kv},
					{Kind: Accessor, Name: bt},
				}},
			},
		},
		{
			Name: "the directory sweep mutates what it is only there to observe",
			Came: "lifecycle sweep driving BuildMissedIndices",
			Pins: ReqActorOwnsVerb,
			Steps: concat(
				established(Builder, coord, set),
				[]Step{{Verb: VerbAdd, Actor: Sweep, Coord: coord, Member: bt}},
			),
		},
	}
}

func concat(groups ...[]Step) []Step {
	var out []Step
	for _, g := range groups {
		out = append(out, g...)
	}
	return out
}
