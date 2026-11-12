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

import (
	"fmt"
	"sort"
)

// The requirements, each paid for by a production failure. A scenario names
// the one it pins; a refusal quotes it back.
const (
	ReqMembershipDeclared = "membership-declared-once"
	ReqMetainfoIsMember   = "metainfo-is-a-member"
	ReqAtomicEstablish    = "atomic-establish"
	ReqAtomicDestroy      = "atomic-destroy"
	ReqNoBirthDuringDeath = "no-birth-during-death"
	ReqNoRewriteUnderRead = "no-rewrite-under-reader"
	ReqGenerationBinding  = "generation-binding"
	ReqActorOwnsVerb      = "actor-owns-the-verb"
)

func produces(a Actor) bool { return a == Builder || a == Downloader }

// rule is one requirement evaluated against the current state. Rules are
// declared separately from the mutation they guard so that the permissive
// model can record a breach and still apply it; that is what lets a scenario
// show the bad state is reachable before the rule exists to forbid it.
type rule struct {
	broken bool
	req    string
	detail string
}

func when(broken bool, req, format string, args ...any) rule {
	return rule{broken: broken, req: req, detail: fmt.Sprintf(format, args...)}
}

// vet refuses on the first broken rule under strict enforcement. Permissively
// it records every breach and returns nil, so the caller proceeds to mutate.
func (m *Model) vet(rules ...rule) error {
	var first error
	for _, r := range rules {
		if !r.broken {
			continue
		}
		err := &Violation{Requirement: r.req, Detail: r.detail}
		m.Rejected = append(m.Rejected, err.Error())
		if m.strict {
			return err
		}
		if first == nil {
			first = err
		}
	}
	return nil
}

// BeginEstablish starts a new generation of a set. The declared membership is
// fixed here and may not be added to afterwards, so a caller that cannot name
// every member cannot start one.
func (m *Model) BeginEstablish(a Actor, c Coordinate, declared []Member) error {
	s := m.get(c)
	if err := m.vet(
		when(!produces(a), ReqActorOwnsVerb, "%s may not establish %s", a, c),
		when(s.state != Absent, ReqGenerationBinding,
			"%s is %s; a replacement must destroy the old generation first", c, s.state),
		when(!hasKind(declared, Primary), ReqMembershipDeclared, "%s declares no primary", c),
		when(len(unhashed(declared)) > 0, ReqMetainfoIsMember,
			"%s declares no metainfo for %v; a sidecar left behind condemns the replacement", c, unhashed(declared)),
	); err != nil {
		return err
	}
	s.declared = declared
	s.gen++
	s.state = Establishing
	return nil
}

// AddMember records that a member's bytes have reached the disk.
func (m *Model) AddMember(a Actor, c Coordinate, name string) error {
	s := m.get(c)
	dying := s.state == Retiring || s.state == Invalidating
	if err := m.vet(
		when(!produces(a), ReqActorOwnsVerb, "%s may not create %s of %s", a, name, c),
		when(dying, ReqNoBirthDuringDeath, "%s of %s created while the set is %s", name, c, s.state),
		when(s.state == Absent, ReqNoBirthDuringDeath, "%s created for %s, which does not exist", name, c),
		when(s.state == Complete, ReqAtomicEstablish, "%s added to %s after it was published", name, c),
		when(!s.declares(name), ReqMembershipDeclared, "%s is not a declared member of %s", name, c),
	); err != nil {
		return err
	}
	s.present[name] = s.gen
	return nil
}

// Publish makes a set readable. It is the only way into Complete, and it is
// refused unless every declared member is present.
func (m *Model) Publish(a Actor, c Coordinate) error {
	s := m.get(c)
	if err := m.vet(
		when(!produces(a), ReqActorOwnsVerb, "%s may not publish %s", a, c),
		when(s.state != Establishing, ReqAtomicEstablish, "%s is %s, not Establishing", c, s.state),
		when(!s.complete(), ReqAtomicEstablish, "%s is missing %v", c, s.missing()),
	); err != nil {
		return err
	}
	s.state = Complete
	return nil
}

// BeginRetire starts destroying a set a merge has superseded.
func (m *Model) BeginRetire(a Actor, c Coordinate) error {
	s := m.get(c)
	if err := m.vet(
		when(a != Merger, ReqActorOwnsVerb, "%s may not retire %s", a, c),
		when(s.state == Absent, ReqAtomicDestroy, "%s does not exist", c),
	); err != nil {
		return err
	}
	s.state = Retiring
	return nil
}

// BeginInvalidate starts discarding a set whose bytes were rejected.
func (m *Model) BeginInvalidate(a Actor, c Coordinate) error {
	s := m.get(c)
	if err := m.vet(
		when(a != Validator, ReqActorOwnsVerb, "%s may not invalidate %s", a, c),
		when(s.state == Absent, ReqAtomicDestroy, "%s does not exist", c),
	); err != nil {
		return err
	}
	s.state = Invalidating
	return nil
}

// RemoveMember unlinks one member during destruction.
func (m *Model) RemoveMember(a Actor, c Coordinate, name string) error {
	s := m.get(c)
	dying := s.state == Retiring || s.state == Invalidating
	if err := m.vet(
		when(!dying, ReqAtomicDestroy, "%s of %s removed while the set is %s", name, c, s.state),
	); err != nil {
		return err
	}
	delete(s.present, name)
	return nil
}

// Finish completes destruction. It is refused while any member survives, and
// while any reader still holds the generation.
func (m *Model) Finish(a Actor, c Coordinate) error {
	s := m.get(c)
	dying := s.state == Retiring || s.state == Invalidating
	if err := m.vet(
		when(!dying, ReqAtomicDestroy, "%s is %s, not being destroyed", c, s.state),
		when(len(s.handles) > 0, ReqGenerationBinding,
			"%s destroyed with %d reader(s) still holding it", c, len(s.handles)),
		when(len(s.remaining()) > 0, ReqAtomicDestroy, "%s destroyed leaving %v behind", c, s.remaining()),
	); err != nil {
		return err
	}
	s.state = Absent
	s.declared = nil
	return nil
}

// Open takes a reader's hold on a set, pinning the generation it reads.
func (m *Model) Open(c Coordinate) (Handle, error) {
	s := m.get(c)
	if err := m.vet(
		when(s.state != Complete, ReqAtomicEstablish, "%s is %s; only a Complete set is readable", c, s.state),
	); err != nil {
		return Handle{}, err
	}
	h := Handle{id: m.nextHdl, coord: c, gen: s.gen}
	m.nextHdl++
	s.handles[h.id] = s.gen
	return h, nil
}

// Close releases a reader's hold.
func (m *Model) Close(h Handle) error {
	s, ok := m.sets[h.coord]
	if !ok {
		return ErrUnknownSet
	}
	delete(s.handles, h.id)
	return nil
}

// ReadThrough reports the members a handle sees. Every one must have been
// written by the generation the handle pinned.
func (m *Model) ReadThrough(h Handle) ([]string, error) {
	s, ok := m.sets[h.coord]
	if !ok {
		return nil, ErrUnknownSet
	}
	for _, name := range s.remaining() {
		if err := m.vet(when(s.present[name] != h.gen, ReqGenerationBinding,
			"reader pinned %s generation %d but %s is from generation %d",
			h.coord, h.gen, name, s.present[name])); err != nil {
			return nil, err
		}
	}
	return s.remaining(), nil
}

// Rewrite replaces a member's bytes in place.
func (m *Model) Rewrite(a Actor, c Coordinate, name string) error {
	s := m.get(c)
	if _, ok := s.present[name]; !ok {
		return ErrUnknownSet
	}
	if err := m.vet(
		when(!produces(a), ReqActorOwnsVerb, "%s may not rewrite %s of %s", a, name, c),
		when(len(s.handles) > 0, ReqNoRewriteUnderRead,
			"%s of %s rewritten with %d reader(s) holding it", name, c, len(s.handles)),
	); err != nil {
		return err
	}
	s.present[name] = s.gen
	return nil
}

func hasKind(ms []Member, k MemberKind) bool {
	for _, m := range ms {
		if m.Kind == k {
			return true
		}
	}
	return false
}

// unhashed names the members that have bytes but no declared metainfo.
func unhashed(ms []Member) []string {
	hashed := map[string]bool{}
	for _, m := range ms {
		if m.Kind == Metainfo {
			hashed[m.Of] = true
		}
	}
	var out []string
	for _, m := range ms {
		if m.Kind != Metainfo && !hashed[m.Name] {
			out = append(out, m.Name)
		}
	}
	sort.Strings(out)
	return out
}
