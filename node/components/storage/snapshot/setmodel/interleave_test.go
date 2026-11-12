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
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// The state properties below are deliberately independent of the transition
// rules: they say what must be true of a set, never who may do what. The
// search asserts the rules are strong enough to imply them. A property broken
// under the strict model is a requirement we have not written down yet.
func checkStateProperties(m *Model) error {
	for c, s := range m.sets {
		switch s.state {
		case Complete:
			if !s.complete() {
				return fmt.Errorf("%s is Complete but missing %v", c, s.missing())
			}
			if len(s.declared) == 0 {
				return fmt.Errorf("%s is Complete with no declared membership", c)
			}
		case Absent:
			if left := s.remaining(); len(left) > 0 {
				return fmt.Errorf("%s is Absent but %v survive", c, left)
			}
			if len(s.handles) > 0 {
				return fmt.Errorf("%s is Absent with %d reader(s) holding it", c, len(s.handles))
			}
		case Establishing, Retiring, Invalidating:
			if len(s.declared) == 0 {
				return fmt.Errorf("%s is %s with no declared membership", c, s.state)
			}
		}
		for name, gen := range s.present {
			if gen != s.gen {
				return fmt.Errorf("%s holds %s from generation %d, current is %d", c, name, gen, s.gen)
			}
		}
	}
	return nil
}

type step struct {
	desc string
	do   func() error
}

// lawfulStep drives a set one step further through its lifecycle. Without it a
// uniform walk over the verbs almost never assembles a whole set, so the
// search would probe only the hazards around states it never reaches.
func (m *Model) lawfulStep(rnd *rand.Rand, c Coordinate, open *[]Handle) *step {
	s := m.get(c)
	members := domainSet(c)
	switch s.state {
	case Absent:
		return &step{fmt.Sprintf("builder BeginEstablish %s", c), func() error {
			return m.BeginEstablish(Builder, c, members)
		}}
	case Establishing:
		if miss := s.missing(); len(miss) > 0 {
			name := miss[0]
			return &step{fmt.Sprintf("builder AddMember %s", name), func() error {
				return m.AddMember(Builder, c, name)
			}}
		}
		return &step{fmt.Sprintf("builder Publish %s", c), func() error { return m.Publish(Builder, c) }}
	case Complete:
		switch rnd.Intn(4) {
		case 0:
			return &step{fmt.Sprintf("merger BeginRetire %s", c), func() error { return m.BeginRetire(Merger, c) }}
		case 1:
			return &step{fmt.Sprintf("validator BeginInvalidate %s", c), func() error {
				return m.BeginInvalidate(Validator, c)
			}}
		default:
			return &step{fmt.Sprintf("reader Open %s", c), func() error {
				h, err := m.Open(c)
				if err == nil {
					*open = append(*open, h)
				}
				return err
			}}
		}
	case Retiring, Invalidating:
		if len(s.handles) > 0 {
			return &step{"reader Close", func() error { return closeOne(m, open, rnd) }}
		}
		if left := s.remaining(); len(left) > 0 {
			name := left[0]
			return &step{fmt.Sprintf("merger RemoveMember %s", name), func() error {
				return m.RemoveMember(Merger, c, name)
			}}
		}
		return &step{fmt.Sprintf("merger Finish %s", c), func() error { return m.Finish(Merger, c) }}
	}
	return nil
}

func closeOne(m *Model, open *[]Handle, rnd *rand.Rand) error {
	if len(*open) == 0 {
		return nil
	}
	i := rnd.Intn(len(*open))
	h := (*open)[i]
	*open = append((*open)[:i], (*open)[i+1:]...)
	return m.Close(h)
}

// randomStep picks any verb for any actor, lawful or not, including a member
// name the set never declared.
func (m *Model) randomStep(rnd *rand.Rand, c Coordinate, open *[]Handle) step {
	members := domainSet(c)
	mem := members[rnd.Intn(len(members))]
	name := mem.Name
	if rnd.Intn(8) == 0 {
		name = c.String() + ".undeclared"
	}
	actors := []Actor{Builder, Downloader, Merger, Validator, Sweep}
	a := actors[rnd.Intn(len(actors))]

	all := []step{
		{fmt.Sprintf("%s BeginEstablish %s", a, c), func() error { return m.BeginEstablish(a, c, members) }},
		{fmt.Sprintf("%s AddMember %s", a, name), func() error { return m.AddMember(a, c, name) }},
		{fmt.Sprintf("%s Publish %s", a, c), func() error { return m.Publish(a, c) }},
		{fmt.Sprintf("%s BeginRetire %s", a, c), func() error { return m.BeginRetire(a, c) }},
		{fmt.Sprintf("%s BeginInvalidate %s", a, c), func() error { return m.BeginInvalidate(a, c) }},
		{fmt.Sprintf("%s RemoveMember %s", a, name), func() error { return m.RemoveMember(a, c, name) }},
		{fmt.Sprintf("%s Finish %s", a, c), func() error { return m.Finish(a, c) }},
		{fmt.Sprintf("%s Rewrite %s", a, name), func() error { return m.Rewrite(a, c, name) }},
		{fmt.Sprintf("reader Open %s", c), func() error {
			h, err := m.Open(c)
			if err == nil {
				*open = append(*open, h)
			}
			return err
		}},
		{"reader Close", func() error { return closeOne(m, open, rnd) }},
		{"reader ReadThrough", func() error {
			if len(*open) == 0 {
				return nil
			}
			_, err := m.ReadThrough((*open)[rnd.Intn(len(*open))])
			return err
		}},
	}
	return all[rnd.Intn(len(all))]
}

// nextStep drives a set forward most of the time and probes a hazard the rest,
// so the search both assembles whole sets and attacks them.
func (m *Model) nextStep(rnd *rand.Rand, coords []Coordinate, open *[]Handle) step {
	c := coords[rnd.Intn(len(coords))]
	if rnd.Float64() < 0.55 {
		if s := m.lawfulStep(rnd, c, open); s != nil {
			return *s
		}
	}
	return m.randomStep(rnd, c, open)
}

// Under every interleaving the search reaches, the transition rules must keep
// the state properties true. A failure prints the seed and the step trace, so
// it reproduces exactly.
func TestInterleavingsPreserveStateProperties(t *testing.T) {
	coords := []Coordinate{
		{Type: "accounts", From: 0, To: 1},
		{Type: "accounts", From: 1, To: 2},
		{Type: "storage", From: 0, To: 1},
	}

	const seeds = 400
	const stepsPerSeed = 120

	refusals := map[string]int{}
	states := map[State]int{}

	for seed := range seeds {
		rnd := rand.New(rand.NewSource(int64(seed)))
		m := New()
		var open []Handle
		var trace []string

		for range stepsPerSeed {
			s := m.nextStep(rnd, coords, &open)
			err := s.do()
			trace = append(trace, s.desc)
			if v, ok := errors.AsType[*Violation](err); ok {
				refusals[v.Requirement]++
			}
			if err := checkStateProperties(m); err != nil {
				t.Fatalf("seed %d broke a state property: %v\ntrace:\n  %v", seed, err, trace)
			}
		}
		for c := range m.sets {
			states[m.State(c)]++
		}
	}

	for _, want := range []State{Absent, Establishing, Complete, Retiring, Invalidating} {
		if states[want] == 0 {
			t.Errorf("search never reached %s; it is not exploring the space", want)
		}
	}
	for _, req := range []string{
		ReqMembershipDeclared, ReqAtomicEstablish, ReqAtomicDestroy,
		ReqNoBirthDuringDeath, ReqNoRewriteUnderRead, ReqGenerationBinding, ReqActorOwnsVerb,
	} {
		if refusals[req] == 0 {
			t.Errorf("search never exercised %q", req)
		}
	}
	t.Logf("%d seeds x %d steps; refusals by requirement: %v", seeds, stepsPerSeed, refusals)
}

// Without the rules the same search breaks the state properties, which is what
// makes the search a test of the rules rather than of the generator.
func TestInterleavingsBreakStatePropertiesWhenUnenforced(t *testing.T) {
	coords := []Coordinate{{Type: "accounts", From: 0, To: 1}}
	var broke int
	for seed := range 200 {
		rnd := rand.New(rand.NewSource(int64(seed)))
		m := NewPermissive()
		var open []Handle
		for range 60 {
			_ = m.nextStep(rnd, coords, &open).do()
			if checkStateProperties(m) != nil {
				broke++
				break
			}
		}
	}
	if broke == 0 {
		t.Fatal("unenforced model never broke a state property; the search is not reaching the hazards")
	}
	t.Logf("%d/200 unenforced seeds reached a broken state", broke)
}
