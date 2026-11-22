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
	"strings"
	"testing"
)

var txns = Coordinate{Type: "transactions", From: 3800, To: 3900}

func segmentSet(c Coordinate) []Member {
	return withMetainfo([]Member{
		{Kind: Primary, Name: c.name("", "v1.1", "seg")},
		{Kind: Accessor, Name: c.name("", "v2.0", "idx")},
		{Kind: Accessor, Name: c.name("", "v2.0", "to-block.idx")},
	})
}

// The model must refuse every interleaving we have paid for, and must cite the
// requirement that paid for it.
func TestScenariosAreRefused(t *testing.T) {
	shapes := map[string][]Scenario{"domain": Scenarios(), "block": BlockScenarios()}
	for shape, scenarios := range shapes {
		for _, sc := range scenarios {
			t.Run(shape+"/"+sc.Name, func(t *testing.T) {
				err := sc.Run(NewModelDriver(New()))
				if err == nil {
					t.Fatalf("model permitted %q (observed in %s)", sc.Name, sc.Came)
				}
				var v *Violation
				if !errors.As(err, &v) {
					t.Fatalf("want a Violation, got %v", err)
				}
				if v.Requirement != sc.Pins {
					t.Fatalf("refused under %q, want %q (%s)", v.Requirement, sc.Pins, err)
				}
			})
		}
	}
}

// Without its rules the model reaches the bad state, which is what makes each
// rule above load-bearing rather than decorative.
func TestScenariosReachTheBadStateWhenUnenforced(t *testing.T) {
	for _, sc := range Scenarios() {
		t.Run(sc.Name, func(t *testing.T) {
			m := NewPermissive()
			if err := sc.Run(NewModelDriver(m)); err != nil {
				t.Fatalf("permissive model still failed: %v", err)
			}
			if len(m.Rejected) == 0 {
				t.Fatal("permissive model recorded no rule it would have broken")
			}
			var found bool
			for _, r := range m.Rejected {
				if strings.HasPrefix(r, sc.Pins+":") {
					found = true
				}
			}
			if !found {
				t.Fatalf("broke %v, none of them %q", m.Rejected, sc.Pins)
			}
		})
	}
}

// The converse of every refusal: the lawful sequence must be allowed, or the
// model would be satisfied by a node that does nothing.
func TestLawfulLifecycleIsAllowed(t *testing.T) {
	m := New()
	members := segmentSet(txns)

	if err := m.BeginEstablish(Downloader, txns, members); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Open(txns); err == nil {
		t.Fatal("an establishing set must not be readable")
	}
	for _, mem := range members {
		if err := m.AddMember(Downloader, txns, mem.Name); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Publish(Downloader, txns); err != nil {
		t.Fatal(err)
	}

	h, err := m.Open(txns)
	if err != nil {
		t.Fatal(err)
	}
	seen, err := m.ReadThrough(h)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(members) {
		t.Fatalf("reader saw %d members, want %d", len(seen), len(members))
	}
	if err := m.Close(h); err != nil {
		t.Fatal(err)
	}

	if err := m.BeginRetire(Merger, txns); err != nil {
		t.Fatal(err)
	}
	for _, mem := range members {
		if err := m.RemoveMember(Merger, txns, mem.Name); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Finish(Merger, txns); err != nil {
		t.Fatal(err)
	}
	if got := m.State(txns); got != Absent {
		t.Fatalf("state %s after a complete retire, want Absent", got)
	}

	// The coordinate may now be established again, as a new generation.
	if err := m.BeginEstablish(Builder, txns, members); err != nil {
		t.Fatal(err)
	}
	if got := m.Generation(txns); got != 2 {
		t.Fatalf("generation %d after re-establish, want 2", got)
	}
}
