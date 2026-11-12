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

var acct = Coordinate{Type: "accounts", From: 146093750, To: 146403419}
var txns = Coordinate{Type: "transactions", From: 3800, To: 3900}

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
		{Kind: Primary, Name: c.String() + ".kv"},
		{Kind: Accessor, Name: c.String() + ".bt"},
		{Kind: Accessor, Name: c.String() + ".kvei"},
	})
}

func segmentSet(c Coordinate) []Member {
	return withMetainfo([]Member{
		{Kind: Primary, Name: c.String() + ".seg"},
		{Kind: Accessor, Name: c.String() + ".idx"},
		{Kind: Accessor, Name: c.String() + "-to-block.idx"},
	})
}

func establishComplete(m *Model, c Coordinate, members []Member) {
	_ = m.BeginEstablish(Builder, c, members)
	for _, mem := range members {
		_ = m.AddMember(Builder, c, mem.Name)
	}
	_ = m.Publish(Builder, c)
}

// scenario is one interleaving drawn from a production failure. Each must be
// refused by the model, citing the requirement that failure bought.
type scenario struct {
	name  string
	came  string // the commit or defect this interleaving was observed in
	pins  string
	steps func(m *Model) error
}

var scenarios = []scenario{
	{
		name: "reader opens a set that is still being established",
		came: "atomic-set-establishment-needs-state",
		pins: ReqAtomicEstablish,
		steps: func(m *Model) error {
			_ = m.BeginEstablish(Downloader, acct, domainSet(acct))
			_ = m.AddMember(Downloader, acct, acct.String()+".kv")
			_, err := m.Open(acct)
			return err
		},
	},
	{
		name: "set published before its accessors exist",
		came: "atomic-set-establishment-needs-state",
		pins: ReqAtomicEstablish,
		steps: func(m *Model) error {
			_ = m.BeginEstablish(Downloader, acct, domainSet(acct))
			_ = m.AddMember(Downloader, acct, acct.String()+".kv")
			_ = m.AddMember(Downloader, acct, acct.String()+".kv.torrent")
			return m.Publish(Downloader, acct)
		},
	},
	{
		name: "invalidation discards the data but leaves the metainfo",
		came: "a1b9721af2",
		pins: ReqAtomicDestroy,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			_ = m.BeginInvalidate(Validator, acct)
			for _, mem := range domainSet(acct) {
				if mem.Kind != Metainfo {
					_ = m.RemoveMember(Validator, acct, mem.Name)
				}
			}
			return m.Finish(Validator, acct)
		},
	},
	{
		name: "merge retires the primary and leaves the accessors",
		came: "cycle-001-legM 2026-11-12, 8 v4 orphans",
		pins: ReqAtomicDestroy,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			_ = m.BeginRetire(Merger, acct)
			_ = m.RemoveMember(Merger, acct, acct.String()+".kv")
			_ = m.RemoveMember(Merger, acct, acct.String()+".kv.torrent")
			return m.Finish(Merger, acct)
		},
	},
	{
		name: "accessor is written for a primary a merge is retiring",
		came: "2e9d0a4d56",
		pins: ReqNoBirthDuringDeath,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			_ = m.BeginRetire(Merger, acct)
			_ = m.RemoveMember(Merger, acct, acct.String()+".kv")
			return m.AddMember(Builder, acct, acct.String()+".bt")
		},
	},
	{
		name: "accessor is written for a set that does not exist",
		came: "Aggregator.BuildKVAccessors — two path strings, no set",
		pins: ReqNoBirthDuringDeath,
		steps: func(m *Model) error {
			return m.AddMember(Builder, acct, acct.String()+".bt")
		},
	},
	{
		name: "member's bytes are rewritten while a reader holds the set",
		came: "63f5fbda79 / e60cff3e44 / 03200730c4",
		pins: ReqNoRewriteUnderRead,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			if _, err := m.Open(acct); err != nil {
				return err
			}
			return m.Rewrite(Builder, acct, acct.String()+".kv")
		},
	},
	{
		name: "set is destroyed while a reader holds it",
		came: "generation-mixing-primary-accessor",
		pins: ReqGenerationBinding,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			if _, err := m.Open(acct); err != nil {
				return err
			}
			_ = m.BeginRetire(Merger, acct)
			for _, mem := range domainSet(acct) {
				_ = m.RemoveMember(Merger, acct, mem.Name)
			}
			return m.Finish(Merger, acct)
		},
	},
	{
		name: "a replacement is established over a live generation",
		came: "generation-mixing-primary-accessor",
		pins: ReqGenerationBinding,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			return m.BeginEstablish(Builder, acct, domainSet(acct))
		},
	},
	{
		name: "set is declared without the metainfo that hashes it",
		came: "invalidation-left-the-metainfo",
		pins: ReqMetainfoIsMember,
		steps: func(m *Model) error {
			data := []Member{
				{Kind: Primary, Name: acct.String() + ".kv"},
				{Kind: Accessor, Name: acct.String() + ".bt"},
			}
			return m.BeginEstablish(Builder, acct, data)
		},
	},
	{
		name: "the directory sweep mutates what it is only there to observe",
		came: "lifecycle sweep driving BuildMissedIndices",
		pins: ReqActorOwnsVerb,
		steps: func(m *Model) error {
			establishComplete(m, acct, domainSet(acct))
			return m.AddMember(Sweep, acct, acct.String()+".bt")
		},
	},
}

// The model must refuse every interleaving we have paid for, and must cite the
// requirement that paid for it.
func TestScenariosAreRefused(t *testing.T) {
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			err := sc.steps(New())
			if err == nil {
				t.Fatalf("model permitted %q (observed in %s)", sc.name, sc.came)
			}
			var v *Violation
			if !errors.As(err, &v) {
				t.Fatalf("want a Violation, got %v", err)
			}
			if v.Requirement != sc.pins {
				t.Fatalf("refused under %q, want %q (%s)", v.Requirement, sc.pins, err)
			}
		})
	}
}

// Without its rules the model reaches the bad state, which is what makes each
// rule above load-bearing rather than decorative.
func TestScenariosReachTheBadStateWhenUnenforced(t *testing.T) {
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			m := NewPermissive()
			if err := sc.steps(m); err != nil {
				t.Fatalf("permissive model still failed: %v", err)
			}
			if len(m.Rejected) == 0 {
				t.Fatal("permissive model recorded no rule it would have broken")
			}
			var found bool
			for _, r := range m.Rejected {
				if strings.HasPrefix(r, sc.pins+":") {
					found = true
				}
			}
			if !found {
				t.Fatalf("broke %v, none of them %q", m.Rejected, sc.pins)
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
