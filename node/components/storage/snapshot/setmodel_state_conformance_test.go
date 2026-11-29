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
	"errors"
	"slices"
	"sort"
	"testing"

	"github.com/erigontech/erigon/node/components/storage/snapshot/setmodel"
)

// The membership conformance tests measure what a set is. These measure what
// happens to one: the real Inventory is driven through the same eleven
// interleavings, in its own verbs, and the outcome is read off its own state.

// errNotRepresentable reports a scenario the component has no way to perform.
// It is a stronger answer than a refusal — the interleaving cannot be asked
// for — and it is distinguished from one so that neither can be mistaken for
// the other.
var errNotRepresentable = errors.New("not representable through the component's API")

// invDriver replays a scenario against a real Inventory.
type invDriver struct {
	inv    *Inventory
	keys   map[setmodel.Coordinate]SetKey
	holds  map[setmodel.Coordinate][]SetHold
	actors map[Actor]ActorID
}

func newInvDriver() *invDriver {
	return &invDriver{
		inv:    NewInventory(),
		keys:   map[setmodel.Coordinate]SetKey{},
		holds:  map[setmodel.Coordinate][]SetHold{},
		actors: map[Actor]ActorID{},
	}
}

func roleOf(a setmodel.Actor) Actor {
	switch a {
	case setmodel.Downloader:
		return Downloader
	case setmodel.Merger:
		return Merger
	case setmodel.Validator:
		return Validator
	case setmodel.Sweep:
		return Sweep
	}
	return Builder
}

// The model's actor is a role; the inventory wants the identity of whoever
// holds it. One issued subsystem per role stands in for it.
func (d *invDriver) actorOf(a setmodel.Actor) ActorID {
	role := roleOf(a)
	if id, ok := d.actors[role]; ok {
		return id
	}
	id := d.inv.IssueActor(role, "conformance")
	d.actors[role] = id
	return id
}

func (d *invDriver) keyAt(c setmodel.Coordinate) (SetKey, error) {
	key, ok := d.keys[c]
	if !ok {
		return SetKey{}, errNotRepresentable
	}
	return key, nil
}

// Establish takes a primary, not a membership list: the schema declares what
// the set contains. A scenario whose declaration disagrees is asking for
// something the component cannot be told.
func (d *invDriver) Establish(a setmodel.Actor, c setmodel.Coordinate, declared []setmodel.Member) error {
	var primary string
	for _, m := range declared {
		if m.Kind == setmodel.Primary {
			primary = m.Name
		}
	}
	members, ok := Members(primary)
	if !ok {
		return errNotRepresentable
	}
	want := make([]string, 0, len(members))
	for _, m := range members {
		want = append(want, m.Name)
	}
	got := make([]string, 0, len(declared))
	for _, m := range declared {
		got = append(got, m.Name)
	}
	sort.Strings(want)
	sort.Strings(got)
	if !slices.Equal(want, got) {
		return errNotRepresentable
	}
	key, err := d.inv.Establish(d.actorOf(a), primary)
	d.keys[c] = key
	return err
}

func (d *invDriver) Add(a setmodel.Actor, _ setmodel.Coordinate, name string) error {
	return d.inv.AddMember(d.actorOf(a), name)
}

func (d *invDriver) Rewrite(a setmodel.Actor, _ setmodel.Coordinate, name string) error {
	return d.inv.RewriteMember(d.actorOf(a), name)
}

func (d *invDriver) Remove(a setmodel.Actor, _ setmodel.Coordinate, name string) error {
	return d.inv.RemoveMember(d.actorOf(a), name)
}

func (d *invDriver) Publish(a setmodel.Actor, c setmodel.Coordinate) error {
	key, err := d.keyAt(c)
	if err != nil {
		return err
	}
	return d.inv.PublishSet(d.actorOf(a), key)
}

func (d *invDriver) Retire(a setmodel.Actor, c setmodel.Coordinate) error {
	key, err := d.keyAt(c)
	if err != nil {
		return err
	}
	return d.inv.Retire(d.actorOf(a), key)
}

func (d *invDriver) Invalidate(a setmodel.Actor, c setmodel.Coordinate) error {
	key, err := d.keyAt(c)
	if err != nil {
		return err
	}
	return d.inv.Invalidate(d.actorOf(a), key)
}

func (d *invDriver) Finish(a setmodel.Actor, c setmodel.Coordinate) error {
	key, err := d.keyAt(c)
	if err != nil {
		return err
	}
	return d.inv.FinishSet(d.actorOf(a), key)
}

func (d *invDriver) Open(c setmodel.Coordinate) error {
	key, err := d.keyAt(c)
	if err != nil {
		return err
	}
	h, err := d.inv.OpenSet(key)
	if err != nil {
		return err
	}
	d.holds[c] = append(d.holds[c], h)
	return nil
}

func (d *invDriver) Close(c setmodel.Coordinate) error {
	held := d.holds[c]
	if len(held) == 0 {
		return setmodel.ErrUnknownSet
	}
	d.holds[c] = held[:len(held)-1]
	return d.inv.CloseSet(held[len(held)-1])
}

func (d *invDriver) Read(c setmodel.Coordinate) error {
	held := d.holds[c]
	if len(held) == 0 {
		return setmodel.ErrUnknownSet
	}
	_, err := d.inv.ReadSet(held[len(held)-1])
	return err
}

// Every interleaving the model refuses, the Inventory refuses under the same
// requirement — or cannot be asked for at all.
func TestSetConformance_EveryScenarioIsRefused(t *testing.T) {
	for _, sc := range setmodel.Scenarios() {
		t.Run(sc.Name, func(t *testing.T) {
			err := sc.Run(newInvDriver())
			if err == nil {
				t.Fatalf("the Inventory permitted %q (observed in %s)", sc.Name, sc.Came)
			}
			if errors.Is(err, errNotRepresentable) {
				return
			}
			var v *SetViolation
			if !errors.As(err, &v) {
				t.Fatalf("want a SetViolation, got %v", err)
			}
			if v.Requirement != sc.Pins {
				t.Fatalf("refused under %q, want %q (%s)", v.Requirement, sc.Pins, err)
			}
		})
	}
}

// Exactly one scenario is unrepresentable rather than refused, and it is the
// one whose bad input is a membership the caller supplies. Pinned so that a
// verb lost from the API cannot turn a refusal into "cannot ask", which would
// read as conformance.
func TestSetConformance_OnlyMembershipIsUnrepresentable(t *testing.T) {
	var unrepresentable []string
	for _, sc := range setmodel.Scenarios() {
		if errors.Is(sc.Run(newInvDriver()), errNotRepresentable) {
			unrepresentable = append(unrepresentable, sc.Name)
		}
	}
	want := []string{"set is declared without the metainfo that hashes it"}
	if !slices.Equal(unrepresentable, want) {
		t.Fatalf("unrepresentable scenarios are %v, want %v", unrepresentable, want)
	}
}

// The lawful sequence must be allowed, or the conformance above would be
// satisfied by a component that refuses everything.
func TestSetConformance_TheLawfulLifecycleIsAllowed(t *testing.T) {
	inv := NewInventory()
	const seg = "v1.1-003800-003900-transactions.seg"
	key := mustEstablish(t, inv, actor(inv, Downloader), seg)

	if _, err := inv.OpenSet(key); err == nil {
		t.Fatal("an establishing set must not be readable")
	}
	members, _ := Members(seg)
	for _, m := range members {
		if err := inv.AddMember(actor(inv, Downloader), m.Name); err != nil {
			t.Fatalf("AddMember(%q): %v", m.Name, err)
		}
	}
	if err := inv.PublishSet(actor(inv, Downloader), key); err != nil {
		t.Fatalf("PublishSet: %v", err)
	}

	h, err := inv.OpenSet(key)
	if err != nil {
		t.Fatalf("OpenSet: %v", err)
	}
	seen, err := inv.ReadSet(h)
	if err != nil {
		t.Fatalf("ReadSet: %v", err)
	}
	if len(seen) != len(members) {
		t.Fatalf("reader saw %d members, want %d", len(seen), len(members))
	}
	if err := inv.CloseSet(h); err != nil {
		t.Fatal(err)
	}

	if err := inv.Retire(actor(inv, Merger), key); err != nil {
		t.Fatal(err)
	}
	for _, m := range members {
		if err := inv.RemoveMember(actor(inv, Merger), m.Name); err != nil {
			t.Fatalf("RemoveMember(%q): %v", m.Name, err)
		}
	}
	if err := inv.FinishSet(actor(inv, Merger), key); err != nil {
		t.Fatalf("FinishSet: %v", err)
	}
	if got := inv.StateOf(key); got != SetAbsent {
		t.Fatalf("state %s after a complete retire, want Absent", got)
	}
}

// The component and the model must name the same requirements, or a refusal
// could cite one the specification does not have.
func TestSetConformance_RequirementNamesMatch(t *testing.T) {
	for _, pair := range [][2]string{
		{ReqMembershipDeclared, setmodel.ReqMembershipDeclared},
		{ReqMetainfoIsMember, setmodel.ReqMetainfoIsMember},
		{ReqAtomicEstablish, setmodel.ReqAtomicEstablish},
		{ReqAtomicDestroy, setmodel.ReqAtomicDestroy},
		{ReqNoBirthDuringDeath, setmodel.ReqNoBirthDuringDeath},
		{ReqNoRewriteUnderRead, setmodel.ReqNoRewriteUnderRead},
		{ReqGenerationBinding, setmodel.ReqGenerationBinding},
		{ReqActorOwnsVerb, setmodel.ReqActorOwnsVerb},
	} {
		if pair[0] != pair[1] {
			t.Errorf("component says %q, the model says %q", pair[0], pair[1])
		}
	}
}
