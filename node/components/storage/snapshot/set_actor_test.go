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

import "testing"

// A role is what a subsystem may do; an identity is which subsystem is doing
// it. Passing the role alone makes the requirement honour-system — the zero
// value of the old enum was Builder, so a site that declared nothing acted as
// the builder. An identity the inventory never issued acts as nobody.
func TestSet_VerbsRefuseAnIdentityTheInventoryNeverIssued(t *testing.T) {
	inv := NewInventory()
	var nobody ActorID

	_, err := inv.Establish(nobody, acctKV)
	refusedUnder(t, err, ReqActorOwnsVerb)

	refusedUnder(t, inv.AddMember(nobody, acctKV), ReqActorOwnsVerb)

	builder := inv.IssueActor(Builder, "test-builder")
	key := establishedSet(t, inv, builder, acctKV)
	refusedUnder(t, inv.PublishSet(nobody, key), ReqActorOwnsVerb)
	refusedUnder(t, inv.Invalidate(nobody, key), ReqActorOwnsVerb)
}

// An identity carries the one role it was issued for, so a subsystem cannot
// reach a verb that belongs to another.
func TestSet_AnIdentityActsOnlyInTheRoleItWasIssued(t *testing.T) {
	inv := NewInventory()
	builder := inv.IssueActor(Builder, "test-builder")
	key := establishedSet(t, inv, builder, acctKV)

	refusedUnder(t, inv.Retire(builder, key), ReqActorOwnsVerb)
	refusedUnder(t, inv.Invalidate(builder, key), ReqActorOwnsVerb)

	merger := inv.IssueActor(Merger, "test-merger")
	if err := inv.Retire(merger, key); err != nil {
		t.Fatalf("Retire by the merger: %v", err)
	}
}

// Two subsystems in the same role are two identities, which is the point of
// issuing them: provenance says which one acted, not merely what it was.
func TestSet_IdentitiesInTheSameRoleAreDistinct(t *testing.T) {
	inv := NewInventory()
	a := inv.IssueActor(Builder, "collate")
	b := inv.IssueActor(Builder, "v4-tail-retire")

	if a == b {
		t.Fatal("two issued identities are the same value")
	}
	if a.Role() != Builder || b.Role() != Builder {
		t.Fatalf("roles %s / %s, want Builder", a.Role(), b.Role())
	}
	if a.String() == b.String() {
		t.Fatalf("both identities print as %q", a.String())
	}
}

// actor issues an identity for a role. Tests that are not about identity use
// it so the verb under test is the one being exercised.
func actor(inv *Inventory, role Actor) ActorID { return inv.IssueActor(role, "test") }
