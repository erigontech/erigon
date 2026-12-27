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

// Being in flux is a property of the set, not of the name that happened to be
// marked. A primary removed for local rebuild takes its accessors with it, so
// fetching one of them from a peer fetches a member of a set that is about to
// be replaced.
func TestInventory_ProducingCoversEveryMemberOfTheSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	inv.RemoveFile(acctKV)

	for _, name := range members {
		if !inv.IsProducing(name) {
			t.Errorf("IsProducing(%q) = false; the set is being rebuilt", name)
		}
	}
}

// The same for the other direction: a merge consolidating a primary away
// consolidates away everything built from it, so a scan rediscovering an
// accessor of a retired set has found a corpse.
func TestInventory_RetiredCoversEveryMemberOfTheSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	inv.RetireFile(acctKV)

	for _, name := range members {
		if !inv.IsRetired(name) {
			t.Errorf("IsRetired(%q) = false; the set was consolidated away", name)
		}
	}
}

// A producer in flight covers the set it is producing: a torrent minted over
// a sibling member describes bytes that are still moving.
func TestInventory_BuildMarkCoversEveryMemberOfTheSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)

	inv.MarkProducing(acctKV)
	for _, name := range members {
		if !inv.IsProducing(name) {
			t.Errorf("IsProducing(%q) = false while its set is being written", name)
		}
	}

	inv.ClearProducing(acctKV)
	for _, name := range members {
		if inv.IsProducing(name) {
			t.Errorf("IsProducing(%q) = true after the producer finished", name)
		}
	}
}

// A reader holds a set, not a name. Dropping a primary under a live reader
// defers the whole set: an accessor evicted while its primary is still being
// read leaves the reader with a view it cannot resolve.
func TestInventory_AHeldViewDefersTheWholeSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	view := inv.View()
	inv.RemoveFile(acctKV)

	deferred := map[string]bool{}
	for _, name := range inv.PendingDeletes() {
		deferred[name] = true
	}
	for _, name := range members {
		if !deferred[name] {
			t.Errorf("%q was evicted while a reader held its set", name)
		}
	}

	view.Close()
	if left := inv.PendingDeletes(); len(left) != 0 {
		t.Fatalf("closing the last reader left %v deferred", left)
	}
}

// The inventory holds the same file under either spelling — the disk scan adds
// "domain/x.kv", other paths add "x.kv" — so flux membership cannot be keyed by
// the spelling a caller happened to use. A member removed under one and
// regained under the other left its set in flux for good, and nothing may mint
// a torrent for a set in flux.
func TestInventory_FluxSurvivesARespellingOfTheName(t *testing.T) {
	const (
		bare     = "v4.0-accounts.146093750-146403419.kvei"
		prefixed = "domain/" + bare
	)

	inv := NewInventory()
	addLocal(t, inv, bare)
	inv.RemoveFile(bare)
	if !inv.IsProducing(prefixed) {
		t.Fatalf("IsProducing = false right after the removal; the set is in flux")
	}

	addLocal(t, inv, prefixed)

	if inv.IsProducing(prefixed) {
		t.Errorf("IsProducing(%q) = true after the member came back; the set is stuck in flux and can never be advertised", prefixed)
	}
}

// Minting a torrent is unsafe only while a producer's writes are still
// landing: a hash taken over moving bytes describes a file that will not
// exist. A member removed with intent to rebuild is a hole in the set, not a
// write in progress, and nothing closes that hole if the rebuild never runs.
// Deferring on it silences the seed of every sibling whose bytes are already
// complete, so the two questions are asked separately.
func TestInventory_AStalledRebuildIsNotAWriteInProgress(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	accessor := members[len(members)-1]
	inv.RemoveFile(accessor)

	if !inv.IsProducing(acctKV) {
		t.Fatalf("IsProducing(%q) = false; the set still has a hole to fill", acctKV)
	}
	if inv.IsWriting(acctKV) {
		t.Errorf("IsWriting(%q) = true; no producer is writing this set", acctKV)
	}

	inv.MarkProducing(acctKV)
	if !inv.IsWriting(acctKV) {
		t.Errorf("IsWriting(%q) = false while a producer is writing its set", acctKV)
	}
	inv.ClearProducing(acctKV)
	if inv.IsWriting(acctKV) {
		t.Errorf("IsWriting(%q) = true after the producer finished", acctKV)
	}
}

// Retracting an intent to rebuild releases the whole set, not the name that was
// asked about: a rebuild that will not run leaves every member of the set
// fetchable, or the hole is never filled by anybody.
func TestInventory_AbandonRebuildReleasesTheWholeSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	inv.RemoveFile(acctKV)
	if !inv.AbandonRebuild(acctKV) {
		t.Fatalf("AbandonRebuild(%q) = false; nothing is writing the set", acctKV)
	}

	for _, name := range members {
		if inv.IsProducing(name) {
			t.Errorf("IsProducing(%q) = true after the rebuild was abandoned", name)
		}
	}
}

// A producer part-way through the set still owns it. Releasing the name here
// would let a peer's copy land over bytes that are still moving.
func TestInventory_AbandonRebuildIsRefusedWhileAProducerWrites(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor)...)

	inv.RemoveFile(acctKV)
	inv.MarkProducing(acctKV)

	if inv.AbandonRebuild(acctKV) {
		t.Errorf("AbandonRebuild(%q) = true while a producer is writing its set", acctKV)
	}
	if !inv.IsProducing(acctKV) {
		t.Errorf("IsProducing(%q) = false; the refused abandon must leave the claim standing", acctKV)
	}
}

// A merge consolidated the set away, so nothing re-materialises it. Releasing
// the name would invite a refetch of a corpse.
func TestInventory_AbandonRebuildIsRefusedForARetiredSet(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor)...)

	inv.RetireFile(acctKV)

	if inv.AbandonRebuild(acctKV) {
		t.Errorf("AbandonRebuild(%q) = true for a set a merge consolidated away", acctKV)
	}
}

// A removal promises a rebuild whatever the inventory happened to be holding
// at the time. A sweep that notices the absence first drops the entry without
// claiming it, and the removal that follows still owes the rebuild — otherwise
// the order of the two decides whether the name is protected.
func TestInventory_RemoveFileClaimsEvenAfterASweepDroppedTheEntry(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor)...)

	inv.ForgetFile(acctKV)
	inv.RemoveFile(acctKV)

	if !inv.IsProducing(acctKV) {
		t.Errorf("IsProducing(%q) = false; a removal claims the name whether or not the entry was still there", acctKV)
	}
}

// Forgetting is how a caller reports a file gone without promising to put it
// back: the entry goes, the name stays fetchable from a peer.
func TestInventory_ForgetFileDropsTheEntryWithoutClaimingIt(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor)
	addLocal(t, inv, members...)

	inv.ForgetFile(acctKV)

	for _, name := range members {
		if _, ok := inv.GetByName(name); ok {
			t.Errorf("%s survived being forgotten", name)
		}
		if inv.IsProducing(name) {
			t.Errorf("IsProducing(%q) = true; forgetting a file promises no rebuild", name)
		}
	}
}

// A producer part-way through the set owns it. A sweep reporting one member
// missing is seeing work in progress, and must not cancel the claim.
func TestInventory_ForgetFileLeavesAStandingClaimAlone(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor)...)

	inv.RemoveFile(acctKV)
	inv.ForgetFile(acctKV)

	if !inv.IsProducing(acctKV) {
		t.Errorf("IsProducing(%q) = false; forgetting a file must not retract another caller's claim", acctKV)
	}
}
