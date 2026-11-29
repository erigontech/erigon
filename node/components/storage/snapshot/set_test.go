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
	"sort"
	"testing"
)

// A coordinate is not a set: a domain's .kv, its history .v and its index .ef
// all cover (accounts, from, to), and none of them is a member of the others.
// The set is the coordinate plus the kind of primary it is built around.
func TestSetKeyOf_OneCoordinateCarriesIndependentSets(t *testing.T) {
	keys := map[string]SetKey{}
	for _, name := range []string{
		"domain/v2.0-accounts.352-368.kv",
		"history/v1.1-accounts.352-368.v",
		"idx/v1.1-accounts.352-368.ef",
	} {
		k, ok := SetKeyOf(name)
		if !ok {
			t.Fatalf("SetKeyOf(%q) declined the name", name)
		}
		if prev, dup := keys[k.Primary]; dup {
			t.Fatalf("%s and %s share a set key %v", name, prev, k)
		}
		keys[k.Primary] = k
	}
	if len(keys) != 3 {
		t.Fatalf("three primaries collapsed into %d sets", len(keys))
	}
}

// Every member names the set it belongs to, whatever version prefix it
// carries and whichever subdirectory it lives in.
func TestSetKeyOf_EveryMemberNamesItsSet(t *testing.T) {
	for _, tc := range []struct{ primary string }{
		{"domain/v2.0-accounts.352-368.kv"},
		{"domain/v2.2-commitment.330-331.kv"},
		{"history/v1.1-accounts.352-368.v"},
		{"idx/v1.1-accounts.352-368.ef"},
		{"v1.1-003800-003900-transactions.seg"},
	} {
		t.Run(tc.primary, func(t *testing.T) {
			want, ok := SetKeyOf(tc.primary)
			if !ok {
				t.Fatalf("SetKeyOf(%q) declined the primary", tc.primary)
			}
			members, ok := Members(tc.primary)
			if !ok {
				t.Fatalf("Members(%q) declined the primary", tc.primary)
			}
			for _, m := range members {
				got, ok := SetKeyOf(m.Name)
				if !ok {
					t.Errorf("SetKeyOf(%q) declined a declared member", m.Name)
					continue
				}
				if got != want {
					t.Errorf("%s belongs to %v, want %v", m.Name, got, want)
				}
			}
		})
	}
}

// A segment's indexes are named after the index rather than the segment, so
// the name alone carries a different coordinate type than its primary does.
func TestSetKeyOf_ASegmentsSecondIndexNamesTheSegmentsSet(t *testing.T) {
	want, ok := SetKeyOf("v1.1-003800-003900-transactions.seg")
	if !ok {
		t.Fatal("SetKeyOf declined the segment")
	}
	got, ok := SetKeyOf("v2.0-003800-003900-transactions-to-block.idx")
	if !ok {
		t.Fatal("SetKeyOf declined the second index")
	}
	if got != want {
		t.Fatalf("the second index belongs to %v, want %v", got, want)
	}
}

// Names that are not part of a set are declined rather than invented for.
func TestSetKeyOf_DeclinesWhatIsNotAMember(t *testing.T) {
	for _, name := range []string{"erigondb.toml", "salt-blocks.txt", "", "nonsense"} {
		if k, ok := SetKeyOf(name); ok {
			t.Errorf("SetKeyOf(%q) claimed set %v", name, k)
		}
	}
}

const acctKV = "domain/v4.0-accounts.146093750-146403419.kv"

func mustEstablish(t *testing.T, inv *Inventory, a ActorID, primary string) SetKey {
	t.Helper()
	key, err := inv.Establish(a, primary)
	if err != nil {
		t.Fatalf("Establish(%s, %q): %v", a, primary, err)
	}
	return key
}

func refusedUnder(t *testing.T, err error, req string) {
	t.Helper()
	if err == nil {
		t.Fatalf("permitted; want a refusal under %q", req)
	}
	var v *SetViolation
	if !errorAs(err, &v) {
		t.Fatalf("want a SetViolation, got %v", err)
	}
	if v.Requirement != req {
		t.Fatalf("refused under %q, want %q (%s)", v.Requirement, req, err)
	}
}

// A set must become readable in one step, with every declared member present.
func TestSet_PublishRefusesAPartialSet(t *testing.T) {
	inv := NewInventory()
	key := mustEstablish(t, inv, actor(inv, Builder), acctKV)

	if err := inv.AddMember(actor(inv, Builder), acctKV); err != nil {
		t.Fatal(err)
	}
	refusedUnder(t, inv.PublishSet(actor(inv, Builder), key), ReqAtomicEstablish)
	if got := inv.StateOf(key); got != SetEstablishing {
		t.Fatalf("state %s after a refused publish, want Establishing", got)
	}
}

// The converse: with every declared member present the set publishes, so the
// rule above cannot be satisfied by refusing everything.
func TestSet_PublishAcceptsACompleteSet(t *testing.T) {
	inv := NewInventory()
	key := mustEstablish(t, inv, actor(inv, Builder), acctKV)

	members, _ := Members(acctKV)
	for _, m := range members {
		if err := inv.AddMember(actor(inv, Builder), m.Name); err != nil {
			t.Fatalf("AddMember(%q): %v", m.Name, err)
		}
	}
	if err := inv.PublishSet(actor(inv, Builder), key); err != nil {
		t.Fatalf("PublishSet: %v", err)
	}
	if got := inv.StateOf(key); got != SetComplete {
		t.Fatalf("state %s after publishing a complete set, want Complete", got)
	}
}

// Nothing may create a member of a set that does not exist. That is the shape
// of every accessor builder that takes two path strings.
func TestSet_AddRefusesAMemberOfNoSet(t *testing.T) {
	inv := NewInventory()
	refusedUnder(t, inv.AddMember(actor(inv, Builder), "domain/v4.0-accounts.146093750-146403419.bt"),
		ReqNoBirthDuringDeath)
}

// Membership is declared once, at Establish, and a set does not acquire a
// member afterwards.
func TestSet_AddRefusesWhatTheSetDoesNotDeclare(t *testing.T) {
	inv := NewInventory()
	mustEstablish(t, inv, actor(inv, Builder), acctKV)
	refusedUnder(t, inv.AddMember(actor(inv, Builder), "domain/v4.0-accounts.146093750-146403419.kvi"),
		ReqMembershipDeclared)
}

// A replacement of a live set is a new generation, which means destroying the
// old one first — not a second Establish over it.
func TestSet_EstablishRefusesOverALiveGeneration(t *testing.T) {
	inv := NewInventory()
	mustEstablish(t, inv, actor(inv, Builder), acctKV)
	_, err := inv.Establish(actor(inv, Downloader), acctKV)
	refusedUnder(t, err, ReqGenerationBinding)
}

// An observer may not mutate: the directory sweep is there to see what is on
// disk, not to decide a set exists.
func TestSet_EstablishRefusesANonProducer(t *testing.T) {
	inv := NewInventory()
	_, err := inv.Establish(actor(inv, Sweep), acctKV)
	refusedUnder(t, err, ReqActorOwnsVerb)
}

func errorAs(err error, target any) bool { return errors.As(err, target) }

// establishedSet brings a set all the way to Complete, which is the starting
// point of every destruction test.
func establishedSet(t *testing.T, inv *Inventory, a ActorID, primary string) SetKey {
	t.Helper()
	key := mustEstablish(t, inv, a, primary)
	members, _ := Members(primary)
	for _, m := range members {
		if err := inv.AddMember(a, m.Name); err != nil {
			t.Fatalf("AddMember(%q): %v", m.Name, err)
		}
	}
	if err := inv.PublishSet(a, key); err != nil {
		t.Fatalf("PublishSet: %v", err)
	}
	return key
}

func memberNames(t *testing.T, primary string, roles ...SetRole) []string {
	t.Helper()
	members, ok := Members(primary)
	if !ok {
		t.Fatalf("Members(%q) declined the primary", primary)
	}
	var out []string
	for _, m := range members {
		for _, r := range roles {
			if m.Role == r {
				out = append(out, m.Name)
			}
		}
	}
	return out
}

// A set must be destroyed leaving no member behind. The merge that unlinked a
// primary and left its accessors is the 2026-11-12 Phase 5 failure.
func TestSet_FinishRefusesWhileAnAccessorSurvives(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	if err := inv.Retire(actor(inv, Merger), key); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{acctKV, acctKV + ".torrent"} {
		if err := inv.RemoveMember(actor(inv, Merger), name); err != nil {
			t.Fatal(err)
		}
	}
	refusedUnder(t, inv.FinishSet(actor(inv, Merger), key), ReqAtomicDestroy)
}

// The metainfo is a member: a sidecar left behind condemns the replacement of
// the file it described, and nothing heals it.
func TestSet_FinishRefusesWhileASidecarSurvives(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Downloader), acctKV)

	if err := inv.Invalidate(actor(inv, Validator), key); err != nil {
		t.Fatal(err)
	}
	for _, name := range memberNames(t, acctKV, RolePrimary, RoleAccessor) {
		if err := inv.RemoveMember(actor(inv, Validator), name); err != nil {
			t.Fatal(err)
		}
	}
	refusedUnder(t, inv.FinishSet(actor(inv, Validator), key), ReqAtomicDestroy)
}

// The converse: a destruction that leaves nothing behind completes, and the
// coordinate may then be established again as a new generation.
func TestSet_AWholeDestructionReturnsTheSetToAbsent(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	if err := inv.Retire(actor(inv, Merger), key); err != nil {
		t.Fatal(err)
	}
	for _, name := range memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo) {
		if err := inv.RemoveMember(actor(inv, Merger), name); err != nil {
			t.Fatalf("RemoveMember(%q): %v", name, err)
		}
	}
	if err := inv.FinishSet(actor(inv, Merger), key); err != nil {
		t.Fatalf("FinishSet: %v", err)
	}
	if got := inv.StateOf(key); got != SetAbsent {
		t.Fatalf("state %s after a whole destruction, want Absent", got)
	}

	mustEstablish(t, inv, actor(inv, Builder), acctKV)
	if got := inv.GenerationOf(key); got != 2 {
		t.Fatalf("generation %d after re-establish, want 2", got)
	}
}

// Nothing may create a member of a set that is being destroyed. A global
// accessor build works from a snapshot of what was live when it started.
func TestSet_AddRefusesAMemberOfADyingSet(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	if err := inv.Retire(actor(inv, Merger), key); err != nil {
		t.Fatal(err)
	}
	bt := "domain/v4.0-accounts.146093750-146403419.bt"
	if err := inv.RemoveMember(actor(inv, Merger), bt); err != nil {
		t.Fatal(err)
	}
	refusedUnder(t, inv.AddMember(actor(inv, Builder), bt), ReqNoBirthDuringDeath)
}

// A member is unlinked during a destruction and at no other time.
func TestSet_RemoveRefusesOutsideADestruction(t *testing.T) {
	inv := NewInventory()
	establishedSet(t, inv, actor(inv, Builder), acctKV)
	refusedUnder(t, inv.RemoveMember(actor(inv, Merger), acctKV), ReqAtomicDestroy)
}

// Each destruction belongs to its own actor: a merge supersedes, a validator
// rejects, and neither speaks for the other.
func TestSet_DestructionBelongsToItsActor(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)
	refusedUnder(t, inv.Retire(actor(inv, Validator), key), ReqActorOwnsVerb)
	refusedUnder(t, inv.Invalidate(actor(inv, Merger), key), ReqActorOwnsVerb)
}

// A set is readable in Complete and in no other state, so no reader and no
// peer can observe one that is still being assembled.
func TestSet_OpenRefusesASetStillBeingEstablished(t *testing.T) {
	inv := NewInventory()
	key := mustEstablish(t, inv, actor(inv, Downloader), acctKV)
	if err := inv.AddMember(actor(inv, Downloader), acctKV); err != nil {
		t.Fatal(err)
	}
	_, err := inv.OpenSet(key)
	refusedUnder(t, err, ReqAtomicEstablish)
}

// The converse: a Complete set opens, reads every member it declared, and
// closes.
func TestSet_AReaderSeesTheWholeSetItOpened(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	h, err := inv.OpenSet(key)
	if err != nil {
		t.Fatalf("OpenSet: %v", err)
	}
	seen, err := inv.ReadSet(h)
	if err != nil {
		t.Fatalf("ReadSet: %v", err)
	}
	if want := memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo); len(seen) != len(want) {
		t.Fatalf("reader saw %d members, want %d", len(seen), len(want))
	}
	if err := inv.CloseSet(h); err != nil {
		t.Fatalf("CloseSet: %v", err)
	}
}

// Nothing may rewrite the bytes of a member anything holds open. A peer
// serving the file counts as holding it open.
func TestSet_RewriteRefusedUnderAHeldReader(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Downloader), acctKV)

	h, err := inv.OpenSet(key)
	if err != nil {
		t.Fatal(err)
	}
	refusedUnder(t, inv.RewriteMember(actor(inv, Downloader), acctKV), ReqNoRewriteUnderRead)

	if err := inv.CloseSet(h); err != nil {
		t.Fatal(err)
	}
	if err := inv.RewriteMember(actor(inv, Downloader), acctKV); err != nil {
		t.Fatalf("rewrite refused with no reader holding the set: %v", err)
	}
}

// A generation must not be destroyed while a reader holds it, which is what
// makes a mixed primary/accessor pair unrepresentable rather than merely
// unlikely.
func TestSet_DestructionRefusedWhileAReaderHoldsTheSet(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	h, err := inv.OpenSet(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := inv.Retire(actor(inv, Merger), key); err != nil {
		t.Fatal(err)
	}
	for _, name := range memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo) {
		if err := inv.RemoveMember(actor(inv, Merger), name); err != nil {
			t.Fatal(err)
		}
	}
	refusedUnder(t, inv.FinishSet(actor(inv, Merger), key), ReqGenerationBinding)

	if err := inv.CloseSet(h); err != nil {
		t.Fatal(err)
	}
	if err := inv.FinishSet(actor(inv, Merger), key); err != nil {
		t.Fatalf("FinishSet refused after the reader closed: %v", err)
	}
}

// orphansIn names the accessors the inventory holds whose primary it does not:
// the Phase 5 disk-clean assertion, asked of the in-memory model.
func orphansIn(inv *Inventory) []string {
	primaries := map[SetKey]bool{}
	for _, e := range inv.AllLocalFiles() {
		if k, ok := SetKeyOf(e.Name); ok && HasAccessors(e.Name) {
			primaries[k] = true
		}
	}
	var out []string
	for _, e := range inv.AllLocalFiles() {
		if HasAccessors(e.Name) {
			continue
		}
		if k, ok := SetKeyOf(e.Name); ok && !primaries[k] {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

func addLocal(t *testing.T, inv *Inventory, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := inv.AddFile(&FileEntry{Name: name, Local: true}); err != nil {
			t.Fatalf("AddFile(%q): %v", name, err)
		}
	}
}

// A set is destroyed leaving no member behind. Dropping the primary and
// keeping the files built from it is the orphan the disk-clean assertion
// counts.
func TestInventory_RemovingAPrimaryTakesItsSet(t *testing.T) {
	inv := NewInventory()
	members := memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo)
	addLocal(t, inv, members...)

	inv.RemoveFile(acctKV)

	if got := orphansIn(inv); len(got) != 0 {
		t.Fatalf("removing the primary left %v behind", got)
	}
	for _, name := range members {
		if _, ok := inv.GetByName(name); ok {
			t.Errorf("%s survived its primary", name)
		}
	}
}

// RetireFile is the merge's removal and destroys the set the same way.
func TestInventory_RetiringAPrimaryTakesItsSet(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo)...)

	inv.RetireFile(acctKV)

	if got := orphansIn(inv); len(got) != 0 {
		t.Fatalf("retiring the primary left %v behind", got)
	}
}

// The cascade runs one way only: an accessor can be dropped on its own, to be
// rebuilt, without destroying the set it belongs to.
func TestInventory_RemovingAnAccessorLeavesTheSetStanding(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo)...)

	bt := "domain/v4.0-accounts.146093750-146403419.bt"
	inv.RemoveFile(bt)

	if _, ok := inv.GetByName(acctKV); !ok {
		t.Fatal("removing an accessor took the primary with it")
	}
	if _, ok := inv.GetByName("domain/v4.0-accounts.146093750-146403419.kvei"); !ok {
		t.Fatal("removing one accessor took its peer with it")
	}
}

// One coordinate carries independent sets, so removing a domain's .kv must not
// take the history and index files covering the same range.
func TestInventory_RemovingAPrimaryLeavesTheOtherSetsAtItsCoordinate(t *testing.T) {
	inv := NewInventory()
	addLocal(t, inv, memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo)...)
	const histV = "history/v4.0-accounts.146093750-146403419.v"
	addLocal(t, inv, memberNames(t, histV, RolePrimary, RoleAccessor, RoleMetainfo)...)

	inv.RemoveFile(acctKV)

	if _, ok := inv.GetByName(histV); !ok {
		t.Fatal("removing the domain primary took the history set with it")
	}
}

// RetireFile and ClearRetired are the path production takes through the same
// state machine the verbs guard. A destruction ends when the set is gone, not
// when the first corpse is swept off the disk: FinishSet refuses to end one
// that leaves members behind, and the production path must refuse it too.
func TestSet_ClearRetiredLeavesADestructionOpenWhileMembersRemain(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)

	inv.RetireFile(acctKV)
	if got := inv.StateOf(key); got != SetRetiring {
		t.Fatalf("state %s after RetireFile, want Retiring", got)
	}

	inv.ClearRetired(acctKV)

	inv.mu.RLock()
	left := inv.sets[key].remaining()
	inv.mu.RUnlock()

	if got := inv.StateOf(key); got == SetAbsent {
		t.Fatalf("%s ended its destruction leaving %v behind", key, left)
	}
}

// The other half of the same rule: once every member is off the disk the
// destruction is over and the names are free for whatever takes them next.
func TestSet_ClearRetiredEndsTheDestructionOnceNothingRemains(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)
	inv.RetireFile(acctKV)

	for _, m := range memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo) {
		inv.ClearRetired(m)
	}

	if got := inv.StateOf(key); got != SetAbsent {
		t.Fatalf("state %s after the last member went, want Absent", got)
	}
}

// A destruction is over when nothing of the set is left, and a reader holding
// the generation is something left. FinishSet refuses on that ground; the
// production path reaches the same end state and must refuse on it too.
func TestSet_ClearRetiredLeavesADestructionOpenWhileAReaderHoldsIt(t *testing.T) {
	inv := NewInventory()
	key := establishedSet(t, inv, actor(inv, Builder), acctKV)
	hold, err := inv.OpenSet(key)
	if err != nil {
		t.Fatalf("OpenSet: %v", err)
	}
	inv.RetireFile(acctKV)

	for _, m := range memberNames(t, acctKV, RolePrimary, RoleAccessor, RoleMetainfo) {
		inv.ClearRetired(m)
	}

	if got := inv.StateOf(key); got == SetAbsent {
		t.Fatalf("%s ended its destruction under a live reader", key)
	}
	if err := inv.CloseSet(hold); err != nil {
		t.Fatalf("CloseSet: %v", err)
	}
}

// RetireFile is the merger reporting that a set it consolidated is on its way
// off the disk. A name the inventory never held names no such set, and the
// retirement it would start is one nothing can end: the sweep clears a
// retirement through the members it marked in flux, and a set that lost
// nothing marked none. The disk scan then skips the file for the life of the
// process.
func TestSet_RetireFileDoesNotRetireASetTheInventoryNeverHeld(t *testing.T) {
	inv := NewInventory()

	inv.RetireFile(acctKV)

	if inv.IsRetired(acctKV) {
		t.Fatalf("%s retired without the inventory ever having held it", acctKV)
	}
}

// Every retirement must be endable. The sweep ends one by clearing the members
// it marked in flux, so a Retiring set that names none can never leave that
// state, and IsRetired hides its files from the disk scan forever.
func TestSet_EveryRetirementNamesSomethingTheSweepCanClear(t *testing.T) {
	inv := NewInventory()
	if err := inv.AddFile(&FileEntry{Name: acctKV, Local: true}); err != nil {
		t.Fatalf("AddFile: %v", err)
	}

	inv.RetireFile(acctKV)

	if !inv.IsRetired(acctKV) {
		t.Fatalf("%s was held and consolidated away, but is not retired", acctKV)
	}
	if len(inv.RetiredNames()) == 0 {
		t.Fatalf("%s is retiring with nothing for the sweep to clear", acctKV)
	}
}
