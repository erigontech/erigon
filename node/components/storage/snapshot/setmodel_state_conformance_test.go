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
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/erigontech/erigon/node/components/storage/snapshot/setmodel"
)

// The membership conformance tests measure what a set is. These measure what
// happens to one: the real Inventory is driven through the same eleven
// interleavings, in the verbs it actually has, and the outcome is read off its
// own state. Each records a gap and fails loudly if that gap closes, so the
// baseline cannot silently drift once the fix lands.

// invDriver replays a scenario against a real Inventory. Where the Inventory
// has no verb for one of the model's, the driver records that instead of
// inventing one — a verb the component cannot express is the measurement.
type invDriver struct {
	inv      *Inventory
	views    map[Coordinate][]*InventoryView
	unmapped map[string]int
}

func newInvDriver() *invDriver {
	return &invDriver{
		inv:      NewInventory(),
		views:    map[Coordinate][]*InventoryView{},
		unmapped: map[string]int{},
	}
}

func coordOf(c setmodel.Coordinate) Coordinate {
	return Coordinate{Type: c.Type, From: c.From, To: c.To}
}

func (d *invDriver) noVerb(v setmodel.Verb) error {
	d.unmapped[v.String()]++
	return nil
}

func (d *invDriver) Establish(setmodel.Actor, setmodel.Coordinate, []setmodel.Member) error {
	return d.noVerb(setmodel.VerbEstablish)
}
func (d *invDriver) Retire(setmodel.Actor, setmodel.Coordinate) error {
	return d.noVerb(setmodel.VerbRetire)
}
func (d *invDriver) Invalidate(setmodel.Actor, setmodel.Coordinate) error {
	return d.noVerb(setmodel.VerbInvalidate)
}
func (d *invDriver) Finish(setmodel.Actor, setmodel.Coordinate) error {
	return d.noVerb(setmodel.VerbFinish)
}

func (d *invDriver) Add(_ setmodel.Actor, _ setmodel.Coordinate, name string) error {
	return d.inv.AddFile(&FileEntry{Name: name, Local: true, Size: 1})
}

func (d *invDriver) Publish(_ setmodel.Actor, c setmodel.Coordinate) error {
	for _, name := range d.filesAt(c) {
		d.inv.MarkAdvertisable(name)
	}
	return nil
}

func (d *invDriver) Remove(_ setmodel.Actor, _ setmodel.Coordinate, name string) error {
	d.inv.RetireFile(name)
	return nil
}

func (d *invDriver) Rewrite(_ setmodel.Actor, _ setmodel.Coordinate, name string) error {
	return d.inv.AddFile(&FileEntry{Name: name, Local: true, Size: 2})
}

func (d *invDriver) Open(c setmodel.Coordinate) error {
	d.views[coordOf(c)] = append(d.views[coordOf(c)], d.inv.View())
	return nil
}

func (d *invDriver) Close(c setmodel.Coordinate) error {
	held := d.views[coordOf(c)]
	if len(held) == 0 {
		return setmodel.ErrUnknownSet
	}
	held[len(held)-1].Close()
	d.views[coordOf(c)] = held[:len(held)-1]
	return nil
}

func (d *invDriver) Read(c setmodel.Coordinate) error {
	held := d.views[coordOf(c)]
	if len(held) == 0 {
		return setmodel.ErrUnknownSet
	}
	for _, name := range d.filesAt(c) {
		held[len(held)-1].Get(name)
	}
	return nil
}

// filesAt names the entries the inventory holds at a coordinate.
func (d *invDriver) filesAt(c setmodel.Coordinate) []string {
	var out []string
	for _, e := range d.inv.AllLocalFiles() {
		if cc, ok := CoordinateOf(e.Name); ok && cc == coordOf(c) {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (d *invDriver) closeAll() {
	for c, held := range d.views {
		for _, v := range held {
			v.Close()
		}
		delete(d.views, c)
	}
}

// orphansIn names the accessors the inventory holds whose primary it does not:
// the Phase 5 disk-clean assertion, asked of the in-memory model.
func orphansIn(inv *Inventory) []string {
	primaries := map[Coordinate]bool{}
	for _, e := range inv.AllLocalFiles() {
		if c, ok := CoordinateOf(e.Name); ok && HasAccessors(e.Name) {
			primaries[c] = true
		}
	}
	var out []string
	for _, e := range inv.AllLocalFiles() {
		if !isAccessorExt(filepath.Ext(e.Name)) {
			continue
		}
		if c, ok := CoordinateOf(e.Name); ok && !primaries[c] {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

func scenarioNamed(t *testing.T, name string) setmodel.Scenario {
	t.Helper()
	for _, sc := range setmodel.Scenarios() {
		if sc.Name == name {
			return sc
		}
	}
	t.Fatalf("no scenario named %q", name)
	return setmodel.Scenario{}
}

func runAgainstInventory(t *testing.T, sc setmodel.Scenario) *invDriver {
	t.Helper()
	d := newInvDriver()
	if err := sc.Run(d); err != nil {
		t.Fatalf("inventory refused %q: %v", sc.Name, err)
	}
	d.closeAll()
	return d
}

// Four of the model's eleven verbs are about a set rather than a file, and the
// Inventory has none of them: nothing says a set is starting, nothing says one
// is being destroyed, nothing says destruction is done. That is why atomicity
// has been patched at each site instead of enforced once.
func TestStateConformance_InventoryHasNoSetLevelVerb_KnownGap(t *testing.T) {
	d := newInvDriver()
	for _, sc := range setmodel.Scenarios() {
		_ = sc.Run(d)
	}
	d.closeAll()

	var missing []string
	for verb := range d.unmapped {
		missing = append(missing, verb)
	}
	sort.Strings(missing)

	want := []string{"Establish", "Finish", "Invalidate", "Retire"}
	if !slices.Equal(missing, want) {
		t.Fatalf("the set-level verbs the Inventory lacks are now %v, want %v — "+
			"a verb gained or lost changes what this baseline measures", missing, want)
	}
	t.Logf("gap: Inventory has no counterpart for %v", missing)
}

// Every interleaving the model refuses, the Inventory performs.
func TestStateConformance_InventoryRefusesNoScenario_KnownGap(t *testing.T) {
	var refused []string
	for _, sc := range setmodel.Scenarios() {
		d := newInvDriver()
		if err := sc.Run(d); err != nil {
			refused = append(refused, sc.Name)
		}
		d.closeAll()
	}
	if len(refused) > 0 {
		t.Fatalf("the Inventory now refuses %v — tighten this test to assert which "+
			"requirements it enforces", refused)
	}
	t.Logf("gap: 0 of %d scenarios refused", len(setmodel.Scenarios()))
}

// Requirement atomic-destroy. The merge retires the primary and the accessors
// stay: the 2026-11-12 Phase 5 failure, at unit scale.
func TestStateConformance_RetiringAPrimaryLeavesItsAccessors_KnownGap(t *testing.T) {
	d := runAgainstInventory(t, scenarioNamed(t, "merge retires the primary and leaves the accessors"))

	orphans := orphansIn(d.inv)
	if len(orphans) == 0 {
		t.Fatal("the Inventory no longer holds orphan accessors after a partial retire — " +
			"requirement atomic-destroy is met; assert that instead")
	}
	for _, want := range []string{".bt", ".kvei"} {
		if !slices.ContainsFunc(orphans, func(n string) bool { return strings.HasSuffix(n, want) }) {
			t.Errorf("expected an orphaned %s; got %v", want, orphans)
		}
	}
	t.Logf("gap: %d orphan accessors survive the retire: %v", len(orphans), orphans)
}

// Requirement atomic-destroy, the sidecar half. Invalidation removes the bytes
// and the metainfo stays, so nothing can mint a replacement hash.
func TestStateConformance_InvalidationLeavesTheMetainfoBehind_KnownGap(t *testing.T) {
	d := runAgainstInventory(t, scenarioNamed(t, "invalidation discards the data but leaves the metainfo"))

	left := d.filesAt(setmodel.Coordinate{Type: "accounts", From: 146093750, To: 146403419})
	if len(left) == 0 {
		t.Fatal("invalidation now leaves nothing behind — requirement atomic-destroy is met")
	}
	for _, name := range left {
		if !strings.HasSuffix(name, ".torrent") {
			t.Errorf("expected only sidecars to survive; %s did too", name)
		}
	}
	t.Logf("gap: %d sidecars survive an invalidation: %v", len(left), left)
}

// Requirement atomic-establish. A primary is advertisable while the accessors
// built from it do not exist, so a peer can be offered half a set.
func TestStateConformance_APartialSetIsAdvertisable_KnownGap(t *testing.T) {
	d := runAgainstInventory(t, scenarioNamed(t, "set published before its accessors exist"))

	const kv = "domain/v4.0-accounts.146093750-146403419.kv"
	e, ok := d.inv.GetByName(kv)
	if !ok {
		t.Fatalf("%s is not in the inventory", kv)
	}
	if !e.Advertisable {
		t.Fatal("the primary is no longer advertisable without its accessors — " +
			"requirement atomic-establish is met")
	}
	if got := AccessorsOf(kv, d.filesAt(setmodel.Coordinate{Type: "accounts", From: 146093750, To: 146403419})); len(got) != 0 {
		t.Fatalf("expected no accessor present; got %v", got)
	}
	t.Log("gap: a primary is advertisable with none of its accessors present")
}

// Requirement metainfo-is-a-member, at the state level. The Inventory does not
// merely omit a sidecar from a set — it cannot tell one from the file it
// hashes, and files them both as primaries of the same coordinate.
func TestStateConformance_ASidecarIsFiledAsAPrimary_KnownGap(t *testing.T) {
	inv := NewInventory()
	const kv = "domain/v4.0-accounts.146093750-146403419.kv"
	for _, name := range []string{kv, kv + ".torrent"} {
		if err := inv.AddFile(&FileEntry{Name: name, Local: true}); err != nil {
			t.Fatal(err)
		}
	}
	sidecar, ok := inv.GetByName(kv + ".torrent")
	if !ok {
		t.Fatal("the sidecar was not admitted at all")
	}
	if sidecar.Kind != KindKV {
		t.Fatalf("the sidecar is now filed as %q — it is distinguishable; "+
			"assert its true kind instead", sidecar.Kind)
	}
	primary, _ := inv.GetByName(kv)
	if sidecar.Domain != primary.Domain || sidecar.FromTxNum != primary.FromTxNum {
		t.Fatal("the sidecar no longer shares the primary's coordinate")
	}
	t.Logf("gap: %s is filed as a primary of %s", filepath.Base(sidecar.Name), sidecar.Domain)
}

// Requirement generation-binding. A held view pins a clone of the record, not
// the bytes: the reader keeps reading a file that has been rewritten under it,
// and the Inventory reports the hold as honoured.
func TestStateConformance_AHeldViewPinsTheRecordNotTheBytes_KnownGap(t *testing.T) {
	d := runAgainstInventory(t, scenarioNamed(t, "member's bytes are rewritten while a reader holds the set"))

	const kv = "domain/v4.0-accounts.146093750-146403419.kv"
	e, ok := d.inv.GetByName(kv)
	if !ok {
		t.Fatalf("%s is not in the inventory", kv)
	}
	if e.Size != 2 {
		t.Fatalf("the rewrite was refused while a view was held (Size=%d) — "+
			"requirement no-rewrite-under-reader is met", e.Size)
	}
	t.Log("gap: a member was rewritten under a held view; nothing recorded a generation")
}

// The converse of the orphan measurements: a set whose members are all present
// reports none, and one the Inventory never held reports none either. Without
// this the gap numbers above could come from a check that answers anything.
func TestStateConformance_ACompleteSetHasNoOrphans(t *testing.T) {
	inv := NewInventory()
	const base = "domain/v4.0-accounts.146093750-146403419"
	for _, name := range []string{base + ".kv", base + ".bt", base + ".kvei"} {
		if err := inv.AddFile(&FileEntry{Name: name, Local: true}); err != nil {
			t.Fatal(err)
		}
	}
	if got := orphansIn(inv); len(got) != 0 {
		t.Fatalf("complete set reported orphans: %v", got)
	}
	if got := orphansIn(NewInventory()); len(got) != 0 {
		t.Fatalf("empty inventory reported orphans: %v", got)
	}

	inv.RetireFile(base + ".kv")
	if got := orphansIn(inv); len(got) != 2 {
		t.Fatalf("removing the primary left %v, want both accessors orphaned", got)
	}
}
