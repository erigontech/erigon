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

package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	dirutil "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func TestDiscoverNewFiles_AddsPrimariesAndAccessorsAtDownloaded(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{
		// primaries
		"v1.0-headers.0-500.seg",
		"v1.0-accounts.0-256.kv",
		"v1.0-history.0-256.v",
		// accessors — also picked up by the disk scan (the post-build
		// OnFilesChange wire fires with nil file paths for missed-accessor
		// builds, so the scan is the only reliable path into Inventory)
		"v1.0-headers.0-500.idx",
		"v1.0-accounts.0-256.kvi",
		"v1.0-accounts.0-256.bt",
		// unknown extension — still skipped
		"random.txt",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte{}, 0o644))
	}

	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)

	for _, name := range []string{
		"v1.0-headers.0-500.seg",
		"v1.0-accounts.0-256.kv",
		"v1.0-history.0-256.v",
		"v1.0-headers.0-500.idx",
		"v1.0-accounts.0-256.kvi",
		"v1.0-accounts.0-256.bt",
	} {
		state, ok := inv.LifecycleState(name)
		require.True(t, ok, "%s must be discovered", name)
		require.Equal(t, snapshot.LifecycleDownloaded, state,
			"%s must land at Downloaded; got %s", name, state)
	}

	_, ok := inv.LifecycleState("random.txt")
	require.False(t, ok, "unknown-extension random.txt must be skipped")
}

func TestDiscoverNewFiles_PreservesExistingState(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.seg"), []byte{}, 0o644))

	inv := snapshot.NewInventory()
	// Pre-populate at Advertisable. Discover must NOT downgrade it
	// (AddFile-replace would; the discover path checks LifecycleState
	// first and skips).
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "a.seg", Local: true, Advertisable: true,
	})

	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)

	state, _ := inv.LifecycleState("a.seg")
	require.Equal(t, snapshot.LifecycleAdvertisable, state,
		"discover must not regress an entry already past Downloaded")
}

// TestSweep_RemovesEntryWhenFileGoneFromDisk pins the merge-retire
// reconciliation: a file discovered Local, then deleted from disk (the
// merger retiring a source file), must be dropped from the inventory on
// the next sweep — otherwise the stale Local entry fails the
// all_files_present validator forever.
func TestSweep_RemovesEntryWhenFileGoneFromDisk(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.seg")
	require.NoError(t, os.WriteFile(path, []byte{}, 0o644))

	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)

	_, ok := inv.LifecycleState("a.seg")
	require.True(t, ok, "file must be discovered while on disk")

	// Merger retires the file: gone from disk.
	require.NoError(t, dirutil.RemoveFile(path))
	d.Sweep(context.Background(), nil)

	_, ok = inv.LifecycleState("a.seg")
	require.False(t, ok, "entry must be dropped once its file is gone from disk")
}

// TestSweep_KeepsDeclaredEntryNotYetOnDisk confirms removeGoneFiles only
// drops Local entries — a declared/downloading file legitimately not yet
// on disk must survive the sweep.
func TestSweep_KeepsDeclaredEntryNotYetOnDisk(t *testing.T) {
	dir := t.TempDir()
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: "pending.seg", Local: false})

	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)

	_, ok := inv.LifecycleState("pending.seg")
	require.True(t, ok, "a not-yet-downloaded entry must not be dropped")
}

func TestDiscoverNewFiles_EmptySnapDirNoOp(t *testing.T) {
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv} // no SnapDir
	d.Sweep(context.Background(), nil)
	// No assertion beyond "didn't panic / didn't error". Empty
	// SnapDir is the production-tooling default.
}

func TestDiscoverNewFiles_MissingDirNoOp(t *testing.T) {
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: "/does/not/exist"}
	d.Sweep(context.Background(), nil)
	// Read error → silent skip; next sweep retries.
}

// TestDiscoverNewFiles_PicksUpConfigAndSubdirs pins the bug-M contract.
// Before the fix, discoverNewFiles filtered top-level entries by
// snapshotPrimaryExts (.seg/.kv/.v/.ef only) AND only scanned the
// top-level dir. As a consequence:
//   - salt-*.txt and erigondb.toml at top-level were silently skipped
//     because their extensions don't match the primary-ext whitelist —
//     so the publisher's inventory had no salt or meta entries
//     → GenerateV2 emitted empty Salt/Meta sections in chain.toml
//     → consumers couldn't fetch them → ReloadSalt failed on exec start.
//   - State primaries in domain/, history/, idx/, accessor/ were never
//     enumerated.
//   - caplin/*.seg in the caplin/ subdir was never enumerated.
//
// This test exercises the full production-layout fan-out to lock in
// the fix.
func TestDiscoverNewFiles_PicksUpConfigAndSubdirs(t *testing.T) {
	dir := t.TempDir()

	// Mirror Erigon's canonical on-disk snapshot layout. Each file is
	// empty bytes — discover only checks names + presence. Accessor
	// files (.kvi/.kvei/.bt in domain/, .vi in accessor/) are NOT
	// distributed snapshots — they're built locally — so the discover
	// path intentionally skips them. They're omitted here.
	for _, rel := range []string{
		// Top-level non-extension-matching config files (bug M direct):
		"salt-blocks.txt",
		"salt-state.txt",
		"erigondb.toml",
		// Top-level block files (already worked pre-bug-M, included
		// to confirm the rewrite didn't regress them):
		"v1.0-000000-000500-headers.seg",
		"v1.0-000000-000500-bodies.seg",
		// State-domain subdirs (bug M direct: pre-fix, these were
		// never discovered because discover only scanned top-level):
		"domain/v1.0-accounts.0-256.kv",
		"history/v1.0-accountsHistory.0-256.v",
		"idx/v1.0-accountsIdx.0-256.ef",
		// Caplin subdir (bug M direct):
		"caplin/v1.1-000000-000010-beaconblocks.seg",
	} {
		path := filepath.Join(dir, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte{}, 0o644))
	}

	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)

	// Inventory keys subdir entries with the subdir-prefixed path
	// (e.g. "domain/v1.0-accounts.0-256.kv"); top-level entries get
	// the bare basename. The disk-scan and the aggregator's
	// onFilesChange callback both use this convention so the keyspace
	// stays consistent.
	//
	// Post-Meta-lifecycle-event: Sweep dispatches every discovered
	// entry. State/block files land at LifecycleDownloaded and stay
	// there until OnIndexing runs (no handler in this test → no
	// advance). Meta/salt/caplin files auto-advance to
	// LifecycleAdvertisable via the meta-path because they have no
	// real indexing step and no handler is wired (default behaviour).
	stayDownloaded := []string{
		"v1.0-000000-000500-headers.seg",
		"v1.0-000000-000500-bodies.seg",
		"domain/v1.0-accounts.0-256.kv",
		"history/v1.0-accountsHistory.0-256.v",
		"idx/v1.0-accountsIdx.0-256.ef",
	}
	for _, key := range stayDownloaded {
		state, ok := inv.LifecycleState(key)
		require.Truef(t, ok, "must be discovered: %s", key)
		require.Equalf(t, snapshot.LifecycleDownloaded, state,
			"must land at Downloaded: %s (got %s)", key, state)
	}
	autoAdvanced := []string{
		"salt-blocks.txt",
		"salt-state.txt",
		"erigondb.toml",
		"caplin/v1.1-000000-000010-beaconblocks.seg",
	}
	for _, key := range autoAdvanced {
		state, ok := inv.LifecycleState(key)
		require.Truef(t, ok, "must be discovered: %s", key)
		require.Equalf(t, snapshot.LifecycleAdvertisable, state,
			"meta-path file must auto-advance to Advertisable: %s (got %s)", key, state)
	}
}

// A destruction that removes the primary and leaves its accessors behind is
// the orphan the soak's disk-clean assertion catches hours later. The sweep
// walks the same ground every few seconds and can name it at once — the
// surviving members, and the primary whose departure stranded them.
func TestSweep_SurfacesMembersWhosePrimaryIsGone(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "domain"), 0o755))

	primary := filepath.Join(dir, "domain", "v1.0-accounts.0-1.kv")
	bt := filepath.Join(dir, "domain", "v1.0-accounts.0-1.bt")
	kvei := filepath.Join(dir, "domain", "v1.0-accounts.0-1.kvei")
	for _, p := range []string{primary, bt, kvei} {
		require.NoError(t, os.WriteFile(p, []byte{}, 0o644))
	}

	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)
	require.Empty(t, d.OrphanedSetMembers(), "a whole set on disk is not an orphan")

	require.NoError(t, dirutil.RemoveFile(primary))
	d.Sweep(context.Background(), nil)

	require.ElementsMatch(t,
		[]string{"domain/v1.0-accounts.0-1.bt", "domain/v1.0-accounts.0-1.kvei"},
		d.OrphanedSetMembers(),
		"accessors left without their primary were not reported")
}

// The sweep reports that a file is gone; it is not a producer and promises no
// rebuild. Claiming the name here leaves it owned by a producer that never
// runs, and nothing fetches a peer's copy of a name a producer owns.
func TestSweep_DroppingAGoneFileClaimsNoRebuild(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.seg")
	require.NoError(t, os.WriteFile(path, []byte{}, 0o644))

	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir}
	d.Sweep(context.Background(), nil)
	require.False(t, inv.IsProducing("a.seg"), "a file on disk is not in flux")

	require.NoError(t, dirutil.RemoveFile(path))
	d.Sweep(context.Background(), nil)

	require.False(t, inv.IsProducing("a.seg"),
		"a sweep that notices an absence is not a producer: it must not claim the name")
}

// A member whose primary will never arrive is a file the node can neither read
// nor advertise: no reader can open it, and no arrival completes its set
// because nothing is bringing the bytes it describes. The sweep names it for
// reclamation instead of leaving it on disk for ever.
func TestSweep_ReclaimsAMemberWhosePrimaryWillNotArrive(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "domain"), 0o755))
	bt := filepath.Join(dir, "domain", "v1.0-accounts.0-1.bt")
	require.NoError(t, os.WriteFile(bt, []byte{}, 0o644))

	var reclaimed []string
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SnapDir: dir, Reclaim: func(names []string) {
		reclaimed = append(reclaimed, names...)
	}}
	d.Sweep(context.Background(), nil)

	require.Equal(t, []string{"domain/v1.0-accounts.0-1.bt"}, reclaimed,
		"a member whose primary is neither on disk nor expected was left on disk")
}

// A member landing ahead of the primary it describes is the ordinary order of
// a fetch, not an orphan. Reclaiming it there throws away a file the set still
// needs and asks a peer for it again.
func TestSweep_LeavesAMemberWhosePrimaryIsStillExpected(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "domain"), 0o755))
	bt := filepath.Join(dir, "domain", "v1.0-accounts.0-1.bt")
	require.NoError(t, os.WriteFile(bt, []byte{}, 0o644))

	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{
		Name:   "domain/v2.0-accounts.0-1.kv",
		Domain: snapshot.DomainAccounts,
		Local:  false,
	})

	var reclaimed []string
	d := &Driver{Inv: inv, SnapDir: dir, Reclaim: func(names []string) {
		reclaimed = append(reclaimed, names...)
	}}
	d.Sweep(context.Background(), nil)

	require.Empty(t, reclaimed,
		"the primary of this member's coordinate is declared: the fetch has to complete")
}

// A secondary accessor names a different thing from the file it indexes, so
// the member's own coordinate never matches the primary's. The set the member
// belongs to is SetKeyOf's answer, not CoordinateOf's.
func TestSweep_LeavesASecondaryAccessorWhosePrimaryIsStillExpected(t *testing.T) {
	dir := t.TempDir()
	idx := "v2.0-004261-004262-transactions-to-block.idx"
	require.NoError(t, os.WriteFile(filepath.Join(dir, idx), []byte{}, 0o644))

	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: idx, Local: true})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name:  "v1.1-004261-004262-transactions.seg",
		Local: false,
	})

	var reclaimed []string
	d := &Driver{Inv: inv, SnapDir: dir, Reclaim: func(names []string) {
		reclaimed = append(reclaimed, names...)
	}}
	d.Sweep(context.Background(), nil)

	require.Empty(t, reclaimed,
		"the .seg this index is built from is declared: the fetch has to complete")
}
