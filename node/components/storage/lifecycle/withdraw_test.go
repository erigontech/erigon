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

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// TestSweep_WithdrawsADeclaredEntryRetentionNoLongerWants pins the retention
// exit. The floor rises as the chain moves, so a range a node declared while
// it was above the floor can fall below it before the fetch ever lands. The
// declaration has to exit on its own, not wait for a step that moves the floor.
func TestSweep_WithdrawsADeclaredEntryRetentionNoLongerWants(t *testing.T) {
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: "below-the-floor.seg", Local: false})
	_ = inv.AddFile(&snapshot.FileEntry{Name: "still-owed.seg", Local: false})

	var asked []string
	d := &Driver{
		Inv:     inv,
		SnapDir: t.TempDir(),
		Unretained: func(names []string) []string {
			asked = names
			return []string{"below-the-floor.seg"}
		},
	}
	d.Sweep(context.Background(), nil)

	require.ElementsMatch(t, []string{"below-the-floor.seg", "still-owed.seg"}, asked,
		"every bare declaration is put to retention, in one question")
	_, ok := inv.LifecycleState("below-the-floor.seg")
	require.False(t, ok, "a declared entry retention no longer wants must reach its exit")
	_, ok = inv.LifecycleState("still-owed.seg")
	require.True(t, ok, "an owed entry is left alone")
}

// TestSweep_KeepsADeclaredEntryRetentionStillWants is the other half: the
// exit must not take an entry whose range is still owed.
func TestSweep_KeepsADeclaredEntryRetentionStillWants(t *testing.T) {
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: "still-owed.seg", Local: false})

	d := &Driver{
		Inv:        inv,
		SnapDir:    t.TempDir(),
		Unretained: func(names []string) []string { return nil },
	}
	d.Sweep(context.Background(), nil)

	_, ok := inv.LifecycleState("still-owed.seg")
	require.True(t, ok, "an owed entry must survive the sweep")
}

// TestSweep_DoesNotWithdrawAFileOnDisk keeps holding out of the exit. A file
// already on disk is answered by reclamation, which is node config, not by the
// retention exit — and withdrawing it would only have the disk scan add it back.
func TestSweep_DoesNotWithdrawAFileOnDisk(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "held.seg"), []byte("x"), 0o644))

	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: "held.seg", Local: true})

	d := &Driver{
		Inv:        inv,
		SnapDir:    dir,
		Unretained: func(names []string) []string { return names },
	}
	d.Sweep(context.Background(), nil)

	_, ok := inv.LifecycleState("held.seg")
	require.True(t, ok, "a held file is not withdrawn by the retention exit")
}

// TestSweep_DoesNotWithdrawAFetchInFlight keeps the exit off work already
// under way. An unwind fetches ranges retention will not keep, and pulling
// the declaration out from under that fetch leaves the recovery incomplete.
func TestSweep_DoesNotWithdrawAFetchInFlight(t *testing.T) {
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{Name: "recovering.seg", Local: false})
	require.True(t, inv.AdvanceTo("recovering.seg", snapshot.LifecycleDownloading))

	d := &Driver{
		Inv:        inv,
		SnapDir:    t.TempDir(),
		Unretained: func(names []string) []string { return names },
	}
	d.Sweep(context.Background(), nil)

	_, ok := inv.LifecycleState("recovering.seg")
	require.True(t, ok, "a fetch in flight is not withdrawn")
}
