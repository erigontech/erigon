// Copyright 2024 The Erigon Authors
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

package snapshotsync

import (
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
)

func firstJobFrom(jobs []caplinStateDumpJob, name string) (uint64, bool) {
	for _, j := range jobs {
		if j.name == name {
			return j.from, true
		}
	}
	return 0, false
}

func countJobs(jobs []caplinStateDumpJob, name string) uint64 {
	var n uint64
	for _, j := range jobs {
		if j.name == name {
			n++
		}
	}
	return n
}

// overlapsCoverage reports whether any job lands inside an existing covered range.
func overlapsCoverage(jobs []caplinStateDumpJob, name string, covered []Range) bool {
	for _, j := range jobs {
		if j.name != name {
			continue
		}
		for _, r := range covered {
			if j.from < r.to && r.from < j.to {
				return true
			}
		}
	}
	return false
}

// A new state-snapshot type added to an already-populated datadir must not drag
// the dump back to genesis for types that are already caught up: only missing
// ranges are scheduled, so a full base file is never re-sliced into overlaps.
func TestPlanStateDumpResumesPerType(t *testing.T) {
	const blocksPerFile = 50_000
	coverage := map[string][]Range{
		"Covered": {{from: 0, to: 10_400_000}}, // already at head
		"Lagging": {{from: 0, to: 2_700_000}},  // newly added type, behind
		"Empty":   nil,                         // brand-new type, nothing on disk
	}

	jobs := planStateDump(coverage, 10_400_000, blocksPerFile)

	for _, j := range jobs {
		require.Equal(t, blocksPerFile, int(j.to-j.from), "every job must be exactly one full file")
	}
	for name, cov := range coverage {
		require.False(t, overlapsCoverage(jobs, name, cov), "type %s scheduled a job overlapping existing coverage", name)
	}

	require.Zero(t, countJobs(jobs, "Covered"), "caught-up type must not be re-dumped")

	laggingFrom, ok := firstJobFrom(jobs, "Lagging")
	require.True(t, ok, "lagging type must be dumped")
	require.Equal(t, uint64(2_700_000), laggingFrom, "lagging type must resume at its coverage end")
	require.Equal(t, uint64((10_400_000-2_700_000)/blocksPerFile), countJobs(jobs, "Lagging"))

	emptyFrom, ok := firstJobFrom(jobs, "Empty")
	require.True(t, ok, "empty type must be dumped from genesis")
	require.Equal(t, uint64(0), emptyFrom)
	require.Equal(t, uint64(10_400_000/blocksPerFile), countJobs(jobs, "Empty"))
}

// A gap between existing segments must be filled, without re-dumping (and thus
// overlapping) a larger already-present segment that follows the gap.
func TestPlanStateDumpFillsGapWithoutOverlap(t *testing.T) {
	const blocksPerFile = 50_000
	covered := []Range{
		{from: 0, to: 7_150_000},
		{from: 7_200_000, to: 10_400_000}, // 7.15M..7.2M missing; tail is one large segment
	}
	jobs := planStateDump(map[string][]Range{"X": covered}, 10_400_000, blocksPerFile)

	require.Equal(t, uint64(1), countJobs(jobs, "X"), "only the single missing file should be scheduled")
	from, _ := firstJobFrom(jobs, "X")
	require.Equal(t, uint64(7_150_000), from)
	require.False(t, overlapsCoverage(jobs, "X", covered))
}

func TestPlanStateDumpKeepsFileGrid(t *testing.T) {
	job := func(name string, from, to uint64) caplinStateDumpJob {
		return caplinStateDumpJob{name: name, from: from, to: to}
	}
	for _, tt := range []struct {
		name          string
		coverage      map[string][]Range
		toSlot, width uint64
		want          []caplinStateDumpJob
	}{
		{
			name:     "coverage end off the grid",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}}},
			toSlot:   2_825_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000), job("X", 2_750_000, 2_800_000)},
		},
		{
			name:     "coverage end on the grid",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_700_000}}},
			toSlot:   2_825_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_700_000, 2_750_000), job("X", 2_750_000, 2_800_000)},
		},
		{
			name:     "table without a file",
			coverage: map[string][]Range{"X": nil},
			toSlot:   100_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 0, 50_000), job("X", 50_000, 100_000)},
		},
		{
			name: "tables that end at different slots",
			coverage: map[string][]Range{
				"A": {{from: 0, to: 2_725_000}},
				"B": {{from: 0, to: 2_700_000}},
			},
			toSlot: 2_800_000, width: 50_000,
			want: []caplinStateDumpJob{
				job("A", 2_725_000, 2_750_000), job("A", 2_750_000, 2_800_000),
				job("B", 2_700_000, 2_750_000), job("B", 2_750_000, 2_800_000),
			},
		},
		{
			name:     "less than one width after the short file",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}}},
			toSlot:   2_790_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000)},
		},
		{
			name:     "target below the next grid line",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}}},
			toSlot:   2_749_999, width: 50_000,
			want: []caplinStateDumpJob{},
		},
		{
			name:     "10k width after a 50k dump",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_750_000}}},
			toSlot:   2_775_000, width: 10_000,
			want: []caplinStateDumpJob{job("X", 2_750_000, 2_760_000), job("X", 2_760_000, 2_770_000)},
		},
		{
			name:     "interior gap: one width, off the grid",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}, {from: 2_775_000, to: 2_825_000}}},
			toSlot:   2_825_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000), job("X", 2_750_000, 2_775_000)},
		},
		{
			name:     "interior gap: narrower than the width",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}, {from: 2_750_000, to: 2_800_000}}},
			toSlot:   2_800_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000)},
		},
		{
			name:     "interior gap: wider than the width, off the grid",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}, {from: 2_850_000, to: 2_900_000}}},
			toSlot:   2_900_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000), job("X", 2_750_000, 2_800_000), job("X", 2_800_000, 2_850_000)},
		},
		{
			name:     "interior gap: on the grid, next file off the grid",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_700_000}, {from: 2_775_000, to: 2_825_000}}},
			toSlot:   2_825_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_700_000, 2_750_000), job("X", 2_750_000, 2_775_000)},
		},
		{
			name:     "interior gap: next file starts at the target",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}, {from: 2_800_000, to: 2_850_000}}},
			toSlot:   2_800_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000), job("X", 2_750_000, 2_800_000)},
		},
		{
			name:     "interior gap: next file starts after the target",
			coverage: map[string][]Range{"X": {{from: 0, to: 2_725_000}, {from: 3_000_000, to: 3_050_000}}},
			toSlot:   2_800_000, width: 50_000,
			want: []caplinStateDumpJob{job("X", 2_725_000, 2_750_000), job("X", 2_750_000, 2_800_000)},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, planStateDump(tt.coverage, tt.toSlot, tt.width))
		})
	}
}

func TestPlanStateDumpLeavesNoMissingRange(t *testing.T) {
	for _, tt := range []struct {
		name    string
		covered []Range
		toSlots []uint64
		width   uint64
	}{
		{
			name:    "interior gap narrower than the width",
			covered: []Range{{from: 0, to: 2_725_000}, {from: 2_750_000, to: 2_800_000}},
			toSlots: []uint64{2_800_000}, width: 50_000,
		},
		{
			name:    "interior gap wider than the width",
			covered: []Range{{from: 0, to: 2_725_000}, {from: 2_850_000, to: 2_900_000}},
			toSlots: []uint64{2_900_000}, width: 50_000,
		},
		{
			name:    "next file starts at the target",
			covered: []Range{{from: 0, to: 2_725_000}, {from: 2_800_000, to: 2_850_000}},
			toSlots: []uint64{2_800_000}, width: 50_000,
		},
		{
			name:    "next file starts after the target",
			covered: []Range{{from: 0, to: 2_725_000}, {from: 3_000_000, to: 3_050_000}},
			toSlots: []uint64{2_800_000}, width: 50_000,
		},
		{
			name:    "target below the next file, then above it",
			covered: []Range{{from: 0, to: 5_000}, {from: 25_000, to: 35_000}},
			toSlots: []uint64{20_000, 40_000}, width: 10_000,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			covered := slices.Clone(tt.covered)
			for _, toSlot := range tt.toSlots {
				for range 10 {
					jobs := planStateDump(map[string][]Range{"X": covered}, toSlot, tt.width)
					require.False(t, overlapsCoverage(jobs, "X", covered))
					for _, j := range jobs {
						covered = append(covered, Range{from: j.from, to: j.to})
					}
					slices.SortFunc(covered, func(a, b Range) int { return cmp.Compare(a.from, b.from) })
				}
				require.Empty(t, missingRanges(covered, toSlot))
			}
		})
	}
}

func slotRootGetter(slot uint64) ([]byte, []byte, error) {
	root := make([]byte, length.Hash)
	binary.BigEndian.PutUint64(root, slot)
	return nil, root, nil
}

func newBlockRootDumpSnapshots(t *testing.T, getter KeyValueGetter) (*CaplinStateSnapshots, datadir.Dirs) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BlockRoot: getter}}
	return openTestCaplinStateSnapshotsWithTypes(t, dirs, types, log.New()), dirs
}

func dumpAndReopen(t *testing.T, snapshots *CaplinStateSnapshots, dirs datadir.Dirs, toSlot, width uint64) {
	t.Helper()
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), toSlot, width, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, snapshots.OpenFolder())
}

func TestDumpCaplinStateReturnsToFileGrid(t *testing.T) {
	snapshots, dirs := newBlockRootDumpSnapshots(t, slotRootGetter)

	dumpAndReopen(t, snapshots, dirs, 2_000, 2_000)
	dumpAndReopen(t, snapshots, dirs, 8_000, 4_000)

	require.Equal(t, []Range{{from: 0, to: 2_000}, {from: 2_000, to: 4_000}, {from: 4_000, to: 8_000}}, snapshots.visibleRangesForType(kv.BlockRoot))
	for _, slot := range []uint64{2_000, 3_999, 4_000, 7_999} {
		root, err := snapshots.Get(kv.BlockRoot, slot)
		require.NoError(t, err)
		require.Len(t, root, length.Hash)
		require.Equal(t, slot, binary.BigEndian.Uint64(root))
	}
}

func TestDumpCaplinStateRetriesSkippedFiles(t *testing.T) {
	var missingSlot uint64 = 3_000
	snapshots, dirs := newBlockRootDumpSnapshots(t, func(slot uint64) ([]byte, []byte, error) {
		if slot == missingSlot {
			return nil, nil, nil
		}
		return slotRootGetter(slot)
	})
	dumpAndReopen(t, snapshots, dirs, 2_000, 2_000)

	dumpAndReopen(t, snapshots, dirs, 8_000, 4_000)
	missingSlot = math.MaxUint64
	dumpAndReopen(t, snapshots, dirs, 8_000, 4_000)
	require.Equal(t, []Range{{from: 0, to: 2_000}, {from: 2_000, to: 4_000}, {from: 4_000, to: 8_000}}, snapshots.visibleRangesForType(kv.BlockRoot))

	missingSlot = 9_000
	dumpAndReopen(t, snapshots, dirs, 16_000, 4_000)
	require.Equal(t, []Range{{from: 0, to: 2_000}, {from: 2_000, to: 4_000}, {from: 4_000, to: 8_000}, {from: 12_000, to: 16_000}}, snapshots.coveredRangesForType(kv.BlockRoot))
	missingSlot = math.MaxUint64
	dumpAndReopen(t, snapshots, dirs, 16_000, 4_000)
	require.EqualValues(t, 16_000, snapshots.ContiguousCoverageEnd(kv.BlockRoot))
}

func TestDumpCaplinStateWritesFilesAfterIncompleteRange(t *testing.T) {
	snapshots, dirs := newBlockRootDumpSnapshots(t, func(slot uint64) ([]byte, []byte, error) {
		if slot == 7_000 {
			return nil, nil, nil
		}
		return slotRootGetter(slot)
	})
	dumpAndReopen(t, snapshots, dirs, 5_000, 5_000)

	for range 3 {
		dumpAndReopen(t, snapshots, dirs, 50_000, 10_000)
	}

	require.Equal(t, []Range{{from: 0, to: 5_000}, {from: 10_000, to: 20_000}, {from: 20_000, to: 30_000}, {from: 30_000, to: 40_000}, {from: 40_000, to: 50_000}}, snapshots.coveredRangesForType(kv.BlockRoot))
}

func TestDumpCaplinStateRefusesARangeItsFileNameCannotHold(t *testing.T) {
	snapshots, dirs := newBlockRootDumpSnapshots(t, slotRootGetter)
	dumpAndReopen(t, snapshots, dirs, 500, 500)

	dumpErr := snapshots.DumpCaplinState(context.Background(), 10_000, 10_000, 0, dirs, 1, log.LvlDebug, log.New())
	require.NoError(t, snapshots.OpenFolder())

	root, err := snapshots.Get(kv.BlockRoot, 0)
	require.NoError(t, err)
	require.Zero(t, binary.BigEndian.Uint64(root), "slot 0 returns its own root")
	require.NoError(t, dumpErr)
	require.Equal(t, []Range{{0, 500}}, snapshots.coveredRangesForType(kv.BlockRoot))
}

func TestMissingRanges(t *testing.T) {
	require.Equal(t, []Range(nil), missingRanges([]Range{{from: 0, to: 100}}, 100), "fully covered → nothing missing")
	require.Equal(t, []Range{{from: 0, to: 100}}, missingRanges(nil, 100), "empty → all missing")
	require.Equal(t, []Range{{from: 70, to: 100}}, missingRanges([]Range{{from: 0, to: 70}}, 100), "trailing tail")
	require.Equal(t, []Range{{from: 50, to: 60}}, missingRanges([]Range{{from: 0, to: 50}, {from: 60, to: 100}}, 100), "interior gap only")
	require.Equal(t, []Range(nil), missingRanges([]Range{{from: 0, to: 200}}, 100), "coverage beyond toSlot → nothing missing")
}
