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

package snapshotsync

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/ethconfig"
)

func dumpSlotRootGetter(slot uint64) ([]byte, []byte, error) {
	if slot%clparams.SlotsPerDump != 0 {
		return nil, nil, nil
	}
	return slotRootGetter(slot)
}

var mergeTestGetters = map[string]KeyValueGetter{kv.BlockRoot: slotRootGetter, kv.BalancesDump: dumpSlotRootGetter}

func newMergeTestDirs(t *testing.T) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
	require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
	return dirs
}

func writeStateRanges(t *testing.T, dirs datadir.Dirs, table string, width uint64, bounds ...uint64) {
	t.Helper()
	for i := 1; i < len(bounds); i++ {
		for from := bounds[i-1]; from < bounds[i]; from += width {
			require.NoError(t, dumpCaplinState(t.Context(), table, mergeTestGetters[table], from, from+width, width, 0, dirs, 1, log.LvlDebug, log.New(), false))
		}
	}
}

func openMergeTestSnapshots(t *testing.T, dirs datadir.Dirs) *CaplinStateSnapshots {
	t.Helper()
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs,
		SnapshotTypes{KeyValueGetters: mergeTestGetters}, log.New())
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	return s
}

func requireStateRows(t *testing.T, s *CaplinStateSnapshots, table string, from, to, stride uint64) {
	t.Helper()
	for start := from; start < to; start += stride {
		for slot := start; slot < start+2 && slot < to; slot++ {
			got, err := s.Get(table, slot)
			require.NoError(t, err)
			_, want, err := mergeTestGetters[table](slot)
			require.NoError(t, err)
			if !bytes.Equal(want, got) {
				require.Failf(t, "word differs", "%s slot %d: want %x, got %x", table, slot, want, got)
			}
		}
	}
}

func stateFiles(t *testing.T, dirs datadir.Dirs, table string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*-"+table+".*"))
	require.NoError(t, err)
	return files
}

func stateDownloaderKeys(t *testing.T, dirs datadir.Dirs, table string) (keys []string) {
	t.Helper()
	for _, f := range stateFiles(t, dirs, table) {
		keys = append(keys, "caplin/"+filepath.Base(f))
	}
	return keys
}

func TestMergeCaplinStateEqualsADirectDump(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 50_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 50_000, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 10_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	require.EqualValues(t, 100_000, s.ContiguousCoverageEnd(kv.BlockRoot))

	for range 3 {
		require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	}

	direct := newMergeTestDirs(t)
	for table := range mergeTestGetters {
		require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(table), table)
		require.EqualValues(t, 100_000, s.ContiguousCoverageEnd(table), table)
		require.Len(t, stateFiles(t, dirs, table), 2, table)
		requireStateRows(t, s, table, 0, 100_000, 1)

		writeStateRanges(t, direct, table, 100_000, 0, 100_000)
		name := "v1.1-000000-000100-" + table + ".seg"
		want, err := os.ReadFile(filepath.Join(direct.SnapCaplin, name))
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(dirs.SnapCaplin, name))
		require.NoError(t, err)
		require.Truef(t, bytes.Equal(want, got), "%s: merged %d bytes, direct dump %d bytes", name, len(got), len(want))

		func() {
			view := s.View()
			defer view.Close()
			segment, ok := view.VisibleSegment(0, table)
			require.True(t, ok)
			require.Zero(t, segment.Src().Index().Salt())
		}()
	}
	for _, dir := range []string{dirs.Snap, dirs.SnapCaplin} {
		salts, err := filepath.Glob(filepath.Join(dir, "salt*"))
		require.NoError(t, err)
		require.Empty(t, salts)
	}
}

func TestMergeCaplinStateMergesTheOddPublishedFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 15_800_000, 15_850_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 15_850_000, 15_900_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	require.Equal(t, []Range{{from: 15_800_000, to: 15_900_000}}, s.visibleRangesForType(kv.BlockRoot))
	requireStateRows(t, s, kv.BlockRoot, 15_800_000, 15_900_000, 1)
}

func TestMergeCaplinStateBuildsTheFinalTier(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BalancesDump, 100_000, 0, 1_000_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	require.Equal(t, []Range{{from: 0, to: 1_000_000}}, s.visibleRangesForType(kv.BalancesDump))
	require.Len(t, stateFiles(t, dirs, kv.BalancesDump), 2)
	requireStateRows(t, s, kv.BalancesDump, 0, 1_000_000, clparams.SlotsPerDump)
	view := s.View()
	defer view.Close()
	segment, ok := view.VisibleSegment(0, kv.BalancesDump)
	require.True(t, ok)
	require.True(t, segment.Src().frozen)
}

func TestMergeCaplinStateRefusesAShortInput(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 9_999, 0, 9_999)
	for _, name := range []string{"v1.1-000000-000009-" + kv.BlockRoot + ".seg", "v1.1-000000-000009-" + kv.BlockRoot + ".idx"} {
		renamed := "v1.1-000000-000010-" + kv.BlockRoot + filepath.Ext(name)
		require.NoError(t, os.Rename(filepath.Join(dirs.SnapCaplin, name), filepath.Join(dirs.SnapCaplin, renamed)))
	}
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 10_000, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 10_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	before := stateFiles(t, dirs, kv.BlockRoot)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BalancesDump), "the next table still merges")

	err := s.MergeCaplinState(t.Context(), nil, nil)
	require.ErrorContains(t, err, "v1.1-000000-000010-"+kv.BlockRoot+".seg holds 9999 words, want 10000")
	require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot))
}

func TestMergeCaplinStateLeavesFilesAroundAGap(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 50_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 60_000, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	before := stateFiles(t, dirs, kv.BlockRoot)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot))
}

func TestMergeCaplinStateDownloaderNamesAndFailedSeed(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	before := stateFiles(t, dirs, kv.BlockRoot)
	inputKeys := stateDownloaderKeys(t, dirs, kv.BlockRoot)
	output := filepath.Join(dirs.SnapCaplin, "v1.1-000000-000100-"+kv.BlockRoot+".seg")

	var seeded, deleted []string
	seedErr := errors.New("downloader unreachable")
	onMerge := func(names []string) error {
		seeded = append(seeded, names...)
		return seedErr
	}
	onDelete := func(_ context.Context, names []string) error {
		deleted = append(deleted, names...)
		return nil
	}

	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, onDelete), seedErr)

	require.Equal(t, []string{output}, seeded)
	require.Equal(t, []string{output}, deleted, "the rollback passes the absolute name, which the client converts")
	require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot), "the output is removed and the inputs stay")

	seedErr, seeded, deleted = nil, nil, nil
	require.NoError(t, s.MergeCaplinState(t.Context(), onMerge, onDelete))

	require.Equal(t, []string{output}, seeded)
	require.ElementsMatch(t, inputKeys, deleted)
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BlockRoot))
}

func TestMergeCaplinStateKeepsInputsForAPinnedView(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	input := filepath.Join(dirs.SnapCaplin, "v1.1-000000-000010-"+kv.BlockRoot+".seg")
	view := s.View()
	defer view.Close()

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	segment, ok := view.VisibleSegment(5_000, kv.BlockRoot)
	require.True(t, ok)
	require.Equal(t, Range{from: 0, to: 10_000}, segment.Range)
	root, err := segment.Get(5_000)
	require.NoError(t, err)
	_, want, err := slotRootGetter(5_000)
	require.NoError(t, err)
	require.Equal(t, want, root)
	require.FileExists(t, input)

	view.Close()
	require.NoFileExists(t, input)
}

func TestMergeCaplinStateInputsLeftByACrashAreRemoved(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 0, 100_000)
	inputKeys := stateDownloaderKeys(t, dirs, kv.BlockRoot)
	writeStateRanges(t, dirs, kv.BlockRoot, 100_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	requireStateRows(t, s, kv.BlockRoot, 0, 100_000, 1)

	var deleted []string
	require.NoError(t, s.RemoveOverlaps(func(names []string) error {
		deleted = append(deleted, names...)
		return nil
	}))

	require.ElementsMatch(t, inputKeys, deleted)
	require.Len(t, stateFiles(t, dirs, kv.BlockRoot), 2)
	requireStateRows(t, s, kv.BlockRoot, 0, 100_000, 1)
}
