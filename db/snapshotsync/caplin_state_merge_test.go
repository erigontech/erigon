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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/background"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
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

var mergeInputFiles sync.Map

func writeStateRanges(t *testing.T, dirs datadir.Dirs, table string, width uint64, bounds ...uint64) {
	t.Helper()
	enum, ok := snaptype.ParseEnum(table)
	require.True(t, ok)
	for i := 1; i < len(bounds); i++ {
		for from := bounds[i-1]; from < bounds[i]; from += width {
			segName := enum.FileName(from, from+width)
			if files, ok := mergeInputFiles.Load(segName); ok {
				require.NoError(t, os.CopyFS(dirs.SnapCaplin, files.(fstest.MapFS)))
				continue
			}
			require.NoError(t, dumpCaplinState(t.Context(), table, mergeTestGetters[table], from, from+width, 0, dirs, 1, log.LvlDebug, log.New(), false, nil))
			if width == 50_000 && from < 100_000 {
				files := fstest.MapFS{}
				for _, name := range append(enum.Type().IdxFileNames(from, from+width), segName) {
					data, err := os.ReadFile(filepath.Join(dirs.SnapCaplin, name))
					require.NoError(t, err)
					files[name] = &fstest.MapFile{Data: data}
				}
				mergeInputFiles.Store(segName, files)
			}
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
		for slot := start; slot < start+min(stride, 2) && slot < to; slot++ {
			got, err := s.Get(table, slot)
			if err != nil {
				t.Fatalf("%s slot %d: %v", table, slot, err)
			}
			_, want, err := mergeTestGetters[table](slot)
			if err != nil {
				t.Fatalf("%s source slot %d: %v", table, slot, err)
			}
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

func writeBlockRootWords(t *testing.T, dirs datadir.Dirs, path string, from, to uint64) {
	t.Helper()
	compressor, err := seg.NewCompressor(t.Context(), "roots", path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer compressor.Close()
	for slot := from; slot < to; slot++ {
		_, root, err := slotRootGetter(slot)
		if err != nil {
			t.Fatal(err)
		}
		if err := compressor.AddUncompressedWord(root); err != nil {
			t.Fatal(err)
		}
	}
	require.NoError(t, compressor.Compress())
}

func writeShortBlockRootFile(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	f, _, ok := snaptype.ParseFileName(dirs.SnapCaplin, "v1.1-000000-000050-"+kv.BlockRoot+".seg")
	require.True(t, ok)
	writeBlockRootWords(t, dirs, f.Path, 0, 49_999)
	require.NoError(t, simpleIdx(t.Context(), f, 0, nil, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
}

func firstMergedStateFile(dirs datadir.Dirs, table string) string {
	return filepath.Join(dirs.SnapCaplin, "v1.1-000000-000100-"+table+".seg")
}

func openBlockRootsWithUnindexedOutput(t *testing.T, dirs datadir.Dirs, firstSlot uint64) *CaplinStateSnapshots {
	t.Helper()
	writeBlockRootWords(t, dirs, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 50_000).Path, 0, 50_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 50_000, 100_000)
	writeBlockRootWords(t, dirs, firstMergedStateFile(dirs, kv.BlockRoot), firstSlot, 100_000)
	noRow := func(uint64) ([]byte, []byte, error) { return nil, nil, nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BlockRoot: noRow}}
	return openTestCaplinStateSnapshotsWithTypes(t, dirs, types, log.New())
}

func TestMergeCaplinStateReplacesShortOutput(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"delete succeeds", nil},
		{"delete fails", errors.New("delete failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := newMergeTestDirs(t)
			s := openBlockRootsWithUnindexedOutput(t, dirs, 1)
			dumpAndReopen(t, s, dirs, 100_000, 50_000)
			require.NoError(t, s.RemoveOverlaps(nil))
			short, ok := FindOpenSegment(s.dirty[snaptype.BlockRoot.Enum()], filepath.Base(firstMergedStateFile(dirs, kv.BlockRoot)))
			require.True(t, ok)

			err := s.MergeCaplinState(t.Context(), nil, func(_ context.Context, names []string) error {
				if len(names) == 1 && names[0] == "caplin/"+short.FileName() {
					return nil
				}
				return tc.err
			})
			require.ErrorIs(t, err, tc.err)
			if short.Decompressor != nil {
				t.Error("short output is still open")
			}
			require.NoError(t, s.OpenFolder())
			require.NoError(t, s.RemoveOverlaps(nil))
			require.Equal(t, []Range{{0, 100_000}}, s.visibleRangesForType(kv.BlockRoot))
			requireStateRows(t, s, kv.BlockRoot, 0, 1, 1)
		})
	}
}

func TestMergeCaplinStateKeepsShortOutputWhenDeleteFails(t *testing.T) {
	dirs := newMergeTestDirs(t)
	s := openBlockRootsWithUnindexedOutput(t, dirs, 1)
	dumpAndReopen(t, s, dirs, 100_000, 50_000)
	output := firstMergedStateFile(dirs, kv.BlockRoot)
	before, err := os.ReadFile(output)
	require.NoError(t, err)
	deleteErr := errors.New("cannot drop old file")
	var deleted, seeded []string
	err = s.MergeCaplinState(t.Context(), func(names []string) error {
		seeded = names
		return nil
	}, func(_ context.Context, names []string) error {
		deleted = names
		return deleteErr
	})
	require.ErrorIs(t, err, deleteErr)
	assert.Equal(t, []string{"caplin/" + filepath.Base(output)}, deleted)
	assert.Empty(t, seeded)
	after, err := os.ReadFile(output)
	require.NoError(t, err)
	require.True(t, bytes.Equal(before, after))
}

func TestMergeCaplinStateKeepsCompleteUnindexedOutput(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 100_000, 200_000)
	s := openBlockRootsWithUnindexedOutput(t, dirs, 0)
	wide := firstMergedStateFile(dirs, kv.BlockRoot)
	builds := 0
	s.SetIndexBuilder(snaptype.BlockRoot, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, cfg *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
		if info.Path == wide {
			builds++
			return errors.New("cannot index wide file")
		}
		return simpleIdx(ctx, info, salt, cfg, tmpDir, p, lvl, logger)
	}))
	dumpAndReopen(t, s, dirs, 200_000, 50_000)
	require.NoError(t, s.RemoveOverlaps(nil))
	require.Equal(t, 1, builds)
	require.FileExists(t, wide)

	err := s.MergeCaplinState(t.Context(), nil, nil)
	assert.FileExists(t, wide)
	assert.Equal(t, 1, builds)
	require.NoError(t, err)
	require.Equal(t, []Range{{0, 50_000}, {50_000, 100_000}, {100_000, 200_000}}, s.visibleRangesForType(kv.BlockRoot))
}

func TestMergeCaplinStateKeepsRowsAfterIndexingAWideFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeBlockRootWords(t, dirs, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 150_000).Path, 0, 150_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 200_000)
	s := openMergeTestSnapshots(t, dirs)

	for range 2 {
		require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	}
	require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))

	require.Contains(t, s.visibleRangesForType(kv.BlockRoot), Range{0, 150_000})
	assert.EqualValues(t, 200_000, s.ContiguousCoverageEnd(kv.BlockRoot))
	requireStateRows(t, s, kv.BlockRoot, 199_999, 200_000, 1)

	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 200_000, 300_000)
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Contains(t, s.visibleRangesForType(kv.BlockRoot), Range{200_000, 300_000})
}

func TestMergeCaplinStateMergesAnotherTableWhileWaitingForAnIndex(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeBlockRootWords(t, dirs, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 50_000, 150_000).Path, 50_000, 150_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{0, 100_000}}, s.visibleRangesForType(kv.BalancesDump))
}

func TestMergeCaplinStateRetriesAfterRemovingAWideFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	wide := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 150_000)
	writeBlockRootWords(t, dirs, wide.Path, 0, 150_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 100_000, 300_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{100_000, 150_000}, {150_000, 200_000}, {200_000, 300_000}}, s.visibleRangesForType(kv.BlockRoot))

	require.NoError(t, s.OpenList(nil, false))
	require.NoError(t, dir2.RemoveFile(wide.Path))
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{100_000, 200_000}, {200_000, 300_000}}, s.visibleRangesForType(kv.BlockRoot))
}

func TestMergeCaplinStateIgnoresAShortOverlappingFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeBlockRootWords(t, dirs, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 150_000).Path, 0, 149_999)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 100_000, 200_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{100_000, 200_000}}, s.visibleRangesForType(kv.BlockRoot))
}

func TestCaplinStateBuildMissingIndicesSkipsShortFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	s := openBlockRootsWithUnindexedOutput(t, dirs, 1)
	require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))
	require.NoError(t, s.RemoveOverlaps(nil))

	assert.FileExists(t, firstMergedStateFile(dirs, kv.BlockRoot))
	assert.NoFileExists(t, filepath.Join(dirs.SnapCaplin, snaptype.BlockRoot.IdxFileNames(0, 100_000)[0]))
	assert.FileExists(t, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 50_000).Path)
	assert.FileExists(t, snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 50_000, 100_000).Path)
	_, want, err := slotRootGetter(0)
	require.NoError(t, err)
	for _, sn := range []*CaplinStateSnapshots{s, openTestCaplinStateSnapshots(t, dirs, kv.BlockRoot, log.New())} {
		assert.Equal(t, []Range{{0, 50_000}, {50_000, 100_000}}, sn.visibleRangesForType(kv.BlockRoot))
		got, err := sn.Get(kv.BlockRoot, 0)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestMergeCaplinStateEqualsADirectDump(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 10_000, 0, 50_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 50_000, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	require.EqualValues(t, 100_000, s.ContiguousCoverageEnd(kv.BlockRoot))

	for range 3 {
		require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	}

	direct := newMergeTestDirs(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	for table, getter := range mergeTestGetters {
		require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(table), table)
		require.EqualValues(t, 100_000, s.ContiguousCoverageEnd(table), table)
		require.Len(t, stateFiles(t, dirs, table), 2, table)
		requireStateRows(t, s, table, 0, 100_000, 1)

		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			for slot := range uint64(100_000) {
				_, word, err := getter(slot)
				if err != nil {
					return err
				}
				if len(word) != 0 {
					if err := tx.Append(table, base_encoding.Encode64ToBytes4(slot), word); err != nil {
						return err
					}
				}
			}
			return nil
		}))
		writer := openTestCaplinStateSnapshotsWithTypes(t, direct, dumpTableTypes(db, table), log.New())
		require.NoError(t, writer.DumpCaplinState(t.Context(), 100_000, 100_000, 0, direct, 1, log.LvlDebug, log.New()))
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

func TestRemoveOverlapsKeepsTheMillionSlotStateFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 1_000_000, 0, 1_000_000)
	wide := stateFiles(t, dirs, kv.BlockRoot)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 50_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 100_000, 900_000, 1_000_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.RemoveOverlaps(nil))
	require.Equal(t, wide, stateFiles(t, dirs, kv.BlockRoot))
	requireStateRows(t, s, kv.BlockRoot, 0, 1_000_000, 1)
}

func TestMergeCaplinStateMergesOnlyDumpsAboveTheMillionSlotFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 1_000_000, 0, 1_000_000)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 1_000_000, 1_100_000)
	s := openMergeTestSnapshots(t, dirs)
	wide := snaptype.BlockRoot.FileInfo(s.Dir(), 0, 1_000_000).Path
	before, err := os.Stat(wide)
	require.NoError(t, err)
	requireStateRows(t, s, kv.BlockRoot, 0, 1_000_000, 1)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	after, err := os.Stat(wide)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.Equal(t, before.ModTime(), after.ModTime())
	require.Equal(t, []Range{{0, 1_000_000}, {1_000_000, 1_100_000}}, s.visibleRangesForType(kv.BlockRoot))
	merged := snaptype.BlockRoot.FileInfo(s.Dir(), 1_000_000, 1_100_000).Path
	require.ElementsMatch(t, []string{wide, merged}, s.SegFileNames(0, 1_100_000))
	requireStateRows(t, s, kv.BlockRoot, 0, 1_100_000, 1)

	view := s.View()
	defer view.Close()
	segment, ok := view.VisibleSegment(0, kv.BlockRoot)
	require.True(t, ok)
	require.True(t, segment.Src().frozen)
}

func TestMergeCaplinStateMergesTwoFiftyThousandSlotFiles(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	require.Len(t, s.visibleRangesForType(kv.BlockRoot), 2)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	require.Equal(t, []Range{{0, 100_000}}, s.visibleRangesForType(kv.BlockRoot))
	require.Len(t, stateFiles(t, dirs, kv.BlockRoot), 2)
	requireStateRows(t, s, kv.BlockRoot, 0, 100_000, 50_000)
	requireStateRows(t, s, kv.BlockRoot, 99_999, 100_000, 1)
}

func TestMergeCaplinStateBuildsTheFinalTier(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BalancesDump))
	require.Len(t, stateFiles(t, dirs, kv.BalancesDump), 2)
	requireStateRows(t, s, kv.BalancesDump, 0, 100_000, clparams.SlotsPerDump)
	view := s.View()
	defer view.Close()
	segment, ok := view.VisibleSegment(0, kv.BalancesDump)
	require.True(t, ok)
	require.True(t, segment.Src().frozen)
}

func TestMergeCaplinStateRefusesAShortInput(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeShortBlockRootFile(t, dirs)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 50_000, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	before := stateFiles(t, dirs, kv.BlockRoot)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BalancesDump), "the next table still merges")

	records := make(chan *log.Record, 10_000)
	s.logger.SetHandler(log.ChannelHandler(records))
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
	require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot))
	var reported []string
	for len(records) > 0 {
		if r := <-records; r.Msg == "[snapshots] caplin state range not merged" {
			reported = append(reported, fmt.Sprint(r.Ctx...))
		}
	}
	require.Len(t, reported, 1)
	require.Contains(t, reported[0], "v1.1-000000-000050-"+kv.BlockRoot+".seg holds 49999 words, want 50000")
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

func TestMergeCaplinStateKeepsSmallerRangesBeforeAGap(t *testing.T) {
	t.Run("unaligned 100k", func(t *testing.T) {
		dirs := newMergeTestDirs(t)
		writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 150_000)
		s := openMergeTestSnapshots(t, dirs)
		before := stateFiles(t, dirs, kv.BlockRoot)
		target := NewRange(50_000, 150_000)
		merger := NewMerger(dirs.Tmp, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlDebug, nil, &chain.Config{}, log.New())

		require.NoError(t, merger.Merge(t.Context(), s.BaseRoSnapshots, []snaptype.Type{snaptype.BlockRoot}, []Range{target}, s.Dir(), true, nil, nil))
		require.NoFileExists(t, snaptype.BlockRoot.FileInfo(s.Dir(), target.From(), target.To()).Path)
		require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot))
	})
	for _, span := range []uint64{1_000, 10_000} {
		t.Run(fmt.Sprintf("target=%d", 10*span), func(t *testing.T) {
			dirs := newMergeTestDirs(t)
			writeStateRanges(t, dirs, kv.BlockRoot, span, span, 5*span)
			writeStateRanges(t, dirs, kv.BlockRoot, span, 6*span, 10*span)
			writeStateRanges(t, dirs, kv.BlockRoot, span/10, 0, span)
			kept := stateFiles(t, dirs, kv.BlockRoot)
			s := openMergeTestSnapshots(t, dirs)
			before := s.visibleRangesForType(kv.BlockRoot)

			require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))
			require.Equal(t, kept, stateFiles(t, dirs, kv.BlockRoot))

			merger := NewMerger(dirs.Tmp, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlDebug, nil, &chain.Config{}, log.New())
			require.NoError(t, merger.Merge(t.Context(), s.BaseRoSnapshots, []snaptype.Type{snaptype.BlockRoot}, []Range{{0, 10 * span}}, s.Dir(), true, nil, nil))
			require.NoError(t, s.OpenFolder())
			require.Equal(t, before, s.visibleRangesForType(kv.BlockRoot))
			require.Equal(t, kept, stateFiles(t, dirs, kv.BlockRoot))
			requireStateRows(t, s, kv.BlockRoot, 0, span, 2)
		})
	}
}

func TestMergeCaplinStateDownloaderNamesAndFailedSeed(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	before := stateFiles(t, dirs, kv.BlockRoot)
	inputKeys := stateDownloaderKeys(t, dirs, kv.BlockRoot)
	output := firstMergedStateFile(dirs, kv.BlockRoot)
	outputKey := "caplin/" + filepath.Base(output)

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
	require.Equal(t, []string{outputKey, output}, deleted, "the rollback passes the absolute name, which the client converts")
	require.Equal(t, before, stateFiles(t, dirs, kv.BlockRoot), "the output is removed and the inputs stay")

	seedErr, seeded, deleted = nil, nil, nil
	require.NoError(t, s.MergeCaplinState(t.Context(), onMerge, onDelete))

	require.Equal(t, []string{output}, seeded)
	require.ElementsMatch(t, append(inputKeys, outputKey), deleted)
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BlockRoot))
}

func TestMergeCaplinStateKeepsInputsForAPinnedView(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	input := filepath.Join(dirs.SnapCaplin, "v1.1-000000-000050-"+kv.BlockRoot+".seg")
	view := s.View()
	defer view.Close()

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	segment, ok := view.VisibleSegment(5_000, kv.BlockRoot)
	require.True(t, ok)
	require.Equal(t, Range{from: 0, to: 50_000}, segment.Range)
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
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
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

func TestMergeCaplinStateReportsACoveredFileItDidNotMerge(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BalancesDump, 10_000, 0, 10_000)
	leftover := filepath.Join(dirs.SnapCaplin, "v1.1-000000-000010-"+kv.BalancesDump+".seg")
	require.NoError(t, dir2.RemoveFile(filepath.Join(dirs.SnapCaplin, "v1.1-000000-000010-"+kv.BalancesDump+".idx")))
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)

	var deleted []string
	onDelete := func(names []string) error {
		deleted = append(deleted, names...)
		return nil
	}
	require.NoError(t, s.MergeCaplinState(t.Context(), nil, func(_ context.Context, names []string) error { return onDelete(names) }))
	require.NoError(t, s.RemoveOverlaps(onDelete))

	require.Contains(t, deleted, "caplin/"+filepath.Base(leftover))
	require.NoFileExists(t, leftover)
	require.Len(t, stateFiles(t, dirs, kv.BalancesDump), 2)
}

func TestMergeCaplinStateMakesOneAttemptPerCall(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	rootOutput, dumpOutput := firstMergedStateFile(dirs, kv.BlockRoot), firstMergedStateFile(dirs, kv.BalancesDump)
	var seeded []string
	seedErr := errors.New("downloader unreachable")
	onMerge := func(names []string) error {
		seeded = append(seeded, names...)
		return seedErr
	}

	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, nil), seedErr)
	require.Equal(t, []string{rootOutput}, seeded, "one build for one attempt")

	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, nil), seedErr)
	require.Equal(t, []string{rootOutput, dumpOutput}, seeded, "the next attempt takes the next table")

	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, nil), seedErr)
	require.Equal(t, []string{rootOutput, dumpOutput, rootOutput}, seeded, "the tables take turns")
}

func TestMergeCaplinStateReportsAFailedTableAndMovesOn(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 100_000)
	writeStateRanges(t, dirs, kv.BalancesDump, 50_000, 0, 100_000)
	s := openMergeTestSnapshots(t, dirs)
	seedErr := errors.New("cannot seed this table")
	onMerge := func(names []string) error {
		if names[0] == firstMergedStateFile(dirs, kv.BlockRoot) {
			return seedErr
		}
		return nil
	}

	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, nil), seedErr)
	require.NoError(t, s.MergeCaplinState(t.Context(), onMerge, nil))
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.visibleRangesForType(kv.BalancesDump))
	require.ErrorIs(t, s.MergeCaplinState(t.Context(), onMerge, nil), seedErr)
}

func TestMergeCaplinStateTakesTheRangesAfterAFailedRange(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 0, 300_000)
	s := openMergeTestSnapshots(t, dirs)
	seedErr := errors.New("cannot seed this range")
	var built []string
	onMerge := func(names []string) error {
		built = append(built, filepath.Base(names[0]))
		if names[0] == firstMergedStateFile(dirs, kv.BlockRoot) {
			return seedErr
		}
		return nil
	}

	errs := make([]error, 4)
	for i := range errs {
		errs[i] = s.MergeCaplinState(t.Context(), onMerge, nil)
	}

	name := func(bounds string) string { return "v1.1-" + bounds + "-" + kv.BlockRoot + ".seg" }
	require.Equal(t, []string{name("000000-000100"), name("000100-000200"), name("000200-000300"), name("000000-000100")}, built)
	require.ErrorIs(t, errs[0], seedErr)
	require.NoError(t, errs[1])
	require.NoError(t, errs[2])
	require.ErrorIs(t, errs[3], seedErr, "the failed range is still retried")
}

func TestMergeCaplinStateTakesTheFirstRangeThatPasses(t *testing.T) {
	dirs := newMergeTestDirs(t)
	writeShortBlockRootFile(t, dirs)
	writeStateRanges(t, dirs, kv.BlockRoot, 50_000, 50_000, 200_000)
	s := openMergeTestSnapshots(t, dirs)

	require.NoError(t, s.MergeCaplinState(t.Context(), nil, nil))

	ranges := s.visibleRangesForType(kv.BlockRoot)
	require.Len(t, ranges, 3)
	require.Equal(t, Range{from: 100_000, to: 200_000}, ranges[2])
}
