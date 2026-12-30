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
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func writeCaplinStateFixture(t *testing.T, dir, table string, from, to uint64, logger log.Logger) (segPath, idxPath string) {
	t.Helper()
	return writeCaplinStateFixtureVersion(t, dir, table, from, to, version.ZeroVersion, logger)
}

func writeCaplinStateFixtureVersion(t *testing.T, dir, table string, from, to uint64, v version.Version, logger log.Logger) (segPath, idxPath string) {
	t.Helper()
	segName := strings.ReplaceAll(snaptype.BeaconBlocks.FileName(v, from, to), "beaconblocks", table)
	segPath = filepath.Join(dir, segName)

	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	c, err := seg.NewCompressor(t.Context(), "test", segPath, dir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	require.NoError(t, c.AddWord([]byte{1}))
	require.NoError(t, c.Compress())

	idxPath = strings.TrimSuffix(segPath, ".seg") + ".idx"
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   1,
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  idxPath,
		LeafSize:   8,
		BaseDataID: from,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	require.NoError(t, idx.AddKey([]byte{1}, 0))
	require.NoError(t, idx.Build(t.Context()))
	return segPath, idxPath
}

// hasDiskOverlap mirrors the publishable integrity check (cmd/utils/app/publishable_check.go):
// it walks the real directory, sorts by (from,to), and reports whether any file's range
// starts before the previous file's end.
func hasDiskOverlap(t *testing.T, dir, table string) bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	type rng struct{ from, to uint64 }
	var rs []rng
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".seg" {
			continue
		}
		fi, _, ok := snaptype.ParseFileName(dir, e.Name())
		if !ok || fi.CaplinTypeString != table {
			continue
		}
		rs = append(rs, rng{fi.From, fi.To})
	}
	slices.SortFunc(rs, func(a, b rng) int {
		if a.from != b.from {
			return cmp.Compare(a.from, b.from)
		}
		return cmp.Compare(a.to, b.to)
	})
	for i := 1; i < len(rs); i++ {
		if rs[i].from < rs[i-1].to {
			return true
		}
	}
	return false
}

func openTestCaplinStateSnapshots(t *testing.T, dirs datadir.Dirs, table string, logger log.Logger) *CaplinStateSnapshots {
	t.Helper()
	types := SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{table: nil},
		Compression:     map[string]bool{},
	}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	return s
}

func TestCaplinStateRecalcHidesInteriorSubset(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 100_000, 150_000, logger)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	ranges := s.visibleRangesForType(table)
	require.Len(t, ranges, 1, "interior subset must be hidden by the covering superset")
	require.Equal(t, Range{from: 0, to: 150_000}, ranges[0])
}

// RemoveOverlaps must physically delete a subset .seg/.idx that is fully covered by a
// larger indexed segment of the same type, so the on-disk publishable check stops
// reporting an overlap. Reproduces the Gnosis PendingDepositsDump failure.
func TestCaplinStateRemoveOverlaps(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	// Published shape: genesis-rooted superset, an interior orphan subset that must
	// go, and an abutting forward chunk that must stay (it is not a subset).
	supSeg, supIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	subSeg, subIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 100_000, 150_000, logger)
	tailSeg, tailIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 150_000, 200_000, logger)

	require.True(t, hasDiskOverlap(t, dirs.SnapCaplin, table), "fixture must reproduce the on-disk overlap")

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, subSeg)
	require.NoFileExists(t, subIdx)
	require.FileExists(t, supSeg)
	require.FileExists(t, supIdx)
	require.FileExists(t, tailSeg, "abutting non-subset chunk must be kept")
	require.FileExists(t, tailIdx)
	require.False(t, hasDiskOverlap(t, dirs.SnapCaplin, table), "overlap must be gone after RemoveOverlaps")

	ranges := s.coveredRangesForType(table)
	require.Equal(t, []Range{{from: 0, to: 150_000}, {from: 150_000, to: 200_000}}, ranges)
}

// A covered subset whose .idx is missing (e.g. a process killed between the .seg and
// .idx writes) must still be removed, without panicking on the nil index entry.
func TestCaplinStateRemoveOverlapsSubsetMissingIndex(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	supSeg, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	subSeg, subIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 100_000, 150_000, logger)
	require.NoError(t, dir2.RemoveFile(subIdx)) // subset .seg present, .idx missing

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, subSeg, "covered subset must be removed even without its index")
	require.FileExists(t, supSeg)
	require.False(t, hasDiskOverlap(t, dirs.SnapCaplin, table))
}

func TestCaplinStateRemoveOverlapsUnindexedSuperset(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	subSeg, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
	supSeg, supIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 100_000, logger)
	require.NoError(t, dir2.RemoveFile(supIdx))

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.BuildMissingIndices(t.Context(), logger))
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, subSeg)
	require.FileExists(t, supSeg, "the indexed covering segment must survive")
	require.FileExists(t, supIdx)
	require.Equal(t, []Range{{from: 0, to: 100_000}}, s.coveredRangesForType(table))
}

func TestCaplinStateBuildMissingIndicesRebuildsCorruptIndex(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	_, idxPath := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
	require.NoError(t, os.WriteFile(idxPath, []byte("not an index"), 0o600))

	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{table: nil},
		Compression:     map[string]bool{},
	}, logger)
	t.Cleanup(s.Close)
	require.Error(t, s.OpenFolder(), "a strict open must not accept a corrupt index")
	require.Empty(t, s.visibleRangesForType(table))

	require.NoError(t, s.BuildMissingIndices(t.Context(), logger))
	require.Equal(t, []Range{{from: 0, to: 50_000}}, s.visibleRangesForType(table))
}

func TestCaplinStateBuildMissingIndicesWithGlobPath(t *testing.T) {
	for _, tc := range []struct {
		name    string
		idxData []byte
	}{
		{name: "missing"},
		{name: "corrupt", idxData: []byte("not an index")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			dirs := datadir.New(filepath.Join(t.TempDir(), "dd[1]"))
			table := kv.PendingDepositsDump

			_, idxPath := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
			if tc.idxData == nil {
				require.NoError(t, dir2.RemoveFile(idxPath))
			} else {
				require.NoError(t, os.WriteFile(idxPath, tc.idxData, 0o600))
			}

			s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, SnapshotTypes{
				KeyValueGetters: map[string]KeyValueGetter{table: nil},
				Compression:     map[string]bool{},
			}, logger)
			t.Cleanup(s.Close)
			if tc.idxData == nil {
				require.NoError(t, s.OpenFolder())
			} else {
				require.Error(t, s.OpenFolder())
			}
			require.NoError(t, s.BuildMissingIndices(t.Context(), logger))
			require.Equal(t, []Range{{from: 0, to: 50_000}}, s.visibleRangesForType(table))
		})
	}
}

func TestCaplinStateBuildMissingIndicesIndexesNewestEqualRangeVersion(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	for _, f := range []struct {
		v     version.Version
		words [][]byte
	}{
		{version.V1_0, [][]byte{bytes.Repeat([]byte{'a'}, 300), []byte("OLD")}},
		{version.V1_1, [][]byte{[]byte("N"), []byte("NEW")}},
	} {
		segPath := filepath.Join(dirs.SnapCaplin, strings.ReplaceAll(snaptype.BeaconBlocks.FileName(f.v, 0, 2), "beaconblocks", table))
		c, err := seg.NewCompressor(t.Context(), "test", segPath, dirs.SnapCaplin, seg.DefaultCfg, log.LvlDebug, logger)
		require.NoError(t, err)
		c.DisableFsync()
		for _, w := range f.words {
			require.NoError(t, c.AddWord(w))
		}
		require.NoError(t, c.Compress())
		c.Close()
	}

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.BuildMissingIndices(t.Context(), logger))
	got, err := s.Get(table, 1)
	require.NoError(t, err)
	require.Equal(t, "NEW", string(got))
	newest := snaptype.PendingDepositsDump.FileName(version.V1_1, 0, 2)
	require.Equal(t, []string{filepath.Join(dirs.SnapCaplin, newest)}, s.SegFileNames(0, 2))
}

func TestCaplinStateOpensSeparateIndexVersion(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BalancesDump
	path := filepath.Join(dirs.SnapCaplin, typ.FileName(version.V1_0, 0, 1000))
	writeCaplinStateSegment(t, path, 1000)
	subSeg := filepath.Join(dirs.SnapCaplin, typ.FileName(version.V1_0, 0, 500))
	subIdx := filepath.Join(dirs.SnapCaplin, typ.IdxFileName(version.V1_0, 0, 500))
	writeCaplinStateSegment(t, subSeg, 500)
	s := openTestCaplinStateSnapshots(t, dirs, typ.Name(), log.New())
	require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))
	s.Close()
	require.FileExists(t, subIdx)
	oldIdx := filepath.Join(dirs.SnapCaplin, typ.IdxFileName(version.V1_0, 0, 1000))
	newIdx := filepath.Join(dirs.SnapCaplin, typ.IdxFileName(version.V1_1, 0, 1000))
	require.NoError(t, os.Rename(oldIdx, newIdx))

	s = openTestCaplinStateSnapshots(t, dirs, typ.Name(), log.New())
	got, err := s.Get(typ.Name(), 700)
	require.NoError(t, err)
	require.Equal(t, "old700", string(got))

	require.NoError(t, s.RemoveOverlaps(nil))
	require.NoFileExists(t, subSeg)
	require.NoFileExists(t, subIdx)
	require.FileExists(t, path)
	require.FileExists(t, newIdx)
}

func TestCaplinStateBuildMissingIndicesSkipsShortVersion(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BalancesDump
	fullPath := filepath.Join(dirs.SnapCaplin, typ.FileName(version.V1_0, 0, 1000))
	writeCaplinStateSegment(t, fullPath, 1000)
	writeCaplinStateSegment(t, filepath.Join(dirs.SnapCaplin, typ.FileName(version.V1_1, 0, 1000)), 500)
	s := openTestCaplinStateSnapshots(t, dirs, typ.Name(), log.New())
	for range 2 {
		require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))
		require.NoFileExists(t, filepath.Join(dirs.SnapCaplin, typ.IdxFileName(version.V1_1, 0, 1000)))
		require.Equal(t, []string{fullPath}, s.SegFileNames(0, 1000))
	}
}

func TestDumpCaplinStateKeepsIndexWithCompleteVersion(t *testing.T) {
	for _, complete := range []version.Version{version.V1_0, version.V1_1} {
		t.Run(complete.String(), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.BalancesDump
			short := complete.BumpMinor()
			fullPath := filepath.Join(dirs.SnapCaplin, typ.FileName(complete, 0, 1000))
			writeCaplinStateSegment(t, fullPath, 1000)
			writeCaplinStateSegment(t, filepath.Join(dirs.SnapCaplin, typ.FileName(short, 0, 1000)), 500)

			s := openTestCaplinStateSnapshots(t, dirs, typ.Name(), log.New())
			dumpAndReopen(t, s, dirs, 1000, 1000)
			require.FileExists(t, filepath.Join(dirs.SnapCaplin, typ.IdxFileName(complete, 0, 1000)))
			require.NoFileExists(t, filepath.Join(dirs.SnapCaplin, typ.IdxFileName(short, 0, 1000)))
			check := func(s *CaplinStateSnapshots) {
				t.Helper()
				got, err := s.Get(typ.Name(), 700)
				require.NoError(t, err)
				require.Equal(t, "old700", string(got))
				require.Equal(t, []string{fullPath}, s.SegFileNames(0, 1000))
			}
			check(s)
			require.NoError(t, s.OpenFolder())
			check(s)
			require.NoError(t, s.RemoveOverlaps(nil))
			require.FileExists(t, fullPath)
			s.Close()
			check(openTestCaplinStateSnapshots(t, dirs, typ.Name(), log.New()))
		})
	}
}

func TestCaplinStateRemoveOverlapsIgnoresUnknownType(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	segPath, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
	unknownPath := filepath.Join(dirs.SnapCaplin, "v1.1-000000-000050-BlockProposers.seg")
	require.NoError(t, os.WriteFile(unknownPath, []byte{0}, 0o644))

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.FileExists(t, segPath)
	require.FileExists(t, unknownPath)
	require.Equal(t, []Range{{from: 0, to: 50_000}}, s.coveredRangesForType(table))
}

func TestCaplinStateRemoveOverlapsDefersUnlinkWhileViewOpen(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	supSeg, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 100_000, logger)
	subSeg, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	v := s.View()

	require.NoError(t, s.RemoveOverlaps(nil))
	require.FileExists(t, subSeg, "the open view must defer unlinking")
	require.FileExists(t, supSeg)

	v.Close()
	require.NoFileExists(t, subSeg)
}

// Overlap removal has to survive several tables sharing a range: every other test here
// configures one table, which keeps a type's own files adjacent no matter how the
// directory listing is ordered.
func TestCaplinStateRemoveOverlapsWithSeveralTables(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	tables := []string{kv.BlockRoot, kv.PendingDepositsDump, kv.StateRoot}

	for _, table := range tables {
		writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	}
	subSeg, subIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, kv.BlockRoot, 100_000, 150_000, logger)

	s := openTestCaplinStateSnapshotsWithTables(t, dirs, tables, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, subSeg, "a covered subset must be removed even when other tables share its range")
	require.NoFileExists(t, subIdx)
	for _, table := range tables {
		require.Equal(t, []Range{{from: 0, to: 150_000}}, s.coveredRangesForType(table))
	}
}

// An indexed subset must survive when its only covering superset has no index: the visible
// set requires IsIndexed, so removing the subset would make the range unreadable.
func TestCaplinStateRemoveOverlapsKeepsSubsetWithoutIndexedSuperset(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	subSeg, subIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
	supSeg, supIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 100_000, logger)
	require.NoError(t, dir2.RemoveFile(supIdx))
	writeCaplinStateSegment(t, supSeg, 100_000)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.FileExists(t, subSeg, "the indexed subset is the only readable copy of [0,50k)")
	require.FileExists(t, subIdx)
	require.FileExists(t, supSeg)
	require.Empty(t, missingRanges(s.coveredRangesForType(table), 100_000))
}

// The visible set serves the newest of two equal-range versions, so overlap removal must
// delete the older one — deleting the newer would unlink the file readers are pointed at.
func TestCaplinStateRemoveOverlapsKeepsNewestEqualRangeVersion(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	oldSeg, _ := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_0, logger)
	newSeg, _ := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_1, logger)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)
	require.NoError(t, s.RemoveOverlaps(nil))

	require.FileExists(t, newSeg, "the newest version is what View() serves")
	require.NoFileExists(t, oldSeg)
}

func TestCaplinStateRemoveOverlapsReportsDownloaderKeys(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	subSeg, subIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 100_000, 150_000, logger)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	var reported []string
	require.NoError(t, s.RemoveOverlaps(func(l []string) error {
		reported = append(reported, l...)
		return nil
	}))

	require.NoFileExists(t, subSeg)
	// The downloader is rooted at dirs.Snap and stores these under a slash-separated
	// caplin/ key; filepath.Join would report caplin\... on Windows and match nothing.
	require.Contains(t, reported, "caplin/"+filepath.Base(subSeg))
	require.Contains(t, reported, "caplin/"+filepath.Base(subIdx))
	for _, name := range reported {
		require.NotContains(t, name, `\`, "downloader keys are slash-separated")
	}
}

func TestCaplinStateRemoveOverlapsSkipsTheCallbackWithNothingToRemove(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 150_000, 200_000, logger)
	require.False(t, hasDiskOverlap(t, dirs.SnapCaplin, table))

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	called := 0
	require.NoError(t, s.RemoveOverlaps(func(l []string) error {
		called++
		return nil
	}))
	require.Zero(t, called, "steady state must not cost a downloader round-trip")
}

// The index list needs the same equal-range filtering as the segment list. findOverlaps
// marks the newer of two equal ranges as the overlapped one, so without it the surviving
// segment's own index is what gets reported to the downloader and unlinked.
func TestCaplinStateRemoveOverlapsReportsOlderEqualRangeIndex(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	oldSeg, oldIdx := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_0, logger)
	newSeg, newIdx := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_1, logger)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	var reported []string
	require.NoError(t, s.RemoveOverlaps(func(l []string) error {
		reported = append(reported, l...)
		return nil
	}))

	require.Contains(t, reported, "caplin/"+filepath.Base(oldIdx))
	require.NotContains(t, reported, "caplin/"+filepath.Base(newIdx),
		"unregistering the kept segment's index leaves it unusable after restart")
	require.FileExists(t, newSeg)
	require.FileExists(t, newIdx)
	require.NoFileExists(t, oldSeg)
	require.NoFileExists(t, oldIdx, "the same-range index of the removed segment must go with it")
}

// A live reader pins the generation holding the retired subset, so its file is still on disk
// at the next cadence. Rescanning the directory must not build a second DirtySegment for it:
// the next removal would retire that one too, costing an fd and a mapping every cadence for
// as long as the reader lasts.
func TestCaplinStateRemoveOverlapsDoesNotReopenPendingUnlink(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 150_000, logger)
	subSeg, _ := writeCaplinStateFixture(t, dirs.SnapCaplin, table, 100_000, 150_000, logger)
	subName := filepath.Base(subSeg)

	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	pin := s.View()
	defer pin.Close()

	require.NoError(t, s.RemoveOverlaps(nil))
	require.FileExists(t, subSeg, "the pin must defer the unlink, or this test proves nothing")

	for range 3 {
		require.NoError(t, s.OpenFolder())
	}

	count, total := 0, 0
	for _, typ := range s.Types() {
		s.WalkDirtySegments(typ.Enum(), func(seg *DirtySegment) bool {
			total++
			if seg.FileName() == subName {
				count++
			}
			return true
		})
	}
	require.NotZero(t, total, "walk must reach the dirty set, else a zero count proves nothing")
	require.Zero(t, count, "a retired segment awaiting unlink must not be reopened")
}

func TestCaplinStateRemoveOverlapsKeepsSupersededIdxPinnedByRetiredSegment(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.PendingDepositsDump

	oldSeg, oldIdx := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_0, logger)
	s := openTestCaplinStateSnapshots(t, dirs, table, logger)

	pin := s.View()
	defer pin.Close()

	_, newIdx := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, table, 0, 50_000, version.V1_1, logger)
	require.NoError(t, s.OpenFolder())

	require.NoError(t, s.RemoveOverlaps(nil))

	require.FileExists(t, oldSeg, "the pin must defer the unlink, or this test proves nothing")
	require.FileExists(t, oldIdx, "a retired segment's open index outlives the dirty set")
	require.FileExists(t, newIdx)

	pin.Close()
	require.NoError(t, s.RemoveOverlaps(nil))
	require.NoFileExists(t, oldIdx, "once the pin drains the next pass must reclaim it")
}
