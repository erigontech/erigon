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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
)

func createTestSegmentFile(t *testing.T, from, to uint64, name snaptype.Enum, dir string, ver snaptype.Version, logger log.Logger) {
	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	c, err := seg.NewCompressor(t.Context(), "test", filepath.Join(dir, snaptype.SegmentFileName(ver, from, to, name)), dir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	err = c.AddWord([]byte{1})
	require.NoError(t, err)
	err = c.Compress()
	require.NoError(t, err)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   1,
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  filepath.Join(dir, name.Type().IdxFileName(ver, from, to)),
		LeafSize:   8,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	err = idx.AddKey([]byte{1}, 0)
	require.NoError(t, err)
	err = idx.Build(t.Context())
	require.NoError(t, err)
	if name == snaptype2.Transactions.Enum() {
		idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
			KeyCount:   1,
			BucketSize: 10,
			TmpDir:     dir,
			IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, snaptype2.Indexes.TxnHash2BlockNum.Name)),
			LeafSize:   8,
			NoFsync:    true,
		}, logger)
		require.NoError(t, err)
		err = idx.AddKey([]byte{1}, 0)
		require.NoError(t, err)
		err = idx.Build(t.Context())
		require.NoError(t, err)
		defer idx.Close()
	}
}

// createTestSegmentFileV4 mirrors createTestSegmentFile but emits the
// v4 raw-block file naming (%07d-%07d) — used by tests pinning the
// block-side two-v4-then-merge lifecycle where mode-C unwind and
// retire tail produce raw-block .seg/.idx pairs. Uses each index's
// Version.Current to match what SnapType.IdxFileNames looks up at
// load time.
func createTestSegmentFileV4(t *testing.T, from, to uint64, name snaptype.Enum, dir string, segVer snaptype.Version, logger log.Logger) {
	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	segType0, ok0 := snaptype.ParseFileType(name.String())
	require.True(t, ok0, "unknown snap type %s", name.String())
	segName := segType0.FileName(segVer, from, to)
	c, err := seg.NewCompressor(t.Context(), "test", filepath.Join(dir, segName), dir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	require.NoError(t, c.AddWord([]byte{1}))
	require.NoError(t, c.Compress())

	// Idx name uses each index's current version — matches
	// SnapType.IdxFileNames' lookup on the read side.
	segType, ok := snaptype.ParseFileType(name.String())
	require.True(t, ok, "unknown snap type %s", name.String())
	for i, idxDef := range segType.Indexes() {
		idxPath := filepath.Join(dir, segType.IdxFileName(idxDef.Version.Current, from, to, idxDef))
		idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
			KeyCount:   1,
			BucketSize: 10,
			TmpDir:     dir,
			IndexFile:  idxPath,
			LeafSize:   8,
		}, logger)
		require.NoError(t, err)
		idx.DisableFsync()
		// One key per idx — use a distinct byte per index-position so
		// multi-index types (transactions has 2) don't collide.
		require.NoError(t, idx.AddKey([]byte{byte(i + 1)}, 0))
		require.NoError(t, idx.Build(t.Context()))
		idx.Close()
	}
}

func createTestSegmentOnlyFile(t *testing.T, from, to uint64, name snaptype.Enum, dir string, ver snaptype.Version, logger log.Logger, word ...byte) {
	if len(word) == 0 {
		word = []byte{1}
	}
	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	c, err := seg.NewCompressor(t.Context(), "test", filepath.Join(dir, snaptype.SegmentFileName(ver, from, to, name)), dir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	require.NoError(t, c.AddWord(word))
	require.NoError(t, c.Compress())
}

func TestFindMergeRange(t *testing.T) {
	merger := NewMerger("x", 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, nil)
	merger.DisableFsync()
	t.Run("big", func(t *testing.T) {
		var RangesOld []Range
		for i := range 24 {
			RangesOld = append(RangesOld, NewRange(uint64(i*100_000), uint64((i+1)*100_000)))
		}
		found := merger.FindMergeRanges(RangesOld, snaptype.Unknown, 0)

		expect := Ranges{
			NewRange(0, 500000),
			NewRange(500000, 1000000),
			NewRange(1000000, 1500000),
			NewRange(1500000, 2000000),
		}
		require.Equal(t, expect.String(), Ranges(found).String())

		var RangesNew []Range
		start := uint64(99_000_000)
		for i := range uint64(24) {
			RangesNew = append(RangesNew, NewRange(start+(i*100_000), start+((i+1)*100_000)))
		}
		found = merger.FindMergeRanges(RangesNew, snaptype.Unknown, 0)

		expect = Ranges{}
		require.Equal(t, expect.String(), Ranges(found).String())
	})

	t.Run("small", func(t *testing.T) {
		var RangesOld Ranges
		for i := range uint64(240) {
			RangesOld = append(RangesOld, NewRange(i*10_000, (i+1)*10_000))
		}
		found := merger.FindMergeRanges(RangesOld, snaptype.Unknown, 0)
		var expect Ranges
		for i := range uint64(4) {
			expect = append(expect, NewRange(i*snaptype.Erigon2OldMergeLimit, (i+1)*snaptype.Erigon2OldMergeLimit))
		}
		for i := range uint64(4) {
			expect = append(expect, NewRange(2_000_000+i*snaptype.Erigon2MergeLimit, 2_000_000+(i+1)*snaptype.Erigon2MergeLimit))
		}

		require.Equal(t, expect.String(), Ranges(found).String())

		var RangesNew Ranges
		start := uint64(99_000_000)
		for i := range uint64(240) {
			RangesNew = append(RangesNew, NewRange(start+i*10_000, start+(i+1)*10_000))
		}
		found = merger.FindMergeRanges(RangesNew, snaptype.Unknown, 0)
		expect = nil
		for i := range uint64(24) {
			expect = append(expect, NewRange(start+i*snaptype.Erigon2MergeLimit, start+(i+1)*snaptype.Erigon2MergeLimit))
		}

		require.Equal(t, expect.String(), Ranges(found).String())
	})

	t.Run("lowest range above a span start", func(t *testing.T) {
		var ranges Ranges
		for from := uint64(610_000); from < 1_000_000; from += 10_000 {
			ranges = append(ranges, NewRange(from, from+10_000))
		}
		expect := Ranges{NewRange(700_000, 800_000), NewRange(800_000, 900_000), NewRange(900_000, 1_000_000)}
		require.Equal(t, expect.String(), Ranges(merger.FindMergeRanges(ranges, snaptype.Unknown, 0)).String())
	})

	t.Run("caplin", func(t *testing.T) {
		var ranges Ranges
		start := uint64(9_500_000)
		for i := range uint64(50) {
			ranges = append(ranges, NewRange(start+i*snaptype.CaplinMergeLimit, start+(i+1)*snaptype.CaplinMergeLimit))
		}
		var expect Ranges
		for i := range uint64(5) {
			expect = append(expect, NewRange(start+i*snaptype.Erigon2MergeLimit, start+(i+1)*snaptype.Erigon2MergeLimit))
		}

		require.Equal(t, expect.String(), Ranges(merger.FindMergeRanges(ranges, snaptype.CaplinEnums.BeaconBlocks, 0)).String())
		require.Empty(t, merger.FindMergeRanges(ranges, snaptype.CaplinEnums.BlobSidecars, 0))
	})

	files := func(from, to, width uint64) (ranges Ranges) {
		for ; from < to; from += width {
			ranges = append(ranges, NewRange(from, from+width))
		}
		return ranges
	}
	for _, tc := range []struct {
		name          string
		snapType      snaptype.Enum
		ranges        Ranges
		expectTargets Ranges
	}{
		{
			name:     "a gap inside the target",
			snapType: snaptype.CaplinEnums.BeaconBlocks,
			ranges:   slices.Concat(files(0, 20_000, 10_000), files(30_000, 100_000, 10_000)),
		},
		{
			name:          "a wide first file that ends off the grid",
			snapType:      snaptype.CaplinEnums.BeaconBlocks,
			ranges:        slices.Concat(Ranges{NewRange(0, 150_000)}, files(150_000, 300_000, 10_000)),
			expectTargets: Ranges{NewRange(200_000, 300_000)},
		},
		{
			name:          "a smaller step that the files do tile",
			snapType:      snaptype.CaplinEnums.BeaconBlocks,
			ranges:        slices.Concat(Ranges{NewRange(0, 155_000)}, files(155_000, 200_000, 1_000)),
			expectTargets: files(160_000, 200_000, 10_000),
		},
		{
			name:          "mixed widths that nest",
			snapType:      snaptype.Unknown,
			ranges:        slices.Concat(files(99_000_000, 99_100_000, 100_000), files(99_100_000, 99_190_000, 10_000), files(99_190_000, 99_200_000, 1_000)),
			expectTargets: Ranges{NewRange(99_100_000, 99_200_000)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expectTargets.String(), Ranges(merger.FindMergeRanges(tc.ranges, tc.snapType, 0)).String())
		})
	}
}

func TestFindMergeRangeCaplinState(t *testing.T) {
	merger := NewMerger("x", 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, nil)
	files := func(from, to, width uint64) (ranges Ranges) {
		for ; from < to; from += width {
			ranges = append(ranges, NewRange(from, from+width))
		}
		return ranges
	}
	targets := func(ranges Ranges) Ranges {
		return merger.FindMergeRanges(ranges, snaptype.ValidatorBalance.Enum(), 0)
	}
	for _, tc := range []struct {
		name          string
		ranges        Ranges
		expectTargets Ranges
	}{
		{
			name:          "ten 10k files",
			ranges:        files(0, 100_000, 10_000),
			expectTargets: Ranges{NewRange(0, 100_000)},
		},
		{
			name:          "two 50k files",
			ranges:        files(0, 100_000, 50_000),
			expectTargets: Ranges{NewRange(0, 100_000)},
		},
		{
			name:          "an odd 50k file and five 10k files",
			ranges:        slices.Concat(files(15_800_000, 15_850_000, 50_000), files(15_850_000, 15_900_000, 10_000)),
			expectTargets: Ranges{NewRange(15_800_000, 15_900_000)},
		},
		{
			name:          "nine 100k, nine 10k and ten 1k files",
			ranges:        slices.Concat(files(0, 900_000, 100_000), files(900_000, 990_000, 10_000), files(990_000, 1_000_000, 1_000)),
			expectTargets: Ranges{NewRange(900_000, 1_000_000)},
		},
		{
			name:   "ten 1k files",
			ranges: files(0, 10_000, 1_000),
		},
		{
			name:          "50k files up to 1m",
			ranges:        files(0, 1_000_000, 50_000),
			expectTargets: files(0, 1_000_000, 100_000),
		},
		{
			name:   "a 1m file and ten 100k files are final",
			ranges: slices.Concat(files(0, 1_000_000, 1_000_000), files(1_000_000, 2_000_000, 100_000)),
		},
		{
			name:          "a wide published file that ends on the 100k grid",
			ranges:        slices.Concat(Ranges{NewRange(0, 10_500_000)}, files(10_500_000, 12_000_000, 50_000)),
			expectTargets: files(10_500_000, 12_000_000, 100_000),
		},
		{
			name:          "a wide file that ends inside the next 100k",
			ranges:        slices.Concat(Ranges{NewRange(0, 11_250_000)}, files(11_250_000, 11_400_000, 50_000)),
			expectTargets: Ranges{NewRange(11_300_000, 11_400_000)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expectTargets.String(), targets(tc.ranges).String())
		})
	}
}

// TestFindMergeRanges_V4Pair_ProducesAlignedRange pins the v4-pair
// positive detection on the block side. Two ranges [3491000, 3491691)
// and [3491691, 3492000) together tile the aligned chunk [3491000,
// 3492000); the merger must propose that aligned range so the two
// v4 sub-files consolidate into the standard 1000-aligned .seg.
// The internal boundary (3491691) is non-1000-aligned — that's the
// v4-pair signature.
func TestFindMergeRanges_V4Pair_ProducesAlignedRange(t *testing.T) {
	merger := NewMerger("x", 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, nil)
	merger.DisableFsync()

	ranges := []Range{
		NewRange(3_491_000, 3_491_691), // v4 #1 (unwind section)
		NewRange(3_491_691, 3_492_000), // v4 #2 (retire tail)
	}
	found := merger.FindMergeRanges(ranges, snaptype.Unknown, 3_492_000)

	require.Len(t, found, 1, "one aligned merge candidate expected")
	require.Equal(t, uint64(3_491_000), found[0].From(), "aligned merge starts at chunk From")
	require.Equal(t, uint64(3_492_000), found[0].To(), "aligned merge ends at chunk To")
}

// TestFindMergeRanges_V4Pair_LoneV4NotFired: only v4 #1 present
// (retire hasn't emitted the tail yet). The single non-aligned range
// must NOT trigger a merge — no complementary partner exists.
func TestFindMergeRanges_V4Pair_LoneV4NotFired(t *testing.T) {
	merger := NewMerger("x", 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, nil)
	merger.DisableFsync()

	ranges := []Range{
		NewRange(3_491_000, 3_491_691), // v4 #1 alone
	}
	found := merger.FindMergeRanges(ranges, snaptype.Unknown, 3_492_000)

	require.Empty(t, found, "lone v4 #1 must not fire a merge")
}

// TestFindMergeRanges_V4Pair_MismatchedBoundaryRejected: v4 #1 ends
// at 3491691 and v4 #2 starts at 3491692 — 1-block gap. Must NOT be
// merged; the union would leave a hole.
func TestFindMergeRanges_V4Pair_MismatchedBoundaryRejected(t *testing.T) {
	merger := NewMerger("x", 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, nil)
	merger.DisableFsync()

	ranges := []Range{
		NewRange(3_491_000, 3_491_691),
		NewRange(3_491_692, 3_492_000), // 1-block gap from previous To
	}
	found := merger.FindMergeRanges(ranges, snaptype.Unknown, 3_492_000)

	require.Empty(t, found, "gap between v4 #1 end and v4 #2 start must reject merge")
}

// TestBlockV4Pair_VisibleAndResolvable pins the read path for a
// block v4 pair on disk: after OpenFolder, both pair members must
// appear in the visible set (no gap culling, no subset culling),
// SegmentsMax must reflect the highest block in v4 #2's To-1, and
// ViewSingleFile at the target block must resolve to v4 #1 while
// blocks past the cut resolve to v4 #2.
func TestBlockV4Pair_VisibleAndResolvable(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	ver := version.V1_0

	// Legacy 1000-aligned baseline: chunk [3_490_000, 3_491_000)
	// covers everything before the v4 pair.
	for _, typ := range []snaptype.Enum{snaptype2.Enums.Headers, snaptype2.Enums.Bodies, snaptype2.Enums.Transactions} {
		createTestSegmentFile(t, 3_490_000, 3_491_000, typ, dir, ver, logger)
	}
	// v4 pair tiling chunk [3_491_000, 3_492_000):
	//   v4 #1 [3_491_000, 3_491_691) — unwind emission at target 3_491_690.
	//   v4 #2 [3_491_691, 3_492_000) — retire tail.
	for _, typ := range []snaptype.Enum{snaptype2.Enums.Headers, snaptype2.Enums.Bodies, snaptype2.Enums.Transactions} {
		createTestSegmentFileV4(t, 3_491_000, 3_491_691, typ, dir, ver, logger)
		createTestSegmentFileV4(t, 3_491_691, 3_492_000, typ, dir, ver, logger)
	}

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	// Visibility: three segments per type (baseline + v4 pair).
	require.Len(t, s.visible.Load().segments[snaptype2.Enums.Headers], 3,
		"baseline aligned + v4 #1 + v4 #2 all visible")
	require.Len(t, s.visible.Load().segments[snaptype2.Enums.Bodies], 3)
	require.Len(t, s.visible.Load().segments[snaptype2.Enums.Transactions], 3)

	// SegmentsMax = last visible To - 1 = 3_491_999.
	require.Equal(t, uint64(3_491_999), s.SegmentsMax(),
		"max block available is v4 #2.To - 1")

	// ViewSingleFile routing: target block 3_491_690 must land in v4 #1
	// (its [3_491_000, 3_491_691) range); a block past the cut lands
	// in v4 #2.
	seg1, ok, release := s.ViewSingleFile(snaptype2.Headers, 3_491_690)
	require.True(t, ok, "target 3_491_690 must resolve via v4 #1")
	require.Equal(t, uint64(3_491_000), seg1.From())
	require.Equal(t, uint64(3_491_691), seg1.To())
	release()

	seg2, ok, release := s.ViewSingleFile(snaptype2.Headers, 3_491_800)
	require.True(t, ok, "block 3_491_800 past cut must resolve via v4 #2")
	require.Equal(t, uint64(3_491_691), seg2.From())
	require.Equal(t, uint64(3_492_000), seg2.To())
	release()

	// Baseline block still resolves via the aligned pre-v4 segment.
	seg0, ok, release := s.ViewSingleFile(snaptype2.Headers, 3_490_500)
	require.True(t, ok)
	require.Equal(t, uint64(3_490_000), seg0.From())
	require.Equal(t, uint64(3_491_000), seg0.To())
	release()
}

func TestMergeSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64) {
		for i, snT := range snaptype2.BlockSnapshotTypes {
			ver := version.V1_0
			if i%2 == 1 {
				ver = version.V1_1
			}
			createTestSegmentFile(t, from, to, snT.Enum(), dir, ver, logger)
		}
	}

	N := uint64(70)

	for i := range N {
		createFile(i*10_000, (i+1)*10_000)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())
	{
		merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
		merger.DisableFsync()
		require.NoError(s.OpenSegments(snaptype2.BlockSnapshotTypes, true))
		Ranges := merger.FindMergeRanges(s.Ranges(false), snaptype.Unknown, 0)
		require.Len(Ranges, 3)
		// NOTE: TestMergeSnapshots calls Merge with doIndex=false.
		// Since the merged segment is not indexed, recalcVisibleFiles will not promote it
		// and the subsegments marked canDelete=true will also be skipped, causing visible
		// segments to drop to 0 until BuildMissedIndices/OpenFolder runs. This is expected
		// for doIndex=false merges and is only done in this test to skip redundant index rebuilding.
		err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, Ranges, s.Dir(), false, nil, nil)
		require.NoError(err)
	}

	expectedFileName := snaptype.SegmentFileName(snaptype2.Transactions.Versions().Current, 0, 500_000, snaptype2.Transactions.Enum())
	d, err := seg.NewDecompressor(filepath.Join(dir, expectedFileName))
	require.NoError(err)
	defer d.Close()
	a := d.Count()
	require.Equal(50, a)

	{
		merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
		merger.DisableFsync()
		require.NoError(s.OpenFolder())
		Ranges := merger.FindMergeRanges(s.Ranges(false), snaptype.Unknown, 0)
		require.Empty(Ranges)
		// doIndex=false, same rationale as above
		err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, Ranges, s.Dir(), false, nil, nil)
		require.NoError(err)
	}

	// [0; N] merges are not supported anymore

	// expectedFileName = snaptype.SegmentFileName(snaptype2.Transactions.Versions().Current, 600_000, 700_000, snaptype2.Transactions.Enum())
	// d, err = seg.NewDecompressor(filepath.Join(dir, expectedFileName))
	// require.NoError(err)
	// defer d.Close()
	// a = d.Count()
	// require.Equal(10, a)

	// start := uint64(19_000_000)
	// for i := uint64(0); i < N; i++ {
	// 	createFile(start+i*10_000, start+(i+1)*10_000)
	// }
	// s = NewBaseRoSnapshots(ethconfig.BlocksFreezing{Enabled: true}, dir, start, logger)
	// defer s.Close()
	// require.NoError(s.OpenFolder())
	// {
	// 	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.MainnetChainConfig, logger)
	// 	merger.DisableFsync()
	// 	fmt.Println(s.Ranges(), s.SegmentsMax())
	// 	fmt.Println(s.Ranges(), s.SegmentsMax())
	// 	Ranges := merger.FindMergeRanges(s.Ranges())
	// 	require.True(len(Ranges) > 0)
	// 	err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, Ranges, s.Dir(), false, nil, nil)
	// 	require.NoError(err)
	// }

	// expectedFileName = snaptype.SegmentFileName(snaptype2.Transactions.Versions().Current, start+100_000, start+200_000, snaptype2.Transactions.Enum())
	// d, err = seg.NewDecompressor(filepath.Join(dir, expectedFileName))
	// require.NoError(err)
	// defer d.Close()
	// a = d.Count()
	// require.Equal(10, a)

	// {
	// 	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.MainnetChainConfig, logger)
	// 	merger.DisableFsync()
	// 	s.OpenSegments(snaptype2.BlockSnapshotTypes, false)
	// 	Ranges := merger.FindMergeRanges(s.Ranges())
	// 	require.True(len(Ranges) == 0)
	// 	err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, Ranges, s.Dir(), false, nil, nil)
	// 	require.NoError(err)
	// }

	// expectedFileName = snaptype.SegmentFileName(snaptype2.Transactions.Versions().Current, start+600_000, start+700_000, snaptype2.Transactions.Enum())
	// d, err = seg.NewDecompressor(filepath.Join(dir, expectedFileName))
	// require.NoError(err)
	// defer d.Close()
	// a = d.Count()
	// require.Equal(10, a)
}

func openFds(t *testing.T) int {
	t.Helper()
	if runtime.GOOS == "windows" {
		return 0
	}
	d, err := os.Open("/dev/fd")
	require.NoError(t, err)
	defer d.Close()
	names, err := d.Readdirnames(-1)
	require.NoError(t, err)
	return len(names)
}

func TestMergeFailureKeepsSamePathInput(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	headerInfo := snaptype2.Headers.FileInfo(dir, 0, 100_000)
	createTestSegmentFile(t, 0, 100_000, snaptype2.Headers.Enum(), dir, headerInfo.Version, logger)
	for i := range uint64(10) {
		createTestSegmentFile(t, i*10_000, (i+1)*10_000, snaptype2.Transactions.Enum(), dir, snaptype2.Transactions.Versions().Current, logger)
	}

	types := []snaptype.Type{snaptype2.Headers, snaptype2.Transactions}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, types, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	injected := errors.New("injected")
	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	var deletedOnFailure []string
	err := merger.Merge(t.Context(), s, types, []Range{NewRange(0, 100_000)}, dir, false, func([]string) error {
		return injected
	}, func(_ context.Context, files []string) error {
		deletedOnFailure = append(deletedOnFailure, files...)
		return nil
	})
	require.ErrorIs(t, err, injected)
	require.FileExists(t, headerInfo.Path)
	headerIndex := filepath.Join(dir, snaptype.IdxFileName(headerInfo.Version, 0, 100_000, snaptype2.Headers.Name()))
	require.FileExists(t, headerIndex)
	require.NotContains(t, deletedOnFailure, headerInfo.Path)

	require.NoError(t, s.OpenFolder())
	var seeded []string
	err = merger.Merge(t.Context(), s, types, []Range{NewRange(0, 100_000)}, dir, false, func(files []string) error {
		seeded = append(seeded, files...)
		return nil
	}, nil)
	require.NoError(t, err)
	require.Contains(t, seeded, headerInfo.Path)
}

// A same-range input with an older segment version shares the output's index names, and building the output's index
// replaces that file: after a failed merge the input must not be left with the removed output's index.
func TestMergeAbortDropsTheBuiltIndexOfASameRangeInput(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	output := snaptype.BeaconBlocks.FileInfo(dir, 0, 20_000)
	require.NotEqual(version.V1_0, output.Version, "the input needs an older version than the output")
	createTestSegmentOnlyFile(t, 0, 20_000, snaptype.CaplinEnums.BeaconBlocks, dir, version.V1_0, logger)
	idxPath := filepath.Join(dir, snaptype.BeaconBlocks.IdxFileNames(0, 20_000)[0])
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{KeyCount: 1, BucketSize: 10, TmpDir: dir, IndexFile: idxPath, LeafSize: 8}, logger)
	require.NoError(err)
	idx.DisableFsync()
	require.NoError(idx.AddKey([]byte{1}, 0))
	require.NoError(idx.Build(t.Context()))
	idx.Close()
	inputIdx, err := os.ReadFile(idxPath)
	require.NoError(err)

	types := []snaptype.Type{snaptype.BeaconBlocks}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, types, snaptype.BeaconBlocks, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())
	s.SetIndexBuilder(snaptype.BeaconBlocks, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, _ *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
		return BeaconSimpleIdx(ctx, info, salt, tmpDir, p, lvl, logger)
	}))
	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	injected := errors.New("injected")
	// Windows refuses to rename the output's index over the open input index, so the merge fails there first.
	require.Error(merger.Merge(t.Context(), s, types, []Range{NewRange(0, 20_000)}, dir, true, func([]string) error { return injected }, nil))

	if kept, err := os.ReadFile(idxPath); err == nil {
		require.Equal(inputIdx, kept, "the input's index path holds the removed output's index")
	}
}

// A merge that fails after any of its write steps must leave every input file as it was, or remove an index so it
// is rebuilt: a reopen trusts what is on disk.
func TestFailedMergeLeavesInputFilesAsTheyWere(t *testing.T) {
	injected := errors.New("injected")
	for _, scenario := range []struct {
		name      string
		sameRange bool // a sole input of the range with an older version shares the output's index names
	}{{"two inputs", false}, {"same-range older input", true}} {
		for _, step := range []struct {
			name                           string
			failSegment, failIdx, afterIdx bool
			failOnMerge                    bool
		}{
			{name: "segment write", failSegment: true},
			{name: "index build", failIdx: true},
			{name: "after the index is built", afterIdx: true},
			{name: "onMerge", failOnMerge: true},
		} {
			t.Run(scenario.name+"/"+step.name, func(t *testing.T) {
				logger := log.New()
				dir, require := t.TempDir(), require.New(t)
				current := snaptype.BeaconBlocks.FileInfo(dir, 0, 20_000).Version
				ranges := [][2]uint64{{0, 10_000}, {10_000, 20_000}}
				if scenario.sameRange {
					ranges = [][2]uint64{{0, 20_000}}
				}
				var inputFiles []string
				for _, r := range ranges {
					createTestSegmentOnlyFile(t, r[0], r[1], snaptype.CaplinEnums.BeaconBlocks, dir, version.V1_0, logger)
					info, _, ok := snaptype.ParseFileName(dir, snaptype.SegmentFileName(version.V1_0, r[0], r[1], snaptype.CaplinEnums.BeaconBlocks))
					require.True(ok)
					idxInfo := info
					if scenario.sameRange {
						idxInfo.Version = current // the index under the names the output also builds
					}
					const inputSalt = 1 // not the merge's salt, so an index the merge rebuilt over this path differs
					require.NoError(BeaconSimpleIdx(t.Context(), idxInfo, inputSalt, dir, &background.Progress{}, log.LvlDebug, logger))
					inputFiles = append(inputFiles, info.Path, filepath.Join(dir, snaptype.IdxFileName(idxInfo.Version, r[0], r[1], snaptype.BeaconBlocks.Name())))
				}
				before := map[string][]byte{}
				for _, f := range inputFiles {
					b, err := os.ReadFile(f)
					require.NoError(err)
					before[f] = b
				}

				types := []snaptype.Type{snaptype.BeaconBlocks}
				s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, types, snaptype.BeaconBlocks, true, logger)
				defer s.Close()
				require.NoError(s.OpenFolder())
				s.SetIndexBuilder(snaptype.BeaconBlocks, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, _ *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
					if step.failIdx {
						return injected
					}
					if err := BeaconSimpleIdx(ctx, info, salt, tmpDir, p, lvl, logger); err != nil || !step.afterIdx {
						return err
					}
					return injected
				}))
				if step.failSegment { // a directory in the output's place
					require.NoError(os.Mkdir(snaptype.BeaconBlocks.FileInfo(dir, 0, 20_000).Path, 0o755))
				}
				onMerge := func([]string) error { return nil }
				if step.failOnMerge {
					onMerge = func([]string) error { return injected }
				}
				merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
				merger.DisableFsync()
				require.Error(merger.Merge(t.Context(), s, types, []Range{NewRange(0, 20_000)}, dir, true, onMerge, nil))

				for _, f := range inputFiles {
					after, err := os.ReadFile(f)
					if errors.Is(err, os.ErrNotExist) && strings.HasSuffix(f, ".idx") {
						continue // a removed index is rebuilt
					}
					require.NoError(err, "%s: an input file is gone", filepath.Base(f))
					require.Equal(before[f], after, "%s: an input file changed", filepath.Base(f))
				}
			})
		}
	}
}

func TestRemoveMergedFilesRemovesTheIndexesOfItsType(t *testing.T) {
	dir := t.TempDir()
	info := snaptype2.Transactions.FileInfo(dir, 0, 500_000)
	files := []string{info.Path, info.Path + ".torrent"}
	for _, idx := range info.Type.IdxFileNames(info.From, info.To) {
		files = append(files, filepath.Join(dir, idx), filepath.Join(dir, idx)+".torrent")
	}
	for _, f := range files {
		require.NoError(t, os.WriteFile(f, nil, 0o644))
	}

	removeMergedFiles(info, nil, false)

	for _, f := range files {
		require.NoFileExists(t, f)
	}
}

func TestMergeFailureClosesMergedSegments(t *testing.T) {
	injected := errors.New("injected")

	for _, tc := range []struct {
		name        string
		failIdxFrom uint64
		onMerge     func([]string) error
		onDelete    func(context.Context, []string) error
	}{
		{name: "onDelete fails", failIdxFrom: 40_000, onDelete: func(context.Context, []string) error { return injected }},
		{name: "onMerge fails", failIdxFrom: 40_000, onMerge: func([]string) error { return injected }},
		{name: "index build fails", failIdxFrom: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			dir, require := t.TempDir(), require.New(t)
			for i := range uint64(4) {
				createTestSegmentFile(t, i*10_000, (i+1)*10_000, snaptype.CaplinEnums.BeaconBlocks, dir, version.V1_0, logger)
			}
			types := []snaptype.Type{snaptype.BeaconBlocks}
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, types, snaptype.BeaconBlocks, true, logger)
			defer s.Close()
			require.NoError(s.OpenFolder())
			s.SetIndexBuilder(snaptype.BeaconBlocks, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, _ *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
				if info.From >= tc.failIdxFrom {
					return injected
				}
				return BeaconSimpleIdx(ctx, info, salt, tmpDir, p, lvl, logger)
			}))

			merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			merger.DisableFsync()
			ranges := []Range{NewRange(0, 20_000), NewRange(20_000, 40_000)}

			before := openFds(t)
			for range 3 {
				require.ErrorIs(merger.Merge(t.Context(), s, types, ranges, dir, true, tc.onMerge, tc.onDelete), injected)
			}
			require.LessOrEqual(openFds(t), before)
			for _, r := range ranges {
				merged := snaptype.BeaconBlocks.FileInfo(dir, r.From(), r.To()).Path
				for _, f := range []string{merged, strings.TrimSuffix(merged, ".seg") + ".idx"} {
					if err := dir2.RemoveFile(f); !errors.Is(err, os.ErrNotExist) {
						require.NoError(err)
					}
				}
			}
		})
	}
}

func TestMergeKeepsFinishedRangesOnLaterFailure(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	for i := range uint64(4) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, i*10_000, (i+1)*10_000, snT.Enum(), dir, version.V1_0, logger)
		}
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	errSecond := errors.New("second range failed")
	merges := 0
	onMerge := func([]string) error {
		if merges++; merges == 2 {
			return errSecond
		}
		return nil
	}
	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, []Range{NewRange(0, 20_000), NewRange(20_000, 40_000)}, s.Dir(), false, onMerge, nil)
	require.ErrorIs(err, errSecond)

	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	for _, snT := range snaptype2.BlockSnapshotTypes {
		ok := false
		s.dirty[snT.Enum()].Scan(func(seg *DirtySegment) bool {
			ok = ok || seg.from == 0 && seg.to == 20_000
			return true
		})
		require.True(ok, "merged %s [0, 20000) must be integrated, not left open and untracked", snT.Name())
	}
}

func TestMergeSubSegmentClosesOutputOnIndexFailure(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for i := range uint64(2) {
		createTestSegmentFile(t, i*10_000, (i+1)*10_000, snaptype2.Enums.Headers, dir, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	var toMerge []*DirtySegment
	s.dirty[snaptype2.Enums.Headers].Scan(func(seg *DirtySegment) bool {
		toMerge = append(toMerge, seg)
		return true
	})

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	seg, err := merger.mergeSubSegment(t.Context(), snaptype2.Headers.FileInfo(dir, 0, 20_000), toMerge, dir, true, nil)
	require.ErrorContains(t, err, "salt not found") // the index build fails without salt-blocks.txt
	require.NotNil(t, seg)
	require.Nil(t, seg.Decompressor, "a failed merge output must be closed")
}

// A frozen merge output retires only the non-frozen segments it covers, not ones below its range.
func TestIntegrateFrozenMergeKeepsSegmentsBelowItsRange(t *testing.T) {
	logger := log.New()
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, t.TempDir(), snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	below := &DirtySegment{Range: NewRange(0, 100_000), segType: snaptype2.Headers}
	s.dirty[snaptype2.Headers.Enum()].Set(below)

	merger := NewMerger(t.TempDir(), 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	frozen := &DirtySegment{Range: NewRange(100_000, 600_000), segType: snaptype2.Headers, frozen: true}
	merger.integrateMergedDirtyFiles(s, map[snaptype.Enum][]*DirtySegment{snaptype2.Headers.Enum(): {frozen}}, map[snaptype.Enum][]*DirtySegment{})

	_, ok := s.dirty[snaptype2.Headers.Enum()].Get(below)
	require.True(t, ok, "segment below the frozen output must stay")
}

// A merged file whose smaller files leave a hole under the transactions files stays visible: hiding it would cut
// every type at the hole.
func TestVisibleBlockFilesKeepAMergedFileItsSmallerFilesDoNotCover(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for from := uint64(0); from < 100_000; from += 10_000 {
		for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 100_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 10_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	createTestSegmentFile(t, 10_000, 20_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	for _, typ := range snaptype2.BlockSnapshotTypes {
		ranges := visibleRanges(s, typ)
		require.NotEmpty(t, ranges, typ.Name())
		require.Equal(t, uint64(100_000), ranges[len(ranges)-1].To(), typ.Name())
	}
}

func TestMergeRangeWithCoveredBodies(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprintf("nested=%t", nested), func(t *testing.T) {
			logger := log.New()
			dir := t.TempDir()
			// Transactions below 90k are pruned; a stopped merge left a bodies file over the smaller bodies files.
			createTestSegmentFile(t, 0, 100_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
			if nested { // a smaller file nested in the first bodies file must not stop the merged file from hiding
				createTestSegmentFile(t, 0, 1_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
			}
			for from := uint64(0); from < 90_000; from += 10_000 {
				for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Bodies} {
					createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
				}
			}
			for from := uint64(90_000); from < 100_000; from += 1_000 {
				for _, typ := range snaptype2.BlockSnapshotTypes {
					createTestSegmentFile(t, from, from+1_000, typ.Enum(), dir, version.V1_0, logger)
				}
			}
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			// Transactions lack the bodies range, so bodies show their smaller files, like headers.
			require.Equal(t, visibleRanges(s, snaptype2.Headers), visibleRanges(s, snaptype2.Bodies))

			merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			merger.DisableFsync()
			ranges := merger.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
			require.Equal(t, []Range{NewRange(90_000, 100_000)}, ranges)
			require.NoError(t, merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, dir, false, nil, nil))
			for _, typ := range snaptype2.BlockSnapshotTypes {
				require.FileExists(t, filepath.Join(dir, snaptype.SegmentFileName(typ.Versions().Current, 90_000, 100_000, typ.Enum())))
			}
			require.FileExists(t, filepath.Join(dir, snaptype.SegmentFileName(version.V1_0, 0, 100_000, snaptype2.Bodies.Enum())))
		})
	}
}

func TestMergeSkipsPreClaimedRange(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	for i := range uint64(4) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, i*10_000, (i+1)*10_000, snT.Enum(), dir, version.V1_0, logger)
		}
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	// pre-claim one type of the first range: Merge must skip that whole range,
	// roll back its own partial claims, and leave the pre-claim intact
	claimed, free := NewRange(0, 20_000), NewRange(20_000, 40_000)
	require.True(s.TryAcquireRange(snaptype2.Transactions.Enum(), claimed.From(), claimed.To()))

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	require.NoError(merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, []Range{claimed, free}, s.Dir(), false, nil, nil))

	skippedFile := filepath.Join(dir, snaptype.SegmentFileName(snaptype2.Transactions.Versions().Current, claimed.From(), claimed.To(), snaptype2.Transactions.Enum()))
	exists, err := dir2.FileExist(skippedFile)
	require.NoError(err)
	require.False(exists)
	require.False(s.TryAcquireRange(snaptype2.Transactions.Enum(), claimed.From(), claimed.To()))
	require.True(s.TryAcquireRange(snaptype2.Headers.Enum(), claimed.From(), claimed.To()))
	s.ReleaseRange(snaptype2.Headers.Enum(), claimed.From(), claimed.To())

	for _, snT := range snaptype2.BlockSnapshotTypes {
		mergedFile := filepath.Join(dir, snaptype.SegmentFileName(snT.Versions().Current, free.From(), free.To(), snT.Enum()))
		exists, err := dir2.FileExist(mergedFile)
		require.NoError(err)
		require.True(exists)
		require.True(s.TryAcquireRange(snT.Enum(), free.From(), free.To()))
		s.ReleaseRange(snT.Enum(), free.From(), free.To())
	}
}

func TestMergeRangeUnderALargerBodiesFile(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	var small []Range
	for from := uint64(10_000); from < 20_000; from += 1_000 {
		small = append(small, NewRange(from, from+1_000))
		for _, typ := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, from+1_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 10_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 20_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
		require.Equal(t, small, visibleRanges(s, typ), typ.Name())
	}
	require.Equal(t, append([]Range{NewRange(0, 10_000)}, small...), visibleRanges(s, snaptype2.Bodies))

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	ranges := merger.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []Range{NewRange(10_000, 20_000)}, ranges)
	require.NoError(t, merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, dir, false, nil, nil))
	for _, typ := range snaptype2.BlockSnapshotTypes {
		require.FileExists(t, filepath.Join(dir, snaptype.SegmentFileName(typ.Versions().Current, 10_000, 20_000, typ.Enum())))
	}
}

func TestDeleteSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, to, snT.Enum(), dir, version.V1_0, logger)
		}
	}

	N := uint64(70)

	for i := range N {
		createFile(i*10_000, (i+1)*10_000)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	retireFiles := []string{
		"v1.0-000000-000010-bodies.seg",
		"v1.0-000000-000010-headers.seg",
		"v1.0-000000-000010-transactions.seg",
	}
	require.NoError(s.OpenFolder())
	for _, f := range retireFiles {
		require.NoError(s.retireFiles(mvcc.RetireReasonAged, f))
		require.False(slices.Contains(s.Files(), f))
	}
}

func TestRetireFilesIsIdempotent(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir := t.TempDir()
	require := require.New(t)

	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 10_000, snT.Enum(), dir, version.V1_0, logger)
	}

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	fileName := snaptype.SegmentFileName(version.V1_0, 0, 10_000, snaptype2.Bodies.Enum())

	require.NoError(s.retireFiles(mvcc.RetireReasonAged, fileName))
	require.False(slices.Contains(s.Files(), fileName))

	require.NotPanics(func() {
		require.NoError(s.retireFiles(mvcc.RetireReasonAged, fileName))
	})
	require.NotPanics(func() {
		require.NoError(s.retireFiles(mvcc.RetireReasonAged, "v1.0-999999-1000000-bodies.seg"))
	})
}

func visibleHas(s *BaseRoSnapshots, enum snaptype.Enum, from, to uint64) bool {
	for _, seg := range s.visible.Load().segments[enum] {
		if seg.from == from && seg.to == to {
			return true
		}
	}
	return false
}

// RetireFiles must detach from dirtyFiles, not merely hide from the visible view: a segment
// left in dirty would be rebuilt back into visible by the next recalcVisibleFiles.
func TestRetireFilesDetachesFromDirty(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	require := require.New(t)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 10_000, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, 10_000, 20_000, snT.Enum(), dir, version.V1_0, logger)
	}
	require.NoError(s.OpenFolder())

	txEnum := snaptype2.Transactions.Enum()
	require.Equal(2, s.dirty[txEnum].Len())
	require.True(visibleHas(s, txEnum, 0, 10_000))

	require.NoError(s.retireFiles(mvcc.RetireReasonAged, snaptype.SegmentFileName(version.V1_0, 0, 10_000, txEnum)))

	// Detached from dirty, not just hidden...
	require.Equal(1, s.dirty[txEnum].Len())
	require.False(visibleHas(s, txEnum, 0, 10_000))

	// ...so a fresh recalc (no-arg RetireFiles rebuilds visible from dirty) can't resurface it.
	require.NoError(s.retireFiles(mvcc.RetireReasonAged))
	require.False(visibleHas(s, txEnum, 0, 10_000))
	require.True(visibleHas(s, txEnum, 10_000, 20_000))
}

// Retire selects over visible files, so a subsumed (dirty-but-not-visible) segment below
// the cutoff is left to the merge clean-up, not retired here.
func TestRetireFilesBelowSkipsDirtyButNotVisible(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	require := require.New(t)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	const mergeLimit = snaptype.Erigon2MergeLimit
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, mergeLimit, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, 0, 2*mergeLimit, snT.Enum(), dir, version.V1_0, logger)
	}
	require.NoError(s.OpenFolder())

	txEnum := snaptype2.Transactions.Enum()
	require.Equal(2, s.dirty[txEnum].Len())
	require.False(visibleHas(s, txEnum, 0, mergeLimit), "the merge-sized subsumed segment is dirty but not visible")

	// The subsumed merge-sized segment is below cutoff but invisible -> must not be retired.
	retired, err := s.RetireFilesBelow(snaptype2.Transactions, 2*mergeLimit, func([]string) error { return nil })
	require.NoError(err)
	require.False(retired, "invisible subsumed file must not be retired")
	require.Equal(2, s.dirty[txEnum].Len())
}

// A blockTo past the visible tip would wipe every file. That happens benignly when transactions
// lag headers by more than the prune distance, so Retire skips this cycle (keeping the files)
// and retries once the visible tip advances — it must not error in the background retire loop.
func TestRetireFilesBelowSkipsWindowTooSmall(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	require := require.New(t)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	const mergeLimit = snaptype.Erigon2MergeLimit
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, mergeLimit, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, mergeLimit, 2*mergeLimit, snT.Enum(), dir, version.V1_0, logger)
	}
	require.NoError(s.OpenFolder())

	txEnum := snaptype2.Transactions.Enum()
	require.Equal(2, s.dirty[txEnum].Len())

	retired, err := s.RetireFilesBelow(snaptype2.Transactions, 3*mergeLimit, func([]string) error { return nil })
	require.NoError(err)
	require.False(retired)
	require.Equal(2, s.dirty[txEnum].Len())
}

// Block-segment retirement must be visible in the log: it is the only signal an operator
// (or the QA retirement check) has that the prune window actually dropped files, since
// unlink happens later, off the retire call.
func TestRetireFilesBelowLogsWhatItRetired(t *testing.T) {
	dir := t.TempDir()
	require := require.New(t)

	logger := log.New()
	const mergeLimit = snaptype.Erigon2MergeLimit
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, mergeLimit, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, mergeLimit, 2*mergeLimit, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, 2*mergeLimit, 3*mergeLimit, snT.Enum(), dir, version.V1_0, logger)
	}

	output := new(bytes.Buffer)
	logger.SetHandler(log.StreamHandler(output, log.LogfmtFormat()))
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	txEnum := snaptype2.Transactions.Enum()
	require.Equal(3, s.dirty[txEnum].Len())

	retired, err := s.RetireFilesBelow(snaptype2.Transactions, 2*mergeLimit, func([]string) error { return nil })
	require.NoError(err)
	require.True(retired)

	// The count in the log has to be the count actually detached, so assert both.
	require.Equal(2, s.dirty[txEnum].Len())
	require.False(visibleHas(s, txEnum, 0, mergeLimit))

	require.Contains(output.String(), "retired old block files")
	require.Contains(output.String(), "type=transactions")
	require.Contains(output.String(), "removed=1")
	require.Contains(output.String(), "blockTo=200000")
}

// The SnapshotDownloadToBlock cleanup: after downloading past the target block, the extra
// segments (ending beyond it) are retired across all block types and handed to the seeder,
// while segments ending at or below it stay.
func TestRetireFilesAbove(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	require := require.New(t)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 10_000, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, 10_000, 20_000, snT.Enum(), dir, version.V1_0, logger)
		createTestSegmentFile(t, 20_000, 30_000, snT.Enum(), dir, version.V1_0, logger)
	}
	require.NoError(s.OpenFolder())

	txEnum := snaptype2.Transactions.Enum()
	require.Equal(3, s.dirty[txEnum].Len())

	var deleted []string
	require.NoError(s.RetireFilesAbove(20_000, func(files []string) error {
		deleted = append(deleted, files...)
		return nil
	}))

	require.Equal(2, s.dirty[txEnum].Len())
	require.True(visibleHas(s, txEnum, 0, 10_000), "segment fully below the target is kept")
	require.True(visibleHas(s, txEnum, 10_000, 20_000), "segment ending at the target is kept")
	require.False(visibleHas(s, txEnum, 20_000, 30_000))

	require.Contains(deleted, snaptype.SegmentFileName(version.V1_0, 20_000, 30_000, txEnum), "seeder told about removed files")
	require.NotContains(deleted, snaptype.SegmentFileName(version.V1_0, 10_000, 20_000, txEnum))
	require.NotContains(deleted, snaptype.SegmentFileName(version.V1_0, 0, 10_000, txEnum))

	for _, f := range deleted {
		if filepath.Ext(f) != ".seg" {
			continue
		}
		require.True(filterToBlock(filepath.Base(f), 20_000, kv.Step(0), false), "%s is retired but the capped download requests it again", f)
	}
}

func TestRemoveOverlaps(t *testing.T) {
	mustSeeFile := func(files []string, fileNameWithoutVersion string) bool { // file-version agnostic
		for _, f := range files {
			if strings.HasSuffix(f, fileNameWithoutVersion) {
				return true
			}
		}
		return false
	}

	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, to, snT.Enum(), dir, version.V1_0, logger)
		}
	}

	// 0 - 10_000, ... , 40_000 - 50_000 => 5 files
	// 0 - 100_000 => 1 file
	// 130_000 - 140_000, ... , 180_000 - 190_000 => 5 files
	// 100_000 - 200_000 => 1 file
	// 200_000 - 210_000, ... , 220_000 - 230_000 => 3 files

	for i := range uint64(5) {
		createFile(i*10_000, (i+1)*10_000)
	}

	createFile(0, 100_000)

	for i := uint64(3); i < 8; i++ {
		createFile(100_000+i*10_000, 100_000+(i+1)*10_000)
	}

	createFile(100_000, 200_000)

	for i := range uint64(3) {
		createFile(200_000+i*10_000, 200_000+(i+1)*10_000)
	}

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	list, err := snaptype.Segments(s.Dir())
	require.NoError(err)
	require.Len(list, 45)

	list, err = snaptype.IdxFiles(s.Dir())
	require.NoError(err)
	require.Len(list, 60)

	// corner case: small header.seg was removed, but header.idx left as garbage. such garbage must be cleaned.
	require.NoError(dir2.RemoveFile(filepath.Join(s.Dir(), list[15].Name())))

	require.NoError(s.OpenSegments(snaptype2.BlockSnapshotTypes, true))
	require.NoError(s.RemoveOverlaps(func(delFiles []string) error {
		require.Len(delFiles, 69)
		mustSeeFile(delFiles, "000000-000010-bodies.seg")
		mustSeeFile(delFiles, "000000-000010-bodies.idx")
		mustSeeFile(delFiles, "000000-000010-headers.seg")
		mustSeeFile(delFiles, "000000-000010-transactions.seg")
		mustSeeFile(delFiles, "000000-000010-transactions.seg")
		mustSeeFile(delFiles, "000000-000010-transactions-to-block.idx")
		mustSeeFile(delFiles, "000170-000180-transactions-to-block.idx")
		require.False(filepath.IsAbs(delFiles[0])) // expecting non-absolute paths (relative as of snapshots dir)
		return nil
	}))

	list, err = snaptype.Segments(s.Dir())
	require.NoError(err)
	require.Len(list, 15)

	for i, info := range list {
		if i%5 < 2 {
			require.Equal(100_000, int(info.Len()), info.Name())
		} else {
			require.Equal(10_000, int(info.Len()), info.Name())
		}
	}

	list, err = snaptype.IdxFiles(s.Dir())
	require.NoError(err)
	require.Len(list, 20)
}

func TestRemoveOverlaps_CrossingTypeString(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, to, snT.Enum(), dir, version.V1_0, logger)
		}
	}

	// 0 - 10_000 => 1 file

	createFile(0, 10000)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	list, err := snaptype.Segments(s.Dir())
	require.NoError(err)
	require.Equal(3, len(list))

	list, err = snaptype.IdxFiles(s.Dir())
	require.NoError(err)
	require.Equal(4, len(list))

	require.NoError(s.OpenSegments(snaptype2.BlockSnapshotTypes, true))
	require.NoError(s.RemoveOverlaps(func(delList []string) error {
		require.Len(delList, 0)
		return nil
	}))

	list, err = snaptype.Segments(s.Dir())
	require.NoError(err)
	require.Equal(3, len(list))

	list, err = snaptype.IdxFiles(s.Dir())
	require.NoError(err)
	require.Equal(4, len(list))
}

func TestRemoveOverlapsKeepsSecondIdxTheSurvivorResolvesTo(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	from, to := uint64(0), uint64(500_000)

	createTestSegmentFile(t, from, to, snaptype2.Enums.Transactions, dir, version.V1_0, logger)
	createTestSegmentOnlyFile(t, from, to, snaptype2.Enums.Transactions, dir, version.V1_1, logger)
	newIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_1, from, to, snaptype2.Enums.Transactions.String()))
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   1,
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  newIdx,
		LeafSize:   8,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	require.NoError(t, idx.AddKey([]byte{1}, 0))
	require.NoError(t, idx.Build(t.Context()))

	oldSeg := filepath.Join(dir, snaptype.SegmentFileName(version.V1_0, from, to, snaptype2.Enums.Transactions))
	oldIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, from, to, snaptype2.Enums.Transactions.String()))
	oldToBlock := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, from, to, snaptype2.Indexes.TxnHash2BlockNum.Name))

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Transactions}, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.RemoveOverlaps(nil))
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, oldSeg)
	require.NoFileExists(t, oldIdx, "superseded by the v1.1 index and held by no segment")
	require.FileExists(t, newIdx, "the retired segment resolved its first slot to the survivor's index")
	require.FileExists(t, oldToBlock, "the only match for the survivor's second slot")

	var survivor *DirtySegment
	s.WalkDirtySegments(snaptype2.Enums.Transactions, func(seg *DirtySegment) bool {
		survivor = seg
		return false
	})
	require.NotNil(t, survivor)
	require.Equal(t, version.V1_1, survivor.Version())
	require.True(t, survivor.IsIndexed())
	require.Equal(t, oldToBlock, survivor.Index(snaptype2.Indexes.TxnHash2BlockNum).FilePath())
}

func openPinnedHeaders(t *testing.T) (*BaseRoSnapshots, *View, string, string) {
	t.Helper()
	logger := log.New()
	dir := t.TempDir()
	createTestSegmentFile(t, 0, 500_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	pin := s.View()
	t.Cleanup(pin.Close)
	seg, ok := pin.Segment(snaptype2.Headers, 0)
	require.True(t, ok)
	idx := seg.Src().Index().FilePath()
	require.NoError(t, os.WriteFile(idx+".torrent", nil, 0o644))
	return s, pin, seg.Src().FilePath(), idx
}

func openHeaderSurvivor(t *testing.T, s *BaseRoSnapshots, wantIdx string) (*View, *DirtySegment) {
	t.Helper()
	require.NoError(t, s.RemoveOverlaps(nil))
	require.NoError(t, s.OpenFolder())
	view := s.View()
	t.Cleanup(view.Close)
	survivor, ok := view.Segment(snaptype2.Headers, 0)
	require.True(t, ok)
	require.Equal(t, version.V1_2, survivor.Src().Version())
	require.Equal(t, wantIdx, survivor.Src().Index().FilePath())
	return view, survivor.Src()
}

func TestReclaimKeepsIndexAdoptedBySameRangeSegment(t *testing.T) {
	s, pin, oldSeg, idx := openPinnedHeaders(t)
	createTestSegmentOnlyFile(t, 0, 500_000, snaptype2.Enums.Headers, s.Dir(), version.V1_2, s.logger)
	openHeaderSurvivor(t, s, idx)
	pin.Close()

	require.NoFileExists(t, oldSeg)
	require.FileExists(t, idx)
	require.FileExists(t, idx+".torrent")
}

func closePinnedHeaderSurvivor(t *testing.T) (*BaseRoSnapshots, *View, string, string) {
	t.Helper()
	logger := log.New()
	dir := t.TempDir()
	headers := snaptype2.Enums.Headers
	createTestSegmentFile(t, 0, 500_000, headers, dir, version.V1_1, logger)
	createTestSegmentOnlyFile(t, 0, 500_000, headers, dir, version.V1_2, logger)
	oldSeg := filepath.Join(dir, snaptype.SegmentFileName(version.V1_1, 0, 500_000, headers))
	idx := filepath.Join(dir, snaptype.IdxFileName(version.V1_1, 0, 500_000, headers.String()))
	require.NoError(t, os.WriteFile(idx+".torrent", nil, 0o644))

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	pin := s.View()
	t.Cleanup(pin.Close)
	survivor, ok := pin.Segment(snaptype2.Headers, 0)
	require.True(t, ok)
	require.Equal(t, version.V1_2, survivor.Src().Version())
	require.Equal(t, idx, survivor.Src().Index().FilePath())
	require.NoError(t, s.RemoveOverlaps(nil))
	s.Close()
	return s, pin, oldSeg, idx
}

func TestReclaimKeepsAdoptedIndexAfterClose(t *testing.T) {
	s, pin, oldSeg, idx := closePinnedHeaderSurvivor(t)
	pin.Close()

	require.NoFileExists(t, oldSeg)
	require.FileExists(t, idx)
	require.FileExists(t, idx+".torrent")
	require.NoError(t, s.OpenFolder())
	view := s.View()
	defer view.Close()
	survivor, ok := view.Segment(snaptype2.Headers, 0)
	require.True(t, ok)
	require.Equal(t, version.V1_2, survivor.Src().Version())
	require.Equal(t, idx, survivor.Src().Index().FilePath())
}

func TestReclaimDropsSupersededIndexAfterReopen(t *testing.T) {
	s, pin, oldSeg, idx := closePinnedHeaderSurvivor(t)
	newIdx := filepath.Join(s.Dir(), snaptype.IdxFileName(version.V1_2, 0, 500_000, snaptype2.Enums.Headers.String()))
	data, err := os.ReadFile(idx)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(newIdx, data, 0o644))
	require.NoError(t, s.OpenFolder())
	view := s.View()
	defer view.Close()
	survivor, ok := view.Segment(snaptype2.Headers, 0)
	require.True(t, ok)
	require.Equal(t, newIdx, survivor.Src().Index().FilePath())
	pin.Close()

	require.NoFileExists(t, oldSeg)
	require.NoFileExists(t, idx)
	require.NoFileExists(t, idx+".torrent")
	require.FileExists(t, newIdx)
}

func TestReclaimDeletesIndexSupersededBySameRangeSegment(t *testing.T) {
	s, pin, oldSeg, oldIdx := openPinnedHeaders(t)
	headers := snaptype2.Enums.Headers
	createTestSegmentFile(t, 0, 500_000, headers, s.Dir(), version.V1_2, s.logger)
	newIdx := filepath.Join(s.Dir(), snaptype.IdxFileName(version.V1_2, 0, 500_000, headers.String()))
	openHeaderSurvivor(t, s, newIdx)
	require.FileExists(t, oldIdx)
	pin.Close()

	require.NoFileExists(t, oldSeg)
	require.NoFileExists(t, oldIdx)
	require.NoFileExists(t, oldIdx+".torrent")
	require.FileExists(t, newIdx)
}

func TestReclaimDeletesIndexSharedByCloseOnlyAndDeletableHandles(t *testing.T) {
	s, pin, seg, idx := openPinnedHeaders(t)
	require.NoError(t, s.OpenList(nil, false))
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.RetireFilesAbove(499_999, nil))
	pin.Close()

	require.NoFileExists(t, seg)
	require.NoFileExists(t, idx)
	require.NoFileExists(t, idx+".torrent")
}

func TestReclaimDeletesIndexSharedByPinnedCloseOnlyHandle(t *testing.T) {
	s, pin, oldSeg, idx := openPinnedHeaders(t)
	createTestSegmentOnlyFile(t, 0, 500_000, snaptype2.Enums.Headers, s.Dir(), version.V1_2, s.logger)
	later, survivor := openHeaderSurvivor(t, s, idx)
	newSeg := survivor.FilePath()
	if runtime.GOOS == "windows" {
		survivor.Decompressor.Close()
		survivor.Index().Close()
	}
	require.NoError(t, dir2.RemoveFile(newSeg))
	require.NoError(t, s.OpenFolder())
	pin.Close()
	require.NoFileExists(t, oldSeg)
	later.Close()

	require.NoFileExists(t, newSeg)
	require.NoFileExists(t, idx)
	require.NoFileExists(t, idx+".torrent")
}

func TestReclaimHoldsDirtyLockThroughIndexRemoval(t *testing.T) {
	s, pin, _, idx := openPinnedHeaders(t)
	require.NoError(t, s.RetireFilesAbove(499_999, nil))

	trace, handler := dbg.TraceDeletion, log.Root().GetHandler()
	defer func() {
		dbg.TraceDeletion = trace
		log.Root().SetHandler(handler)
	}()
	dbg.TraceDeletion = true
	var observed, unlocked bool
	log.Root().SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "[removing] removing file" && slices.Contains(r.Ctx, any(idx)) {
			observed = true
			unlocked = s.dirtyLock.TryLock()
			if unlocked {
				s.dirtyLock.Unlock()
			}
		}
		return true
	}, handler))
	pin.Close()

	require.True(t, observed)
	require.False(t, unlocked, "OpenFolder could take dirtyLock before index removal")
	require.NoFileExists(t, idx)
}

func TestRemoveOverlapsLeavesAnotherCollectionsIdxAlone(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	from, to := uint64(0), uint64(500_000)

	createTestSegmentFile(t, from, to, snaptype2.Enums.Headers, dir, version.V1_0, logger)
	createTestSegmentFile(t, from, to, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	ownedOldIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, from, to, snaptype2.Enums.Headers.String()))

	foreignOldIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, from, to, snaptype.BeaconBlocks.Name()))
	foreignNewIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_1, from, to, snaptype.BeaconBlocks.Name()))
	require.NoError(t, os.WriteFile(foreignOldIdx, []byte{0}, 0o644))
	require.NoError(t, os.WriteFile(foreignNewIdx, []byte{0}, 0o644))

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, ownedOldIdx, "an owned superseded index is still reclaimed")
	require.FileExists(t, foreignOldIdx, "another collection's index is not this collection's to unlink")
	require.FileExists(t, foreignNewIdx)
}

func TestRemoveOverlapsReportsOnlyOwnTypes(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	headers, beacon := snaptype2.Enums.Headers, snaptype.BeaconBlocks.Enum()

	createTestSegmentFile(t, 0, 500_000, headers, dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 1_000_000, headers, dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 500_000, beacon, dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 1_000_000, beacon, dir, version.V1_0, logger)
	createTestSegmentFile(t, 1_000_000, 1_500_000, beacon, dir, version.V1_0, logger)
	createTestSegmentFile(t, 1_000_000, 1_500_000, beacon, dir, version.V1_1, logger)

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	var reported []string
	require.NoError(t, s.RemoveOverlaps(func(l []string) error {
		reported = append(reported, l...)
		return nil
	}))

	require.ElementsMatch(t, []string{
		snaptype.SegmentFileName(version.V1_0, 0, 500_000, headers),
		snaptype.IdxFileName(version.V1_0, 0, 500_000, headers.String()),
	}, reported, "only overlaps of the collection's own types may reach the seeder")
}

func TestCanRetire(t *testing.T) {
	cases := []struct {
		inFrom, inTo, outFrom, outTo, retireStep uint64
		can                                      bool
	}{
		{0, 1234, 0, 1000, 0, true},
		{1_000_000, 1_120_000, 1_000_000, 1_100_000, 0, true},
		{2_500_000, 4_100_000, 2_500_000, 2_600_000, 0, true},
		{2_500_000, 2_500_100, 2_500_000, 2_500_000, 0, false},
		{1_001_000, 2_000_000, 1_001_000, 1_002_000, 0, true},
		{0, 10, 0, 10, 10, true},
		{0, 12, 0, 10, 10, true},
		{0, 9, 0, 0, 10, false},
		{10, 20, 10, 20, 10, true},
		{10, 22, 10, 20, 10, true},
		{10, 18, 10, 10, 10, false},
	}
	snCfg := snapcfg.KnownCfgOrDevnet(networkname.Mainnet)
	for i, tc := range cases {
		from, to, can := CanRetire(tc.inFrom, tc.inTo, snaptype.Unknown, snCfg, tc.retireStep)
		require.Equal(t, tc.outFrom, from, i)
		require.Equal(t, tc.outTo, to, i)
		require.Equal(t, tc.can, can, "CanRetire(%d, %d) case %d", tc.inFrom, tc.inTo, i)
	}
}

func TestOpenAllSnapshot(t *testing.T) {
	logger := log.New()
	baseDir, require := t.TempDir(), require.New(t)

	steps := []uint64{500_000}

	for i, chain := range []string{networkname.Mainnet} {
		step := steps[i]
		dir := filepath.Join(baseDir, chain)
		chainSnapshotCfg, _ := snapcfg.KnownCfg(chain)
		chainSnapshotCfg.ExpectBlocks = math.MaxUint64
		cfg := ethconfig.BlocksFreezing{ChainName: chain}
		createFile := func(from, to uint64, name snaptype.Type) {
			createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
		}
		s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		defer s.Close() //nolint:gocritic
		err := s.OpenFolder()
		require.NoError(err)
		require.NotNil(s.visible.Load().segments[snaptype2.Enums.Headers])
		require.Empty(s.visible.Load().segments[snaptype2.Enums.Headers])
		s.Close()

		createFile(step, step*2, snaptype2.Bodies)
		s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		defer s.Close() //nolint:gocritic
		require.NotNil(s.visible.Load().segments[snaptype2.Enums.Bodies])
		require.Empty(s.visible.Load().segments[snaptype2.Enums.Bodies])
		s.Close()

		createFile(step, step*2, snaptype2.Headers)
		createFile(step, step*2, snaptype2.Transactions)
		s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		err = s.OpenFolder()
		require.NoError(err)
		require.NotNil(s.visible.Load().segments[snaptype2.Enums.Headers])
		require.NoError(s.OpenSegments(snaptype2.BlockSnapshotTypes, true))
		// require.Equal(1, len(getSegs(snaptype2.Enums.Headers]))
		s.Close()

		createFile(0, step, snaptype2.Bodies)
		createFile(0, step, snaptype2.Headers)
		createFile(0, step, snaptype2.Transactions)
		s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		defer s.Close() //nolint:gocritic

		err = s.OpenFolder()
		require.NoError(err)
		require.NotNil(s.visible.Load().segments[snaptype2.Enums.Headers])
		require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 2)

		view := s.View()
		defer view.Close() //nolint:gocritic

		seg, ok := view.Segment(snaptype2.Transactions, 10)
		require.True(ok)
		require.Equal(seg.to, step)

		seg, ok = view.Segment(snaptype2.Transactions, step)
		require.True(ok)
		require.Equal(seg.to, step*2)

		_, ok = view.Segment(snaptype2.Transactions, step*2)
		require.False(ok)

		// Erigon may create new snapshots by itself - with high bigger than hardcoded ExpectedBlocks
		// ExpectedBlocks - says only how much block must come from Torrent
		chainSnapshotCfg.ExpectBlocks = 500_000 - 1
		s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		err = s.OpenFolder()
		require.NoError(err)
		defer s.Close() //nolint:gocritic
		require.NotNil(s.visible.Load().segments[snaptype2.Enums.Headers])
		require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 2)

		createFile(step, step*2-step/5, snaptype2.Headers)
		createFile(step, step*2-step/5, snaptype2.Bodies)
		createFile(step, step*2-step/5, snaptype2.Transactions)
		chainSnapshotCfg.ExpectBlocks = math.MaxUint64
		s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
		defer s.Close() //nolint:gocritic
		err = s.OpenFolder()
		require.NoError(err)
	}
}

func TestParseCompressedFileName(t *testing.T) {
	require := require.New(t)
	fs := fstest.MapFS{
		"a":                                   &fstest.MapFile{},
		"1-a":                                 &fstest.MapFile{},
		"1-2-a":                               &fstest.MapFile{},
		"1-2-bodies.info":                     &fstest.MapFile{},
		"1-2-bodies.seg":                      &fstest.MapFile{},
		"v2-000001-000002-bodies.seg":         &fstest.MapFile{},
		"v0-000001-000002-bodies.seg":         &fstest.MapFile{},
		"v1-000001-000002-bodies.seg":         &fstest.MapFile{},
		"v1.0-000001-000002-bodies.seg":       &fstest.MapFile{},
		"v1.0-000000001-000000002-bodies.seg": &fstest.MapFile{},
		"v1-accounts.24-28.ef":                &fstest.MapFile{},
		"v1.0-accounts.24-28.ef":              &fstest.MapFile{},
		"salt-blocks.txt":                     &fstest.MapFile{},

		"v1.0-022695-022696-transactions-to-block.idx": &fstest.MapFile{},
		"v1-022695-022696-transactions-to-block.idx":   &fstest.MapFile{},

		"preverified.toml":                                                 &fstest.MapFile{},
		"idx/v1-tracesto.40-44.ef":                                         &fstest.MapFile{},
		"v1.0-021700-021800-bodies.seg.torrent":                            &fstest.MapFile{},
		"caplin/v1.0-021150-021200-BlockRoot.seg":                          &fstest.MapFile{},
		"v1.0-accounts.0-128.bt.torrent":                                   &fstest.MapFile{},
		"v1.0-022695-022696-transactions-to-block.idx.torrent":             &fstest.MapFile{},
		"v1.0-022695-022696-transactions-to-block.idx.tmp.tmp.torrent.tmp": &fstest.MapFile{},
		"v1.0-accounts.24-28.ef.torrent":                                   &fstest.MapFile{},
		"v1.0-accounts.24-28.ef.torrent.tmp.tmp.tmp":                       &fstest.MapFile{},
		"v1.0-070200-070300-bodies.seg.torrent4014494284":                  &fstest.MapFile{},
		"caplin/v1.1-013050-013100-ValidatorEffectiveBalance.seg":          &fstest.MapFile{},
	}
	stat := func(name string) string {
		s, err := fs.Stat(name)
		require.NoError(err)
		return s.Name()
	}
	_, _, ok := snaptype.ParseFileName("", stat("a"))
	require.False(ok)
	_, _, ok = snaptype.ParseFileName("", stat("1-a"))
	require.False(ok)
	_, _, ok = snaptype.ParseFileName("", stat("1-2-a"))
	require.False(ok)
	_, _, ok = snaptype.ParseFileName("", stat("1-2-bodies.info"))
	require.False(ok)
	_, _, ok = snaptype.ParseFileName("", stat("1-2-bodies.seg"))
	require.False(ok)
	_, _, ok = snaptype.ParseFileName("", stat("v2-000001-000002-bodies.seg"))
	require.True(ok)
	_, _, ok = snaptype.ParseFileName("", stat("v0-000001-000002-bodies.seg"))
	require.True(ok)
	f, _, ok := snaptype.ParseFileName("", stat("v1-000001-000002-bodies.seg"))
	require.True(ok)
	require.Equal(f.Type.Enum(), snaptype2.Bodies.Enum())
	require.Equal(1_000, int(f.From))
	require.Equal(2_000, int(f.To))
	require.Equal("bodies", f.TypeString)

	var e3 bool
	f, e3, ok = snaptype.ParseFileName("", "caplin/v1.0-021150-021200-BlockRoot.seg")
	require.True(ok)
	require.False(e3)
	require.Equal(21150000, int(f.From))
	require.Equal(21200000, int(f.To))
	require.Equal("BlockRoot", f.TypeString)
	require.Equal("BlockRoot", f.CaplinTypeString)
	require.NotNil(f.Type)

	f, e3, ok = snaptype.ParseFileName("", "caplin/v1.1-013050-013100-ValidatorEffectiveBalance.seg")
	require.True(ok)
	require.False(e3)
	require.Equal(13050000, int(f.From))
	require.Equal(13100000, int(f.To))
	require.Equal("ValidatorEffectiveBalance", f.TypeString)
	require.Equal("ValidatorEffectiveBalance", f.CaplinTypeString)
	require.NotNil(f.Type)

	f, e3, ok = snaptype.ParseFileName("caplin", "v1.1-013050-013100-ValidatorEffectiveBalance.seg")
	require.True(ok)
	require.False(e3)
	require.Equal(13050000, int(f.From))
	require.Equal(13100000, int(f.To))
	require.Equal("ValidatorEffectiveBalance", f.TypeString)
	require.Equal("ValidatorEffectiveBalance", f.CaplinTypeString)
	require.NotNil(f.Type)

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-022695-022696-transactions-to-block.idx"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.TypeString, snaptype2.Indexes.TxnHash2BlockNum.Name)
	require.Equal(22695000, int(f.From))
	require.Equal(22696000, int(f.To))

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-022695-022696-transactions-to-block.idx.torrent"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.TypeString, snaptype2.Indexes.TxnHash2BlockNum.Name)
	require.Equal(22695000, int(f.From))
	require.Equal(22696000, int(f.To))

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-022695-022696-transactions-to-block.idx.tmp.tmp.torrent.tmp"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.TypeString, snaptype2.Indexes.TxnHash2BlockNum.Name)
	require.Equal(22695000, int(f.From))
	require.Equal(22696000, int(f.To))

	f, e3, ok = snaptype.ParseFileName("", stat("v1-022695-022696-transactions-to-block.idx"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.TypeString, snaptype2.Indexes.TxnHash2BlockNum.Name)
	require.Equal(22695000, int(f.From))
	require.Equal(22696000, int(f.To))

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-000001-000002-bodies.seg"))
	require.True(ok)
	require.False(e3)
	require.Equal(1_000, int(f.From))
	require.Equal(2_000, int(f.To))
	require.Equal("bodies", f.TypeString)
	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-000000001-000000002-bodies.seg"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.Type.Enum(), snaptype2.Bodies.Enum())
	require.Equal(1, int(f.From))
	require.Equal(2, int(f.To))
	require.Equal("bodies", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-070200-070300-bodies.seg.torrent4014494284"))
	require.True(ok)
	require.False(e3)
	require.Equal(f.Type.Enum(), snaptype2.Bodies.Enum())
	require.Equal(70200_000, int(f.From))
	require.Equal(70300_000, int(f.To))
	require.Equal("bodies", f.TypeString)
	require.Equal(".torrent4014494284", f.Ext)

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-accounts.24-28.ef"))
	require.True(ok)
	require.True(e3)
	require.Equal(24, int(f.From))
	require.Equal(28, int(f.To))
	require.Equal("accounts", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-accounts.24-28.ef.torrent"))
	require.True(ok)
	require.True(e3)
	require.Equal(24, int(f.From))
	require.Equal(28, int(f.To))
	require.Equal("accounts", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("", stat("v1.0-accounts.24-28.ef.torrent.tmp.tmp.tmp"))
	require.True(ok)
	require.True(e3)
	require.Equal(24, int(f.From))
	require.Equal(28, int(f.To))
	require.Equal("accounts", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("", stat("v1-accounts.24-28.ef"))
	require.True(ok)
	require.True(e3)
	require.Equal(24, int(f.From))
	require.Equal(28, int(f.To))
	require.Equal("accounts", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("", stat("salt-blocks.txt"))
	require.True(ok)
	require.False(e3)
	require.Equal("salt", f.TypeString)
	require.Equal("salt", f.Type.Name())

	f, e3, ok = snaptype.ParseFileName("", stat("idx/v1-tracesto.40-44.ef"))
	require.True(ok)
	require.True(e3)
	require.Equal("tracesto", f.TypeString)

	f, e3, ok = snaptype.ParseFileName("caplin/", stat("idx/v1-tracesto.40-44.ef"))
	require.True(ok)
	require.True(e3)
	require.Equal("tracesto", f.TypeString)
	//require.Equal("tracesto", f.Type.Name())
}

func TestCalculateVisibleSegments(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}

	for i := range uint64(7) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
	}
	for i := range uint64(6) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
	}
	for i := range uint64(5) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	{
		require.NoError(s.OpenFolder())
		idx := s.idxAvailability()
		require.Equal(2_500_000-1, int(idx))

		require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Bodies], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Transactions], 5)

		require.Equal(7, s.dirty[snaptype2.Enums.Headers].Len())
		require.Equal(6, s.dirty[snaptype2.Enums.Bodies].Len())
		require.Equal(5, s.dirty[snaptype2.Enums.Transactions].Len())
	}

	// gap in transactions: [5*500_000 - 6*500_000]
	{
		createFile(6*500_000, 7*500_000, snaptype2.Transactions)

		require.NoError(s.OpenFolder())
		idx := s.idxAvailability()
		require.Equal(2_500_000-1, int(idx))

		require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Bodies], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Transactions], 5)

		// dirty retains gapped files; visible is still filtered by recalcVisibleFiles.
		require.Equal(7, s.dirty[snaptype2.Enums.Headers].Len())
		require.Equal(6, s.dirty[snaptype2.Enums.Bodies].Len())
		require.Equal(6, s.dirty[snaptype2.Enums.Transactions].Len())
	}

	// overlap in transactions: [4*500_000 - 4.5*500_000]
	{
		createFile(4*500_000, 4*500_000+250_000, snaptype2.Transactions)

		require.NoError(s.OpenFolder())
		idx := s.idxAvailability()
		require.Equal(2_500_000-1, int(idx))

		require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Bodies], 5)
		require.Len(s.visible.Load().segments[snaptype2.Enums.Transactions], 5)

		// dirty retains overlapping files; visible is still filtered by recalcVisibleFiles.
		require.Equal(7, s.dirty[snaptype2.Enums.Headers].Len())
		require.Equal(6, s.dirty[snaptype2.Enums.Bodies].Len())
		require.Equal(7, s.dirty[snaptype2.Enums.Transactions].Len())
	}
}

func TestCalculateVisibleSegmentsWhenGapsInIdx(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}

	for i := range uint64(3) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}

	missingIdxFile := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, 500_000, 1_000_000, snaptype2.Headers.Name()))
	err := dir2.RemoveFile(missingIdxFile)
	require.NoError(err)

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	require.NoError(s.OpenFolder())
	idx := s.idxAvailability()
	require.Equal(500_000-1, int(idx))

	require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 1)
	require.Equal(3, s.dirty[snaptype2.Enums.Headers].Len())
}

func TestSegmentsMaxDerivedFromVisible(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}

	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	require.NoError(s.OpenFolder())
	require.Equal(uint64(0), s.SegmentsMax())
	s.Close()

	for i := range uint64(3) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}
	s = NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	require.NoError(s.OpenFolder())
	require.Equal(uint64(1_500_000-1), s.SegmentsMax())

	// Regression: an unindexed trailing .seg would previously advance
	// segmentsMax because it was set from dirty files in openSegments.
	// Now it must not, because it never becomes visible.
	createFile(1_500_000, 2_000_000, snaptype2.Headers)
	missingIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, 1_500_000, 2_000_000, snaptype2.Headers.Name()))
	require.NoError(dir2.RemoveFile(missingIdx))

	require.NoError(s.OpenFolder())
	require.Equal(uint64(1_500_000-1), s.SegmentsMax())
	s.Close()
}

// TestSegmentsMax_AlignMin_EmptyTypeDoesNotCollapseOthers pins the
// contract that a type with zero visible segments does NOT drag every
// other type's visibility to zero.
//
// Under --prune.mode=minimal, snapshot trim explicitly leaves
// transactions.seg absent for pre-horizon ranges while keeping
// headers + bodies (see provider_unwind_snapshot_rebuild.go:273-277).
// Repeated deep mode-B unwinds can leave the tx snapshot set entirely
// empty even though headers + bodies remain. Pre-fix, alignMin's
// `minMaxVisibleBlock == 0` branch collapsed visible[headers] to []
// too, so SegmentsMax dropped to 0 and HeaderByNumber returned nil
// for any block. Next deep mode-B unwind hit
// "ensureCommitmentAtBlockCompute: no header for block N" — G3 leak.
//
// Contract: types with zero visible segments are skipped by the
// alignMin ceiling computation. Types with visible segments still
// align together. If all types are empty, SegmentsMax stays 0.
func TestSegmentsMax_AlignMin_EmptyTypeDoesNotCollapseOthers(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}

	// Headers + bodies exist for 3 chunks; transactions has zero files
	// (simulates the post-trim minimal-mode state where tx got fully
	// removed by cumulative snapshot trims).
	for i := range uint64(3) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
	}

	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	// SegmentsMax must reflect headers + bodies max, not collapse to 0.
	require.Equal(uint64(1_500_000-1), s.SegmentsMax(),
		"empty transactions must not collapse headers + bodies visibility")
}

func TestViewPinsGeneration(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	for i := range uint64(2) {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	v := s.View()
	defer v.Close()
	pinned := v.Segments(snaptype2.Headers)
	require.Len(pinned, 2)
	oldSrc0, oldSrc1 := pinned[0].src, pinned[1].src

	// Drop the [500k-1m) segment from visible by introducing a larger [0-1m)
	// that subsumes it (the recalc pass removes subsumed entries). The view
	// captured before this change must still reference the old generation.
	createFile(0, 1_000_000, snaptype2.Headers)
	createFile(0, 1_000_000, snaptype2.Bodies)
	createFile(0, 1_000_000, snaptype2.Transactions)
	require.NoError(s.OpenFolder())

	// New view sees the subsumed generation: a single [0-1m) segment.
	v2 := s.View()
	defer v2.Close()
	require.Len(v2.Segments(snaptype2.Headers), 1)

	// Old view still pins the pre-recalc generation.
	require.Len(pinned, 2)
	require.Same(oldSrc0, pinned[0].src)
	require.Same(oldSrc1, pinned[1].src)
}

// TestRetireVsLiveViewDoesNotCrash verifies that retiring segments (as a merge's
// cleanup does) while a live View still references them does not close or unlink them
// out from under the reader: the View pins its generation, so deletion is deferred
// until it drains.
func TestRetireVsLiveViewDoesNotCrash(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)

	verOf := func(i int) snaptype.Version {
		if i%2 == 1 {
			return version.V1_1
		}
		return version.V1_0
	}

	// Ten 1k sub-segments per type covering [0, 10000).
	for from := uint64(0); from < 10_000; from += 1_000 {
		for i, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, from+1_000, snT.Enum(), dir, verOf(i), logger)
		}
	}

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	// A live reader holds the sub-segments, as a merge's View does.
	v := s.View()

	// Retire the sub-segments while the View is still open (as merge cleanup / prune
	// does). Their files must not be closed or unlinked out from under the live View.
	var subNames []string
	for from := uint64(0); from < 10_000; from += 1_000 {
		for i, snT := range snaptype2.BlockSnapshotTypes {
			subNames = append(subNames, snaptype.SegmentFileName(verOf(i), from, from+1_000, snT.Enum()))
		}
	}
	require.NoError(s.retireFiles(mvcc.RetireReasonAged, subNames...))

	// Closing the View must not crash.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("View.Close crashed (use-after-close of a retired segment): %v", r)
		}
	}()
	v.Close()
}

func createTestIdxFile(t *testing.T, from, to uint64, name snaptype.Enum, dir string, ver snaptype.Version, logger log.Logger) {
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   1,
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, name.String())),
		LeafSize:   8,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	err = idx.AddKey([]byte{1}, 0)
	require.NoError(t, err)
	err = idx.Build(t.Context())
	require.NoError(t, err)
	if name == snaptype2.Transactions.Enum() {
		idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
			KeyCount:   1,
			BucketSize: 10,
			TmpDir:     dir,
			IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, snaptype2.Indexes.TxnHash2BlockNum.Name)),
			LeafSize:   8,
			NoFsync:    true,
		}, logger)
		require.NoError(t, err)
		defer idx.Close()
		idx.DisableFsync()
		err = idx.AddKey([]byte{1}, 0)
		require.NoError(t, err)
		err = idx.Build(t.Context())
		require.NoError(t, err)
	}
}

// Unindexed covering segment must not hide indexed subsegments. Once the covering
// segment's index is built, it should be promoted to visible and the subsegments dropped.
func TestOpenFolderPromotesCovering(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}

	createFile(0, 500_000, snaptype2.Headers)
	createFile(0, 500_000, snaptype2.Bodies)
	createFile(0, 500_000, snaptype2.Transactions)
	createFile(500_000, 1_000_000, snaptype2.Headers)
	createFile(500_000, 1_000_000, snaptype2.Bodies)
	createFile(500_000, 1_000_000, snaptype2.Transactions)

	createTestSegmentOnlyFile(t, 0, 1_000_000, snaptype2.Enums.Transactions, dir, version.V1_0, logger)

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	require.NoError(s.OpenFolder())
	// Here, we verify that all files (both subsegments and unindexed covering segments)
	// are loaded into dirty, but only indexed segments are visible.
	require.Equal(3, s.dirty[snaptype2.Enums.Transactions].Len())
	require.Equal(2, s.dirty[snaptype2.Enums.Headers].Len())
	require.Equal(2, s.dirty[snaptype2.Enums.Bodies].Len())

	visibleTxn := s.visible.Load().segments[snaptype2.Enums.Transactions]
	require.Len(visibleTxn, 2)
	require.Equal(uint64(0), visibleTxn[0].from)
	require.Equal(uint64(500_000), visibleTxn[0].to)
	require.Equal(uint64(500_000), visibleTxn[1].from)
	require.Equal(uint64(1_000_000), visibleTxn[1].to)
	require.Equal(uint64(1_000_000-1), s.SegmentsMax())

	// Build the index for the covering segment now to promote it.
	createTestIdxFile(t, 0, 1_000_000, snaptype2.Enums.Transactions, dir, version.V1_0, logger)
	require.NoError(s.OpenFolder())
	require.Len(s.visible.Load().segments[snaptype2.Enums.Transactions], 2, "headers and bodies lack the covering range")

	createFile(0, 1_000_000, snaptype2.Headers)
	createFile(0, 1_000_000, snaptype2.Bodies)
	require.NoError(s.OpenFolder())
	visibleTxnAfter := s.visible.Load().segments[snaptype2.Enums.Transactions]
	require.Len(visibleTxnAfter, 1)
	require.Equal(uint64(0), visibleTxnAfter[0].from)
	require.Equal(uint64(1_000_000), visibleTxnAfter[0].to)
	require.Equal(uint64(1_000_000-1), s.SegmentsMax())
}

// TestOverlapNoTruncation checks that having a fully indexed covering segment
// alongside its subsegments (both present in the dirty list) does not trigger
// gap/overlap protection for the next contiguous segment. Previously, the subsegments
// were appended after the covering segment in the visible list, causing the gap detector
// to truncate the entire remainder of the visible chain (fixes issue #21472).
func TestOverlapNoTruncation(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}

	createFile(0, 500_000, snaptype2.Headers)
	createFile(0, 500_000, snaptype2.Bodies)
	createFile(0, 500_000, snaptype2.Transactions)

	createFile(500_000, 1_000_000, snaptype2.Headers)
	createFile(500_000, 1_000_000, snaptype2.Bodies)
	createFile(500_000, 1_000_000, snaptype2.Transactions)

	createFile(0, 1_000_000, snaptype2.Headers)
	createFile(0, 1_000_000, snaptype2.Bodies)
	createFile(0, 1_000_000, snaptype2.Transactions)

	createFile(1_000_000, 1_500_000, snaptype2.Headers)
	createFile(1_000_000, 1_500_000, snaptype2.Bodies)
	createFile(1_000_000, 1_500_000, snaptype2.Transactions)

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	require.NoError(s.OpenFolder())
	visibleTxn := s.visible.Load().segments[snaptype2.Enums.Transactions]

	require.Len(visibleTxn, 2)
	require.Equal(uint64(0), visibleTxn[0].from)
	require.Equal(uint64(1_000_000), visibleTxn[0].to)
	require.Equal(uint64(1_000_000), visibleTxn[1].from)
	require.Equal(uint64(1_500_000), visibleTxn[1].to)
	require.Equal(uint64(1_500_000-1), s.SegmentsMax())
}

// TestRemoveOldFilesWith_AllSucceed pins the happy path: every primary
// file's remove returns nil and the full list is reported as deleted.
// The .torrent sidecar removals are best-effort and don't gate the
// primary's inclusion.
func TestRemoveOldFilesWith_AllSucceed(t *testing.T) {
	t.Parallel()
	files := []string{"/snap/v1.1-000000-000010-headers.seg", "/snap/v1.1-000010-000020-headers.seg"}
	removed := []string{}
	got := removeOldFilesWith(files, func(path string) error {
		removed = append(removed, path)
		return nil
	})
	require.ElementsMatch(t, files, got, "all primaries removed → all in returned list")
	require.Len(t, removed, 4, "two primaries + two .torrent sidecars attempted")
}

// TestRemoveOldFilesWith_SilentFailure_ExcludedFromList is the
// regression test for the iter-4 wedge: when the underlying remove
// returns an error (mmap lock, permission, transient I/O), the file's
// primary STAYS on disk but a notification firing for it would tell
// Inventory the file is gone. Inventory then drifts from disk and
// mode-B's straddle rebuild can't find a real file the system claims
// gone. The returned list MUST exclude this file so callers fire the
// notification only for primaries actually removed.
func TestRemoveOldFilesWith_SilentFailure_ExcludedFromList(t *testing.T) {
	t.Parallel()
	files := []string{
		"/snap/v1.1-000000-000010-headers.seg", // removes cleanly
		"/snap/v1.1-000010-000020-headers.seg", // remove fails — mmap-locked
		"/snap/v1.1-000020-000030-headers.seg", // removes cleanly
	}
	fakeErr := errors.New("simulated mmap lock — file stays on disk")
	got := removeOldFilesWith(files, func(path string) error {
		if path == "/snap/v1.1-000010-000020-headers.seg" {
			return fakeErr
		}
		return nil
	})
	require.ElementsMatch(t,
		[]string{
			"/snap/v1.1-000000-000010-headers.seg",
			"/snap/v1.1-000020-000030-headers.seg",
		}, got,
		"silent-failure file MUST NOT appear in the deleted list — "+
			"otherwise NotifyDeletedSnapshotFiles fires for a file still on disk and Inventory drifts")
}

// TestRemoveOldFilesWith_NotExistTreatedAsSuccess pins the second
// branch of the success predicate: a primary that's already gone
// (someone else removed it between the scan and the remove call)
// counts as removed — the on-disk state matches what the notification
// would assert. Without this, the inventory clean-up never fires for
// the already-vanished entry.
func TestRemoveOldFilesWith_NotExistTreatedAsSuccess(t *testing.T) {
	t.Parallel()
	files := []string{"/snap/v1.1-000000-000010-headers.seg"}
	got := removeOldFilesWith(files, func(path string) error {
		return &os.PathError{Op: "remove", Path: path, Err: os.ErrNotExist}
	})
	require.ElementsMatch(t, files, got,
		"file already gone is on-disk state matching deletion — must be in returned list")
}

// TestRemoveOldFilesWith_AllFail_EmptyResult pins the all-failure
// case: every remove errors, the returned list is empty, and no
// downstream notification fires.
func TestRemoveOldFilesWith_AllFail_EmptyResult(t *testing.T) {
	t.Parallel()
	files := []string{"/snap/a.seg", "/snap/b.seg", "/snap/c.seg"}
	got := removeOldFilesWith(files, func(path string) error {
		return errors.New("locked")
	})
	require.Empty(t, got, "all removals failed → returned list is empty")
}

// TestRemoveOldFilesWith_EmptyInput pins the trivial case.
func TestRemoveOldFilesWith_EmptyInput(t *testing.T) {
	t.Parallel()
	called := false
	got := removeOldFilesWith(nil, func(string) error { called = true; return nil })
	require.Empty(t, got)
	require.False(t, called, "no entries → remove func never called")
}

// TestRemoveOldFilesWith_SidecarErrorIgnored pins that a .torrent
// sidecar removal failure does NOT exclude the primary from the
// returned list. The sidecar is best-effort; a leftover .torrent
// without a primary is benign (publisher won't seed it).
func TestRemoveOldFilesWith_SidecarErrorIgnored(t *testing.T) {
	t.Parallel()
	files := []string{"/snap/v1.1-000000-000010-headers.seg"}
	got := removeOldFilesWith(files, func(path string) error {
		if strings.HasSuffix(path, ".torrent") {
			return errors.New("sidecar locked")
		}
		return nil
	})
	require.ElementsMatch(t, files, got,
		"sidecar removal failure must not gate the primary's inclusion")
}

func TestNewRoSnapshotsRejectsBadBaseSegType(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}

	require.PanicsWithValue("baseSegType is nil", func() {
		NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, nil, true, logger)
	})

	// BeaconBlocks is a registered type, but not one this collection manages, so
	// Ranges would silently report nothing.
	require.PanicsWithValue("baseSegType beaconblocks is not in types", func() {
		NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype.BeaconBlocks, true, logger)
	})
}

func TestSetIndexBuilder(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()

	require.Nil(s.IndexBuilder(snaptype2.Headers))

	built := false
	builder := snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
		built = true
		return nil
	})
	s.SetIndexBuilder(snaptype2.Headers, builder)

	got := s.IndexBuilder(snaptype2.Headers)
	require.NotNil(got)
	require.NoError(got.Build(t.Context(), snaptype.FileInfo{}, 0, nil, dir, nil, log.LvlDebug, logger))
	require.True(built)

	// setter for one operator must not drop the other
	extractor := snaptype.RangeExtractorFunc(func(ctx context.Context, blockFrom, blockTo uint64, firstKey snaptype.FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger, hashResolver snaptype.BlockHashResolver) (uint64, error) {
		return 0, nil
	})
	s.SetRangeExtractor(snaptype2.Headers, extractor)
	require.NotNil(s.IndexBuilder(snaptype2.Headers))
	require.NotNil(s.RangeExtractor(snaptype2.Headers))

	s.SetIndexBuilder(snaptype2.Bodies, builder)
	require.NotNil(s.IndexBuilder(snaptype2.Bodies))
	require.Nil(s.IndexBuilder(snaptype2.Transactions))
}

// An index builder needs the dumped-but-unindexed segments, which the visible set hides.
func TestWalkDirtySegments(t *testing.T) {
	logger := testlog.Logger(t, log.LvlCrit)
	dir, require := t.TempDir(), require.New(t)
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}

	s := NewBaseRoSnapshots(cfg, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, false, logger)
	defer s.Close()

	for i := range uint64(3) {
		createTestSegmentFile(t, i*10_000, (i+1)*10_000, snaptype2.Enums.Headers, dir, version.V1_0, logger)
	}
	missingIdx := filepath.Join(dir, snaptype.IdxFileName(version.V1_0, 20_000, 30_000, snaptype2.Headers.Name()))
	require.NoError(dir2.RemoveFile(missingIdx))
	require.NoError(s.OpenFolder())

	var walked, unindexed [][2]uint64
	s.WalkDirtySegments(snaptype2.Enums.Headers, func(sn *DirtySegment) bool {
		from, to := sn.GetRange()
		walked = append(walked, [2]uint64{from, to})
		if !sn.IsIndexed() {
			unindexed = append(unindexed, [2]uint64{from, to})
		}
		return true
	})
	require.Equal([][2]uint64{{0, 10_000}, {10_000, 20_000}, {20_000, 30_000}}, walked)
	require.Equal([][2]uint64{{20_000, 30_000}}, unindexed)

	visited := 0
	s.WalkDirtySegments(snaptype2.Enums.Headers, func(*DirtySegment) bool { visited++; return false })
	require.Equal(1, visited)

	require.NotPanics(func() {
		s.WalkDirtySegments(snaptype.BeaconBlocks.Enum(), func(*DirtySegment) bool {
			require.Fail("collection does not manage this type")
			return false
		})
	})
}

func TestOpenListOpensOnlyNamedFiles(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	for i := range uint64(3) {
		createTestSegmentFile(t, i*10_000, (i+1)*10_000, snaptype2.Enums.Headers, dir, version.V1_0, logger)
	}
	name := func(i uint64) string {
		return snaptype.SegmentFileName(version.V1_0, i*10_000, (i+1)*10_000, snaptype2.Enums.Headers)
	}

	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, false, logger)
	defer s.Close()

	require.NoError(s.OpenList([]string{name(0), name(1)}, false))
	require.Equal(2, s.dirty[snaptype2.Enums.Headers].Len())
	require.True(visibleHas(s, snaptype2.Enums.Headers, 0, 10_000))
	require.True(visibleHas(s, snaptype2.Enums.Headers, 10_000, 20_000))
	// on disk but not named: base must not pick it up
	require.False(visibleHas(s, snaptype2.Enums.Headers, 20_000, 30_000))

	// a name dropped from the list leaves dirty, like OpenFolder does for a vanished file
	require.NoError(s.OpenList([]string{name(0)}, false))
	require.Equal(1, s.dirty[snaptype2.Enums.Headers].Len())
	require.False(visibleHas(s, snaptype2.Enums.Headers, 10_000, 20_000))
	require.Equal(10_000-1, int(s.IndicesMax()))
}

// Releasing a superseded generation that another reader still pins has nothing to reclaim, so
// it must not wait for dirtyLock.
func TestReleaseOfPinnedSupersededGenerationSkipsDirtyLock(t *testing.T) {
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, t.TempDir(), snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, log.New())
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	first, second := s.View(), s.View()
	require.NoError(t, s.OpenFolder()) // supersedes the generation both views pin

	requireCloseSkipsDirtyLock(t, s, first, "the release of a still-pinned superseded generation")
	second.Close()
}

// The last release of the current generation has nothing to reclaim yet, so it must not wait for
// dirtyLock; the publish that supersedes the generation reclaims it.
func TestLastReleaseOfCurrentGenerationSkipsDirtyLock(t *testing.T) {
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, t.TempDir(), snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, log.New())
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	requireCloseSkipsDirtyLock(t, s, s.View(), "the last release of the current generation")

	require.NoError(t, s.OpenFolder())
	s.dirtyLock.Lock()
	defer s.dirtyLock.Unlock()
	require.Same(t, s.visible.Load(), s.oldestVisible, "the publish reclaims the unpinned generation")
}

func requireCloseSkipsDirtyLock(t *testing.T, s *BaseRoSnapshots, view *View, release string) {
	t.Helper()
	s.dirtyLock.Lock()
	released := make(chan struct{})
	go func() {
		view.Close()
		close(released)
	}()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Error(release + " waited for dirtyLock")
	}
	s.dirtyLock.Unlock()
	<-released
}

// A reader pinned to generation G1 keeps every segment G1 references alive, even once an
// unpinned G2 has superseded it. Close must hand those segments to the generation chain
// rather than close them inline, and the last reader to drain must then release the fds —
// Windows cannot delete a file that stays mapped.
func TestCloseKeepsSegmentPinnedByOlderGeneration(t *testing.T) {
	logger := log.New()
	tmpDir := t.TempDir()
	require := require.New(t)

	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 1_000, snT.Enum(), tmpDir, version.V1_0, logger)
	}

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, tmpDir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	require.NoError(s.OpenFolder())

	v := s.View()
	g1 := v.snapshotVisible

	seg, ok := v.Segment(snaptype2.Headers, 500)
	require.True(ok)
	word, ok := readFirstWord(seg.Src())
	require.True(ok)
	require.Equal([]byte{1}, word, "sanity: the pinned segment reads before anything is closed")

	// A no-op OpenFolder republishes the same segments as G2, which nobody pins.
	require.NoError(s.OpenFolder())
	g2 := s.visible.Load()
	require.NotSame(g1, g2, "OpenFolder must have published a new generation")
	require.Zero(g2.refcnt.Load(), "G2 must be unpinned")
	require.Equal(int64(1), g1.refcnt.Load(), "G1 must still be pinned by the live View")

	s.Close()

	word, ok = readFirstWord(seg.Src())
	require.True(ok, "a reader pinned to an older generation must still read its segment after Close")
	require.Equal([]byte{1}, word)

	v.Close()
	require.Nil(seg.Src().Decompressor, "the last reader draining must release the fds Close deferred")
}

func readFirstWord(sn *DirtySegment) ([]byte, bool) {
	if sn.Decompressor == nil {
		return nil, false
	}
	g := sn.MakeGetter()
	g.Reset(0)
	if !g.HasNext() {
		return nil, false
	}
	word, _ := g.Next(nil)
	return word, true
}

type countingIndexType struct {
	snaptype.Type
	calls atomic.Int32
}

func (typ *countingIndexType) IdxFileNames(from, to uint64) []string {
	typ.calls.Add(1)
	return typ.Type.IdxFileNames(from, to)
}

func TestOpenListDeduplicatesSegmentAndIndexJobs(t *testing.T) {
	segmentName := snaptype.SegmentFileName(version.V1_0, 0, 10_000, snaptype2.Enums.Headers)
	indexName := snaptype.IdxFileName(version.V1_0, 0, 10_000, snaptype2.Enums.Headers.String())
	logger := log.New()
	dir := t.TempDir()
	createTestSegmentFile(t, 0, 10_000, snaptype2.Enums.Headers, dir, version.V1_0, logger)

	typ := &countingIndexType{Type: snaptype2.Headers}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, false, logger)
	defer s.Close()
	sn := &DirtySegment{segType: typ, version: version.V1_0, Range: NewRange(0, 10_000)}
	require.NoError(t, sn.Open(dir))
	s.dirty[typ.Enum()].Set(sn)

	require.NoError(t, s.OpenList([]string{segmentName}, false))
	single := typ.calls.Swap(0)
	require.NotZero(t, single, "the segment must have scheduled an index open")

	for _, tc := range []struct {
		name  string
		files []string
	}{
		{
			name:  "duplicate names",
			files: []string{segmentName, segmentName},
		},
		{
			name:  "segment and index",
			files: []string{segmentName, indexName},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, s.OpenList(tc.files, false))
			require.Equal(t, single, typ.calls.Swap(0), "one index job per real segment")
			require.Equal(t, 1, s.dirty[snaptype2.Enums.Headers].Len())
			require.True(t, visibleHas(s, snaptype2.Enums.Headers, 0, 10_000))
		})
	}
}

func TestViewSegmentsOfUnmanagedType(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	for _, snT := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 10_000, snT.Enum(), dir, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	v := s.View()
	defer v.Close()
	require.NotEmpty(v.Segments(snaptype2.Transactions))

	// A type this collection doesn't manage reads as empty rather than panicking.
	require.NotPanics(func() {
		require.Empty(v.Segments(snaptype.BeaconBlocks))
		_, ok := v.Segment(snaptype.BeaconBlocks, 0)
		require.False(ok)
	})
}

// TestQuarantineOldFiles pins the supersede contract: a merged-over file
// leaves the canonical scan but its bytes stay where the torrent client
// can still serve them under the info-hash peers already hold. Preserving
// the path relative to the snapshots root matters — the torrent's
// info.Name is that relative path, so a domain file has to land under
// .old/domain/ for a storage root of .old to resolve it.
func TestMoveToMerged(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "domain"), 0o755))

	plain := filepath.Join(root, "v1.1-003597-003598-headers.seg")
	nested := filepath.Join(root, "domain", "v2.0-accounts.0-256.kv")
	for _, p := range []string{plain, nested} {
		require.NoError(t, os.WriteFile(p, []byte("payload"), 0o644))
		require.NoError(t, os.WriteFile(p+".torrent", []byte("meta"), 0o644))
	}

	moved := moveToMerged(root, []string{plain, nested})
	require.ElementsMatch(t, []string{plain, nested}, moved)

	for _, p := range []string{plain, nested} {
		_, err := os.Stat(p)
		require.True(t, os.IsNotExist(err), "%s must leave the canonical scan", p)
	}

	for _, rel := range []string{
		"v1.1-003597-003598-headers.seg",
		filepath.Join("domain", "v2.0-accounts.0-256.kv"),
	} {
		held := filepath.Join(root, snaptype.MergedDirName, rel)
		body, err := os.ReadFile(held)
		require.NoError(t, err, "quarantined bytes must remain servable at %s", held)
		require.Equal(t, "payload", string(body))
		_, err = os.Stat(held + ".torrent")
		require.NoError(t, err, "the .torrent must follow the file so seeding can resume")
	}

	// ParseDir is the canonical scan; it must not see the quarantine.
	found, err := snaptype.ParseDir(root)
	require.NoError(t, err)
	for _, fi := range found {
		require.NotContains(t, fi.Path, snaptype.MergedDirName)
	}
}

func TestSegmentsMinReportsWhatTheVisibleTypesReach(t *testing.T) {
}

// When the last type of a merge range fails, the outputs already built for the range must be closed and removed
// (a later OpenFolder must not adopt them), while the inputs stay open and on disk.
func TestMergeRemovesBuiltOutputsWhenALaterTypeFails(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	for i := range uint64(2) {
		for _, snT := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, i*10_000, (i+1)*10_000, snT.Enum(), dir, version.V1_0, logger)
		}
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	inputs := map[snaptype.Enum][]*DirtySegment{}
	for _, snT := range snaptype2.BlockSnapshotTypes {
		s.dirty[snT.Enum()].Scan(func(seg *DirtySegment) bool {
			inputs[snT.Enum()] = append(inputs[snT.Enum()], seg)
			return true
		})
	}
	lastType := snaptype2.BlockSnapshotTypes[len(snaptype2.BlockSnapshotTypes)-1]
	inputs[lastType.Enum()][0].closeSeg() // its merge fails after the earlier types are built

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	require.Error(merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, []Range{NewRange(0, 20_000)}, s.Dir(), false, nil, nil))

	for _, snT := range snaptype2.BlockSnapshotTypes[:len(snaptype2.BlockSnapshotTypes)-1] {
		out := snT.FileInfo(dir, 0, 20_000).Path
		exists, err := dir2.FileExist(out)
		require.NoError(err)
		require.False(exists, "%s: an output of the failed range stays on disk", filepath.Base(out))
		for _, in := range inputs[snT.Enum()] {
			require.NotNil(in.Decompressor, "%s: an input must stay open", in.FileName())
			exists, err := dir2.FileExist(in.FilePath())
			require.NoError(err)
			require.True(exists, "%s: an input must stay on disk", in.FileName())
		}
	}
}

// A sole input of the merged range with an older segment version resolves to the output's index names: a failed
// merge must not remove the index the input still uses.
func TestMergeAbortKeepsTheIndexOfASameRangeInput(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	lastType := snaptype2.BlockSnapshotTypes[len(snaptype2.BlockSnapshotTypes)-1]
	createTestSegmentFile(t, 0, 10_000, lastType.Enum(), dir, version.V1_0, logger)
	createTestSegmentFile(t, 10_000, 20_000, lastType.Enum(), dir, version.V1_0, logger)
	for _, snT := range snaptype2.BlockSnapshotTypes[:len(snaptype2.BlockSnapshotTypes)-1] {
		createTestSegmentOnlyFile(t, 0, 20_000, snT.Enum(), dir, version.V1_0, logger)
		for _, idxName := range snT.IdxFileNames(0, 20_000) { // the current index names, as a merge output's
			require.NoError(buildOneKeyIdx(t.Context(), filepath.Join(dir, idxName), dir, logger))
		}
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())
	s.dirty[lastType.Enum()].Scan(func(seg *DirtySegment) bool {
		seg.closeSeg() // its merge fails after the earlier types are built
		return false
	})

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	require.Error(merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, []Range{NewRange(0, 20_000)}, s.Dir(), false, nil, nil))

	headersIdx := filepath.Join(dir, snaptype2.Headers.IdxFileNames(0, 20_000)[0])
	exists, err := dir2.FileExist(headersIdx)
	require.NoError(err)
	require.True(exists, "%s: the input's index must stay on disk", filepath.Base(headersIdx))
}

func visibleRanges(s *BaseRoSnapshots, typ snaptype.Type) []Range {
	v := s.View()
	defer v.Close()
	var ranges []Range
	for _, sn := range v.Segments(typ) {
		ranges = append(ranges, sn.Range)
	}
	return ranges
}

func requireOneVisibleLayout(t *testing.T, s *BaseRoSnapshots, want []Range) {
	t.Helper()
	for _, typ := range snaptype2.BlockSnapshotTypes {
		require.Equal(t, want, visibleRanges(s, typ), typ.Name())
	}
}

func TestVisibleBlockFilesKeepOneLayoutAfterAnInterruptedMerge(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	var small []Range
	for from := uint64(0); from < 100_000; from += 10_000 {
		small = append(small, NewRange(from, from+10_000))
		for _, typ := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	// A merge of [0, 100k) stopped after its headers and bodies outputs were written and indexed.
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Bodies} {
		createTestSegmentFile(t, 0, 100_000, typ.Enum(), dir, typ.Versions().Current, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	requireOneVisibleLayout(t, s, small)

	leftover := snaptype2.Headers.FileInfo(dir, 0, 100_000).Path
	before, err := os.Stat(leftover)
	require.NoError(t, err)

	merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	merger.DisableFsync()
	ranges := merger.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []Range{NewRange(0, 100_000)}, ranges)
	require.NoError(t, merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, dir, false, nil, nil))
	after, err := os.Stat(leftover)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after), "the merge reuses the stopped merge's output instead of writing over the open file")
	createTestIdxFile(t, 0, 100_000, snaptype2.Transactions.Enum(), dir, snaptype2.Transactions.Indexes()[0].Version.Current, logger)
	require.NoError(t, s.OpenFolder())
	requireOneVisibleLayout(t, s, []Range{NewRange(0, 100_000)})
}

func TestMergeFailsWhenAReusedOutputIsMissingFromDisk(t *testing.T) {
	for _, tc := range []struct {
		name         string
		typ          snaptype.Type
		index        int // -1 for the segment
		removedLater bool
	}{
		{"segment", snaptype2.Headers, -1, false},
		{"index", snaptype2.Headers, 0, false},
		{"second transactions index", snaptype2.Transactions, 1, false},
		{"removed while the merge builds", snaptype2.Transactions, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			dir := t.TempDir()
			var small []Range
			for from := uint64(0); from < 100_000; from += 10_000 {
				small = append(small, NewRange(from, from+10_000))
				for _, typ := range snaptype2.BlockSnapshotTypes {
					createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
				}
			}
			segVersion := tc.typ.Versions().Current
			createTestSegmentFile(t, 0, 100_000, tc.typ.Enum(), dir, segVersion, logger)
			for _, idx := range tc.typ.Indexes() { // a real index has its own version
				require.NoError(t, os.Rename(filepath.Join(dir, snaptype.IdxFileName(segVersion, 0, 100_000, idx.Name)),
					filepath.Join(dir, snaptype.IdxFileName(idx.Version.Current, 0, 100_000, idx.Name))))
			}
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())

			missing := tc.typ.FileInfo(dir, 0, 100_000).Name()
			if tc.index >= 0 {
				idx := tc.typ.Indexes()[tc.index]
				missing = snaptype.IdxFileName(idx.Version.Current, 0, 100_000, idx.Name)
			}
			require.FileExists(t, filepath.Join(dir, missing))
			exist := fileExist
			defer func() { fileExist = exist }()
			checks := 0
			fileExist = func(path string) (bool, error) {
				if path == filepath.Join(dir, missing) {
					checks++
					if !tc.removedLater || checks > 1 {
						return false, nil
					}
				}
				return exist(path)
			}
			before := fileNames(t, dir)

			merger := NewMerger(dir, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			merger.DisableFsync()
			ranges := merger.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
			require.Equal(t, []Range{NewRange(0, 100_000)}, ranges)
			var deleted []string
			onDelete := func(_ context.Context, files []string) error { deleted = append(deleted, files...); return nil }
			err := merger.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, dir, false, nil, onDelete)
			require.ErrorContains(t, err, missing)
			if !tc.removedLater {
				require.Empty(t, deleted, "nothing is built when an output is missing before the merge")
			}
			for _, f := range deleted {
				require.NotContains(t, before, filepath.Base(f), "only outputs of the failed range are deleted")
			}

			require.Equal(t, before, fileNames(t, dir), "every input file stays on disk")
			requireOneVisibleLayout(t, s, small)
			require.NoError(t, s.OpenFolder())
			requireOneVisibleLayout(t, s, small)
		})
	}
}

func fileNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestVisibleBlockFilesShowAMergedFileOnlyWhenEveryTypeHasIt(t *testing.T) {
	small := []Range{NewRange(0, 10_000), NewRange(10_000, 20_000), NewRange(20_000, 30_000), NewRange(30_000, 40_000)}
	for _, position := range []struct {
		name   string
		merged Range
		want   []Range
	}{
		{"first", NewRange(0, 20_000), []Range{NewRange(0, 20_000), small[2], small[3]}},
		{"middle", NewRange(10_000, 30_000), []Range{small[0], NewRange(10_000, 30_000), small[3]}},
		{"last", NewRange(20_000, 40_000), []Range{small[0], small[1], NewRange(20_000, 40_000)}},
	} {
		for mask := range 1 << len(snaptype2.BlockSnapshotTypes) {
			t.Run(fmt.Sprintf("%s/types=%03b", position.name, mask), func(t *testing.T) {
				logger := log.New()
				dir := t.TempDir()
				for i, typ := range snaptype2.BlockSnapshotTypes {
					for _, r := range small {
						createTestSegmentFile(t, r.From(), r.To(), typ.Enum(), dir, version.V1_0, logger)
					}
					if mask&(1<<i) != 0 {
						createTestSegmentFile(t, position.merged.From(), position.merged.To(), typ.Enum(), dir, version.V1_0, logger)
					}
				}
				s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
				defer s.Close()
				require.NoError(t, s.OpenFolder())
				want := small
				if mask == 1<<len(snaptype2.BlockSnapshotTypes)-1 {
					want = position.want
				}
				requireOneVisibleLayout(t, s, want)
			})
		}
	}
}

// The download path opens headers and bodies of the block collection without alignment; the shared layout holds
// there too, and no block is hidden.
func TestOpenSegmentsWithoutAlignmentShareOneLayout(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	types := []snaptype.Type{snaptype2.Headers, snaptype2.Bodies}
	var small []Range
	for from := uint64(0); from < 100_000; from += 10_000 {
		small = append(small, NewRange(from, from+10_000))
		for _, typ := range types {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 100_000, snaptype2.Headers.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenSegments(types, false))
	for _, typ := range types {
		require.Equal(t, small, visibleRanges(s, typ), typ.Name())
	}
}

// Smaller files that overlap each other do not tile the merged file, so it stays visible.
func TestVisibleBlockFilesKeepAMergedFileOverCrossingSmallerFiles(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for from := uint64(0); from < 30_000; from += 10_000 {
		for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	for _, r := range []Range{NewRange(0, 30_000), NewRange(0, 20_000), NewRange(10_000, 30_000)} {
		createTestSegmentFile(t, r.From(), r.To(), snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	for _, typ := range snaptype2.BlockSnapshotTypes {
		ranges := visibleRanges(s, typ)
		require.NotEmpty(t, ranges, typ.Name())
		require.Equal(t, uint64(30_000), ranges[len(ranges)-1].To(), typ.Name())
	}
}

// A smaller file that overlaps the next one does not tile the merged file: the visible files would cut at the
// overlap, so the merged file stays visible and no type is cut short.
func TestVisibleBlockFilesKeepAMergedFileOverOverlappingSmallerFiles(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for _, r := range []Range{NewRange(0, 10_000), NewRange(10_000, 20_000)} {
		for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
			createTestSegmentFile(t, r.From(), r.To(), typ.Enum(), dir, version.V1_0, logger)
		}
	}
	for _, r := range []Range{NewRange(0, 15_000), NewRange(10_000, 20_000), NewRange(0, 20_000)} {
		createTestSegmentFile(t, r.From(), r.To(), snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	require.Equal(t, []Range{NewRange(0, 20_000)}, visibleRanges(s, snaptype2.Bodies))
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
		require.Equal(t, []Range{NewRange(0, 10_000), NewRange(10_000, 20_000)}, visibleRanges(s, typ), typ.Name())
	}
}

// Bodies [10k,50k) is tiled by [10k,40k) and [40k,50k), but the crossing [30k,60k) wins in the visible view, so
// hiding [10k,50k) would end the bodies' visible files at 40k: it stays visible.
func TestHidingKeepsAMergedFileUnderACrossingFile(t *testing.T) {
	requireHidingKeepsSpans(t, t.TempDir(), map[snaptype.Enum][]Range{
		snaptype2.Enums.Headers:      {NewRange(20_000, 50_000), NewRange(10_000, 50_000), NewRange(30_000, 70_000), NewRange(40_000, 80_000), NewRange(50_000, 90_000)},
		snaptype2.Enums.Bodies:       {NewRange(30_000, 50_000), NewRange(10_000, 40_000), NewRange(30_000, 60_000), NewRange(40_000, 50_000), NewRange(10_000, 50_000)},
		snaptype2.Enums.Transactions: {NewRange(30_000, 60_000), NewRange(20_000, 60_000), NewRange(30_000, 40_000), NewRange(50_000, 70_000)},
	})
}

// Hiding bodies [0,20k) would show [0,10k) and the crossing [10k,30k); aligning to the 20k of the other types then
// drops [10k,30k) and ends the bodies at 10k, so [0,20k) stays visible.
func TestHidingKeepsAMergedFileWhoseReplacementCrossesTheAlignedHeight(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for _, r := range []Range{NewRange(0, 10_000), NewRange(10_000, 20_000)} {
		for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
			createTestSegmentFile(t, r.From(), r.To(), typ.Enum(), dir, version.V1_0, logger)
		}
	}
	for _, r := range []Range{NewRange(0, 10_000), NewRange(0, 20_000), NewRange(10_000, 30_000)} {
		createTestSegmentFile(t, r.From(), r.To(), snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	require.Equal(t, []Range{NewRange(0, 20_000)}, visibleRanges(s, snaptype2.Bodies))
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Transactions} {
		require.Equal(t, []Range{NewRange(0, 10_000), NewRange(10_000, 20_000)}, visibleRanges(s, typ), typ.Name())
	}
}

// Random indexed layouts: hiding never loses a block of a type's gap-free visible span, at any aligned height.
func TestHidingNeverShortensAVisibleSpan(t *testing.T) {
	requireHidingKeepsVisibleSpans(t, rand.New(rand.NewPCG(1, 2)), 20_000, func(rng *rand.Rand) Range {
		from := uint64(rng.IntN(6)) * 10_000
		return NewRange(from, from+uint64(1+rng.IntN(4))*10_000)
	})
}

// The same property for layouts that merges produce: every file is aligned to its power-of-two size.
func TestHidingNeverShortensAVisibleSpanAligned(t *testing.T) {
	requireHidingKeepsVisibleSpans(t, rand.New(rand.NewPCG(3, 4)), 50_000, func(rng *rand.Rand) Range {
		size := uint64(10_000) << rng.IntN(3)
		from := uint64(rng.IntN(int(80_000/size))) * size
		return NewRange(from, from+size)
	})
}

func requireHidingKeepsVisibleSpans(t *testing.T, rng *rand.Rand, iterations int, newRange func(*rand.Rand) Range) {
	t.Helper()
	dir := t.TempDir() // the layouts stay in memory, no file is written
	for range iterations {
		layout := map[snaptype.Enum][]Range{}
		for _, typ := range snaptype2.BlockSnapshotTypes {
			for range 1 + rng.IntN(6) {
				layout[typ.Enum()] = append(layout[typ.Enum()], newRange(rng))
			}
		}
		requireHidingKeepsSpans(t, dir, layout)
	}
}

// requireHidingKeepsSpans checks that the hidden files of an indexed layout lose no type's block at any aligned height.
func requireHidingKeepsSpans(t *testing.T, dir string, layout map[snaptype.Enum][]Range) {
	t.Helper()
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, log.New())
	for _, typ := range snaptype2.BlockSnapshotTypes {
		for _, r := range layout[typ.Enum()] {
			sn := NewDirtySegment(typ, version.V1_0, r.From(), r.To(), false)
			for range typ.Indexes() {
				sn.indexes = append(sn.indexes, &recsplit.Index{})
			}
			s.dirty[typ.Enum()].Set(sn)
		}
	}
	hidden := s.mergedFilesNotInEveryType()
	for _, typ := range snaptype2.BlockSnapshotTypes {
		before := truncateAtGap(buildVisibleSegments(s.dirty[typ.Enum()], nil), 0)
		after := truncateAtGap(buildVisibleSegments(s.dirty[typ.Enum()], hidden), 0)
		if len(before) == 0 {
			continue
		}
		if len(after) == 0 || after[0].from > before[0].from {
			t.Fatalf("%s: hiding moved the visible start; layout %v", typ.Name(), layout)
		}
		for _, b := range before {
			if visibleHeightAt(after, b.to) < b.to {
				t.Fatalf("%s: hiding loses blocks when aligned to %d; layout %v", typ.Name(), b.to, layout)
			}
		}
	}
}

// visibleHeightAt is where segments end after the alignment cuts them at height.
func visibleHeightAt(segments VisibleSegments, height uint64) (end uint64) {
	for _, sn := range segments {
		if sn.to > height {
			break
		}
		end = sn.to
	}
	return end
}

// The cleanup after a merge keeps the smaller files that stand in for a hidden merged file.
func TestRemoveOverlapsKeepsTheSmallerFilesOfAHiddenMergedFile(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	var small []Range
	for from := uint64(0); from < 100_000; from += 10_000 {
		small = append(small, NewRange(from, from+10_000))
		for _, typ := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 100_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	requireOneVisibleLayout(t, s, small)

	var deleted []string
	require.NoError(t, s.RemoveOverlaps(func(l []string) error { deleted = append(deleted, l...); return nil }))
	requireOneVisibleLayout(t, s, small)
	for _, r := range small {
		seg := snaptype.SegmentFileName(version.V1_0, r.From(), r.To(), snaptype2.Bodies.Enum())
		idx := snaptype.IdxFileName(version.V1_0, r.From(), r.To(), snaptype2.Bodies.Name())
		require.FileExists(t, filepath.Join(dir, seg))
		require.FileExists(t, filepath.Join(dir, idx))
		require.NotContains(t, deleted, seg, "the seeder must not drop a file in use")
		require.NotContains(t, deleted, idx, "the seeder must not drop an index in use")
	}
	require.FileExists(t, filepath.Join(dir, snaptype.SegmentFileName(version.V1_0, 0, 100_000, snaptype2.Bodies.Enum())))
}

func TestRemoveOverlapsUnlinksOrphanedIdxAfterTheCallback(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	createTestSegmentFile(t, 0, 2_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	createTestSegmentFile(t, 0, 1_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	orphan := snaptype.IdxFileName(version.V1_1, 0, 1_000, snaptype2.Enums.Headers.String())
	require.NoError(t, dir2.RemoveFile(filepath.Join(dir, snaptype.SegmentFileName(version.V1_1, 0, 1_000, snaptype2.Enums.Headers))))
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	var deleted []string
	require.NoError(t, s.RemoveOverlaps(func(l []string) error { deleted = append(deleted, l...); return nil }))

	require.Equal(t, []string{orphan}, deleted)
	require.NoFileExists(t, filepath.Join(dir, orphan))
}

func TestRemoveOverlapsKeepsTheIdxOfADownloadingSegment(t *testing.T) {
	for _, partVer := range []snaptype.Version{version.V1_1, version.V1_0} {
		t.Run(partVer.String(), func(t *testing.T) {
			logger := log.New()
			dir := t.TempDir()
			createTestSegmentFile(t, 0, 2_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
			createTestSegmentFile(t, 0, 1_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
			require.NoError(t, os.Rename(
				filepath.Join(dir, snaptype.SegmentFileName(version.V1_1, 0, 1_000, snaptype2.Enums.Headers)),
				filepath.Join(dir, snaptype.SegmentFileName(partVer, 0, 1_000, snaptype2.Enums.Headers)+".part")))
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())

			require.NoError(t, s.RemoveOverlaps(nil))

			require.FileExists(t, filepath.Join(dir, snaptype.IdxFileName(version.V1_1, 0, 1_000, snaptype2.Enums.Headers.String())))
		})
	}
}

func TestRemoveOverlapsKeepsAReversedRangeIdx(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	createTestSegmentFile(t, 0, 2_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	reversed := filepath.Join(dir, "v1.1-000000004-000000002-headers.idx")
	require.NoError(t, os.WriteFile(reversed, []byte{1}, 0o644))
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	require.NotPanics(t, func() { require.NoError(t, s.RemoveOverlaps(nil)) })

	require.FileExists(t, reversed)
}

func TestRemoveOverlapsRemovesCoveredIdxAfterInterruptedDeletion(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype.BeaconBlocks, snaptype.BlobSidecars, snaptype.BlockRoot} {
		for unlinked := 0; unlinked <= 4; unlinked++ {
			t.Run(fmt.Sprintf("%s/%d_unlinked", typ.Name(), unlinked), func(t *testing.T) {
				logger := log.New()
				dir := t.TempDir()
				createTestSegmentFile(t, 0, 2_000, typ.Enum(), dir, version.V1_1, logger)
				createTestSegmentFile(t, 0, 1_000, typ.Enum(), dir, version.V1_1, logger)
				segPath := filepath.Join(dir, typ.FileName(version.V1_1, 0, 1_000))
				idxPath := filepath.Join(dir, typ.IdxFileName(version.V1_1, 0, 1_000))
				require.NoError(t, os.WriteFile(segPath+".torrent", []byte{1}, 0o644))
				require.NoError(t, os.WriteFile(idxPath+".torrent", []byte{1}, 0o644))
				files := []string{segPath, segPath + ".torrent", idxPath, idxPath + ".torrent"}
				for _, path := range files[:unlinked] {
					require.NoError(t, dir2.RemoveFile(path))
				}
				s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, logger)
				defer s.Close()
				require.NoError(t, s.OpenFolder())

				for range 3 {
					require.NoError(t, s.RemoveOverlaps(nil))
				}

				require.NoFileExists(t, idxPath)
				require.FileExists(t, filepath.Join(dir, typ.IdxFileName(version.V1_1, 0, 2_000)))
			})
		}
	}
}

func TestRemoveOverlapsRemovesTmpAndCoveredIdxInOneCall(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	createTestSegmentFile(t, 0, 2_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	createTestSegmentFile(t, 0, 1_000, snaptype2.Enums.Headers, dir, version.V1_1, logger)
	segPath := filepath.Join(dir, snaptype.SegmentFileName(version.V1_1, 0, 1_000, snaptype2.Enums.Headers))
	require.NoError(t, os.Rename(segPath, segPath+".tmp"))
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{snaptype2.Headers}, snaptype2.Headers, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	require.NoError(t, s.RemoveOverlaps(nil))

	require.NoFileExists(t, segPath+".tmp")
	require.NoFileExists(t, filepath.Join(dir, snaptype2.Headers.IdxFileName(version.V1_1, 0, 1_000)))
}

func TestRemoveOverlapsKeepsTheIdxOfAnUnopenedSegment(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		t.Run(typ.Name(), func(t *testing.T) {
			logger := log.New()
			dir := t.TempDir()
			createTestSegmentFile(t, 0, 2_000, typ.Enum(), dir, version.V1_1, logger)
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype.CaplinSnapshotTypes, snaptype.BeaconBlocks, false, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			createTestSegmentFile(t, 0, 1_000, typ.Enum(), dir, version.V1_1, logger)

			require.NoError(t, s.RemoveOverlaps(nil))

			require.FileExists(t, filepath.Join(dir, typ.FileName(version.V1_1, 0, 1_000)))
			require.FileExists(t, filepath.Join(dir, typ.IdxFileNames(0, 1_000)[0]))
		})
	}
}

// Caplin merges beacon blocks alone, so a merged beacon file stays visible and the cleanup removes its inputs.
func TestCaplinMergedFileReplacesItsInputs(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for from := uint64(0); from < 100_000; from += 10_000 {
		for _, typ := range snaptype.CaplinSnapshotTypes {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 100_000, snaptype.BeaconBlocks.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype.CaplinSnapshotTypes, snaptype.BeaconBlocks, false, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	require.Equal(t, []Range{NewRange(0, 100_000)}, visibleRanges(s, snaptype.BeaconBlocks))

	require.NoError(t, s.RemoveOverlaps(nil))
	require.NoFileExists(t, filepath.Join(dir, snaptype.SegmentFileName(version.V1_0, 0, 10_000, snaptype.BeaconBlocks.Enum())))
	require.FileExists(t, filepath.Join(dir, snaptype.SegmentFileName(version.V1_0, 0, 10_000, snaptype.BlobSidecars.Enum())))
}

// A capped download retires a hidden merged file that reaches past the cap, so a reopen does not show it again.
func TestRetireFilesAboveRetiresAHiddenMergedFile(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	for from := uint64(0); from < 100_000; from += 10_000 {
		for _, typ := range snaptype2.BlockSnapshotTypes {
			createTestSegmentFile(t, from, from+10_000, typ.Enum(), dir, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 0, 100_000, snaptype2.Bodies.Enum(), dir, version.V1_0, logger)
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())

	var deleted []string
	require.NoError(t, s.RetireFilesAbove(50_000, func(l []string) error { deleted = append(deleted, l...); return nil }))
	require.Contains(t, deleted, snaptype.SegmentFileName(version.V1_0, 0, 100_000, snaptype2.Bodies.Enum()))
	require.NoError(t, s.OpenFolder())
	for _, typ := range snaptype2.BlockSnapshotTypes {
		for _, r := range visibleRanges(s, typ) {
			require.LessOrEqual(t, r.To(), uint64(50_000), typ.Name())
		}
	}
}

func mergeUnderLargerHeadersLayout(t *testing.T, withHiddenTx bool) (string, *BaseRoSnapshots) {
	logger := log.New()
	d := t.TempDir()
	for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Bodies} {
		createTestSegmentFile(t, 0, 200_000, typ.Enum(), d, version.V1_0, logger)
	}
	createTestSegmentFile(t, 0, 100_000, snaptype2.Transactions.Enum(), d, version.V1_0, logger)
	if withHiddenTx {
		createTestSegmentFile(t, 100_000, 200_000, snaptype2.Transactions.Enum(), d, snaptype2.Transactions.Versions().Current, logger)
	}
	for from := uint64(100_000); from < 200_000; from += 10_000 {
		createTestSegmentFile(t, from, from+10_000, snaptype2.Transactions.Enum(), d, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	return d, s
}

// A type with no file inside the range is neither seeded nor deleted, and the next pass proposes no range.
func TestMergeSkippedTypeKeepsItsFilesAndStops(t *testing.T) {
	for _, hidden := range []bool{true, false} {
		t.Run(map[bool]string{true: "reuse", false: "build"}[hidden], func(t *testing.T) {
			d, s := mergeUnderLargerHeadersLayout(t, hidden)
			m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, log.New())
			m.DisableFsync()
			ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
			require.Equal(t, []Range{NewRange(100_000, 200_000)}, ranges)
			var merged, deleted []string
			onMerge := func(l []string) error { merged = append(merged, l...); return nil }
			onDelete := func(_ context.Context, l []string) error { deleted = append(deleted, l...); return nil }
			require.NoError(t, m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, false, onMerge, onDelete))
			for _, f := range append(merged, deleted...) {
				require.Contains(t, filepath.Base(f), "transactions", f)
			}
			require.Len(t, deleted, 3*10) // 10 small transaction files: seg + 2 idx
			for _, typ := range []snaptype.Type{snaptype2.Headers, snaptype2.Bodies} {
				if hidden { // with doIndex=false a built output is unindexed, so alignment hides every type
					require.Equal(t, []Range{NewRange(0, 200_000)}, visibleRanges(s, typ), typ.Name())
				}
				ok, err := dir2.FileExist(filepath.Join(d, snaptype.SegmentFileName(version.V1_0, 0, 200_000, typ.Enum())))
				require.NoError(t, err)
				require.True(t, ok)
			}
			if hidden {
				require.Equal(t, []Range{NewRange(0, 100_000), NewRange(100_000, 200_000)}, visibleRanges(s, snaptype2.Transactions))
				require.Empty(t, m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0))
				require.NoError(t, s.OpenFolder())
				require.Equal(t, []Range{NewRange(0, 100_000), NewRange(100_000, 200_000)}, visibleRanges(s, snaptype2.Transactions))
			}
		})
	}
}

// A range with no transactions file inside it cannot be merged, so Merge reports it
// instead of doing nothing.
//
// FindMergeRanges does not propose such a range here: rangesTile refuses a span no
// whole range tiles, because filesByRangeOfType would drop the straddling file and
// name the output for blocks it does not contain. So the range is handed to Merge
// directly, which is the half this test is about.
func TestMergeFailsWhenNoBaseFileIsInsideTheRange(t *testing.T) {
	logger := log.New()
	d := t.TempDir()
	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, 100_000, typ.Enum(), d, version.V1_0, logger)
		createTestSegmentFile(t, 100_000, 300_000, typ.Enum(), d, version.V1_0, logger)
	}
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	require.Empty(t, m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0))
	ranges := []Range{NewRange(200_000, 300_000)}
	var merged []string
	err := m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, false, func(l []string) error { merged = append(merged, l...); return nil }, nil)
	require.ErrorContains(t, err, "no transactions file inside")
	require.Empty(t, merged)
}

// A skipped type's indexed hidden output for the range is not reused, so the type never reaches onMerge.
func TestMergeSkippedTypeIgnoresItsHiddenOutput(t *testing.T) {
	d, s := mergeUnderLargerHeadersLayout(t, false)
	createTestSegmentFile(t, 100_000, 200_000, snaptype2.Headers.Enum(), d, snaptype2.Headers.Versions().Current, log.New())
	require.NoError(t, s.OpenFolder())
	require.Equal(t, []Range{NewRange(0, 200_000)}, visibleRanges(s, snaptype2.Headers))
	m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, log.New())
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []Range{NewRange(100_000, 200_000)}, ranges)
	var merged []string
	onMerge := func(l []string) error { merged = append(merged, l...); return nil }
	require.NoError(t, m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, false, onMerge, func(context.Context, []string) error { return nil }))
	for _, f := range merged {
		require.Contains(t, filepath.Base(f), "transactions", f)
	}
}

func TestMergeWithIndexUnderALargerBodiesFileSkipsTheRangeAndKeepsInputs(t *testing.T) {
	d, s := mergeUnderLargerHeadersLayout(t, false)
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	before := fileNames(t, d)
	logger := log.New()
	skips := make(chan *log.Record, 2)
	logger.SetHandler(log.MatchFilterHandler("msg", "[snapshots] Merge skipped, transaction index needs bodies", log.ChannelHandler(skips)))
	m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []Range{NewRange(100_000, 200_000)}, ranges)
	var merged, deleted []string
	err := m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, true,
		func(l []string) error { merged = append(merged, l...); return nil },
		func(_ context.Context, l []string) error { deleted = append(deleted, l...); return nil })
	require.NoError(t, err)
	require.Len(t, skips, 1)
	require.Equal(t, []any{"from", uint64(100_000), "to", uint64(200_000)}, (<-skips).Ctx)
	require.Empty(t, merged)
	require.Empty(t, deleted)
	require.Equal(t, before, fileNames(t, d))
	require.NoError(t, s.OpenFolder())
	require.Len(t, visibleRanges(s, snaptype2.Transactions), 11)
}

// noGapsTestRange is a minimal SortedRange for pinning NoGaps
// behaviour against synthesized inputs.
type noGapsTestRange struct{ from, to uint64 }

func (r noGapsTestRange) GetRange() (uint64, uint64) { return r.from, r.to }
func (r noGapsTestRange) GetGrouping() string        { return "" }

// TestNoGaps_V4Pair pins that abutting v4 pair members do not report
// as a gap — the visibility computation must retain both consecutive
// ranges. The v4 lifecycle relies on this: (v4 #1, v4 #2) both stay
// visible until the background merger consolidates them.
func TestNoGaps_V4Pair(t *testing.T) {
	ranges := []noGapsTestRange{
		{3_491_000, 3_491_691}, // v4 #1
		{3_491_691, 3_492_000}, // v4 #2
	}
	out, missing := NoGaps(ranges)
	require.Empty(t, missing, "abutting v4 pair must report no missing ranges")
	require.Len(t, out, 2, "both v4 pair members retained (no gap between them)")
}

// TestViewJoinPinsTheSameGeneration pins the promote contract: a reader that
// joins another reader's view answers from that generation, so a pass whose
// workers join its view cannot read through a set published after it started.
func TestViewJoinPinsTheSameGeneration(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	// Coverage starts at 2*500_000 — a pruned node's floor, not block 0.
	for i := uint64(2); i < 6; i++ {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	pass := s.View()
	defer pass.Close()
	before := len(pass.Segments(snaptype2.Headers))
	require.Equal(4, before)

	worker := pass.Join()
	defer worker.Close()
	require.Equal(before, len(worker.Segments(snaptype2.Headers)),
		"a joined view must start from the generation it joined")

	// A back-filled segment lands below the floor, two ranges down, leaving a
	// hole: the next generation truncates to that one segment.
	createFile(0, 500_000, snaptype2.Headers)
	createFile(0, 500_000, snaptype2.Bodies)
	createFile(0, 500_000, snaptype2.Transactions)
	require.NoError(s.OpenFolder())
	require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 1,
		"the published generation truncates at the hole")

	require.Equal(before, len(pass.Segments(snaptype2.Headers)),
		"the pass's own view is unchanged by a later generation")
	require.Equal(before, len(worker.Segments(snaptype2.Headers)),
		"the joined view is unchanged by a later generation")
}

// Only bodies and transactions are prunable, so a pruned node back-fills
// headers below the point where it holds a complete set and holds them alone.
// Those arrive out of order; seeding the contiguous walk on the lowest file on
// disk lets one early arrival re-seed it, so a hole above that arrival
// truncates the published list to the headers-only island and a reader reports
// a header the node holds as absent.
func TestBackFillBelowCompleteCoverageKeepsThePublishedRun(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	for i := uint64(2); i < 6; i++ {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())
	require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 4)

	createFile(0, 500_000, snaptype2.Headers)
	require.NoError(s.OpenFolder())

	require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 4,
		"a headers-only island must not displace the run of complete coverage")
}

// Complete coverage seeds the walk; it does not bound it. Once the back-fill
// closes the hole, the headers below that point are contiguous with the run
// and are served, so a node that has fetched every header down to zero reads
// them even though it holds no bodies there.
func TestBackFillThatClosesTheHoleJoinsThePublishedRun(t *testing.T) {
	logger := log.New()
	dir, require := t.TempDir(), require.New(t)
	createFile := func(from, to uint64, name snaptype.Type) {
		createTestSegmentFile(t, from, to, name.Enum(), dir, version.V1_0, logger)
	}
	for i := uint64(2); i < 6; i++ {
		createFile(i*500_000, (i+1)*500_000, snaptype2.Headers)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Bodies)
		createFile(i*500_000, (i+1)*500_000, snaptype2.Transactions)
	}
	createFile(0, 500_000, snaptype2.Headers)
	createFile(500_000, 1_000_000, snaptype2.Headers)
	cfg := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	s := NewBaseRoSnapshots(cfg, dir, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
	defer s.Close()
	require.NoError(s.OpenFolder())

	require.Len(s.visible.Load().segments[snaptype2.Enums.Headers], 6,
		"headers contiguous below complete coverage are published with the run")
}

// RemoveOverlaps hands onDelete slash-form paths relative to the snapshots
// root, so the mover has to accept that form. Resolving it as given makes
// filepath.Rel fail, and the fallback then unlinks against the process working
// directory instead: nothing moves, nothing is removed, and the caller is told
// it succeeded. Downloader.Delete goes on to drop the sidecar, which leaves a
// data file no manifest can advertise.
func TestMoveToMergedAcceptsPathsRelativeToTheRoot(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "domain"), 0o755))

	rels := []string{"v1.1-003597-003598-headers.seg", "domain/v2.0-accounts.0-256.kv"}
	for _, rel := range rels {
		p := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.WriteFile(p, []byte("payload"), 0o644))
		require.NoError(t, os.WriteFile(p+".torrent", []byte("meta"), 0o644))
	}

	require.Len(t, moveToMerged(root, rels), len(rels))

	for _, rel := range rels {
		require.NoFileExists(t, filepath.Join(root, filepath.FromSlash(rel)),
			"%s must leave the canonical scan", rel)
		held := filepath.Join(root, snaptype.MergedDirName, filepath.FromSlash(rel))
		require.FileExists(t, held, "quarantined bytes must remain servable at %s", held)
		require.FileExists(t, held+".torrent", "the sidecar moves with the bytes")
	}
}

func TestMoveToMergedLeavesNoDataBehindWhenTheSidecarCannotFollow(t *testing.T) {
	root := t.TempDir()
	rel := "v1.1-003597-003598-headers.seg"
	p := filepath.Join(root, rel)
	require.NoError(t, os.WriteFile(p, []byte("payload"), 0o644))
	require.NoError(t, os.WriteFile(p+".torrent", []byte("meta"), 0o644))

	held := filepath.Join(root, snaptype.MergedDirName, rel)
	require.NoError(t, os.MkdirAll(held+".torrent", 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(held+".torrent", "blocker"), nil, 0o644))

	moveToMerged(root, []string{rel})

	require.NoFileExists(t, held, "bytes no sidecar can address must not be left on disk")
	require.NoFileExists(t, p+".torrent", "the orphaned sidecar goes after the bytes it named")
}

func createTestSegmentFilesTo200k(t *testing.T, dir string, typ snaptype.Type, bounds []uint64, logger log.Logger) {
	for i := 1; i < len(bounds); i++ {
		createTestSegmentFile(t, bounds[i-1], bounds[i], typ.Enum(), dir, version.V1_0, logger)
	}
	for from := bounds[len(bounds)-1]; from < 200_000; from += 1_000 {
		createTestSegmentFile(t, from, from+1_000, typ.Enum(), dir, version.V1_0, logger)
	}
}

func TestMergeSkipsARangeThatATypeDoesNotTile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers []uint64
		skipped bool
	}{
		{name: "a headers file crosses the range start", headers: []uint64{0, 165_000}, skipped: true},
		{name: "a headers file crosses the range end", headers: []uint64{0, 160_000, 165_000, 200_000}, skipped: true},
		{name: "every type tiles the range", headers: []uint64{0, 155_000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			d := t.TempDir()
			createTestSegmentFilesTo200k(t, d, snaptype2.Headers, tc.headers, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Bodies, []uint64{0, 155_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Transactions, []uint64{0, 155_000}, logger)
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			skips := make(chan *log.Record, 10)
			done := make(chan *log.Record, 10)
			logger.SetHandler(log.MultiHandler(
				log.MatchFilterHandler("msg", "[snapshots] Merge skipped, files do not tile the range", log.ChannelHandler(skips)),
				log.MatchFilterHandler("msg", "[snapshots] Merge done", log.ChannelHandler(done)),
			))
			m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlDebug, nil, chainspec.Mainnet.Config, logger)
			m.DisableFsync()
			ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
			require.Equal(t, NewRange(160_000, 170_000), ranges[0])
			require.Contains(t, ranges, NewRange(190_000, 200_000))

			var notified []string
			require.NoError(t, m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, false,
				func(l []string) error { notified = append(notified, l...); return nil },
				func(_ context.Context, l []string) error { notified = append(notified, l...); return nil }))

			require.FileExists(t, snaptype2.Transactions.FileInfo(d, 190_000, 200_000).Path, "a later range must still merge")
			require.Len(t, done, 1)
			require.Equal(t, []any{"ranges", len(ranges) - len(skips)}, (<-done).Ctx[:2])
			for _, typ := range snaptype2.BlockSnapshotTypes {
				output := typ.FileInfo(d, 160_000, 170_000).Path
				if tc.skipped {
					require.NoFileExists(t, output)
				} else {
					require.FileExists(t, output)
				}
			}
			if tc.skipped {
				for _, name := range notified {
					require.NotContains(t, filepath.Base(name), "-00016", "a file of the skipped range was merged or deleted")
				}
				require.Len(t, skips, 1)
				require.Equal(t, log.LvlDebug, (<-skips).Lvl, "the skip is logged at the merger level")
			}
			require.Empty(t, skips)
		})
	}
}

func buildOneKeyIdx(ctx context.Context, path, tmpDir string, logger log.Logger) error {
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{KeyCount: 1, BucketSize: 10, TmpDir: tmpDir, IndexFile: path, LeafSize: 8}, logger)
	if err != nil {
		return err
	}
	defer idx.Close()
	idx.DisableFsync()
	if err := idx.AddKey([]byte{1}, 0); err != nil {
		return err
	}
	return idx.Build(ctx)
}

func setOneKeyIndexBuilders(s *BaseRoSnapshots) {
	for _, typ := range snaptype2.BlockSnapshotTypes {
		s.SetIndexBuilder(typ, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, _ uint32, _ *chain.Config, tmpDir string, _ *background.Progress, _ log.Lvl, logger log.Logger) error {
			for _, name := range info.Type.IdxFileNames(info.From, info.To) {
				if err := buildOneKeyIdx(ctx, filepath.Join(info.Dir(), name), tmpDir, logger); err != nil {
					return err
				}
			}
			return nil
		}))
	}
}

func TestMergeTriesSmallerRangesAfterAnEarlierRangeOfTheSameCall(t *testing.T) {
	for _, doIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("doIndex=%t", doIndex), func(t *testing.T) {
			logger := log.New()
			d := t.TempDir()
			createTestSegmentFilesTo200k(t, d, snaptype2.Headers, []uint64{0, 100_000, 105_000, 110_000, 125_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Bodies, []uint64{0, 100_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Transactions, []uint64{0, 100_000}, logger)
			var words []string
			for from := uint64(130_000); from < 140_000; from += 1_000 {
				words = append(words, fmt.Sprint(from))
				for _, typ := range snaptype2.BlockSnapshotTypes {
					createTestSegmentOnlyFile(t, from, from+1_000, typ.Enum(), d, version.V1_0, logger, []byte(fmt.Sprint(from))...)
				}
			}
			require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			setOneKeyIndexBuilders(s)
			m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			m.DisableFsync()

			ranges := []Range{NewRange(100_000, 110_000), NewRange(120_000, 140_000)}
			require.NoError(t, m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, doIndex, nil, nil))

			for _, typ := range snaptype2.BlockSnapshotTypes {
				require.FileExists(t, typ.FileInfo(d, 100_000, 110_000).Path, "the first range merges")
				merged, err := seg.NewDecompressor(typ.FileInfo(d, 130_000, 140_000).Path)
				require.NoError(t, err)
				t.Cleanup(merged.Close)
				var got []string
				for g := merged.MakeGetter(); g.HasNext(); {
					word, _ := g.Next(nil)
					got = append(got, string(word))
				}
				require.Equal(t, words, got, typ.Name())
			}
		})
	}
}

func TestMergeTriesSmallerRangesInsideARangeThatATypeDoesNotTile(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ranges []Range
	}{
		{name: "the proposed range"},
		{name: "a range two merge steps above the files that tile", ranges: []Range{NewRange(100_000, 300_000)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			d := t.TempDir()
			createTestSegmentFilesTo200k(t, d, snaptype2.Headers, []uint64{0, 165_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Bodies, []uint64{0, 100_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Transactions, []uint64{0, 100_000}, logger)
			require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			setOneKeyIndexBuilders(s)
			m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			m.DisableFsync()

			done := make(chan *log.Record, 10)
			logger.SetHandler(log.MatchFilterHandler("msg", "[snapshots] Merge done", log.ChannelHandler(done)))
			var merges []int
			for range 3 {
				merges = append(merges, 0)
				ranges := tc.ranges
				if ranges == nil {
					ranges = m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
				}
				require.NoError(t, m.Merge(t.Context(), s, snaptype2.BlockSnapshotTypes, ranges, d, true,
					func([]string) error { merges[len(merges)-1]++; return nil }, nil))
			}

			require.FileExists(t, snaptype2.Transactions.FileInfo(d, 190_000, 200_000).Path, "190000-200000 is tiled by every type and must merge")
			require.Equal(t, []int{9, 0, 0}, merges, "a merged range is not merged again")
			require.Len(t, done, 1)
			require.Equal(t, []any{"ranges", merges[0]}, (<-done).Ctx[:2])
			files := func(ranges []Range, from, to, width uint64) []Range {
				for ; from < to; from += width {
					ranges = append(ranges, NewRange(from, from+width))
				}
				return ranges
			}
			headers := files(files([]Range{NewRange(0, 165_000)}, 165_000, 170_000, 1_000), 170_000, 200_000, 10_000)
			others := files([]Range{NewRange(0, 100_000)}, 100_000, 160_000, 10_000)
			others = files(files(others, 160_000, 170_000, 1_000), 170_000, 200_000, 10_000)
			for _, typ := range snaptype2.BlockSnapshotTypes {
				want := others
				if typ.Enum() == snaptype2.Headers.Enum() {
					want = headers
				}
				require.Equal(t, want, visibleRanges(s, typ), typ.Name())
				onDisk, err := filepath.Glob(filepath.Join(d, "*-"+typ.Name()+".seg"))
				require.NoError(t, err)
				require.Len(t, onDisk, len(want), "no %s file covers the blocks of another", typ.Name())
			}
		})
	}
}

func TestMergeSkipsSmallerRangesWithoutABaseFileOrBodies(t *testing.T) {
	for _, tc := range []struct {
		name         string
		bodies       []uint64
		transactions []uint64
	}{
		{"no base file", []uint64{0, 180_000}, []uint64{0, 100_000, 195_000, 200_000}},
		{"no bodies file", []uint64{0, 195_000, 200_000}, []uint64{0, 100_000, 180_000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			d := t.TempDir()
			createTestSegmentFilesTo200k(t, d, snaptype2.Headers, []uint64{0, 180_000}, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Bodies, tc.bodies, logger)
			createTestSegmentFilesTo200k(t, d, snaptype2.Transactions, tc.transactions, logger)
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, logger)
			defer s.Close()
			require.NoError(t, s.OpenFolder())
			m := NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
			m.DisableFsync()
			ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
			require.Equal(t, []Range{NewRange(100_000, 200_000)}, ranges)

			before := fileNames(t, d)
			require.NoError(t, m.Merge(t.Context(), s, s.Types(), ranges, d, false, nil, nil))
			require.NoFileExists(t, snaptype2.Headers.FileInfo(d, 180_000, 190_000).Path)
			require.Equal(t, before, fileNames(t, d))
		})
	}
}
