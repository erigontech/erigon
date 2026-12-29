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

package freezeblocks

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/ethconfig"
)

const testMergeLimit = snaptype.Erigon2MergeLimit

func TestBlockRetireUsesRetireToBlock(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := ethconfig.Defaults
	cfg.MaxReorgDepth = 96
	br := NewBlockRetire(
		ctx,
		1,
		datadir.New(t.TempDir()),
		nil,
		nil,
		db,
		&chain.Config{},
		&cfg,
		nil,
		nil,
		log.New(),
	)
	defer br.Close()
	blockFrom, blockTo, can := br.canRetire(8_000, 8_999, snaptype.Unknown)
	require.True(t, can, "retireToBlock itself is retired")
	require.Equal(t, uint64(8_000), blockFrom)
	require.Equal(t, uint64(9_000), blockTo)
	_, _, can = br.canRetire(8_000, 8_998, snaptype.Unknown)
	require.False(t, can)
}

func TestMergeIndexesSmallerRangesUnderALargerHeadersFile(t *testing.T) {
	logger := log.New()
	d := t.TempDir()
	createTestSegmentFile(t, 0, 200_000, snaptype2.Enums.Headers, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 165_000, snaptype2.Enums.Bodies, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 100_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	txns := signTxns(t, 200)
	for from := uint64(100_000); from < 200_000; from += 1_000 {
		base := (from - 100_000) / 1_000 * 2
		createTestTxnSegment(t, from, from+1_000, d, version.V1_0, base, txns[base:base+2], logger)
		if from >= 165_000 {
			createTestBodySegment(t, from, from+1_000, d, version.V1_0, base, map[uint64]uint32{from: 2}, logger)
		}
	}
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	m := snapshotsync.NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	for range 3 {
		ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
		require.NoError(t, m.Merge(t.Context(), &s.BaseRoSnapshots, s.Types(), ranges, d, true, nil, nil))
	}
	v := s.View()
	defer v.Close()
	require.Len(t, v.Txs(), 74)
	require.FileExists(t, snaptype2.Transactions.FileInfo(d, 190_000, 200_000).Path)
}

func createTestBodiesAndTransactions(t *testing.T, d string, start, end uint64, logger log.Logger) {
	t.Helper()
	txns := signTxns(t, int((end-start)/1_000)*2)
	for from := start; from < end; from += 1_000 {
		base := (from - start) / 1_000 * 2
		createTestTxnSegment(t, from, from+1_000, d, version.V1_0, base, txns[base:base+2], logger)
		createTestBodySegment(t, from, from+1_000, d, version.V1_0, base, map[uint64]uint32{from: 2}, logger)
	}
}

func TestMergeHeadersWhenTransactionsAlreadyHaveTheOutputPath(t *testing.T) {
	mergeHeadersWithMergedTransactions(t, 165_000)
}

func TestMergeTriesSmallerRangesWhenTheTransactionIndexNeedsBodies(t *testing.T) {
	mergeHeadersWithMergedTransactions(t, 200_000)
}

func mergeHeadersWithMergedTransactions(t *testing.T, bodiesTo uint64) {
	t.Helper()
	logger := log.New()
	d := t.TempDir()
	createTestSegmentFile(t, 0, 100_000, snaptype2.Enums.Headers, d, version.V1_0, logger)
	createTestSegmentFile(t, 100_000, 110_000, snaptype2.Enums.Headers, d, version.V1_0, logger, 1)
	for from := uint64(110_000); from < 120_000; from += 1_000 {
		createTestHeaderSegment(t, from, from+1_000, d, version.V1_0, logger)
	}
	createTestSegmentFile(t, 120_000, 200_000, snaptype2.Enums.Headers, d, version.V1_0, logger, 2)
	createTestSegmentFile(t, 0, bodiesTo, snaptype2.Enums.Bodies, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 100_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	for from := uint64(100_000); from < bodiesTo; from += 1_000 {
		if from < 110_000 || from >= 120_000 {
			createTestSegmentFile(t, from, from+1_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
		}
	}
	createTestSegmentFile(t, 110_000, 120_000, snaptype2.Enums.Transactions, d, snaptype2.Transactions.Versions().Current, logger)
	createTestBodiesAndTransactions(t, d, bodiesTo, 200_000, logger)
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	m := snapshotsync.NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []snapshotsync.Range{snapshotsync.NewRange(100_000, 200_000)}, ranges)
	path := snaptype2.Transactions.FileInfo(d, 110_000, 120_000).Path
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, m.Merge(t.Context(), &s.BaseRoSnapshots, s.Types(), ranges, d, true, nil, nil))
	require.FileExists(t, snaptype2.Headers.FileInfo(d, 110_000, 120_000).Path)
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
}

func TestMergeIndexesTransactionsWithACoveredBodiesFile(t *testing.T) {
	logger := log.New()
	d := t.TempDir()
	createTestSegmentFile(t, 0, 20_000, snaptype2.Enums.Headers, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 20_000, snaptype2.Enums.Bodies, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 10_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	txns := signTxns(t, 20)
	counts := make(map[uint64]uint32)
	for from := uint64(10_000); from < 20_000; from += 1_000 {
		base := (from - 10_000) / 1_000 * 2
		createTestTxnSegment(t, from, from+1_000, d, version.V1_0, base, txns[base:base+2], logger)
		counts[from] = 2
	}
	createTestBodySegment(t, 10_000, 20_000, d, version.V1_0, 0, counts, logger)
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	v := s.View()
	require.Len(t, v.Bodies(), 1)
	require.Equal(t, snapshotsync.NewRange(0, 20_000), v.Bodies()[0].Range)
	v.Close()
	m := snapshotsync.NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []snapshotsync.Range{snapshotsync.NewRange(10_000, 20_000)}, ranges)

	require.NoError(t, m.Merge(t.Context(), &s.BaseRoSnapshots, s.Types(), ranges, d, true, nil, nil))
	require.FileExists(t, snaptype2.Transactions.FileInfo(d, 10_000, 20_000).Path)
	for _, name := range snaptype2.Transactions.IdxFileNames(10_000, 20_000) {
		require.FileExists(t, filepath.Join(d, name))
	}
	v = s.View()
	defer v.Close()
	require.Len(t, v.Txs(), 2)
	require.True(t, v.Txs()[1].IsIndexed())
}

func TestMergeContinuesAfterARangeWithoutBodiesForTheTransactionIndex(t *testing.T) {
	logger := log.New()
	d := t.TempDir()
	createTestSegmentFile(t, 0, 300_000, snaptype2.Enums.Headers, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 200_000, snaptype2.Enums.Bodies, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 100_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	for from := uint64(100_000); from < 200_000; from += 1_000 {
		createTestSegmentFile(t, from, from+1_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	}
	before, err := os.ReadDir(d)
	require.NoError(t, err)
	createTestBodiesAndTransactions(t, d, 200_000, 300_000, logger)
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	m := snapshotsync.NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []snapshotsync.Range{snapshotsync.NewRange(100_000, 200_000), snapshotsync.NewRange(200_000, 300_000)}, ranges)

	require.NoError(t, m.Merge(t.Context(), &s.BaseRoSnapshots, s.Types(), ranges, d, true, nil, nil))
	for _, file := range before {
		require.FileExists(t, filepath.Join(d, file.Name()))
	}
	for _, typ := range s.Types() {
		require.NoFileExists(t, typ.FileInfo(d, 100_000, 200_000).Path)
	}
	require.FileExists(t, snaptype2.Bodies.FileInfo(d, 200_000, 300_000).Path)
	require.FileExists(t, snaptype2.Transactions.FileInfo(d, 200_000, 300_000).Path)
}

func TestMergeReusesIndexedTransactionsUnderALargerBodiesFile(t *testing.T) {
	logger := log.New()
	d := t.TempDir()
	createTestSegmentFile(t, 0, 10_000, snaptype2.Enums.Headers, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 20_000, snaptype2.Enums.Bodies, d, version.V1_0, logger)
	createTestSegmentFile(t, 0, 10_000, snaptype2.Enums.Transactions, d, version.V1_0, logger)
	txns := signTxns(t, 20)
	for from := uint64(10_000); from < 20_000; from += 1_000 {
		base := (from - 10_000) / 1_000 * 2
		createTestHeaderSegment(t, from, from+1_000, d, version.V1_0, logger)
		createTestTxnSegment(t, from, from+1_000, d, version.V1_0, base, txns[base:base+2], logger)
	}
	createTestTxnSegment(t, 10_000, 20_000, d, snaptype2.Transactions.Versions().Current, 0, txns, logger)
	require.NoError(t, os.WriteFile(filepath.Join(d, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, d, logger)
	defer s.Close()
	require.NoError(t, s.OpenFolder())
	m := snapshotsync.NewMerger(d, 1, seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, log.LvlInfo, nil, chainspec.Mainnet.Config, logger)
	m.DisableFsync()
	ranges := m.FindMergeRanges(s.Ranges(true), snaptype.Unknown, 0)
	require.Equal(t, []snapshotsync.Range{snapshotsync.NewRange(10_000, 20_000)}, ranges)
	path := snaptype2.Transactions.FileInfo(d, 10_000, 20_000).Path
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, m.Merge(t.Context(), &s.BaseRoSnapshots, s.Types(), ranges, d, true, nil, nil))
	for from := uint64(10_000); from < 20_000; from += 1_000 {
		require.NoFileExists(t, filepath.Join(d, snaptype.SegmentFileName(version.V1_0, from, from+1_000, snaptype2.Enums.Transactions)))
	}
	require.FileExists(t, snaptype2.Headers.FileInfo(d, 10_000, 20_000).Path)
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
}

func TestBuildFilesStopsWhenEveryMergeRangeIsSkipped(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	create := func(typ snaptype.Enum, wide uint64) {
		createTestSegmentFile(t, 0, wide, typ, dirs.Snap, version.V1_0, logger)
		for from := wide; from < 170_000; from += 1_000 {
			createTestSegmentFile(t, from, from+1_000, typ, dirs.Snap, version.V1_0, logger)
		}
	}
	create(snaptype2.Enums.Headers, 165_000)
	create(snaptype2.Enums.Bodies, 155_000)
	create(snaptype2.Enums.Transactions, 155_000)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-blocks.txt"), []byte{0, 0, 0, 0}, 0o644))

	cfg := ethconfig.Defaults
	cfg.Snapshot.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg.Snapshot, dirs.Snap, logger)
	defer snapshots.Close()
	require.NoError(t, snapshots.OpenFolder())
	br := NewBlockRetire(t.Context(), 1, dirs, NewBlockReader(snapshots), nil, nil, chainspec.Mainnet.Config, &cfg, nil, nil, logger)
	defer br.Close()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	before := snapshots.View()
	defer before.Close()
	for range 5 {
		merged, err := br.MergeBlocks(ctx, log.LvlInfo, dbservices.NoopSeederClient{})
		require.NoError(t, err)
		require.False(t, merged)
	}
	after := snapshots.View()
	defer after.Close()
	require.Equal(t, before.Generation(), after.Generation())

	passes := 0
	require.NoError(t, br.BuildFiles(ctx, 0, 0, log.LvlInfo, dbservices.NoopSeederClient{}, func() error {
		passes++
		if passes > 1 {
			return errors.New("a second retire pass started with nothing to merge")
		}
		return nil
	}))
}

// blockFilesTxStub is a kv.Tx that also exposes a pinned block-files view,
// like a temporal tx does.
type blockFilesTxStub struct {
	kv.Tx
	view *blocksnapshots.View
}

func (s blockFilesTxStub) BlockFilesRoTx() *blocksnapshots.View { return s.view }

// TestBlockReaderPrefersTxBlockView proves step 3: when a tx exposes a pinned
// block-files view, the reader resolves segments through it — even one retired
// from the live set after the view was pinned. (The temporal tx that supplies
// this view in production is covered in the follow-up that enables it.)
func TestBlockReaderPrefersTxBlockView(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()

	ver := version.V1_0
	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, testMergeLimit, typ.Enum(), dir, ver, logger)
		createTestSegmentFile(t, testMergeLimit, 2*testMergeLimit, typ.Enum(), dir, ver, logger)
	}
	require.NoError(t, snapshots.OpenFolder())

	blockReader := NewBlockReader(snapshots)

	// Pin a view, then retire the [0, mergeLimit) tx segment from the live set.
	tx := blockFilesTxStub{view: snapshots.View()}
	defer tx.view.Close()
	pinnedGeneration := tx.view.Generation()
	_, err := snapshots.RetireFilesBelow(snaptype2.Transactions, testMergeLimit+1, nil)
	require.NoError(t, err)
	liveView := snapshots.View()
	defer liveView.Close()
	require.NotEqual(t, pinnedGeneration, liveView.Generation())

	const blk = testMergeLimit / 2 // inside the retired [0, mergeLimit) segment

	// The live set no longer resolves it...
	_, okLive, relLive := snapshots.BaseRoSnapshots.ViewSingleFile(snaptype2.Transactions, blk)
	relLive()
	require.False(t, okLive, "retired segment must be gone from the live set")

	// ...but a reader using the tx's pinned view still does.
	_, okTx := blockReader.viewSingleFile(tx, snaptype2.Transactions, blk)
	require.True(t, okTx, "reader must resolve the retired segment via the tx's pinned view")
	oldest, err := blockReader.MinimumBlockAvailable(t.Context(), tx)
	require.NoError(t, err)
	require.Zero(t, oldest, "the availability floor must come from the same pinned view")
}

// A tx that pins no view cannot read block files: the reader used to open its
// own view per read, which let a file retire between two reads of one tx.
func TestBlockReaderRejectsTxWithoutBlockView(t *testing.T) {
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, t.TempDir(), log.New())
	defer snapshots.Close()
	require.NoError(t, snapshots.OpenFolder())

	blockReader := NewBlockReader(snapshots)

	require.Panics(t, func() {
		blockReader.viewSingleFile(nil, snaptype2.Transactions, 0)
	}, "a tx that is not a view provider must be rejected")

	require.Panics(t, func() {
		blockReader.viewSingleFile(blockFilesTxStub{}, snaptype2.Transactions, 0)
	}, "a view provider holding no view must be rejected")
}

// The integrity checks read block files through the caller's tx, so a tx pinning no
// view is rejected rather than falling back to whatever the live set holds.
func TestIntegrityChecksUseTxBlockView(t *testing.T) {
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, t.TempDir(), log.New())
	defer snapshots.Close()
	require.NoError(t, snapshots.OpenFolder())

	blockReader := NewBlockReader(snapshots)

	require.Panics(t, func() {
		_ = blockReader.IntegrityTxnID(t.Context(), blockFilesTxStub{}, true)
	})
	require.Panics(t, func() {
		_ = blockReader.Integrity(t.Context(), blockFilesTxStub{})
	})
}

// txNum -> block resolves through the tx's own pinned view, so segments integrated
// after the tx started stay invisible to it.
func TestBlockNumberUsesTxBlockView(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()
	require.NoError(t, snapshots.OpenFolder())

	memTx, err := mdbxtest.NewTestDB(t, dbcfg.ChainDB).BeginRo(t.Context())
	require.NoError(t, err)
	t.Cleanup(memTx.Rollback)

	// Pinned while the store still holds nothing.
	tx := blockFilesTxStub{Tx: memTx, view: snapshots.View()}
	defer tx.view.Close()

	ver := version.V1_0
	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, testMergeLimit, typ.Enum(), dir, ver, logger)
	}
	require.NoError(t, snapshots.OpenFolder())

	txBlockIndex := TxBlockIndexFromBlockReader(NewBlockReader(snapshots))
	blockNum, ok, err := txBlockIndex.BlockNumber(t.Context(), tx, 1)
	require.NoError(t, err)
	require.False(t, ok, "bodies integrated after the view was pinned must be invisible to the tx")
	require.Zero(t, blockNum)
}

// The tip a reader may ask for must come from the same generation it reads from:
// FrozenBlocks counts segments the tx's view cannot resolve.
func TestFrozenBlocksInViewUsesTxBlockView(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()

	ver := version.V1_0
	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, testMergeLimit, typ.Enum(), dir, ver, logger)
	}
	require.NoError(t, snapshots.OpenFolder())

	blockReader := NewBlockReader(snapshots)

	tx := blockFilesTxStub{view: snapshots.View()}
	defer tx.view.Close()

	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, testMergeLimit, 2*testMergeLimit, typ.Enum(), dir, ver, logger)
	}
	require.NoError(t, snapshots.OpenFolder())

	require.Equal(t, uint64(2*testMergeLimit-1), blockReader.FrozenBlocks())
	require.Equal(t, uint64(testMergeLimit-1), blockReader.FrozenBlocksInView(tx),
		"segments integrated after the view was pinned must not raise the tx's tip")
}

// The minimal/full-node step: expire old transaction segments (handing their files to the
// seeder), keeping recent ones and the other block types.
func TestRetireMergedTransactionFilesBelow(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()

	ver := version.V1_0
	for _, typ := range snaptype2.BlockSnapshotTypes {
		createTestSegmentFile(t, 0, testMergeLimit, typ.Enum(), dir, ver, logger)
		createTestSegmentFile(t, testMergeLimit, 2*testMergeLimit, typ.Enum(), dir, ver, logger)
	}
	require.NoError(t, snapshots.OpenFolder())

	var deleted []string
	retired, err := snapshots.RetireFilesBelow(snaptype2.Transactions, testMergeLimit+testMergeLimit/2, func(files []string) error {
		deleted = append(deleted, files...)
		return nil
	})
	require.NoError(t, err)
	require.True(t, retired)

	// The seeder is told about the [0, mergeLimit) tx segment: its .seg + both indexes.
	require.ElementsMatch(t, []string{
		snaptype.SegmentFileName(ver, 0, testMergeLimit, snaptype2.Transactions.Enum()),
		snaptype.IdxFileName(ver, 0, testMergeLimit, snaptype2.Transactions.Enum().String()),
		snaptype.IdxFileName(ver, 0, testMergeLimit, snaptype2.Indexes.TxnHash2BlockNum.Name),
	}, deleted)

	// Gone from the live set...
	_, ok, rel := snapshots.BaseRoSnapshots.ViewSingleFile(snaptype2.Transactions, testMergeLimit/2)
	rel()
	require.False(t, ok, "retired tx segment must be gone from the live set")

	// ...the [mergeLimit, 2*mergeLimit) tx segment stays (its range ends at the cutoff)...
	_, ok, rel = snapshots.BaseRoSnapshots.ViewSingleFile(snaptype2.Transactions, testMergeLimit)
	rel()
	require.True(t, ok, "tx segment at/above the cutoff must be kept")

	// ...and headers of the same range are untouched.
	_, ok, rel = snapshots.BaseRoSnapshots.ViewSingleFile(snaptype2.Headers, testMergeLimit/2)
	rel()
	require.True(t, ok, "only transaction segments are retired")
}

func TestDumpRangeErrorsWhenRangeAlreadyClaimed(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()

	f := snaptype2.Headers.FileInfo(dir, 0, 1000)
	require.True(t, snapshots.TryAcquireRange(f.Type.Enum(), f.From, f.To))

	dumperCalled := false
	dumper := func(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, firstKey firstKeyGetter, collector func(v []byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
		dumperCalled = true
		return 0, errors.New("dumper must not run on a claimed range")
	}

	_, err := dumpRange(t.Context(), f, BlockEncoding(f.From, f.To), 0, dumper, nil, nil, nil, dir, 1, log.LvlInfo, logger, &snapshots.BaseRoSnapshots)
	require.ErrorIs(t, err, snapshotsync.ErrRangeBuildInProgress)
	require.False(t, dumperCalled)
}

// TestDumpRangeRejectsShortDump pins the filename-vs-content contract
// for the one-entry-per-block types. A .seg is named from the requested
// range, so a dump that emits fewer entries than the range advertises
// lands a partial file under a full-range name — later reads trust the
// name and fail with "source ran out at entry N". The file must not
// survive, so retire can retry the range once the DB catches up.
func TestDumpRangeRejectsShortDump(t *testing.T) {
	for _, tc := range []struct {
		name string
		fi   snaptype.FileInfo
	}{
		{"headers", snaptype2.Headers.FileInfo(t.TempDir(), 0, 1000)},
		{"bodies", snaptype2.Bodies.FileInfo(t.TempDir(), 0, 1000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.fi
			// Emit 999 words for a 1000-block range — one short.
			dumper := func(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, firstKey firstKeyGetter, collector func(v []byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
				for i := uint64(0); i < blockTo-blockFrom-1; i++ {
					if err := collector([]byte{byte(i)}); err != nil {
						return 0, err
					}
				}
				return 0, nil
			}

			_, err := dumpRange(t.Context(), f, BlockEncoding(f.From, f.To), 0, dumper, nil, nil, nil, filepath.Dir(f.Path), 1, log.LvlInfo, log.New(), nil)
			require.Error(t, err, "a short dump must not be accepted under a full-range filename")
			require.Contains(t, err.Error(), "sparse in requested range")

			_, statErr := os.Stat(f.Path)
			require.True(t, os.IsNotExist(statErr),
				"partial file must be removed so retire can retry the range, got err=%v", statErr)
		})
	}
}

// TestDumpRangePassesCompleteDumpToIndexing pins the complement of
// TestDumpRangeRejectsShortDump: a dump emitting exactly one entry per
// block clears the count gate. It then fails in index-building, which
// needs a salt this bare-tempdir fixture has no reason to provide — so
// the assertion is that the gate specifically did not reject it.
func TestDumpRangePassesCompleteDumpToIndexing(t *testing.T) {
	f := snaptype2.Headers.FileInfo(t.TempDir(), 0, 1000)
	dumper := func(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, firstKey firstKeyGetter, collector func(v []byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
		for i := uint64(0); i < blockTo-blockFrom; i++ {
			if err := collector([]byte{byte(i)}); err != nil {
				return 0, err
			}
		}
		return 0, nil
	}

	_, err := dumpRange(t.Context(), f, BlockEncoding(f.From, f.To), 0, dumper, nil, nil, nil, filepath.Dir(f.Path), 1, log.LvlInfo, log.New(), nil)
	if err != nil {
		require.NotContains(t, err.Error(), "sparse in requested range",
			"a complete dump must clear the count gate")
	}
}

// TestDumpRangeAllowsShortTransactions pins that the per-block count
// rule does not apply to transactions: entries there are one per
// transaction, not one per block, so any count is legitimate. Same
// index-building caveat as above.
func TestDumpRangeAllowsShortTransactions(t *testing.T) {
	f := snaptype2.Transactions.FileInfo(t.TempDir(), 0, 1000)
	dumper := func(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, firstKey firstKeyGetter, collector func(v []byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
		return 0, collector([]byte{1})
	}

	_, err := dumpRange(t.Context(), f, BlockEncoding(f.From, f.To), 0, dumper, nil, nil, nil, filepath.Dir(f.Path), 1, log.LvlInfo, log.New(), nil)
	if err != nil {
		require.NotContains(t, err.Error(), "sparse in requested range",
			"transactions emit one entry per txn, not per block — the count rule must not apply")
	}
}

// TestChooseRetireTailStart_NoV4OneReturnsChunkFrom pins the baseline:
// an empty snapDir (no v4 #1 present) returns chunkFrom unchanged so
// retire emits the standard chunk output.
func TestChooseRetireTailStart_NoV4OneReturnsChunkFrom(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	got := chooseRetireTailStart(dir, 3_491_000, 3_492_000)
	require.Equal(t, uint64(3_491_000), got, "no v4 #1 present — retire emits from chunkFrom")
}

// TestChooseRetireTailStart_V4OnePresentReturnsCut pins the core wire:
// when a v4 #1 headers .seg for the chunk exists on disk, retire's
// emit start moves to the v4 #1's To so the tail v4 #2 covers the
// complementary [cut, chunkEnd) range.
func TestChooseRetireTailStart_V4OnePresentReturnsCut(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Simulate mode-C emit output: v4 #1 headers file covering
	// [3491000, 3491691) — non-1000-aligned To triggers the v4 name.
	name := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_491_000, 3_491_691, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("stub"), 0o644))

	got := chooseRetireTailStart(dir, 3_491_000, 3_492_000)
	require.Equal(t, uint64(3_491_691), got, "v4 #1 present at [3491000, 3491691) — retire emits tail from cut")
}

// TestChooseRetireTailStart_WideV4OnePartialOverlapReturnsCut pins the
// cycle-15 signature: rebuildBlockStraddles produces a WIDE v4 #1
// whose From is far below the retire chunk (e.g. a merged straddle
// covering [3400000, 3498391) after mode-C truncation) and whose To
// falls INSIDE a later retire chunk. The old detector required
// info.From == chunkFrom and missed this case — retire tried to emit
// from chunkFrom, hit a DB with the pre-cut blocks pruned, and
// errored with "header missed in db".
func TestChooseRetireTailStart_WideV4OnePartialOverlapReturnsCut(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Wide v4 #1 spanning multiple chunks — covers [3400000, 3498391).
	// From is far below the retire chunk [3498000, 3499000); To lands
	// inside the chunk at 3498391. Retire must emit the tail
	// [3498391, 3499000).
	name := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_400_000, 3_498_391, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("stub"), 0o644))

	got := chooseRetireTailStart(dir, 3_498_000, 3_499_000)
	require.Equal(t, uint64(3_498_391), got,
		"wide v4 #1 with partial overlap must move emitFrom to v4 #1's To — pre-cut range was retired into v4 #1")
}

// TestChooseRetireTailStart_WideV4OneFullCoverageReturnsChunkEnd pins the
// full-coverage variant of the wide-v4 case: v4 #1's To reaches past
// chunkEnd, so retire has nothing to emit for this chunk. The
// per-chunk retire loop's `if emitFrom >= segEnd { skip }` branch
// relies on this returning chunkEnd (or higher).
func TestChooseRetireTailStart_WideV4OneFullCoverageReturnsChunkEnd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Wide v4 #1 fully covers this chunk (and many others).
	name := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_400_000, 3_498_391, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("stub"), 0o644))

	// Retire chunk in the middle of the wide v4 #1's range.
	got := chooseRetireTailStart(dir, 3_450_000, 3_451_000)
	require.GreaterOrEqual(t, got, uint64(3_451_000),
		"chunk fully covered by wide v4 #1 — retire must skip (emitFrom >= chunkEnd)")
}

// TestChooseRetireTailStart_V4OneFullCoverageReturnsChunkEnd pins the
// degenerate case: v4 #1 already covers the whole chunk (its To ==
// chunkEnd). Retire has nothing to emit; DumpBlocks skips this chunk
// entirely. Returning chunkEnd signals that.
func TestChooseRetireTailStart_V4OneFullCoverageReturnsChunkEnd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// v4 #1 covers the whole chunk. Naming still uses v4 form to
	// force it into the detection path (real emitters wouldn't
	// produce a fully-aligned range as v4, but the detector must
	// handle the edge).
	name := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_491_000, 3_491_500, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("stub"), 0o644))
	name2 := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_491_000, 3_492_000, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name2), []byte("stub"), 0o644))

	// maxCut is 3_492_000 which >= chunkEnd, retire skips.
	got := chooseRetireTailStart(dir, 3_491_000, 3_492_000)
	require.Equal(t, uint64(3_492_000), got, "v4 #1 covers whole chunk — retire has nothing to emit")
}

// TestDumpBlocks_FullyCoveredChunkProducesNothing pins the precondition
// of the retire spin: when a v4 #1 already covers the whole chunk,
// DumpBlocks emits no files. Paired with buildFiles reporting progress
// from produced files rather than from CanRetire, this is what lets the
// RetireBlocks loop terminate.
//
// Cycle 26 span: retire logged 1,630,704 identical
// "[snapshots:blocks:retire] Stat blocks=3.411.513" lines at ~445/s for a
// full hour after a mode-D unwind. FrozenBlocks() never advanced, so
// minBlockNum was recomputed identically each pass and CanRetire kept
// answering true — an exit condition that could never be reached. It
// also held buildingFiles=true throughout, which is what timed out the
// next setHead's quiescence wait.
func TestDumpBlocks_FullyCoveredChunkProducesNothing(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Mainnet
	snapshots := blocksnapshots.NewRoSnapshots(cfg, dir, logger)
	defer snapshots.Close()
	require.NoError(t, snapshots.OpenFolder())

	// A v4 #1 covering the whole chunk — the post-mode-D-emit shape.
	name := snaptype.FileNameV4(snaptype2.Headers.Versions().Current, 3_491_000, 3_492_000, "headers") + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("stub"), 0o644))

	// A temporal db: block reads go through a tx that pins a block-files
	// view, which BlockReader now requires.
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		// Past the chunk end so DumpBlocks' head-bound guard passes.
		return stages.SaveStageProgress(tx, stages.Bodies, 3_500_000)
	}))

	snCfg, ok := snapcfg.KnownCfg(networkname.Mainnet)
	require.True(t, ok)
	produced, err := DumpBlocks(t.Context(), 3_491_000, 3_492_000, nil, dir, dir, db, 1,
		log.LvlInfo, logger, NewBlockReader(snapshots), snCfg, &snapshots.BaseRoSnapshots)
	require.NoError(t, err)
	require.Empty(t, produced,
		"chunk already covered by a v4 #1 must produce no files — retire has nothing to emit here")
}

// A v2 .vi is a positional accessor, not a recsplit index, and must not stop the scan.
func TestRemoveIncompatibleIndicesSkipsPositionalVi(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	path := filepath.Join(dirs.SnapAccessors, "v2.0-accounts.0-1.vi")
	w, err := posidx.NewWriter(path, dirs.Tmp, 1, 1, 1, 1)
	require.NoError(t, err)
	defer w.Close()
	w.NoFsync()
	w.AddRun(1)
	w.AddPage(0)
	require.NoError(t, w.Build())

	require.NoError(t, RemoveIncompatibleIndices(dirs))
	require.FileExists(t, path)
}
