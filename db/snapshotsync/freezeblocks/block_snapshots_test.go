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
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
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

	_, err := dumpRange(t.Context(), f, dumper, nil, nil, nil, dir, 1, log.LvlInfo, logger, &snapshots.BaseRoSnapshots)
	require.ErrorIs(t, err, snapshotsync.ErrRangeBuildInProgress)
	require.False(t, dumperCalled)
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

func withRetirementManifests(t *testing.T, check func(*testing.T, *BlockRetire, uint64)) {
	t.Helper()
	const key = "ERIGON_RETIREMENT_MANIFEST_TEST"
	if os.Getenv(key) != t.Name() {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=90s")
		cmd.Env = append(os.Environ(), key+"="+t.Name(), "TMPDIR="+t.TempDir())
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}
	const large = "'v1.1-000000-000500-headers.seg' = 'fc55d608bd9dc67a24caa738dfb6622b63786509'"
	const small = "'v1.1-000000-000100-headers.seg' = 'fd6ad20d2076c16f7bbf75e8e88fb8346bb34fa9'"
	require.NoError(t, snapcfg.SetToml(networkname.Mainnet, []byte(large), false))
	require.NoError(t, snapcfg.SetToml(networkname.Bloatnet, []byte(small), false))
	require.NoError(t, snapcfg.SetToml(networkname.Sepolia, []byte(large), false))
	for _, tc := range []struct {
		public string
		config *chain.Config
		limit  uint64
	}{
		{networkname.Mainnet, chainspec.Mainnet.Config, 500_000},
		{networkname.Mainnet, chainspec.Bloatnet.Config, 500_000},
		{networkname.Bloatnet, chainspec.Mainnet.Config, 100_000},
		{networkname.Sepolia, chainspec.Bloatnet.Config, 500_000},
		{"", chainspec.Mainnet.Config, 100_000},
		{"", chainspec.Sepolia.Config, 100_000},
	} {
		t.Run(tc.config.ChainName+"/public="+tc.public, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			cfg := ethconfig.Defaults
			freezing := cfg.Snapshot
			freezing.ChainName = tc.public
			blocks := blocksnapshots.NewRoSnapshots(freezing, dirs.Snap, log.New())
			defer blocks.Close()
			db := mdbxtest.NewChainDB(t, dirs.Chaindata)
			defer db.Close()
			cc := tc.config.Copy()
			br := NewBlockRetire(t.Context(), 1, dirs, NewBlockReader(blocks), nil, db, cc, &cfg, nil, nil, log.New())
			defer br.Close()
			check(t, br, tc.limit)
			require.Equal(t, tc.config.ChainName, cc.ChainName)
		})
	}
}

func TestBlockRetireUsesPublicSegmentLimit(t *testing.T) {
	withRetirementManifests(t, func(t *testing.T, br *BlockRetire, limit uint64) {
		from, to, ok := br.canRetire(0, 499_999, snaptype2.Enums.Headers)
		require.True(t, ok)
		require.Zero(t, from)
		require.Equal(t, limit, to, "retirement end for public name %q = %d", br.blockReader.FreezingCfg().ChainName, to)
	})
}

func TestMergeBlocksUsesPublicSegmentLimit(t *testing.T) {
	withRetirementManifests(t, func(t *testing.T, br *BlockRetire, limit uint64) {
		blocks := br.snapshots()
		for from := uint64(0); from < 500_000; from += 100_000 {
			for _, typ := range blocks.Types() {
				createTestSegmentFile(t, from, from+100_000, typ.Enum(), blocks.Dir(), version.V1_0, log.New())
			}
		}
		require.NoError(t, blocks.OpenFolder())
		require.Len(t, blocks.Ranges(true), 5)
		require.True(t, blocks.TryAcquireRange(snaptype2.Enums.Headers, 0, 500_000))
		defer blocks.ReleaseRange(snaptype2.Enums.Headers, 0, 500_000)
		merged, err := br.MergeBlocks(t.Context(), log.LvlDebug, dbservices.NoopSeederClient{})
		require.NoError(t, err)
		require.Equal(t, limit == 500_000, merged, "selected 500k merge for public name %q = %t", br.blockReader.FreezingCfg().ChainName, merged)
	})
}

func TestBlockRetireUsesManifestLoadedAfterStartup(t *testing.T) {
	withRetirementManifests(t, func(t *testing.T, br *BlockRetire, limit uint64) {
		name := br.blockReader.FreezingCfg().ChainName
		_, to, ok := br.canRetire(0, 499_999, snaptype2.Enums.Headers)
		require.True(t, ok)
		require.Equal(t, limit, to)

		original := snapcfg.GetToml(name)
		t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(name, original, false)) })
		require.NoError(t, snapcfg.SetToml(name, snapcfg.GetToml(networkname.Bloatnet), false))
		_, to, ok = br.canRetire(0, 499_999, snaptype2.Enums.Headers)
		require.True(t, ok)
		require.Equal(t, uint64(100_000), to)
	})
}
