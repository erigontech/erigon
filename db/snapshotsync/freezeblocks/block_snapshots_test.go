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
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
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

func newSuspendTestBlockRetire(t *testing.T, snBuildAllowed *semaphore.Weighted) *BlockRetire {
	snapshots := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, t.TempDir(), log.New())
	t.Cleanup(snapshots.Close)
	br := NewBlockRetire(t.Context(), 1, datadir.New(t.TempDir()), NewBlockReader(snapshots), nil, nil, &chain.Config{}, &ethconfig.Defaults, nil, snBuildAllowed, log.New())
	t.Cleanup(br.Close)
	return br
}

func TestSuspendRetireWaitsForRunningRetire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		br := newSuspendTestBlockRetire(t, nil)
		finish, done := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(finish) })
		t.Cleanup(release)
		require.True(t, br.BuildFilesInBackground(t.Context(), 100, log.LvlDebug, dbservices.NoopSeederClient{},
			func() error { <-finish; return nil }, func() { close(done) }))
		synctest.Wait()

		suspended := make(chan func())
		go func() {
			resume, err := br.SuspendRetire(t.Context())
			assert.NoError(t, err)
			suspended <- resume
		}()
		synctest.Wait()
		select {
		case <-suspended:
			t.Fatal("SuspendRetire returned while a retire was running")
		default:
		}

		release()
		<-done
		(<-suspended)()
	})
}

// A rewind lowers the cutoff, so a retire scheduled before SuspendRetire must not keep its higher one.
func TestSuspendRetireDropsScheduledCutoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		snBuildAllowed := semaphore.NewWeighted(1)
		require.NoError(t, snBuildAllowed.Acquire(t.Context(), 1))
		br := newSuspendTestBlockRetire(t, snBuildAllowed)
		staleDone := make(chan struct{})
		require.True(t, br.BuildFilesInBackground(t.Context(), 900, log.LvlDebug, dbservices.NoopSeederClient{}, nil, func() { close(staleDone) }))
		synctest.Wait()

		resume, err := br.SuspendRetire(t.Context())
		require.NoError(t, err)
		snBuildAllowed.Release(1)
		synctest.Wait()
		resume()
		<-staleDone

		var used uint64
		done := make(chan struct{})
		require.True(t, br.BuildFilesInBackground(t.Context(), 100, log.LvlDebug, dbservices.NoopSeederClient{},
			func() error { used = br.retireRequest.Load().retireToBlock; return nil }, func() { close(done) }))
		<-done
		require.Equal(t, uint64(100), used)
	})
}
