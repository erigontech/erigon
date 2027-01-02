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

package antiquary

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

type pausedStateReadDB struct {
	kv.RwDB
	started chan struct{}
	resume  chan struct{}
}

func (db *pausedStateReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	close(db.started)
	<-db.resume
	return db.RwDB.BeginRo(ctx)
}

type canonicalRootReadDB struct {
	kv.RwDB
	starts []uint64
}

func (db *canonicalRootReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	return db.record(db.RwDB.BeginRo(ctx))
}

func (db *canonicalRootReadDB) record(tx kv.Tx, err error) (kv.Tx, error) {
	if err != nil {
		return nil, err
	}
	return &canonicalRootReadTx{Tx: tx, starts: &db.starts}, nil
}

type canonicalRootReadTx struct {
	kv.Tx
	starts *[]uint64
}

func (tx *canonicalRootReadTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.CanonicalBlockRoots && tx.starts != nil {
		*tx.starts = append(*tx.starts, uint64(binary.BigEndian.Uint32(key)))
		tx.starts = nil
	}
	return tx.Tx.GetOne(table, key)
}

func TestLoopWaitsForStateReader(t *testing.T) {
	a := newStateLoop(t, t.Context(), datadir.New(t.TempDir()), log.New())
	a.states = true
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a.ctx = ctx
		db := &pausedStateReadDB{RwDB: a.mainDB, started: make(chan struct{}), resume: make(chan struct{})}
		a.mainDB = db
		done := make(chan error, 1)
		go func() { done <- a.Loop() }()
		select {
		case <-db.started:
		case err := <-done:
			t.Fatalf("loop exited before state read: %v", err)
		}
		cancel()
		synctest.Wait()
		assert.Empty(t, done, "loop returned with a state read in progress")
		close(db.resume)
		require.NoError(t, <-done)
	})
}

type panickingViewDB struct {
	kv.RwDB
	views int
	cause error
}

func (db *panickingViewDB) View(ctx context.Context, f func(kv.Tx) error) error {
	db.views++
	if db.views == 2 {
		panic(db.cause)
	}
	return db.RwDB.View(ctx, f)
}

func TestLoopPropagatesRetirementPanicWithStates(t *testing.T) {
	a, _ := antiquaryWithBlockSegments(t, 0, 0)
	a.states = true
	a.NotifyBackfilled()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		db := &pausedStateReadDB{RwDB: a.mainDB, started: make(chan struct{}), resume: make(chan struct{})}
		defer close(db.resume)
		defer cancel()
		a.ctx = ctx
		cause := errors.New("injected retirement panic")
		a.mainDB = &panickingViewDB{RwDB: db, cause: cause}
		recovered := make(chan any, 1)
		go func() {
			defer func() { recovered <- recover() }()
			assert.NoError(t, a.Loop())
		}()
		select {
		case <-db.started:
		case got := <-recovered:
			t.Fatalf("loop exited before state read: %v", got)
		case <-time.After(13 * time.Second):
			t.Fatal("state worker did not start")
		}
		time.Sleep(13 * time.Second)
		synctest.Wait()
		select {
		case got := <-recovered:
			require.Same(t, cause, got)
		default:
			require.FailNow(t, "retirement panic did not reach the Loop caller with a live context")
		}
	})
}

func TestLoopRemovesCoveredBlockSegmentsAtStartup(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, 20_000, logger)
	subSeg := writeStateFixture(t, dirs.Snap, "beaconblocks", 0, 10_000, logger)
	subIdx := strings.TrimSuffix(subSeg, ".seg") + ".idx"

	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	// A cursor past the visible tip keeps the startup reindex from reading the fixture as blocks.
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteLastBeaconSnapshot(tx, 20_000)
	}))

	ctx, cancel := context.WithCancel(t.Context())
	d := &recordingDownloader{}
	a := NewAntiquary(ctx, nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, d, db, nil, sn, nil, nil, logger, false, true, false, false, 0, nil, nil)
	a.NotifyBackfilled()

	done := make(chan error, 1)
	go func() { done <- a.Loop() }()
	require.Eventually(t, func() bool {
		_, err := os.Stat(subSeg)
		return errors.Is(err, os.ErrNotExist)
	}, 10*time.Second, 10*time.Millisecond, "the covered segment must be unlinked at startup")
	cancel()
	if err := <-done; err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}

	require.ElementsMatch(t, []string{filepath.Base(subSeg), filepath.Base(subIdx)}, d.deletedNames())
	require.NoFileExists(t, subIdx)
}

func writeBlobSegments(t *testing.T, dirs datadir.Dirs, to uint64, logger log.Logger) []string {
	t.Helper()
	var blobSegs []string
	for from := uint64(0); from < to; from += snaptype.CaplinMergeLimit {
		f, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BlobSidecars.FileName(version.ZeroVersion, from, from+snaptype.CaplinMergeLimit))
		require.True(t, ok)
		c, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
		require.NoError(t, err)
		require.NoError(t, c.AddWord(nil))
		require.NoError(t, c.Compress())
		c.Close()
		require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 0, dirs.Tmp, &background.Progress{}, log.LvlDebug, logger))
		blobSegs = append(blobSegs, f.Path)
	}
	return blobSegs
}

func TestPrunedNodeTellsDownloaderWhenItRetiresBlobSnapshots(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	d := &recordingDownloader{}
	a := newFreezeLoop(t, datadir.New(t.TempDir()), nil, d, false, false)
	blobs := writeBlobSegments(t, a.dirs, 2*limit, a.logger)
	require.NoError(t, a.sn.OpenFolder())

	require.NoError(t, a.RetireBlobSnapshotsBelow(limit))
	require.NoFileExists(t, blobs[0])
	require.FileExists(t, blobs[1])
	require.ElementsMatch(t, append(snaptype.BlobSidecars.IdxFileNames(0, limit), filepath.Base(blobs[0])), d.deletedNames())
}

func TestMergeBlocksMergesDumpedSegmentsIntoTheNextTier(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	blobSegs := writeBlobSegments(t, dirs, tier, logger)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var prevRoot common.Hash
		for slot := uint64(0); slot <= tier; slot += 500 {
			var root common.Hash
			binary.BigEndian.PutUint64(root[:], slot+1)
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
			if err := beacon_indicies.WriteParentBlockRoot(tx, root, prevRoot); err != nil {
				return err
			}
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), root[:]); err != nil {
				return err
			}
			prevRoot = root
		}
		return beacon_indicies.WriteHighestFinalized(tx, tier+safetyMargin)
	}))

	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	d := &recordingDownloader{}
	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, d, db, nil, sn, nil, nil, logger, false, true, false, true, 0, nil, nil)
	require.NoError(t, a.antiquate())
	require.NoError(t, a.mergeBlocks())

	subFiles := blockSegmentFiles(0, tier)
	require.ElementsMatch(t, subFiles, d.deletedNames())
	for _, f := range subFiles {
		require.NoFileExists(t, filepath.Join(dirs.Snap, f))
	}
	for _, f := range blobSegs {
		require.FileExists(t, f)
	}
	require.Contains(t, d.seededNames(), snaptype.BeaconBlocks.FileInfo(dirs.Snap, 0, tier).Name())

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BlobSidecars(), len(blobSegs))
	blocks := view.BeaconBlocks()
	require.Len(t, blocks, 1)
	require.Equal(t, uint64(0), blocks[0].From())
	require.Equal(t, uint64(tier), blocks[0].To())
	word, err := blocks[0].Get(54_500)
	require.NoError(t, err)
	require.Equal(t, uint64(54_501), binary.BigEndian.Uint64(word))
}

func antiquaryWithBlockSegments(t *testing.T, from, to uint64) (*Antiquary, *recordingDownloader) {
	t.Helper()
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	for ; from < to; from += snaptype.CaplinMergeLimit {
		writeStateFixture(t, dirs.Snap, "beaconblocks", from, from+snaptype.CaplinMergeLimit, logger)
	}

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, to+safetyMargin)
	}))

	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	d := &recordingDownloader{}
	return NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, d, db, nil, sn, nil, nil, logger, false, true, false, true, 0, nil, nil), d
}

func blockSegmentFiles(from, to uint64) []string {
	var files []string
	for ; from < to; from += snaptype.CaplinMergeLimit {
		segName := snaptype.BeaconBlocks.FileName(version.ZeroVersion, from, from+snaptype.CaplinMergeLimit)
		files = append(files, segName, strings.TrimSuffix(segName, ".seg")+".idx")
	}
	return files
}

func TestMergeBlocksMergesSegmentsOnDisk(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, 0, tier)

	require.NoError(t, a.mergeBlocks())

	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path)
	subFiles := blockSegmentFiles(0, tier)
	require.ElementsMatch(t, subFiles, d.deletedNames())
	for _, f := range subFiles {
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, f))
	}
}

func TestMergeBlocksMergesOneTierPerCall(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, 0, 2*tier)
	lowerSubFiles, upperSubFiles := blockSegmentFiles(0, tier), blockSegmentFiles(tier, 2*tier)

	require.NoError(t, a.mergeBlocks())

	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path)
	require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, tier, 2*tier).Path)
	require.ElementsMatch(t, lowerSubFiles, d.deletedNames())
	for _, f := range upperSubFiles {
		require.FileExists(t, filepath.Join(a.dirs.Snap, f))
	}

	require.NoError(t, a.mergeBlocks())

	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, tier, 2*tier).Path)
	require.ElementsMatch(t, append(lowerSubFiles, upperSubFiles...), d.deletedNames())
	for _, f := range upperSubFiles {
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, f))
	}
}

func TestMergeBlocksRollsBackAMergeItCouldNotSeed(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, 0, tier)
	injected := errors.New("injected")
	d.seedErr = injected
	merged := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path

	require.ErrorIs(t, a.mergeBlocks(), injected)
	require.NoFileExists(t, merged)
	require.NoFileExists(t, strings.TrimSuffix(merged, ".seg")+".idx")

	require.NoError(t, a.sn.OpenFolder())
	a.removeBlockOverlaps()
	for _, f := range blockSegmentFiles(0, tier) {
		require.FileExists(t, filepath.Join(a.dirs.Snap, f))
	}

	d.seedErr = nil
	require.NoError(t, a.mergeBlocks())
	require.FileExists(t, merged)
	require.Contains(t, d.seededNames(), filepath.Base(merged))
}

func blockDownloadNames(from, to uint64) []string {
	return []string{
		snaptype.BeaconBlocks.FileName(version.V1_0, from, to),
		snaptype.BeaconBlocks.IdxFileName(version.V1_0, from, to),
		snaptype.BeaconBlocks.FileName(version.V1_1, from, to),
		snaptype.BeaconBlocks.IdxFileName(version.V1_1, from, to),
	}
}

func TestPrunedNodeLeavesBlockSegmentsUnmerged(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked_%t", marked), func(t *testing.T) {
			a, d := antiquaryWithBlockSegments(t, 0, tier)
			a.blocks = false
			if marked {
				require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
			}
			require.NoError(t, a.mergeBlocks())
			require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path)
			require.ElementsMatch(t, blockSegmentFiles(0, tier), slices.Sorted(maps.Keys(localRangeFiles(t, a))))
			require.Empty(t, d.calls)
		})
	}
}

func TestMergeBlocksNeedsSnapgen(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, 0, tier)
	a.snapgen = false

	require.NoError(t, a.mergeBlocks())

	require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path)
	require.Empty(t, d.deletedNames())
}

func TestMergeBlocksSkipsARangeMissingItsLowestSegment(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, snaptype.CaplinMergeLimit, tier)

	require.NoError(t, a.mergeBlocks())

	require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, tier).Path)
	require.Empty(t, d.deletedNames())
	for _, f := range blockSegmentFiles(snaptype.CaplinMergeLimit, tier) {
		require.FileExists(t, filepath.Join(a.dirs.Snap, f))
	}
}

func TestMergeBlocksKeepsTheSegmentsBelowTheMergedRange(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a, d := antiquaryWithBlockSegments(t, snaptype.CaplinMergeLimit, 2*tier)

	require.NoError(t, a.mergeBlocks())

	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, tier, 2*tier).Path)
	require.ElementsMatch(t, blockSegmentFiles(tier, 2*tier), d.deletedNames())
	for _, f := range blockSegmentFiles(snaptype.CaplinMergeLimit, tier) {
		require.FileExists(t, filepath.Join(a.dirs.Snap, f))
	}
}

func TestAntiquateFillsAHoleWithoutRewritingTheSegmentAboveIt(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	var logs bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	dirs := datadir.New(t.TempDir())
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, limit, logger)
	above := writeStateFixture(t, dirs.Snap, "beaconblocks", 2*limit, 3*limit, logger)
	before, err := os.Stat(above)
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var prevRoot common.Hash
		for slot := uint64(limit); slot <= 3*limit; slot += 500 {
			var root common.Hash
			binary.BigEndian.PutUint64(root[:], slot+1)
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
			if err := beacon_indicies.WriteParentBlockRoot(tx, root, prevRoot); err != nil {
				return err
			}
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), root[:]); err != nil {
				return err
			}
			prevRoot = root
		}
		return beacon_indicies.WriteHighestFinalized(tx, 3*limit+safetyMargin)
	}))
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, nil, sn, nil, nil, logger, false, true, false, true, 0, nil, nil)
	require.NoError(t, a.antiquate())

	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(dirs.Snap, limit, 2*limit).Path)
	after, err := os.Stat(above)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after), "the indexed segment above the hole must not be dumped again")
	require.Zero(t, strings.Count(logs.String(), "canonicalHead="), "the segment above, not the canonical head, holds the bound")
}

func TestAntiquateWaitsUntilForkChoiceMarksTheRangeTail(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const head, tail = limit - 2, limit - 1
	for _, finalized := range []uint64{limit + safetyMargin, limit + safetyMargin + 1} {
		t.Run(fmt.Sprintf("finalized %d", finalized), func(t *testing.T) {
			var logs bytes.Buffer
			logger := log.New()
			logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
			dirs := datadir.New(t.TempDir())
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			var slots []uint64
			for slot := uint64(0); slot < head; slot += 500 {
				slots = append(slots, slot)
			}
			slots = append(slots, head, tail, limit)
			roots := make(map[uint64]common.Hash)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				var prevRoot common.Hash
				for _, slot := range slots {
					block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
					block.Block.Slot = slot
					block.Block.ParentRoot = prevRoot
					if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, slot <= head); err != nil {
						return err
					}
					root, err := block.Block.HashSSZ()
					if err != nil {
						return err
					}
					roots[slot], prevRoot = root, root
				}
				return beacon_indicies.WriteHighestFinalized(tx, finalized)
			}))
			sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())
			a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, nil, sn, nil, nil, logger, false, true, false, true, 0, nil, nil)

			require.NoError(t, a.antiquate())
			require.Zero(t, sn.BlocksAvailable(), "a range must not freeze before fork choice marks its tail canonical")
			require.Equal(t, 1, strings.Count(logs.String(), "canonicalHead=9998 freezeBound=10000"), "the wait for the canonical index must be reported")
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				body, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(tail, roots[tail]))
				if err != nil {
					return err
				}
				require.NotEmpty(t, body, "the block at slot %d must stay in the database", tail)
				return nil
			}))

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.MarkRootCanonical(tx, tail, roots[tail])
			}))
			a.lastCanonicalHeadCapLog = time.Time{}
			require.NoError(t, a.antiquate())
			require.Equal(t, uint64(limit-1), sn.BlocksAvailable())
			require.Equal(t, 1, strings.Count(logs.String(), "canonicalHead="), "a canonical index that reaches the bound is not reported")
			view := sn.View()
			defer view.Close()
			segment, ok := view.BeaconBlocksSegment(tail)
			require.True(t, ok)
			word, err := segment.Get(tail)
			require.NoError(t, err)
			require.NotEmpty(t, word, "the block at slot %d must be frozen", tail)
		})
	}
}

func TestAntiquateReportsTheCanonicalHeadOnlyWhenItHoldsBackASegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	t.Run("the margin holds the next segment", func(t *testing.T) {
		a, _ := antiquaryWithBlockSegments(t, 0, limit)
		var logs bytes.Buffer
		a.logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
		require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.MarkRootCanonical(tx, limit-1_000, common.Hash{1}); err != nil {
				return err
			}
			return beacon_indicies.WriteHighestFinalized(tx, limit+safetyMargin+5_000)
		}))

		require.NoError(t, a.antiquate())
		require.Equal(t, uint64(limit-1), a.sn.BlocksAvailable())
		require.Zero(t, strings.Count(logs.String(), "canonicalHead="), "the margin, not the canonical head, holds the next segment")
	})
	t.Run("the gap below the next indexed segment is shorter than a segment", func(t *testing.T) {
		var logs bytes.Buffer
		logger := log.New()
		logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
		dirs := datadir.New(t.TempDir())
		writeStateFixture(t, dirs.Snap, "beaconblocks", 0, limit, logger)
		writeStateFixture(t, dirs.Snap, "beaconblocks", limit+limit/2, 2*limit+limit/2, logger)
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.MarkRootCanonical(tx, limit-1, common.Hash{1}); err != nil {
				return err
			}
			return beacon_indicies.WriteHighestFinalized(tx, 2*limit+safetyMargin)
		}))
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
		t.Cleanup(sn.Close)
		require.NoError(t, sn.OpenFolder())
		a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, nil, sn, nil, nil, logger, false, true, false, true, 0, nil, nil)

		require.NoError(t, a.antiquate())
		require.Zero(t, strings.Count(logs.String(), "canonicalHead="), "no complete segment fits below the next indexed segment")
	})
}

func TestAntiquateKeepsTheSafetyMarginOnAYoungChain(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	a, _ := antiquaryWithBlockSegments(t, 0, 0)
	a.downloader = nil
	writeLocalRangeChain(t, a, localRangeSlots(0, limit, 500), common.Hash{})
	for _, tc := range []struct{ finalized, available uint64 }{
		{safetyMargin - 1, 0},
		{limit + safetyMargin - 1, 0},
		{limit + safetyMargin, limit - 1},
	} {
		setLocalFinalized(t, a, tc.finalized)
		require.NoError(t, a.antiquate())
		require.Equal(t, tc.available, a.sn.BlocksAvailable(), "finalized %d", tc.finalized)
	}
}

func pruneBlockRoot(slot uint64) common.Hash {
	return common.BytesToHash(dbutils.EncodeBlockNumber(slot + 1))
}

func seedPruneBlocks(t *testing.T, a *Antiquary, slots ...uint64) {
	t.Helper()
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		var parent common.Hash
		for _, slot := range slots {
			root := pruneBlockRoot(slot)
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), root[:]); err != nil {
				return err
			}
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
			if err := beacon_indicies.WriteParentBlockRoot(tx, root, parent); err != nil {
				return err
			}
			parent = root
		}
		return nil
	}))
}

func requirePruneBlocks(t *testing.T, a *Antiquary, want bool, reason string, slots ...uint64) {
	t.Helper()
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		for _, slot := range slots {
			roots, err := beacon_indicies.ReadBlockRootsAtSlot(tx, slot)
			require.NoError(t, err)
			require.Equal(t, want, len(roots) > 0, "%s: slot %d has %d rows", reason, slot, len(roots))
			if want {
				require.Equal(t, []common.Hash{pruneBlockRoot(slot)}, roots, "%s: roots at slot %d", reason, slot)
			}
		}
		return nil
	}))
}

func runStartupPrune(t *testing.T, a *Antiquary, cursor uint64) {
	t.Helper()
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteLastBeaconSnapshot(tx, cursor)
	}))
	a.NotifyBackfilled()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a.ctx = ctx
		done := make(chan error, 1)
		go func() { done <- a.Loop() }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Loop returned before cancellation: %v", err)
		default:
		}
		cancel()
		require.NoError(t, <-done)
	})
}

func TestLoopPrunesOnlyFromFirstVisibleBeaconSegment(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	for _, span := range [][2]uint64{{L, 2 * L}, {3 * L, 5 * L}} {
		from, end := span[0], span[1]
		t.Run(fmt.Sprintf("%d_to_%d", from, end), func(t *testing.T) {
			a, _ := antiquaryWithBlockSegments(t, from, end)
			seedPruneBlocks(t, a, 0, from/2, from-1, from, from+1, end-2, end-1, end, end+1)
			runStartupPrune(t, a, end)
			requirePruneBlocks(t, a, false, "covered rows must go", from, from+1, end-2)
			requirePruneBlocks(t, a, true, "the startup upper bound is exclusive", end-1, end, end+1)
			requirePruneBlocks(t, a, true, "rows below the first visible segment stay", from-1, from/2, 0)
		})
	}
}

func TestAntiquatePrunesOnlyFromFirstVisibleBeaconSegment(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	const from, dumpFrom uint64 = L, 3 * L
	a, _ := antiquaryWithBlockSegments(t, from, dumpFrom)
	to := dumpFrom + L
	covered := []uint64{from, dumpFrom - 1}
	for slot := dumpFrom; slot < to; slot += 500 {
		covered = append(covered, slot)
	}
	covered = append(covered, to-1)
	slots := append([]uint64{0, from / 2, from - 1}, covered...)
	seedPruneBlocks(t, a, append(slots, to, to+1)...)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, slot := range []uint64{from, to - 1} {
			sibling := pruneBlockRoot(slot)
			sibling[0] = 1
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, sibling), sibling[:]); err != nil {
				return err
			}
		}
		return beacon_indicies.WriteHighestFinalized(tx, to+safetyMargin)
	}))
	require.NoError(t, a.antiquate())
	view := a.sn.View()
	defer view.Close()
	segment, ok := view.BeaconBlocksSegment(to - 1)
	require.True(t, ok)
	body, err := segment.Get(to - 1)
	require.NoError(t, err)
	tail := pruneBlockRoot(to - 1)
	require.Equal(t, tail[:], body, "the dumped segment must contain its last block")
	requirePruneBlocks(t, a, false, "old and newly dumped rows must go", covered...)
	requirePruneBlocks(t, a, true, "the dump upper bound is exclusive", to, to+1)
	requirePruneBlocks(t, a, true, "rows below the first visible segment stay", from-1, from/2, 0)
}

func TestLoopPrunesArchiveBlocksFromSlotZero(t *testing.T) {
	for _, end := range []uint64{snaptype.CaplinMergeLimit, 2 * snaptype.CaplinMergeLimit} {
		t.Run(fmt.Sprint(end), func(t *testing.T) {
			a, _ := antiquaryWithBlockSegments(t, 0, end)
			seedPruneBlocks(t, a, 0, 1, end/2, end-2, end-1, end)
			runStartupPrune(t, a, end)
			requirePruneBlocks(t, a, false, "archive rows from zero must go", 0, 1, end/2, end-2)
			requirePruneBlocks(t, a, true, "the startup upper bound is exclusive", end-1, end)
		})
	}
}

func TestPruneReleasesViewBeforeSync(t *testing.T) {
	const end = 2 * snaptype.CaplinMergeLimit
	for _, pruned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pruned_%t", pruned), func(t *testing.T) {
			a, _ := antiquaryWithBlockSegments(t, 0, end)
			a.blocks = !pruned
			if pruned {
				a.sn.SetPruned()
			}
			first := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, snaptype.CaplinMergeLimit)
			injected := errors.New("injected sync failure")
			err := a.pruneVisibleBlocks(end, end-1, func(string) error {
				_, err := a.sn.RetireFilesBelow(snaptype.BeaconBlocks, snaptype.CaplinMergeLimit+1, nil)
				require.NoError(t, err)
				require.NoFileExists(t, first.Path)
				return injected
			})
			require.ErrorIs(t, err, injected)
		})
	}
}

func TestLoopSkipsTheSnapshotDirSyncWithNothingToPrune(t *testing.T) {
	a, _ := antiquaryWithBlockSegments(t, 0, 0)
	a.dirs.Snap = filepath.Join(a.dirs.Snap, "missing")
	runStartupPrune(t, a, 1)
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		cursor, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Zero(t, cursor, "the start-up prune must still write the snapshot cursor")
		return nil
	}))
}

func TestLoopPreservesBlocksWithoutVisibleBeaconSegments(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	a, _ := antiquaryWithBlockSegments(t, 2*L, 3*L)
	lower := writeStateFixture(t, t.TempDir(), "beaconblocks", 0, L, a.logger)
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if strings.Contains(r.Msg, "ahead of visible snapshots") {
			assert.NoError(t, os.Rename(lower, filepath.Join(a.dirs.Snap, filepath.Base(lower))))
			assert.NoError(t, a.sn.OpenFolder())
		}
		return true
	}, log.StreamHandler(io.Discard, log.LogfmtFormat())))
	slots := []uint64{0, L, 2 * L, 3*L - 3}
	seedPruneBlocks(t, a, slots...)
	runStartupPrune(t, a, 3*L+1)
	view := a.sn.View()
	defer view.Close()
	require.Empty(t, view.BeaconBlocks(), "the lower segment must hide the upper one")
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		cursor, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.EqualValues(t, 3*L+1, cursor, "a skipped prune must not move the snapshot cursor")
		return nil
	}))
	requirePruneBlocks(t, a, true, "no visible segment covers these rows", slots...)
}

func TestLoopKeepsBlocksInHoleWhenVisibleSegmentsShrink(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	a, _ := antiquaryWithBlockSegments(t, 2*L, 3*L)
	lower := writeStateFixture(t, t.TempDir(), "beaconblocks", 0, L, a.logger)
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if strings.Contains(r.Msg, "ahead of visible snapshots") {
			for _, path := range []string{strings.TrimSuffix(lower, ".seg") + ".idx", lower} {
				assert.NoError(t, os.Rename(path, filepath.Join(a.dirs.Snap, filepath.Base(path))))
			}
			assert.NoError(t, a.sn.OpenFolder())
		}
		return true
	}, log.StreamHandler(io.Discard, log.LogfmtFormat())))
	seedPruneBlocks(t, a, 0, L+500, 2*L)
	runStartupPrune(t, a, 3*L+1)
	view := a.sn.View()
	defer view.Close()
	segments := view.BeaconBlocks()
	require.Len(t, segments, 1)
	require.EqualValues(t, L, segments[0].To(), "the visible set must shrink below the indexed slot")
	requirePruneBlocks(t, a, true, "no file holds the hole slot", L+500)
}

func TestPostDumpPrunePreservesRowInNewSnapshotGap(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	const gapSlot = L + 500
	a, _ := antiquaryWithBlockSegments(t, 0, 0)
	var slots []uint64
	for slot := uint64(0); slot <= 4*L; slot += 500 {
		slots = append(slots, slot)
	}
	seedPruneBlocks(t, a, slots...)
	requirePruneBlocks(t, a, true, "before prune", gapSlot)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 4*L+safetyMargin)
	}))
	dump := func(from, to uint64) {
		t.Helper()
		require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, from, to, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	}
	dump(2*L, 3*L)
	require.NoError(t, a.sn.OpenFolder())
	require.EqualValues(t, 3*L-1, a.sn.BlocksAvailable())
	dump(0, L)
	require.NoError(t, a.antiquate())
	view := a.sn.View()
	defer view.Close()
	_, visible := view.BeaconBlocksSegment(gapSlot)
	require.False(t, visible)
	require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 3*L, 4*L).Path)
	requirePruneBlocks(t, a, true, "a skipped prune must keep every row", slots...)
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		cursor, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Zero(t, cursor, "a skipped prune must not move the snapshot cursor")
		return nil
	}))
}

func openLocalRangeNode(t *testing.T, dirs datadir.Dirs, db kv.RwDB, archive bool) *Antiquary {
	t.Helper()
	cfg, logger := &clparams.MainnetBeaconConfig, log.New()
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, logger)
	if !archive {
		sn.SetPruned()
	}
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	return NewAntiquary(t.Context(), nil, nil, nil, cfg, dirs, nil, db, nil, sn, nil, nil, logger, false, archive, false, true, 0, nil, nil)
}

func localRangeSlots(first, head, step uint64) []uint64 {
	var slots []uint64
	for slot := first; slot <= head; slot += step {
		slots = append(slots, slot)
	}
	return slots
}

func writeLocalRangeChain(t *testing.T, a *Antiquary, slots []uint64, parent common.Hash) {
	t.Helper()
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, slot := range slots {
			block := cltypes.NewSignedBeaconBlock(a.cfg, clparams.Phase0Version)
			block.Block.Slot, block.Block.ParentRoot = slot, parent
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
				return err
			}
			root, err := block.Block.HashSSZ()
			if err != nil {
				return err
			}
			parent = root
		}
		return nil
	}))
}

func setLocalFinalized(t *testing.T, a *Antiquary, slot uint64) {
	t.Helper()
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, slot)
	}))
}

func localRangeNode(t *testing.T, archive bool, slots []uint64, parent common.Hash, finalized uint64) *Antiquary {
	t.Helper()
	a := openLocalRangeNode(t, datadir.New(t.TempDir()), mdbxtest.NewTestDB(t, dbcfg.ChainDB), archive)
	writeLocalRangeChain(t, a, slots, parent)
	setLocalFinalized(t, a, finalized)
	return a
}

func localRangeBodies(t *testing.T, a *Antiquary) map[string][]byte {
	t.Helper()
	bodies := make(map[string][]byte)
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		return tx.ForEach(kv.BeaconBlocks, nil, func(k, v []byte) error {
			bodies[string(k)] = bytes.Clone(v)
			return nil
		})
	}))
	return bodies
}

func localRangeFiles(t *testing.T, a *Antiquary) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	entries, err := os.ReadDir(a.dirs.Snap)
	require.NoError(t, err)
	for _, entry := range entries {
		if strings.Contains(entry.Name(), "-beaconblocks.") {
			data, err := os.ReadFile(filepath.Join(a.dirs.Snap, entry.Name()))
			require.NoError(t, err)
			files[entry.Name()] = data
		}
	}
	return files
}

func requireLocalRanges(t *testing.T, a *Antiquary, from, to uint64, before map[string][]byte) {
	t.Helper()
	view := a.sn.View()
	defer view.Close()
	segments := view.BeaconBlocks()
	if want := int((to - from) / snaptype.CaplinMergeLimit); len(segments) != want {
		t.Fatalf("visible ranges for [%d,%d): got %d, want %d", from, to, len(segments), want)
	}
	files := localRangeFiles(t, a)
	require.ElementsMatch(t, blockSegmentFiles(from, to), slices.Sorted(maps.Keys(files)))
	for i, s := range segments {
		start := from + uint64(i)*snaptype.CaplinMergeLimit
		require.Equal(t, start, s.From())
		require.Equal(t, start+snaptype.CaplinMergeLimit, s.To())
	}
	after := localRangeBodies(t, a)
	for key, body := range before {
		slot := binary.BigEndian.Uint64([]byte(key))
		if slot < from || slot >= to {
			require.Truef(t, bytes.Equal(body, after[key]), "uncovered MDBX body at %d, got %d bytes", slot, len(after[key]))
			continue
		}
		segment, ok := view.BeaconBlocksSegment(slot)
		require.True(t, ok, "no visible beacon block segment at %d", slot)
		word, err := segment.Get(slot)
		require.NoError(t, err)
		require.Truef(t, bytes.Equal(body, word), "segment word at %d, got %d bytes, expected %d", slot, len(word), len(body))
	}
}

func dumpLocalRange(t *testing.T, a *Antiquary, from, to uint64) {
	t.Helper()
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, from, to, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	require.NoError(t, a.sn.OpenFolder())
	require.Equal(t, to-1, a.sn.BlocksAvailable())
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		_, _, err := beacon_indicies.PruneBlocksLimit(tx, from, to, snaptype.CaplinMergeLimit)
		return err
	}))
}

func TestPrivateFreezeKeepsForkBlocksByRoot(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(19_500, 51_000, 500), common.Hash{1}, 50_100)
			reader := freezeblocks.NewBeaconSnapshotReader(a.sn, nil, a.cfg)
			fork := cltypes.NewSignedBeaconBlock(a.cfg, version)
			fork.Block.Slot = 25_001
			require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.WriteBeaconBlockAndIndicies(tx, fork, false)
			}))
			root, err := fork.Block.HashSSZ()
			require.NoError(t, err)
			check := func(tx kv.Tx) error {
				block, err := reader.ReadBlockByRoot(t.Context(), tx, root)
				require.NoError(t, err)
				if assert.NotNil(t, block) {
					got, err := block.Block.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, root, got)
				}
				header, err := reader.ReadHeaderByRoot(t.Context(), tx, root)
				require.NoError(t, err)
				if assert.NotNil(t, header) {
					got, err := header.Header.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, root, got)
				}
				return nil
			}
			require.NoError(t, a.mainDB.View(t.Context(), check))
			require.NoError(t, a.antiquate())
			require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
			require.NoError(t, a.mainDB.View(t.Context(), check))
			require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.PruneBlocks(tx, fork.Block.Slot+1)
			}))
			require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
				block, err := reader.ReadBlockByRoot(t.Context(), tx, root)
				require.NoError(t, err)
				require.Nil(t, block)
				header, err := reader.ReadHeaderByRoot(t.Context(), tx, root)
				require.NoError(t, err)
				require.NotNil(t, header)
				require.Equal(t, fork.Block.Slot, header.Header.Slot)
				return nil
			}))
		})
	}
}

func TestPrivateFreezeRetryAfterFirstRenameFails(t *testing.T) {
	for _, archive := range []bool{false, true} {
		t.Run(fmt.Sprintf("archive_%t", archive), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(9_999, 52_000, 500), common.Hash{1}, 50_000)
			f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 10_000, 20_000)
			require.NoError(t, os.Mkdir(f.Path, 0o700))
			require.ErrorContains(t, a.antiquate(), "rename")
			require.NoError(t, dir.RemoveFile(f.Path))
			if archive {
				require.NoError(t, CheckPrivateMarker(a.dirs, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}))
				require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
				return
			}
			setLocalFinalized(t, a, 70_000)
			require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.PruneBlocks(tx, 15_000)
			}))
			before := localRangeBodies(t, a)
			require.NoError(t, a.antiquate())
			requireLocalRanges(t, a, 20_000, 50_000, before)
			require.EqualValues(t, 49_999, a.sn.BlocksAvailable())
		})
	}
}

func TestPrivateFreezeRetriesAfterPairSyncOrFolderOpenFails(t *testing.T) {
	for _, mode := range []string{"pair sync", "folder open", "missing index"} {
		for _, normalPrune := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_normal_prune_%t", mode, normalPrune), func(t *testing.T) {
				a := localRangeNode(t, false, localRangeSlots(19_999, 72_000, 500), common.Hash{1}, 50_000)
				before := localRangeBodies(t, a)
				injected := errors.New(mode)
				var invalid string
				if mode != "folder open" {
					failSync := func(path string) error {
						if _, err := os.Stat(filepath.Join(a.dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V1_1, 20_000, 30_000))); err == nil {
							return injected
						}
						return dir.FsyncDir(path)
					}
					err := a.antiquateWithSync(failSync)
					require.ErrorIs(t, err, injected)
				} else {
					invalid = snaptype.BeaconBlocks.FileName(version.V1_1, 40_000, 50_000)
					a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
						if r.Msg == "Generating idx for beaconblocks" {
							require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, invalid), []byte("broken"), 0o600))
						}
						return false
					}, log.DiscardHandler()))
					err := a.antiquate()
					require.Error(t, err)
				}
				require.Equal(t, before, localRangeBodies(t, a))
				f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 20_000, 30_000)
				index := filepath.Join(a.dirs.Snap, snaptype.BeaconBlocks.IdxFileName(f.Version, f.From, f.To))
				require.FileExists(t, f.Path)
				require.FileExists(t, index)
				if mode == "missing index" {
					require.NoError(t, dir.RemoveFile(index))
				}
				if invalid != "" {
					require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, invalid)))
				}
				if normalPrune {
					require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
						return beacon_indicies.PruneBlocks(tx, 25_000)
					}))
				}
				a.logger.SetHandler(log.DiscardHandler())
				require.NoError(t, a.antiquate())
				require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
				requirePruneBlocks(t, a, false, "after retry before head advance", 24_499, 29_499)
				require.FileExists(t, index)
				setLocalFinalized(t, a, 70_000)
				require.NoError(t, a.antiquate())
				require.EqualValues(t, 49_999, a.sn.BlocksAvailable())
			})
		}
	}
}

func TestPrivateFreezeRecoversUnderLargerMergedSegment(t *testing.T) {
	const from, to, larger, next = 30_000, 40_000, 100_000, 120_000
	source := localRangeNode(t, true, localRangeSlots(0, larger, 500), common.Hash{}, larger+safetyMargin)
	dumpLocalRange(t, source, 0, larger)
	require.NoError(t, source.mergeBlocks())
	merged := localRangeFiles(t, source)
	a := localRangeNode(t, false, localRangeSlots(0, next, 500), common.Hash{}, 50_000)
	before := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
	require.NoError(t, a.dumpPrivateRange(from, to, dir.FsyncDir))
	oldFiles := localRangeFiles(t, a)
	for name, data := range merged {
		require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, name), data, 0o600))
	}
	a.sn.Close()
	require.Contains(t, merged, snaptype.BeaconBlocks.FileInfo(source.dirs.Snap, 0, larger).Name())
	for start := range 2 {
		restart := newFreezeLoop(t, a.dirs, a.mainDB, &recordingDownloader{}, false, true)
		restart.NotifyBackfilled()
		require.NoError(t, withFreezeLoop(t, restart, func(t *testing.T) {
			advanceRetirementTick()
			if start == 0 {
				require.EqualValues(t, larger-1, restart.sn.BlocksAvailable())
				requireFrozenBlockReads(t, restart, before, 0, larger)
				setLocalFinalized(t, restart, next+safetyMargin)
				advanceRetirementTick()
			}
			require.EqualValues(t, next-1, restart.sn.BlocksAvailable())
			requireFrozenBlockReads(t, restart, before, 0, next)
			for name := range oldFiles {
				require.NoFileExists(t, filepath.Join(a.dirs.Snap, name))
			}
		}))
		restart.sn.Close()
	}
}

func TestPrunedLoopKeepsPublishedOverlapsWithoutStoredRetention(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(0, 32_000, 500), common.Hash{}, 30_000)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, 0, 10_000, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	addNewerBeaconPair(t, a, 0)
	wantFiles := localRangeFiles(t, a)
	a.sn.Close()

	d := &recordingDownloader{}
	restart := newFreezeLoop(t, a.dirs, a.mainDB, d, false, true)
	require.NoError(t, withFreezeLoop(t, restart, func(t *testing.T) {
		gotFiles := localRangeFiles(t, restart)
		require.NoFileExists(t, filepath.Join(restart.dirs.Snap, snaptype.PrivateMarkerName))
		require.ElementsMatch(t, slices.Sorted(maps.Keys(wantFiles)), slices.Sorted(maps.Keys(gotFiles)))
		require.True(t, maps.EqualFunc(wantFiles, gotFiles, bytes.Equal))
		assert.Empty(t, d.calls)
	}))
}

func TestPrivateFreezeExtendsLegacyMarker(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 41_999, 500), common.Hash{1}, 40_000+safetyMargin)
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n"), 0o600))
	require.NoError(t, a.antiquate())
	addNewerBeaconPair(t, a, 30_000)
	require.NoError(t, a.sn.OpenFolder())
	requireActiveBeaconPair(t, a.sn, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 30_000, 40_000))
}

func TestPrivateFreezeBelowPublishedVersions(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 61_999, 500), common.Hash{1}, 80_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, 40_000, 50_000, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	newer := addNewerBeaconPair(t, a, 40_000)
	require.NoError(t, a.antiquate())
	require.EqualValues(t, 59_999, a.sn.BlocksAvailable())
	a.sn.Close()
	restart := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, a.cfg, a.dirs, a.logger)
	defer restart.Close()
	restart.SetPruned()
	require.NoError(t, restart.BuildMissingIndices(t.Context(), a.logger))
	require.NoError(t, restart.OpenFolder())
	require.EqualValues(t, 59_999, restart.BlocksAvailable())
	require.Contains(t, restart.Files(), newer)
	addNewerBeaconPair(t, a, 30_000)
	require.NoError(t, restart.OpenFolder())
	requireActiveBeaconPair(t, restart, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 30_000, 40_000))
}

func addNewerBeaconPair(t *testing.T, a *Antiquary, from uint64) string {
	t.Helper()
	b := snaptype.BeaconBlocks
	v := b.Versions().Current
	to := from + snaptype.CaplinMergeLimit
	files := localRangeFiles(t, a)
	for _, name := range []string{b.FileName(v, from, to), b.IdxFileName(v, from, to)} {
		require.NotEmpty(t, files[name])
		newer := version.ReplaceVersion(name, v, v.BumpMinor())
		require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, newer), files[name], 0o600))
	}
	return b.FileName(v.BumpMinor(), from, to)
}

func TestFailedPrivateExtensionDoesNotClaimPublishedFiles(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 42_000, 500), common.Hash{1}, 60_000)
	deleteLocalCanonicalBody(t, a, 34_999)
	require.ErrorContains(t, a.antiquate(), "34999")
	require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
	writeStateFixture(t, a.dirs.Snap, "beaconblocks", 30_000, 40_000, a.logger)
	newer := addNewerBeaconPair(t, a, 30_000)
	require.NoError(t, a.sn.OpenFolder())
	require.Contains(t, a.sn.Files(), newer)
}

func TestPrivateFreezeKeepsNewerIndexDuringDownloadRemoval(t *testing.T) {
	const from, to = 20_000, 30_000
	a := localRangeNode(t, false, localRangeSlots(from-1, 32_000, 500), common.Hash{1}, 50_000)
	before := localRangeBodies(t, a)
	b := snaptype.BeaconBlocks
	idx := filepath.Join(a.dirs.Snap, b.IdxFileName(b.Versions().Current.BumpMinor(), from, to))
	a.downloader = &recordingDownloader{deleteFn: func([]string) error {
		return os.WriteFile(idx, []byte("published"), 0o600)
	}}
	err := a.dumpPrivateRange(from, to, dir.FsyncDir)
	require.NoError(t, err)
	data, err := os.ReadFile(idx)
	require.NoError(t, err)
	require.Equal(t, "published", string(data))
	require.NoError(t, a.reopenAndPruneBlocks(to))
	require.NoError(t, dir.RemoveFile(idx))
	requireLocalRanges(t, a, from, to, before)
}

func TestPrivateFreezeReopensReplacedSegment(t *testing.T) {
	const from, to = 20_000, 30_000
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed_open_%t", fail), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(from-1, 32_000, 500), common.Hash{1}, 50_000)
			a.RetentionStored = true
			path := writeStateFixture(t, a.dirs.Snap, "beaconblocks", from, to, a.logger)
			require.NoError(t, dir.RemoveFile(strings.TrimSuffix(path, ".seg")+".idx"))
			require.NoError(t, a.sn.OpenFolder())
			require.Zero(t, a.sn.BlocksAvailable())
			before := localRangeBodies(t, a)
			if fail {
				broken := snaptype.BeaconBlocks.FileName(snaptype.BeaconBlocks.Versions().Current, 0, snaptype.CaplinMergeLimit)
				syncCalls := 0
				require.ErrorContains(t, a.antiquateWithSync(func(snapDir string) error {
					syncCalls++
					if syncCalls == 2 {
						require.NoError(t, os.WriteFile(filepath.Join(snapDir, broken), []byte("blocked"), 0o600))
					}
					return dir.FsyncDir(snapDir)
				}), "OpenFolder")
				require.Equal(t, before, localRangeBodies(t, a))
				d, err := seg.NewDecompressor(path)
				require.NoError(t, err)
				count := d.Count()
				d.Close()
				require.EqualValues(t, to-from, count)
				require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, broken)))
			}
			require.NoError(t, a.antiquate())
			view := a.sn.View()
			segment, ok := view.BeaconBlocksSegment(from)
			defer view.Close()
			require.True(t, ok)
			require.EqualValues(t, to-from, segment.Src().Count())
			requireLocalRanges(t, a, from, to, before)
			a.snReader = freezeblocks.NewBeaconSnapshotReader(a.sn, getters.NewExecutionEngineReader(t.Context(), nil), a.cfg)
			requireFrozenBlockReads(t, a, before, from, to)
		})
	}
}

func TestPrivateFreezeMarksBeforeDownloadDrop(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	stop := errors.New("drop failed")
	a.downloader = &recordingDownloader{deleteFn: func([]string) error {
		present, err := snaptype.HasPrivateMarker(a.dirs.Snap)
		require.NoError(t, err)
		require.True(t, present)
		require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 20_000, 30_000).Path)
		return stop
	}}
	err := a.dumpPrivateRange(20_000, 30_000, dir.FsyncDir)
	require.ErrorIs(t, err, stop)
}

func TestPrivateFreezeInterruptedBeforeRename(t *testing.T) {
	const from, to = 20_000, 30_000
	a := localRangeNode(t, false, localRangeSlots(from-1, 32_000, 250), common.Hash{1}, 50_000)
	before := localRangeBodies(t, a)
	err := a.dumpPrivateRange(from, to, dir.FsyncDir)
	require.NoError(t, err)
	a.sn.Close()
	f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, from, to)
	idx := filepath.Join(a.dirs.Snap, snaptype.BeaconBlocks.IdxFileName(f.Version, from, to))
	require.NoError(t, dir.RemoveFile(idx))
	require.NoError(t, os.Rename(f.Path, f.Path+".tmp"))
	require.NoError(t, a.sn.RemoveOwnTmpFiles())
	require.NoFileExists(t, f.Path+".tmp")
	require.Equal(t, before, localRangeBodies(t, a))
	restart := newFreezeLoop(t, a.dirs, a.mainDB, &recordingDownloader{}, false, true)
	require.NoError(t, restart.antiquate())
	requireLocalRanges(t, restart, from, to, before)
	requireFrozenBlockReads(t, restart, before, from, to)
}

func TestPrivateFreezeReadsPublishedRangeAfterEarlierFileDisappears(t *testing.T) {
	const from, to, next = 30_000, 40_000, 50_000
	a := localRangeNode(t, false, localRangeSlots(from-1, next+2_000, 500), common.Hash{1}, next+safetyMargin)
	before := localRangeBodies(t, a)
	err := a.dumpPrivateRange(from, to, dir.FsyncDir)
	require.NoError(t, err)
	f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, from, to)
	require.NoError(t, dir.RemoveFile(f.Path))
	require.NoError(t, dir.RemoveFile(strings.TrimSuffix(f.Path, ".seg")+".idx"))
	dumpLocalRange(t, a, to, next)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, to, next, before)
	a.snReader = freezeblocks.NewBeaconSnapshotReader(a.sn, getters.NewExecutionEngineReader(t.Context(), nil), a.cfg)
	requireBlockReads(t, a, before, from, next, false)
}

func requireActiveBeaconPair(t *testing.T, sn *freezeblocks.CaplinSnapshots, f snaptype.FileInfo) {
	t.Helper()
	f.Version = f.Version.BumpMinor()
	view := sn.View()
	defer view.Close()
	segment, ok := view.BeaconBlocksSegment(f.From)
	require.True(t, ok)
	require.Equal(t, snaptype.BeaconBlocks.FileName(f.Version, f.From, f.To), segment.Src().FileName())
	require.Equal(t, snaptype.BeaconBlocks.IdxFileName(f.Version, f.From, f.To), segment.Src().Index().FileName())
}

func TestPrivateFreezeRejectsLostMarkerBeforePublication(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	a.RetentionStored = true
	before := localRangeBodies(t, a)
	writeStateFixture(t, a.dirs.Snap, "beaconblocks", 0, 100_000, a.logger)
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "Generating idx for beaconblocks" {
			require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName)))
		}
		return false
	}, log.DiscardHandler()))
	require.Error(t, a.antiquate())
	require.Equal(t, before, localRangeBodies(t, a))
	require.Zero(t, a.sn.BlocksAvailable())
}

func TestFailedPrivateDumpSkipsUnindexedFile(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 42_000, 500), common.Hash{1}, 60_000)
	a.RetentionStored = true
	path := writeStateFixture(t, a.dirs.Snap, "beaconblocks", 20_000, 30_000, a.logger)
	require.NoError(t, dir.RemoveFile(strings.TrimSuffix(path, ".seg")+".idx"))
	require.NoError(t, a.sn.OpenFolder())
	deleteLocalCanonicalBody(t, a, 24_499)
	require.NoError(t, a.antiquate())
	require.EqualValues(t, 39_999, a.sn.BlocksAvailable())
	require.FileExists(t, path)
}

func TestPrivateFreezeRetriesMarkerCommit(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 42_000, 500), common.Hash{1}, 50_000)
	blocked := filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName+".tmp")
	require.NoError(t, os.MkdirAll(filepath.Join(blocked, "occupied"), 0o700))
	before := localRangeBodies(t, a)
	require.ErrorContains(t, a.antiquate(), "private Caplin marker")
	require.Equal(t, before, localRangeBodies(t, a))
	require.NoError(t, dir.RemoveAll(blocked))
	setLocalFinalized(t, a, 60_000)
	require.NoError(t, a.antiquate())
	require.EqualValues(t, 39_999, a.sn.BlocksAvailable())
	requirePruneBlocks(t, a, false, "after retry", 24_499, 34_499)
}

func TestAntiquateWritesAllRangesFromFirstLocalCoverage(t *testing.T) {
	for _, tc := range []struct {
		slots      []uint64
		start, end uint64
		want       []uint64
	}{
		{localRangeSlots(12_345, 52_000, 500), 20_000, 50_000, []uint64{10_000, 20_000, 30_000, 40_000}},
		{localRangeSlots(1_234_567, 1_262_000, 419), 1_240_000, 1_260_000, []uint64{1_230_000, 1_240_000, 1_250_000}},
		{append([]uint64{11_217, 12_191}, localRangeSlots(20_157, 52_000, 487)...), 20_000, 50_000, []uint64{10_000, 20_000, 30_000, 40_000}},
	} {
		t.Run(fmt.Sprint(tc.slots[0]), func(t *testing.T) {
			a := localRangeNode(t, false, tc.slots, common.Hash{1}, tc.end+20_000)
			reads := &canonicalRootReadDB{RwDB: a.mainDB}
			a.mainDB = reads
			rows := localRangeBodies(t, a)
			err := a.antiquate()
			require.Equal(t, tc.want, reads.starts)
			require.NoErrorf(t, err, "first local range at %d", tc.start)
			requireLocalRanges(t, a, tc.start, tc.end, rows)
		})
	}
}

func TestPrivateFreezeWaitsBeforeWritingMarker(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(21_000, 51_000, 500), common.Hash{1}, 50_100)
	require.NoError(t, os.MkdirAll(filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName+".tmp", "occupied"), 0o700))
	var logs bytes.Buffer
	a.logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	require.NoError(t, a.antiquate())
	require.NotContains(t, logs.String(), "[Antiquary] Antiquating")
	require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
}

func TestPrivateFreezeKeepsOverlapsAfterFolderSyncError(t *testing.T) {
	a, d := antiquaryWithBlockSegments(t, 0, 10_000)
	a.blocks = false
	writeStateFixture(t, a.dirs.Snap, "beaconblocks", 0, 100_000, a.logger)
	require.NoError(t, a.sn.OpenFolder())
	covered := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, 10_000)
	a.removeBlockOverlapsWithSync(func(path string) error {
		require.Equal(t, a.dirs.Snap, path)
		return errors.New("sync failed")
	})
	require.FileExists(t, covered.Path)
	require.Empty(t, d.deletedNames())

	a.removeBlockOverlaps()
	_, err := os.Lstat(covered.Path)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ElementsMatch(t, blockSegmentFiles(0, 10_000), d.deletedNames())
}

func TestAntiquateSkipsRangeWithoutCanonicalPredecessor(t *testing.T) {
	for _, tc := range []struct {
		first, start uint64
		parent       common.Hash
	}{
		{20_000, 30_000, common.Hash{0x43}},
		{20_000, 30_000, common.Hash{}},
	} {
		t.Run(fmt.Sprintf("%d-parent-%x", tc.first, tc.parent[0]), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(tc.first, 51_900, 487), tc.parent, 70_000)
			rows := localRangeBodies(t, a)
			err := a.antiquate()
			require.NoErrorf(t, err, "skip the range with no predecessor for slot %d", tc.first)
			requireLocalRanges(t, a, tc.start, 50_000, rows)
		})
	}
}

func TestAntiquateWritesTrueMissedSlots(t *testing.T) {
	for _, missed := range []uint64{32_000, 38_500} {
		t.Run(fmt.Sprint(missed), func(t *testing.T) {
			slots := slices.DeleteFunc(localRangeSlots(12_000, 51_500, 500), func(s uint64) bool { return s == missed })
			if missed == 32_000 {
				i, _ := slices.BinarySearch(slots, missed+500)
				slots[i]++
			} else {
				slots = append(slots, missed-1, missed+1)
				slices.Sort(slots)
			}
			a := localRangeNode(t, false, slots, common.Hash{23}, 70_000)
			a.RetentionStored = true
			dumpLocalRange(t, a, 20_000, 30_000)
			rows := localRangeBodies(t, a)
			require.NoError(t, a.antiquate())
			requireLocalRanges(t, a, 20_000, 50_000, rows)
			view := a.sn.View()
			defer view.Close()
			s, ok := view.BeaconBlocksSegment(missed)
			require.True(t, ok, "missed slot %d must belong to a segment", missed)
			word, err := s.Get(missed)
			require.NoError(t, err)
			require.Empty(t, word, "missed slot %d", missed)
		})
	}
}

func deleteLocalCanonicalBody(t *testing.T, a *Antiquary, slot uint64) {
	t.Helper()
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		require.NoError(t, err)
		require.NotZero(t, root)
		key := dbutils.BlockBodyKey(slot, root)
		body, err := tx.GetOne(kv.BeaconBlocks, key)
		require.NoError(t, err)
		require.NotEmpty(t, body)
		return tx.Delete(kv.BeaconBlocks, key)
	}))
}

func privateResyncAdvice(a *Antiquary) string {
	return "remove " + filepath.Join(a.dirs.DataDir, "caplin") + ", the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in " + a.dirs.Snap + ")"
}

func requireRejectedLocalExtension(t *testing.T, a *Antiquary, slot uint64) {
	t.Helper()
	a.RetentionStored = true
	oldFiles, oldBodies := localRangeFiles(t, a), localRangeBodies(t, a)
	require.ElementsMatch(t, blockSegmentFiles(20_000, 30_000), slices.Sorted(maps.Keys(oldFiles)))
	marker := filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName)
	require.NoFileExists(t, marker)
	var compression bytes.Buffer
	failedFile := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 30_000, 40_000).Name()
	a.logger.SetHandler(log.MatchFilterHandler("file", failedFile+".tmp", log.StreamHandler(&compression, log.LogfmtFormat())))
	err := a.antiquate()
	if strings.Contains(compression.String(), "[Snapshot BeaconBlocks] Compress") {
		t.Errorf("compressed %s before rejecting slot %d", failedFile, slot)
	}
	files := localRangeFiles(t, a)
	if err == nil || !strings.Contains(err.Error(), privateResyncAdvice(a)) || !regexp.MustCompile(fmt.Sprintf(`\b%d\b`, slot)).MatchString(err.Error()) {
		t.Errorf("expected slot %d and resync instruction, got %v", slot, err)
	}
	require.NoFileExists(t, marker, "rejected extension published nothing")
	require.NoError(t, CheckPrivateMarker(a.dirs, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}))
	if !maps.EqualFunc(oldFiles, files, bytes.Equal) {
		t.Errorf("snapshot files changed after rejecting slot %d: %v", slot, slices.Sorted(maps.Keys(files)))
	}
	bodies := localRangeBodies(t, a)
	if !maps.EqualFunc(oldBodies, bodies, bytes.Equal) {
		t.Errorf("MDBX bodies changed after rejecting slot %d: had %d, got %d", slot, len(oldBodies), len(bodies))
	}
	view := a.sn.View()
	defer view.Close()
	segments := view.BeaconBlocks()
	require.Len(t, segments, 1)
	require.EqualValues(t, 20_000, segments[0].From())
	require.EqualValues(t, 30_000, segments[0].To())
}

func TestAntiquateRejectsMissingCanonicalBodyInNextRange(t *testing.T) {
	for _, slot := range []uint64{30_000, 30_500, 39_500} {
		t.Run(fmt.Sprint(slot), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(12_000, 52_000, 500), common.Hash{37}, 70_000)
			dumpLocalRange(t, a, 20_000, 30_000)
			deleteLocalCanonicalBody(t, a, slot)
			requireRejectedLocalExtension(t, a, slot)
		})
	}
}

func testWrongLocalParent(t *testing.T, target uint64) {
	t.Helper()
	for _, tc := range []struct{ first, finalized uint64 }{{12_000, 70_000}, {12_345, 70_000}, {12_179, 60_000}} {
		t.Run(fmt.Sprint(tc.first), func(t *testing.T) {
			slots := localRangeSlots(tc.first, 52_000, 500)
			a := localRangeNode(t, false, slots, common.Hash{37}, tc.finalized)
			dumpLocalRange(t, a, 20_000, 30_000)
			i, _ := slices.BinarySearch(slots, target)
			var earlierRoot common.Hash
			require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
				var err error
				earlierRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slots[i-2])
				return err
			}))
			require.NotZero(t, earlierRoot)
			writeLocalRangeChain(t, a, slots[i:], earlierRoot)
			requireRejectedLocalExtension(t, a, slots[i])
		})
	}
}

func TestAntiquateRejectsWrongFirstParentInNextRange(t *testing.T) {
	testWrongLocalParent(t, 30_000)
}

func TestAntiquateRejectsWrongSuccessorParentInNextRange(t *testing.T) {
	testWrongLocalParent(t, 40_000)
}

func requireNextRangeAfterRestart(t *testing.T, dirs datadir.Dirs, db kv.RwDB, start uint64, oldFiles map[string][]byte) {
	t.Helper()
	a := openLocalRangeNode(t, dirs, db, false)
	a.RetentionStored = true
	setLocalFinalized(t, a, start+40_000)
	rows := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, start, start+20_000, rows)
	files := localRangeFiles(t, a)
	for name, old := range oldFiles {
		require.Truef(t, bytes.Equal(old, files[name]), "%s changed on restart", name)
	}
}

func TestAntiquateRestartExtendsVisibleRangeWithoutSearchingBelow(t *testing.T) {
	for _, start := range []uint64{20_000, 40_000} {
		t.Run(fmt.Sprint(start), func(t *testing.T) {
			dirs, db := datadir.New(t.TempDir()), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			var oldFiles map[string][]byte
			t.Run("before-restart", func(t *testing.T) {
				a := openLocalRangeNode(t, dirs, db, false)
				writeLocalRangeChain(t, a, localRangeSlots(0, start+22_000, 467), common.Hash{})
				setLocalFinalized(t, a, start+30_000)
				dumpLocalRange(t, a, start, start+10_000)
				oldFiles = localRangeFiles(t, a)
			})
			requireNextRangeAfterRestart(t, dirs, db, start, oldFiles)
		})
	}
}

func TestAntiquateArchiveKeepsSlotZeroStart(t *testing.T) {
	a := localRangeNode(t, true, localRangeSlots(12_345, 51_900, 487), common.Hash{13}, 70_000)
	rows := localRangeBodies(t, a)
	err := a.antiquate()
	require.EqualError(t, err, "skipped too many blocks in a row during snapshot generation, range 0-10000 at slot 1000")
	require.NotErrorIs(t, err, freezeblocks.ErrBeaconBlocksData)
	requireLocalRanges(t, a, 0, 0, rows)
}

func TestAntiquateStartsAtLinkedGenesisInBothModes(t *testing.T) {
	for _, archive := range []bool{false, true} {
		for _, step := range []uint64{373, 500} {
			t.Run(fmt.Sprintf("archive-%t-step-%d", archive, step), func(t *testing.T) {
				a := localRangeNode(t, archive, localRangeSlots(0, 51_500, step), common.Hash{}, 70_000)
				rows := localRangeBodies(t, a)
				require.NoError(t, a.antiquate())
				requireLocalRanges(t, a, 0, 50_000, rows)
			})
		}
	}
}

func TestAntiquateSkipsRangeWithInvalidGenesis(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(0, 51_500, 493), common.Hash{0x51}, 70_000)
	rows := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, 10_000, 50_000, rows)
}

func TestDumpRejectsZeroParentAtNonGenesisSlotZeroRange(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(17, 10_500, 487), common.Hash{}, 70_000)
	err := a.dumpPrivateRange(0, snaptype.CaplinMergeLimit, dir.FsyncDir)
	require.ErrorContains(t, err, "first canonical block at slot 17 is not genesis")
	require.NoFileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, snaptype.CaplinMergeLimit).Path)
}

func TestAntiquateRetriesEmptySearchAtFinalizedBound(t *testing.T) {
	for _, tc := range []struct{ first, bad1, bad2, start uint64 }{
		{12_345, 22_345, 36_845, 40_000},
		{23_701, 31_701, 44_201, 50_000},
	} {
		t.Run(fmt.Sprint(tc.first), func(t *testing.T) {
			slots := localRangeSlots(tc.first, tc.start+12_000, 500)
			a := localRangeNode(t, false, slots, common.Hash{17}, tc.start+20_000)
			deleteLocalCanonicalBody(t, a, tc.bad1)
			deleteLocalCanonicalBody(t, a, tc.bad2)
			rows := localRangeBodies(t, a)
			require.NoErrorf(t, a.antiquate(), "no eligible range below %d", tc.start)
			requireLocalRanges(t, a, 0, 0, rows)
			require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), "marker after a search that dumped no range")
			setLocalFinalized(t, a, tc.start+30_000)
			require.NoError(t, a.antiquate())
			requireLocalRanges(t, a, tc.start, tc.start+10_000, rows)
			require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
		})
	}
}

func TestAntiquateRemovesMarkerLeftWithoutSegments(t *testing.T) {
	for _, tc := range []struct {
		name  string
		slots []uint64
	}{
		{"empty-canonical", nil},
		{"range-wait", append(localRangeSlots(0, 9_998, 500), 9_999)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := localRangeNode(t, false, tc.slots, common.Hash{}, 70_000)
			marker := filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName)
			require.NoError(t, os.WriteFile(marker, []byte("private\n"), 0o600))
			require.NoError(t, a.antiquate())
			require.Empty(t, localRangeFiles(t, a))
			require.NoFileExists(t, marker, "marker left without a beacon block segment")
		})
	}
}

func TestStaleMarkerWithOnlyPublishedSegmentsIsRemoved(t *testing.T) {
	for _, nextFreeze := range []bool{true, false} {
		t.Run(fmt.Sprintf("next-freeze-%t", nextFreeze), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(19_999, 51_999, 500), common.Hash{1}, 70_000)
			a.RetentionStored = true
			dumpLocalRange(t, a, 20_000, 30_000)
			marker := filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName)
			require.NoError(t, os.WriteFile(marker, []byte("private\n30000\n"), 0o600))
			if nextFreeze {
				deleteLocalCanonicalBody(t, a, 34_999)
				require.ErrorContains(t, a.antiquate(), "34999")
				require.NoFileExists(t, marker, "marker left with only published segments")
			}
			require.NoError(t, CheckPrivateMarker(a.dirs, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}))
			require.NoFileExists(t, marker, "marker left with only published segments")
		})
	}
}

func TestMarkerStaysWhenFirstPrivateSegmentIsGoneAndLaterSegmentRemains(t *testing.T) {
	for _, mode := range []string{"archive", "freeze"} {
		t.Run(mode, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n30000\n"), 0o600))
			writeStateFixture(t, dirs.Snap, "beaconblocks", 40_000, 50_000, log.New())

			if mode == "archive" {
				archive := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}
				assert.ErrorContains(t, CheckPrivateMarker(dirs, archive), "rejects --caplin.blocks-archive")
			} else {
				a := openLocalRangeNode(t, dirs, mdbxtest.NewTestDB(t, dbcfg.ChainDB), false)
				require.NoError(t, a.antiquate())
			}
			require.FileExists(t, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
		})
	}
}

func TestFreezeKeepsMarkerForEmptyOrUnparseableBlockSegments(t *testing.T) {
	name := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 40_000, 50_000)
	for _, tc := range []struct {
		name, file string
		data       []byte
	}{
		{"empty", name, nil},
		{"unparseable prefix", "backup-" + name, []byte{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n30000\n"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, tc.file), tc.data, 0o600))
			a := openLocalRangeNode(t, dirs, mdbxtest.NewTestDB(t, dbcfg.ChainDB), false)

			require.NoError(t, a.antiquate())
			require.FileExists(t, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
		})
	}
}

func TestPrivateFreezeDropsPublishedDownloads(t *testing.T) {
	const from, to = 20_000, 30_000
	node := func(t *testing.T, step uint64) *Antiquary {
		return localRangeNode(t, false, localRangeSlots(from-1, 32_000, step), common.Hash{1}, 50_000)
	}
	source := node(t, 250)
	dumpLocalRange(t, source, from, to)
	src := source.dirs.Snap
	published := localRangeFiles(t, source)
	local := node(t, 500)
	dumpLocalRange(t, local, from, to)
	private := localRangeFiles(t, local)
	segName := snaptype.BeaconBlocks.FileName(version.V1_1, from, to)
	idxName := snaptype.BeaconBlocks.IdxFileName(version.V1_1, from, to)
	torrents := downloader.NewAtomicTorrentFS(src)
	var pair []dbservices.DownloadRequest
	for _, name := range []string{idxName, segName} {
		require.False(t, bytes.Equal(private[name], published[name]))
		_, err := downloader.BuildTorrentIfNeed(t.Context(), name, src, torrents)
		require.NoError(t, err)
		spec, err := torrents.LoadByName(name)
		require.NoError(t, err)
		pair = append(pair, dbservices.DownloadRequest{Path: name, TorrentHash: spec.InfoHash.HexString()})
	}

	for _, mode := range []string{"metainfo", "verify", "index transfer", "segment transfer", "no freeze"} {
		t.Run(mode, func(t *testing.T) {
			a := node(t, 500)
			a.RetentionStored = true
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			signal := sync.OnceFunc(func() { close(started) })
			items := pair[:1]
			hold := "/" + idxName + ".torrent"
			switch mode {
			case "index transfer":
				hold = "/" + idxName
			case "segment transfer":
				hold, items = "/"+segName, pair[1:]
			case "no freeze":
				items = pair
			}
			files := http.FileServer(http.Dir(src))
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == hold {
					signal()
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			require.NoError(t, os.MkdirAll(a.dirs.Log, 0o755))
			cfg, err := downloadercfg.New(t.Context(), a.dirs, "", log.LvlInfo, 0, 0, nil, "testnet", false,
				downloadercfg.NewCfgOpts{DisableTrackers: g.Some(true), Verify: mode == "verify"})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, cfg.CloseTorrentLogFile()) })
			cfg.ClientConfig.DisableUTP = true
			cfg.WebSeedUrls = []string{webseed.URL + "/"}
			opened, indexed := make(chan struct{}, 1), make(chan struct{})
			if mode == "verify" {
				cfg.ClientConfig.Slogger = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
					Level: slog.LevelDebug,
					ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
						if a.Key == slog.MessageKey && a.Value.String() == "opened file torrent storage" {
							opened <- struct{}{}
							select {
							case <-indexed:
							case <-ctx.Done():
							}
						}
						return a
					},
				}))
			}
			d, err := downloader.New(t.Context(), cfg, log.New())
			require.NoError(t, err)
			t.Cleanup(d.Close)
			server, err := downloader.NewGrpcServer(d)
			require.NoError(t, err)
			a.downloader = downloader.NewRpcClient(downloader.DirectGrpcServerClient(server), a.dirs.Snap)
			var downloadErr error
			done := make(chan struct{})
			go func() {
				defer close(done)
				downloadErr = snapshotsync.RequestSnapshotsDownload(ctx, items, a.downloader, "test")
			}()
			select {
			case <-started:
			case <-done:
				t.Fatalf("download ended before %s: %v", hold, downloadErr)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mode == "no freeze" {
				close(release)
				<-done
				require.NoError(t, downloadErr)
				got := localRangeFiles(t, a)
				for _, item := range pair {
					require.True(t, bytes.Equal(published[item.Path], got[item.Path]), item.Path)
				}
				return
			}

			idx := filepath.Join(a.dirs.Snap, idxName)
			var indexing bool
			a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
				if r.Msg == "Generating idx for beaconblocks" && !indexing {
					indexing = true
					assert.FileExists(t, filepath.Join(a.dirs.Snap, segName))
					assert.Zero(t, len(d.TorrentClient().Torrents()), "download still registered during indexing")
					close(release)
					select {
					case <-done:
					case <-opened:
					case <-ctx.Done():
						t.Error(ctx.Err())
					}
					assert.NoFileExists(t, idx)
				}
				return false
			}, log.StreamHandler(io.Discard, log.LogfmtFormat())))
			require.NoError(t, a.antiquate())
			require.True(t, indexing)
			close(indexed)
			<-done
			assert.ErrorContains(t, downloadErr, "torrent unexpectedly closed")
			if mode == "metainfo" || mode == "verify" {
				dst := downloader.NewAtomicTorrentFS(a.dirs.Snap)
				require.Eventually(t, func() bool {
					spec, err := dst.LoadByName(idxName)
					return err == nil && spec.InfoHash.HexString() == pair[0].TorrentHash
				}, 5*time.Second, 10*time.Millisecond)
			}
			require.NoFileExists(t, idx+".part")
			got := localRangeFiles(t, a)
			for _, item := range pair {
				require.True(t, bytes.Equal(private[item.Path], got[item.Path]), "%s changed, matches published bytes: %t", item.Path, bytes.Equal(published[item.Path], got[item.Path]))
			}
		})
	}
}

func TestPrivateFreezeClearsPublishedIndexesBeforeIndexing(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	var indexes []string
	for _, v := range []version.Version{version.V1_0, version.V1_1} {
		idx := filepath.Join(a.dirs.Snap, snaptype.BeaconBlocks.IdxFileName(v, 20_000, 30_000))
		require.NoError(t, os.WriteFile(idx, []byte("published"), 0o600))
		indexes = append(indexes, idx)
	}
	var indexing bool
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "Generating idx for beaconblocks" {
			indexing = true
			for _, idx := range indexes {
				assert.NoFileExists(t, idx)
			}
		}
		return false
	}, log.StreamHandler(io.Discard, log.LogfmtFormat())))
	require.NoError(t, a.antiquate())
	require.True(t, indexing)
}

type failingUpdateDB struct {
	kv.RwDB
	cause error
}

func (db *failingUpdateDB) Update(context.Context, func(kv.RwTx) error) error {
	return db.cause
}

func TestPrivateFreezeRecoversAfterPublicationFailures(t *testing.T) {
	const from, to = 20_000, 30_000
	for _, mode := range []string{"dump", "rename", "index", "pre sync", "pair sync", "open", "prune"} {
		t.Run(mode, func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(19_999, 52_000, 500), common.Hash{1}, 50_000)
			before := localRangeBodies(t, a)
			injected := errors.New(mode)
			var err error
			switch mode {
			case "dump":
				ctx, cancel := context.WithCancel(a.ctx)
				defer cancel()
				a.ctx = ctx
				a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Msg == "[Antiquary] Antiquating" {
						cancel()
					}
					return false
				}, log.DiscardHandler()))
				err = a.antiquate()
			case "rename":
				f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, from, to)
				require.NoError(t, os.Mkdir(f.Path, 0o700))
				err = a.antiquate()
				require.NoError(t, dir.RemoveAll(f.Path))
			case "index":
				ctx, cancel := context.WithCancel(a.ctx)
				defer cancel()
				a.ctx = ctx
				a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Msg == "Generating idx for beaconblocks" {
						cancel()
					}
					return false
				}, log.DiscardHandler()))
				err = a.antiquate()
			case "pre sync", "pair sync":
				syncs := 0
				err = a.antiquateWithSync(func(path string) error {
					syncs++
					if (mode == "pre sync" && syncs == 1) || (mode == "pair sync" && syncs == 2) {
						return injected
					}
					return dir.FsyncDir(path)
				})
			case "prune":
				base := a.mainDB
				a.mainDB = &failingUpdateDB{RwDB: base, cause: injected}
				err = a.antiquate()
				a.mainDB = base
			case "open":
				invalid := snaptype.BeaconBlocks.FileName(version.V1_1, 40_000, 50_000)
				a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Msg == "Generating idx for beaconblocks" {
						require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, invalid), []byte("broken"), 0o600))
					}
					return false
				}, log.DiscardHandler()))
				err = a.antiquate()
				require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, invalid)))
			}
			switch mode {
			case "pre sync", "pair sync", "prune":
				require.ErrorIs(t, err, injected)
			case "dump", "index":
				require.ErrorIs(t, err, context.Canceled)
			case "rename":
				require.ErrorContains(t, err, "rename")
			case "open":
				require.Error(t, err)
			}
			require.Equal(t, before, localRangeBodies(t, a))
			a.sn.Close()
			restart := newFreezeLoop(t, a.dirs, a.mainDB, &recordingDownloader{}, false, true)
			require.NoError(t, withFreezeLoop(t, restart, func(t *testing.T) {
				if mode == "pair sync" || mode == "open" || mode == "prune" {
					requireFrozenBlockReads(t, restart, before, from, to)
				}
				setLocalFinalized(t, restart, 70_000)
				restart.NotifyBackfilled()
				advanceRetirementTick()
				require.EqualValues(t, 49_999, restart.sn.BlocksAvailable())
				requireBlockReads(t, restart, before, 0, 52_001, false)
				requireFrozenBlockReads(t, restart, before, 20_000, 50_000)
			}))
		})
	}
}

func TestPrivateFreezeStopsWhenDroppingDownloadsFails(t *testing.T) {
	injected := errors.New("drop failed")
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	a.downloader = &recordingDownloader{deleteErr: injected}
	require.ErrorIs(t, a.antiquate(), injected)
	require.Empty(t, localRangeFiles(t, a))
	require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
}

func TestPrivateSegmentKeepsMarkerAfterFreeze(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	a := localRangeNode(t, false, localRangeSlots(0, tier, 500), common.Hash{}, tier+safetyMargin)
	a.RetentionStored = true
	dumpLocalRange(t, a, 0, 30_000)
	require.NoError(t, a.antiquate())
	segment := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 30_000, 40_000).Path
	require.FileExists(t, segment)
	a.sn.Close()
	archive := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}
	require.ErrorContains(t, CheckPrivateMarker(a.dirs, archive), "--caplin.blocks-archive")
	require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
}

func TestFreezeSkipsRangeDiscoveredOnReopen(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 61_999, 500), common.Hash{1}, 80_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, 40_000, 50_000, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	deleteLocalCanonicalBody(t, a, 44_999)
	require.Equal(t, uint64(29_999), a.sn.BlocksAvailable())

	require.NoError(t, a.antiquate())
	require.Equal(t, uint64(59_999), a.sn.BlocksAvailable())
}

func TestFailedDumpBelowAPublishedSegmentLeavesNoMarker(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(12_000, 52_000, 500), common.Hash{37}, 70_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), a.mainDB, 40_000, 50_000, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
	require.NoError(t, a.sn.OpenFolder())
	deleteLocalCanonicalBody(t, a, 34_500)
	require.ErrorContains(t, a.antiquate(), "at slot 34500 has no body")
	require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), "marker left by a dump that published nothing")
	require.NoError(t, CheckPrivateMarker(a.dirs, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}))
}

func TestFailedDumpKeepsMarkerWhenSegmentRemainsOnDisk(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	a.ctx = ctx
	segment := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 20_000, 30_000)
	linked := filepath.Join(a.dirs.Snap, "v1.1-000020000-000030000-beaconblocks.seg")
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "[Snapshot BeaconBlocks] Compress" {
			require.NoError(t, os.Link(segment.Path+".tmp", linked))
			cancel()
		}
		return false
	}, log.StreamHandler(io.Discard, log.LogfmtFormat())))

	err := a.antiquate()
	require.ErrorContains(t, err, "idx: context canceled")
	require.ErrorIs(t, err, context.Canceled)
	require.NoFileExists(t, segment.Path)
	require.FileExists(t, linked)
	require.ErrorContains(t, CheckPrivateMarker(a.dirs, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}), "private Caplin marker")
	require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
}

func TestFailedDumpKeepsMarkerWhenItCannotRemoveAReplacement(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	a.RetentionStored = true
	snap := a.dirs.Snap
	segment := writeStateFixture(t, snap, "beaconblocks", 20_000, 30_000, a.logger)
	blocked := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(blocked, filepath.Base(segment), "occupied"), 0o700))
	t.Chdir(snap)
	a.dirs.Snap = "."
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	a.ctx = ctx
	a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "Generating idx for beaconblocks" {
			t.Chdir(blocked)
			a.dirs.Snap = snap
			cancel()
		}
		return false
	}, log.DiscardHandler()))

	err := a.antiquate()
	require.ErrorIs(t, err, context.Canceled)
	var removeErr *os.PathError
	require.ErrorAs(t, err, &removeErr)
	require.Equal(t, "remove", removeErr.Op)
	require.Equal(t, filepath.Base(segment), removeErr.Path)
	d, err := seg.NewDecompressor(segment)
	require.NoError(t, err)
	defer d.Close()
	require.EqualValues(t, snaptype.CaplinMergeLimit, d.Count())
	require.FileExists(t, filepath.Join(snap, snaptype.PrivateMarkerName))
}

func TestAntiquateFirstRangeWaitsForCanonicalSuccessor(t *testing.T) {
	for _, tc := range []struct{ step, successor uint64 }{{500, 10_000}, {441, 14_217}} {
		t.Run(fmt.Sprint(tc.successor), func(t *testing.T) {
			slots := append(localRangeSlots(0, 9_998, tc.step), 9_999)
			a := localRangeNode(t, false, slots, common.Hash{}, 70_000)
			rows := localRangeBodies(t, a)
			require.NoError(t, a.antiquate())
			requireLocalRanges(t, a, 0, 0, rows)
			var last common.Hash
			require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
				var err error
				last, err = beacon_indicies.ReadCanonicalBlockRoot(tx, 9_999)
				return err
			}))
			require.NotZero(t, last)
			writeLocalRangeChain(t, a, []uint64{tc.successor}, last)
			rows = localRangeBodies(t, a)
			require.NoError(t, a.antiquate())
			requireLocalRanges(t, a, 0, 10_000, rows)
		})
	}
}

func TestAntiquateStopsAtBrokenExtensionAfterFirstLocalDump(t *testing.T) {
	for _, slot := range []uint64{31_345, 38_845} {
		t.Run(fmt.Sprint(slot), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(12_345, 51_900, 500), common.Hash{31}, 70_000)
			deleteLocalCanonicalBody(t, a, slot)
			before := localRangeBodies(t, a)
			err := a.antiquate()
			require.Errorf(t, err, "expected an extension failure at %d, got %v", slot, err)
			require.ErrorContains(t, err, fmt.Sprintf("at slot %d has no body", slot))
			require.ErrorContains(t, err, privateResyncAdvice(a))
			requireLocalRanges(t, a, 20_000, 30_000, before)
			require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), "marker after a published range")
		})
	}
}

func TestAntiquateRejectsWrongInteriorParentInNextRange(t *testing.T) {
	testWrongLocalParent(t, 34_500)
}

func TestAntiquateRejectsOverlongMissedRunInNextRange(t *testing.T) {
	for _, prev := range []uint64{31_000, 37_500} {
		t.Run(fmt.Sprint(prev), func(t *testing.T) {
			slots := slices.DeleteFunc(localRangeSlots(12_000, 52_000, 500), func(slot uint64) bool {
				return prev < slot && slot <= prev+1_001
			})
			slots = append(slots, prev+1_002)
			slices.Sort(slots)
			a := localRangeNode(t, false, slots, common.Hash{53}, 70_000)
			dumpLocalRange(t, a, 20_000, 30_000)
			requireRejectedLocalExtension(t, a, prev+1_001)
		})
	}
}

func TestAntiquateSearchesWithOnlyBlobSegmentsVisible(t *testing.T) {
	for _, tc := range []struct{ first, start uint64 }{{12_345, 20_000}, {28_273, 30_000}} {
		t.Run(fmt.Sprint(tc.first), func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(tc.first, 52_000, 500), common.Hash{11}, 70_000)
			writeStateFixture(t, a.dirs.Snap, "blobsidecars", 0, snaptype.CaplinMergeLimit, a.logger)
			require.NoError(t, a.sn.BuildMissingIndices(t.Context(), a.logger))
			require.NoError(t, a.sn.OpenFolder())
			view := a.sn.View()
			blobs, blocks := len(view.BlobSidecars()), len(view.BeaconBlocks())
			view.Close()
			require.Equal(t, 1, blobs)
			require.Zero(t, blocks)
			rows := localRangeBodies(t, a)
			require.NoErrorf(t, a.antiquate(), "first local range at %d with only a blob segment", tc.start)
			requireLocalRanges(t, a, tc.start, 50_000, rows)
		})
	}
}

func TestAntiquateSearchPastEmptyRange(t *testing.T) {
	slots := append([]uint64{19_999}, localRangeSlots(30_011, 42_011, 500)...)
	a := localRangeNode(t, false, slots, common.Hash{1}, 60_000)
	rows := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, 30_000, 40_000, rows)
}

func TestAntiquateSearchStartsAtFirstRetainedBody(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(1_000, 52_000, 500), common.Hash{1}, 70_000)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		_, _, err := beacon_indicies.PruneBlocksLimit(tx, 0, 30_000, snaptype.CaplinMergeLimit)
		return err
	}))
	rows := localRangeBodies(t, a)
	reads := &canonicalRootReadDB{RwDB: a.mainDB}
	a.mainDB = reads
	require.NoError(t, a.antiquate())
	require.Equal(t, []uint64{30_000, 40_000}, reads.starts)
	requireLocalRanges(t, a, 30_000, 50_000, rows)
}

func TestAntiquateSearchKeepsTheRangeOfAMissedBoundarySlot(t *testing.T) {
	slots := append(localRangeSlots(1_000, 29_500, 500), localRangeSlots(30_001, 52_000, 500)...)
	a := localRangeNode(t, false, slots, common.Hash{1}, 70_000)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		_, _, err := beacon_indicies.PruneBlocksLimit(tx, 0, 30_000, snaptype.CaplinMergeLimit)
		return err
	}))
	rows := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, 30_000, 50_000, rows)
}

func TestAntiquateSearchSkipsAnIncompleteFirstRange(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(1_000, 52_000, 500), common.Hash{1}, 70_000)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		_, _, err := beacon_indicies.PruneBlocksLimit(tx, 0, 35_000, snaptype.CaplinMergeLimit)
		return err
	}))
	rows := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	requireLocalRanges(t, a, 40_000, 50_000, rows)
}

func TestAntiquateEmptyExtensionWithKnownSuccessor(t *testing.T) {
	slots := append(localRangeSlots(19_999, 29_999, 500), 40_017)
	a := localRangeNode(t, false, slots, common.Hash{1}, 60_000)
	dumpLocalRange(t, a, 20_000, 30_000)
	requireRejectedLocalExtension(t, a, 31_000)
}

func TestAntiquateWaitsWithOnlyForkAtBoundary(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 39_999, 500), common.Hash{1}, 60_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		b := cltypes.NewSignedBeaconBlock(a.cfg, clparams.Phase0Version)
		b.Block.Slot = 40_000
		parent, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 39_999)
		if err != nil {
			return err
		}
		b.Block.ParentRoot = parent
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, false)
	}))
	err := a.antiquate()
	if tip := a.sn.BlocksAvailable(); err != nil || tip != 29_999 {
		t.Fatalf("no canonical successor: tip=%d err=%v", tip, err)
	}
}

func TestAntiquateRejectsDetachedExtension(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 29_999, 500), common.Hash{1}, 60_000)
	dumpLocalRange(t, a, 20_000, 30_000)
	restarted := openLocalRangeNode(t, a.dirs, mdbxtest.NewTestDB(t, dbcfg.ChainDB), false)
	restarted.RetentionStored = true
	writeLocalRangeChain(t, restarted, localRangeSlots(30_017, 40_017, 500), common.Hash{0xda})
	setLocalFinalized(t, restarted, 60_000)
	err := restarted.antiquate()
	if err == nil {
		t.Fatalf("published detached block at slot 30017: tip=%d", restarted.sn.BlocksAvailable())
	}
	require.ErrorContains(t, err, "30017")
	require.ErrorContains(t, err, privateResyncAdvice(a))
}

func TestAntiquatePrunesPublishedRangeBeforeRetry(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 51_999, 500), common.Hash{1}, 70_000)
	deleteLocalCanonicalBody(t, a, 34_999)
	for range 2 {
		err := a.antiquate()
		require.ErrorContains(t, err, "34999")
		require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
		requirePruneBlocks(t, a, false, "after each attempt", 24_999)
	}
	require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), "marker after a retry over published segments")
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.GreaterOrEqual(t, progress, uint64(29_999))
		return nil
	}))
}

func TestAntiquateOperationalErrors(t *testing.T) {
	for _, mode := range []string{"cancel", "rename", "index"} {
		t.Run(mode, func(t *testing.T) {
			a := localRangeNode(t, false, localRangeSlots(19_999, 40_499, 500), common.Hash{1}, 60_000)
			a.RetentionStored = true
			dumpLocalRange(t, a, 20_000, 30_000)
			switch mode {
			case "cancel":
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				a.ctx = ctx
				a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Msg == "[Antiquary] Antiquating" {
						cancel()
					}
					return false
				}, log.StreamHandler(&bytes.Buffer{}, log.LogfmtFormat())))
			case "rename", "index":
				path := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 30_000, 40_000).Path
				if mode == "index" {
					path = strings.TrimSuffix(path, ".seg") + ".idx"
				}
				require.NoError(t, os.Mkdir(path, 0o700))
			}
			err := a.antiquate()
			switch mode {
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			case "index":
				require.ErrorContains(t, err, "idx:")
			case "rename":
				require.ErrorContains(t, err, "rename:")
			}
			if strings.Contains(err.Error(), privateResyncAdvice(a)) {
				t.Fatalf("operational error advises removal: %v", err)
			}
		})
	}
}

func TestAntiquateRejectsALastBlockTheSuccessorDoesNotName(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 40_499, 500), common.Hash{1}, 60_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		b := cltypes.NewSignedBeaconBlock(a.cfg, clparams.Phase0Version)
		b.Block.Slot, b.Block.ProposerIndex = 39_999, 1
		var err error
		b.Block.ParentRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, 39_499)
		if err != nil {
			return err
		}
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, true)
	}))
	require.ErrorContains(t, a.antiquate(), "40499")
	h, _, _, err := a.sn.ReadHeader(39_999, nil)
	require.NoError(t, err)
	require.Nil(t, h)
}

func TestAntiquateWaitsBeforeRejectingUnclosedRange(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 29_999, 500), common.Hash{1}, 60_000)
	a.RetentionStored = true
	dumpLocalRange(t, a, 20_000, 30_000)
	writeLocalRangeChain(t, a, localRangeSlots(30_499, 39_999, 500), common.Hash{0xf1})
	if err := a.antiquate(); err != nil {
		t.Fatalf("range has no canonical successor: got %v", err)
	}
	require.EqualValues(t, 29_999, a.sn.BlocksAvailable())
}

func TestAntiquateArchiveKeepsFailedBatchUnpublished(t *testing.T) {
	a := localRangeNode(t, true, localRangeSlots(0, 50_000, 500), common.Hash{}, 70_000)
	deleteLocalCanonicalBody(t, a, 14_500)
	err := a.antiquate()
	require.ErrorContains(t, err, "at slot 14500 has no body")
	view := a.sn.View()
	defer view.Close()
	if count := len(view.BeaconBlocks()); count != 0 {
		t.Fatalf("failed archive batch published %d segments, tip=%d", count, a.sn.BlocksAvailable())
	}
}

func newFreezeLoop(t *testing.T, dirs datadir.Dirs, db kv.RwDB, downloader *recordingDownloader, archive, generate bool) *Antiquary {
	t.Helper()
	cfg, logger := &clparams.MainnetBeaconConfig, log.New()
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, logger)
	if !archive {
		sn.SetPruned()
	}
	t.Cleanup(sn.Close)
	el := getters.NewExecutionEngineReader(t.Context(), nil)
	el.SetBeaconChainConfig(cfg)
	reader := freezeblocks.NewBeaconSnapshotReader(sn, el, cfg)
	return NewAntiquary(t.Context(), nil, nil, nil, cfg, dirs, downloader, db, nil, sn, reader, nil, logger, false, archive, false, generate, 0, nil, nil)
}

func withFreezeLoop(t *testing.T, a *Antiquary, check func(*testing.T)) error {
	t.Helper()
	var loopErr error
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		a.ctx = ctx
		done := make(chan error, 1)
		go func() { done <- a.Loop() }()
		defer func() { cancel(); loopErr = <-done }()
		synctest.Wait()
		check(t)
	})
	if errors.Is(loopErr, context.Canceled) {
		return nil
	}
	return loopErr
}

func advanceRetirementTick() {
	time.Sleep(12 * time.Second)
	synctest.Wait()
}

func isolatedFreezeCase(t *testing.T, name string, run func(*testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		const key = "ERIGON_TEST_FREEZE_LOOP"
		if os.Getenv(key) == t.Name() {
			run(t)
			return
		}
		parts := strings.Split(t.Name(), "/")
		for i, part := range parts {
			parts[i] = "^" + regexp.QuoteMeta(part) + "$"
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=45s", "-test.run="+strings.Join(parts, "/"))
		tmp := t.TempDir()
		cmd.Env = append(os.Environ(), key+"="+t.Name(), "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	})
}

func testFreezeRange(t *testing.T, check func(*testing.T, *Antiquary, *recordingDownloader, uint64, uint64)) {
	t.Helper()
	for _, tc := range []struct{ first, from, step uint64 }{
		{12_357, 20_000, 397},
		{34_329, 40_000, 673},
	} {
		isolatedFreezeCase(t, fmt.Sprint(tc.first), func(t *testing.T) {
			to := tc.from + snaptype.CaplinMergeLimit
			d := &recordingDownloader{}
			a := newFreezeLoop(t, datadir.New(t.TempDir()), mdbxtest.NewTestDB(t, dbcfg.ChainDB), d, false, true)
			writeLocalRangeChain(t, a, localRangeSlots(tc.first, to+15_000, tc.step), common.Hash{byte(tc.step)})
			setLocalFinalized(t, a, to+safetyMargin)
			check(t, a, d, tc.from, to)
		})
	}
}

func TestPrunedLoopFreezesBlocksWithACorruptStateSegment(t *testing.T) {
	testFreezeRange(t, func(t *testing.T, a *Antiquary, _ *recordingDownloader, from, to uint64) {
		a.stateSn = openStateSnapshots(t, a.dirs, mergeStateGetters())
		state := snaptype.BalancesDump.FileInfo(a.dirs.SnapCaplin, 0, 1_000)
		require.NoError(t, os.WriteFile(state.Path, []byte("corrupt"), 0o600))
		a.NotifyBackfilled()
		require.NoError(t, withFreezeLoop(t, a, func(t *testing.T) {
			advanceRetirementTick()
		}))
		require.FileExists(t, snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, from, to).Path)
		require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
	})
}

func TestPrunedLoopMarksFirstFreezeWithoutSeeding(t *testing.T) {
	testFreezeRange(t, func(t *testing.T, a *Antiquary, d *recordingDownloader, from, to uint64) {
		require.False(t, a.RetentionStored)
		marker := filepath.Join(a.dirs.Snap, "caplin-private.txt")
		before := localRangeBodies(t, a)
		require.Same(t, d, a.downloader)
		var atCompress, atIndex bool
		a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
			switch r.Msg {
			case "[Snapshot BeaconBlocks] Compress":
				if !atCompress {
					assert.NoFileExists(t, marker)
					atCompress = true
				}
			case "Generating idx for beaconblocks":
				assert.FileExists(t, marker)
				atIndex = true
			}
			return false
		}, log.StreamHandler(io.Discard, log.LogfmtFormat())))
		require.NoError(t, withFreezeLoop(t, a, func(t *testing.T) {
			advanceRetirementTick()
			require.Empty(t, localRangeFiles(t, a), "dumped before backfill")
			a.NotifyBackfilled()
			advanceRetirementTick()
			requireLocalRanges(t, a, from, to, before)
			require.True(t, atCompress && atIndex, "compression observed=%t indexing observed=%t", atCompress, atIndex)
			require.FileExists(t, marker)
			_, _, parsed := snaptype.ParseFileName(a.dirs.Snap, filepath.Base(marker))
			require.False(t, parsed, "private marker parsed as a snapshot")
			next := to + snaptype.CaplinMergeLimit
			setLocalFinalized(t, a, next+safetyMargin)
			advanceRetirementTick()
			require.Equal(t, next-1, a.sn.BlocksAvailable(), "next eligible range after finalization advanced")
			requireFrozenBlockReads(t, a, before, from, next)
			require.Equal(t, []string{"delete", "delete"}, d.calls)
			require.ElementsMatch(t, blockDownloadNames(from, to), d.deleted[0])
			require.ElementsMatch(t, blockDownloadNames(to, next), d.deleted[1])
		}))
	})
}

func requireFrozenBlockReads(t *testing.T, a *Antiquary, before map[string][]byte, from, to uint64) {
	t.Helper()
	requireBlockReads(t, a, before, from, to, true)
}

func requireBlockReads(t *testing.T, a *Antiquary, before map[string][]byte, from, to uint64, frozen bool) {
	t.Helper()
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		checked := 0
		for _, key := range slices.Sorted(maps.Keys(before)) {
			slot := binary.BigEndian.Uint64([]byte(key))
			if slot < from || slot >= to {
				continue
			}
			root := common.BytesToHash([]byte(key)[8:])
			present, err := tx.Has(kv.BeaconBlocks, []byte(key))
			require.NoError(t, err)
			if frozen && present {
				t.Fatalf("slot %d still has its MDBX body", slot)
			}
			bySlot, err := a.snReader.ReadBlockBySlot(t.Context(), tx, slot)
			require.NoError(t, err)
			byRoot, err := a.snReader.ReadBlockByRoot(t.Context(), tx, root)
			require.NoError(t, err)
			for _, block := range []*cltypes.SignedBeaconBlock{bySlot, byRoot} {
				require.NotNil(t, block, "missing frozen block at %d with root %x", slot, root)
				require.Equal(t, slot, block.Block.Slot)
				got, err := block.Block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, root, common.Hash(got), "frozen slot %d", slot)
			}
			checked++
		}
		require.Greater(t, checked, 1)
		return nil
	}))
}

func TestPrunedRestartIndexesFrozenBlocksWithSnapgenOff(t *testing.T) {
	for _, missingIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing_index_%t", missingIndex), func(t *testing.T) {
			testFreezeRange(t, func(t *testing.T, previous *Antiquary, _ *recordingDownloader, from, to uint64) {
				before := localRangeBodies(t, previous)
				require.NoError(t, previous.antiquate())
				require.Equal(t, to-1, previous.sn.BlocksAvailable())
				requireFrozenBlockReads(t, previous, before, from, to)
				files := localRangeFiles(t, previous)
				previous.sn.Close()
				require.FileExists(t, filepath.Join(previous.dirs.Snap, snaptype.PrivateMarkerName))
				idx := strings.TrimSuffix(snaptype.BeaconBlocks.FileInfo(previous.dirs.Snap, from, to).Path, ".seg") + ".idx"
				if missingIndex {
					require.NoError(t, dir.RemoveFile(idx))
					require.NoError(t, previous.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
						for key := range before {
							slot := binary.BigEndian.Uint64([]byte(key))
							if slot >= from && slot < to {
								if err := tx.Delete(kv.BlockRootToSlot, []byte(key)[8:]); err != nil {
									return err
								}
							}
						}
						return beacon_indicies.WriteLastBeaconSnapshot(tx, from)
					}))
				}
				setLocalFinalized(t, previous, to+snaptype.CaplinMergeLimit+safetyMargin)
				d := &recordingDownloader{}
				restart := newFreezeLoop(t, previous.dirs, previous.mainDB, d, false, false)
				require.NoError(t, withFreezeLoop(t, restart, func(t *testing.T) {
					if got := restart.sn.BlocksAvailable(); got != to-1 {
						t.Fatalf("opened snapshot tip=%d before backfill, want %d", got, to-1)
					}
					require.FileExists(t, idx)
					restart.NotifyBackfilled()
					advanceRetirementTick()
					requireFrozenBlockReads(t, restart, before, from, to)
					now := localRangeFiles(t, restart)
					require.ElementsMatch(t, slices.Sorted(maps.Keys(files)), slices.Sorted(maps.Keys(now)))
					name := snaptype.BeaconBlocks.FileInfo(previous.dirs.Snap, from, to).Name()
					require.Equal(t, files[name], now[name])
					require.Empty(t, d.calls)
				}))
			})
		})
	}
}

func TestPrunedRestartAdvancesAfterNormalPruneWithMissedBoundary(t *testing.T) {
	for _, tc := range []struct {
		prune uint64
		slots []uint64
	}{
		{30_000, append(localRangeSlots(19_999, 29_999, 500), localRangeSlots(30_499, 72_000, 500)...)},
		{35_000, localRangeSlots(19_999, 72_000, 500)},
		{29_992, append(localRangeSlots(19_999, 29_999, 500), localRangeSlots(30_499, 72_000, 500)...)},
	} {
		t.Run(fmt.Sprint(tc.prune), func(t *testing.T) {
			previous := localRangeNode(t, false, tc.slots, common.Hash{1}, 50_000)
			previous.snReader = freezeblocks.NewBeaconSnapshotReader(previous.sn, getters.NewExecutionEngineReader(t.Context(), nil), previous.cfg)
			before := localRangeBodies(t, previous)
			require.NoError(t, previous.antiquate())
			requireFrozenBlockReads(t, previous, before, 20_000, 30_000)
			require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), previous.mainDB, 60_000, 70_000, previous.sn.Salt, previous.dirs, 1, log.LvlDebug, previous.logger))
			require.NoError(t, previous.sn.OpenFolder())
			oldPair := blockSegmentFiles(20_000, 30_000)
			laterPair := blockSegmentFiles(60_000, 70_000)
			oldFiles := localRangeFiles(t, previous)
			previous.sn.Close()
			restart := newFreezeLoop(t, previous.dirs, previous.mainDB, &recordingDownloader{}, false, false)
			cfg := clparams.MainnetBeaconConfig
			cfg.SlotsPerEpoch = 8
			head := tc.slots[len(tc.slots)-1]
			head -= head % cfg.SlotsPerEpoch
			cfg.MinEpochsForBlockRequestsConfig = head/cfg.SlotsPerEpoch - tc.prune/cfg.SlotsPerEpoch
			restart.cfg = &cfg
			restart.currentSlot = func() uint64 { return head }
			restart.snReader = freezeblocks.NewBeaconSnapshotReader(restart.sn, getters.NewExecutionEngineReader(t.Context(), nil), restart.cfg)
			require.Equal(t, tc.prune, restart.cfg.BlockServeRangeStartSlot(head))
			require.NoError(t, restart.sn.OpenFolder())
			require.NoError(t, restart.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.PruneBlocks(tx, tc.prune)
			}))
			setLocalFinalized(t, restart, 70_000)
			restart.snapgen = true
			restart.NotifyBackfilled()
			require.NoError(t, restart.antiquate())
			require.EqualValues(t, 49_999, restart.sn.BlocksAvailable())
			requireBlockReads(t, restart, before, tc.prune, 72_001, false)
			requireFrozenBlockReads(t, restart, before, 40_000, 50_000)
			files := localRangeFiles(t, restart)
			for _, name := range laterPair {
				require.NotEmpty(t, oldFiles[name])
				require.Equal(t, oldFiles[name], files[name])
			}
			if tc.prune > 30_000 {
				for _, name := range oldPair {
					require.NoFileExists(t, filepath.Join(restart.dirs.Snap, name))
				}
			} else {
				for _, name := range oldPair {
					require.NotEmpty(t, oldFiles[name])
					require.Equal(t, oldFiles[name], files[name])
				}
			}
		})
	}
}

func TestPrivateFreezeKeepsRetainedRangeAfterMissingBody(t *testing.T) {
	const head = uint64(50_016)
	slots := append(localRangeSlots(0, 50_000, 500), 10_001, head)
	slices.Sort(slots)
	a := localRangeNode(t, false, slots, common.Hash{}, 10_000+safetyMargin)
	a.currentSlot = func() uint64 { return head }
	require.Zero(t, a.cfg.BlockServeRangeStartSlot(head))
	before := localRangeBodies(t, a)
	require.NoError(t, a.antiquate())
	oldFiles := localRangeFiles(t, a)
	require.ElementsMatch(t, blockSegmentFiles(0, 10_000), slices.Sorted(maps.Keys(oldFiles)))
	setLocalFinalized(t, a, 50_000)
	deleteLocalCanonicalBody(t, a, 10_000)
	err := a.antiquate()
	require.Equal(t, oldFiles, localRangeFiles(t, a))
	require.ErrorIs(t, err, freezeblocks.ErrBeaconBlocksData)
	require.ErrorContains(t, err, privateResyncAdvice(a))
	a.snReader = freezeblocks.NewBeaconSnapshotReader(a.sn, getters.NewExecutionEngineReader(t.Context(), nil), a.cfg)
	requireFrozenBlockReads(t, a, before, 0, 10_000)
}

func TestPrivateFreezeResumesAfterPublishedRange(t *testing.T) {
	a, before, orphan := privateFreezePublishedRangeFixture(t, 15_008)
	a.RetentionStored = true
	oldFiles := localRangeFiles(t, a)
	blocksAvailable := a.sn.BlocksAvailable()
	injected := errors.New("downloader unreachable")
	d := &recordingDownloader{deleteErr: injected}
	a.downloader = d
	assert.ErrorIs(t, a.antiquate(), injected)
	require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
	require.Equal(t, oldFiles, localRangeFiles(t, a))
	require.Equal(t, blocksAvailable, a.sn.BlocksAvailable())
	d.deleteErr = nil
	reads := &canonicalRootReadDB{RwDB: a.mainDB}
	a.mainDB = reads
	require.NoError(t, a.antiquate())
	require.Equal(t, []uint64{20_000}, reads.starts)
	require.NotEmpty(t, d.deleted)
	require.ElementsMatch(t, append(blockSegmentFiles(0, 10_000), orphan), d.deleted[0])
	for name := range oldFiles {
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, name))
	}
	requireFrozenBlockReads(t, a, before, 20_000, 30_000)
	require.NoError(t, a.antiquate())
	requireFrozenBlockReads(t, a, before, 20_000, 30_000)
	a.sn.Close()
	restart := newFreezeLoop(t, a.dirs, a.mainDB, &recordingDownloader{}, false, true)
	restart.RetentionStored = true
	restart.cfg = a.cfg
	restart.currentSlot = a.currentSlot
	restart.snReader = freezeblocks.NewBeaconSnapshotReader(restart.sn, getters.NewExecutionEngineReader(t.Context(), nil), restart.cfg)
	require.NoError(t, restart.sn.OpenFolder())
	require.NoError(t, restart.antiquate())
	requireFrozenBlockReads(t, restart, before, 20_000, 30_000)
}

func TestPrivateFreezeClosesFilesBeforeRemoval(t *testing.T) {
	for _, mode := range []string{"stall_index", "replacement_segment"} {
		isolatedFreezeCase(t, mode, func(t *testing.T) {
			var a *Antiquary
			if mode == "stall_index" {
				a, _, _ = privateFreezePublishedRangeFixture(t, 15_008)
			} else {
				a = localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
				path := writeStateFixture(t, a.dirs.Snap, "beaconblocks", 20_000, 30_000, a.logger)
				require.NoError(t, dir.RemoveFile(strings.TrimSuffix(path, ".seg")+".idx"))
				require.NoError(t, a.sn.OpenFolder())
			}
			a.RetentionStored = true
			writeBlobSegments(t, a.dirs, 10_000, a.logger)
			require.NoError(t, a.sn.OpenFolder())
			require.EqualValues(t, 10_000, a.sn.FrozenBlobs())
			var old *snapshotsync.DirtySegment
			a.sn.WalkDirtySegments(snaptype.CaplinEnums.BeaconBlocks, func(s *snapshotsync.DirtySegment) bool {
				old = s
				return false
			})
			require.NotNil(t, old)
			segment, index := old.Decompressor, old.Index()
			require.True(t, segment.IsOpen())
			require.Equal(t, mode == "stall_index", index.IsOpen())
			path := segment.FilePath()
			if index != nil {
				path = index.FilePath()
			}

			trace, handler := dbg.TraceDeletion, log.Root().GetHandler()
			defer func() {
				dbg.TraceDeletion = trace
				log.Root().SetHandler(handler)
			}()
			dbg.TraceDeletion = true
			var observed bool
			log.Root().SetHandler(log.FilterHandler(func(r *log.Record) bool {
				if r.Msg == "[removing] removing file" && slices.Contains(r.Ctx, any(path)) {
					observed = true
					assert.False(t, segment.IsOpen(), "segment open before removing %s", path)
					assert.False(t, index.IsOpen(), "index open before removing %s", path)
					assert.EqualValues(t, 10_000, a.sn.FrozenBlobs())
				}
				return true
			}, handler))
			require.NoError(t, a.antiquate())
			require.True(t, observed)
		})
	}
}

func TestPrivateFreezeRetriesPartialStallRemoval(t *testing.T) {
	a, before, orphan := privateFreezePublishedRangeFixture(t, 15_008)
	a.RetentionStored = true
	blocked := filepath.Join(a.dirs.Snap, orphan+".torrent")
	a.downloader = &recordingDownloader{deleteFn: func([]string) error {
		require.EqualValues(t, 9_999, a.sn.BlocksAvailable())
		require.NoError(t, dir.RemoveFile(blocked))
		return os.MkdirAll(filepath.Join(blocked, "occupied"), 0o700)
	}}
	require.ErrorContains(t, a.antiquate(), filepath.Base(blocked))
	requireFrozenBlockReads(t, a, before, 0, 10_000)
	require.NoError(t, dir.RemoveAll(blocked))
	a.downloader = &recordingDownloader{}
	require.NoError(t, a.antiquate())
	requireFrozenBlockReads(t, a, before, 20_000, 30_000)
	for _, name := range blockSegmentFiles(0, 10_000) {
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, name))
	}
}

func TestPrivateFreezeRetriesFailedReplacementRemoval(t *testing.T) {
	isolatedFreezeCase(t, "unindexed", func(t *testing.T) {
		a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
		a.RetentionStored = true
		before := localRangeBodies(t, a)
		path := writeStateFixture(t, a.dirs.Snap, "beaconblocks", 20_000, 30_000, a.logger)
		require.NoError(t, dir.RemoveFile(strings.TrimSuffix(path, ".seg")+".idx"))
		require.NoError(t, a.sn.OpenFolder())
		injected := errors.New("downloader unreachable")
		a.downloader = &recordingDownloader{deleteErr: injected}
		require.ErrorIs(t, a.antiquate(), injected)
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
		a.downloader = &recordingDownloader{}
		orphan := filepath.Join(a.dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V1_0, 20_000, 30_000))
		require.NoError(t, os.WriteFile(orphan, nil, 0o600))
		trace, handler := dbg.TraceDeletion, log.Root().GetHandler()
		defer func() {
			dbg.TraceDeletion = trace
			log.Root().SetHandler(handler)
		}()
		dbg.TraceDeletion = true
		log.Root().SetHandler(log.FilterHandler(func(r *log.Record) bool {
			if r.Msg == "[removing] removing file" && slices.Contains(r.Ctx, any(orphan)) {
				log.Root().SetHandler(handler)
				require.NoError(t, dir.RemoveFile(orphan))
				require.NoError(t, os.MkdirAll(filepath.Join(orphan, "occupied"), 0o700))
			}
			return true
		}, handler))
		require.ErrorContains(t, a.antiquate(), filepath.Base(orphan))
		require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
		require.FileExists(t, path)
		require.Equal(t, before, localRangeBodies(t, a))
		require.NoError(t, dir.RemoveAll(orphan))
		require.NoError(t, a.antiquate())
		view := a.sn.View()
		defer view.Close()
		require.Len(t, view.BeaconBlocks(), 1)
		require.EqualValues(t, 10_000, view.BeaconBlocks()[0].Src().Count())
		requireLocalRanges(t, a, 20_000, 30_000, before)
	})
}

func privateFreezePublishedRangeFixture(t *testing.T, floor uint64) (*Antiquary, map[string][]byte, string) {
	t.Helper()
	const head = uint64(50_016)
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 32
	cfg.MinEpochsForBlockRequestsConfig = head/cfg.SlotsPerEpoch - floor/cfg.SlotsPerEpoch
	slots := append(localRangeSlots(0, 50_000, 500), head)
	slices.Sort(slots)
	a := localRangeNode(t, false, slots, common.Hash{}, 50_000)
	a.cfg = &cfg
	a.currentSlot = func() uint64 { return head }
	require.Equal(t, floor, a.cfg.BlockServeRangeStartSlot(head))
	a.snReader = freezeblocks.NewBeaconSnapshotReader(a.sn, getters.NewExecutionEngineReader(t.Context(), nil), a.cfg)
	before := localRangeBodies(t, a)
	dumpLocalRange(t, a, 0, 10_000)
	require.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.PruneBlocks(tx, floor)
	}))
	published := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, 10_000)
	require.NoError(t, os.WriteFile(published.Path+".torrent", []byte("torrent"), 0o600))
	orphan := snaptype.BeaconBlocks.FileName(published.Version.BumpMinor(), 0, 10_000)
	require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, orphan+".torrent"), []byte("orphan"), 0o600))
	return a, before, orphan
}

func TestPrivateFreezePreservesPublishedFilesWithoutStoredRetention(t *testing.T) {
	for _, tc := range []struct {
		name      string
		floor     uint64
		unindexed bool
	}{
		{name: "extend", floor: 0},
		{name: "stall", floor: 15_008},
		{name: "unindexed", floor: 0, unindexed: true},
	} {
		isolatedFreezeCase(t, tc.name, func(t *testing.T) {
			a, _, _ := privateFreezePublishedRangeFixture(t, tc.floor)
			if tc.unindexed {
				a.sn.Close()
				index := snaptype.BeaconBlocks.IdxFileName(version.V1_1, 0, 10_000)
				require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, index)))
				a = newFreezeLoop(t, a.dirs, a.mainDB, &recordingDownloader{}, false, true)
				require.NoError(t, a.sn.OpenFolder())
				require.Zero(t, a.sn.BlocksAvailable())
			}
			require.False(t, a.RetentionStored)
			beforeFiles := localRangeFiles(t, a)
			beforeBodies := localRangeBodies(t, a)
			d := &recordingDownloader{}
			a.downloader = d
			var warnings []string
			a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
				if r.Lvl == log.LvlWarn {
					warnings = append(warnings, r.Msg)
				}
				return false
			}, log.DiscardHandler()))
			require.NoError(t, a.antiquate())
			assert.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
			require.NoError(t, a.antiquate())
			assert.NoFileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName))
			assert.Empty(t, d.calls)
			afterFiles := localRangeFiles(t, a)
			assert.ElementsMatch(t, slices.Sorted(maps.Keys(beforeFiles)), slices.Sorted(maps.Keys(afterFiles)))
			assert.True(t, maps.EqualFunc(beforeFiles, afterFiles, bytes.Equal))
			assert.True(t, maps.EqualFunc(beforeBodies, localRangeBodies(t, a), bytes.Equal))
			require.Len(t, warnings, 1)
			require.Contains(t, warnings[0], "--caplin.snapgen")
			require.Contains(t, warnings[0], "without a private marker or stored retention")
			require.Contains(t, warnings[0], "--caplin.prune.mode=minimal")
			a.sn.Close()
			restart := newFreezeLoop(t, a.dirs, a.mainDB, d, false, true)
			restart.logger = a.logger
			require.NoError(t, restart.sn.OpenFolder())
			require.NoError(t, restart.antiquate())
			require.Len(t, warnings, 1)
			require.Empty(t, d.calls)
		})
	}
}

func TestArchiveLoopWaitsForBackfillWithSnapgenOff(t *testing.T) {
	for _, to := range []uint64{10_000, 30_000} {
		isolatedFreezeCase(t, fmt.Sprint(to), func(t *testing.T) {
			from := to - snaptype.CaplinMergeLimit
			slots := localRangeSlots(0, to+15_000, 499)
			previous := localRangeNode(t, true, slots, common.Hash{}, to+snaptype.CaplinMergeLimit+safetyMargin)
			dumpLocalRange(t, previous, from, to)
			files := localRangeFiles(t, previous)
			previous.sn.Close()
			d := &recordingDownloader{}
			a := newFreezeLoop(t, previous.dirs, previous.mainDB, d, true, false)
			require.NoError(t, withFreezeLoop(t, a, func(t *testing.T) {
				advanceRetirementTick()
				require.Zero(t, a.sn.BlocksAvailable(), "archive opened its folder during download wait")
				a.NotifyBackfilled()
				advanceRetirementTick()
				advanceRetirementTick()
				require.Equal(t, to-1, a.sn.BlocksAvailable())
				require.Equal(t, files, localRangeFiles(t, a))
				require.Empty(t, d.calls)
				require.NoFileExists(t, filepath.Join(a.dirs.Snap, "caplin-private.txt"))
			}))
		})
	}
}

func TestPrunedLoopReturnsAtOnceWithoutSnapgenOrMarker(t *testing.T) {
	for _, badMarker := range []bool{false, true} {
		isolatedFreezeCase(t, fmt.Sprintf("bad_marker_%t", badMarker), func(t *testing.T) {
			previous := localRangeNode(t, true, localRangeSlots(0, 25_000, 499), common.Hash{}, 40_000)
			dumpLocalRange(t, previous, 0, 10_000)
			previous.sn.Close()
			idx := strings.TrimSuffix(snaptype.BeaconBlocks.FileInfo(previous.dirs.Snap, 0, 10_000).Path, ".seg") + ".idx"
			require.NoError(t, dir.RemoveFile(idx))
			marker := filepath.Join(previous.dirs.Snap, snaptype.PrivateMarkerName)
			if badMarker {
				require.NoError(t, os.Mkdir(marker, 0o700))
			}
			a := newFreezeLoop(t, previous.dirs, previous.mainDB, &recordingDownloader{}, false, false)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				a.ctx = ctx
				done := make(chan error, 1)
				go func() { done <- a.Loop() }()
				synctest.Wait()
				assert.NoFileExists(t, idx, "Loop built a missing index")
				select {
				case err := <-done:
					if badMarker {
						require.ErrorContains(t, err, marker)
					} else {
						require.NoError(t, err)
					}
				default:
					t.Error("Loop kept running")
					cancel()
					<-done
				}
			})
		})
	}
}

func TestArchiveDumpKeepsSegmentAfterFailedIndexBuild(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	a := localRangeNode(t, true, localRangeSlots(0, limit, 500), common.Hash{}, limit+safetyMargin)
	segment := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, limit).Path
	idx := strings.TrimSuffix(segment, ".seg") + ".idx"
	require.NoError(t, os.Mkdir(idx, 0o700))
	require.ErrorContains(t, a.antiquate(), "idx:")
	require.FileExists(t, segment)
	require.NoError(t, dir.RemoveFile(idx))
	require.NoError(t, a.sn.BuildMissingIndices(t.Context(), a.logger))
	require.FileExists(t, idx)
}

func TestAntiquateResumesAfterFailedIndexBuild(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	segment := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 20_000, 30_000).Path
	idx := strings.TrimSuffix(segment, ".seg") + ".idx"
	require.NoError(t, os.Mkdir(idx, 0o700))
	require.ErrorContains(t, a.antiquate(), "idx:")
	require.NoFileExists(t, segment, "segment left without its index")
	require.NoError(t, dir.RemoveFile(idx))
	require.NoError(t, a.antiquate())
	require.Equal(t, uint64(29_999), a.sn.BlocksAvailable())
}

func TestAntiquateKeepsMarkerAfterReplacingASegmentFile(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 32_000, 500), common.Hash{1}, 50_000)
	a.RetentionStored = true
	segment := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 20_000, 30_000).Path
	require.NoError(t, os.WriteFile(segment, nil, 0o600))
	require.NoError(t, a.antiquate())
	require.Equal(t, uint64(29_999), a.sn.BlocksAvailable())
	require.FileExists(t, filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), "private segment without a marker")
}

func TestPrunedFreezeRejectsNonRegularMarker(t *testing.T) {
	testFreezeRange(t, func(t *testing.T, a *Antiquary, _ *recordingDownloader, _, _ uint64) {
		marker := filepath.Join(a.dirs.Snap, "caplin-private.txt")
		require.NoError(t, os.MkdirAll(filepath.Join(marker, "occupied"), 0o700))
		rows := localRangeBodies(t, a)
		require.ErrorContains(t, a.antiquate(), "not a regular file")
		a.NotifyBackfilled()
		require.NoError(t, withFreezeLoop(t, a, func(t *testing.T) {
			advanceRetirementTick()
			require.Empty(t, localRangeFiles(t, a), "published a range without a regular marker")
			require.Equal(t, rows, localRangeBodies(t, a), "pruned before writing the marker")
		}))
	})
}
