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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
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

func TestMergeBlocksMergesDumpedSegmentsIntoTheNextTier(t *testing.T) {
	const tier = snaptype.Erigon2MergeLimit
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	var blobSegs []string
	for from := uint64(0); from < tier; from += snaptype.CaplinMergeLimit {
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
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		var prevRoot common.Hash
		for slot := uint64(0); slot <= limit; slot += 500 {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			block.Block.Slot = slot
			block.Block.ParentRoot = prevRoot
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
				return err
			}
			root, err := block.Block.HashSSZ()
			if err != nil {
				return err
			}
			prevRoot = root
		}
		return nil
	}))
	for _, tc := range []struct{ finalized, available uint64 }{
		{safetyMargin - 1, 0},
		{limit + safetyMargin - 1, 0},
		{limit + safetyMargin, limit - 1},
	} {
		require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteHighestFinalized(tx, tc.finalized)
		}))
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

func TestIndexBeaconSnapshotsRejectsStaleOffset(t *testing.T) {
	const last = snaptype.CaplinMergeLimit - 1
	checkShortBeaconSegment(t, last+1, fmt.Sprintf("cannot read ID %d at offset", last))
}

func TestIndexBeaconSnapshotsRejectsShortIndex(t *testing.T) {
	const last = snaptype.CaplinMergeLimit - 1
	checkShortBeaconSegment(t, last, fmt.Sprintf("slot %d is at or after the index end %d", last, last))
}

func checkShortBeaconSegment(t *testing.T, indexedWords int, wantErr string) {
	t.Helper()
	const last = snaptype.CaplinMergeLimit - 1
	a, _ := antiquaryWithBlockSegments(t, 0, 0)
	f := snaptype.BeaconBlocks.FileInfo(a.dirs.Snap, 0, last+1)
	writeSegment := func(words int) {
		c, err := seg.NewCompressor(t.Context(), "test", f.Path, a.dirs.Tmp, seg.DefaultCfg, log.LvlDebug, a.logger)
		require.NoError(t, err)
		defer c.Close()
		for range words {
			require.NoError(t, c.AddWord(nil))
		}
		require.NoError(t, c.Compress())
	}
	writeSegment(indexedWords)
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 0, a.dirs.Tmp, &background.Progress{}, log.LvlDebug, a.logger))
	if indexedWords > last {
		writeSegment(last)
	}
	seedPruneBlocks(t, a, last-1, last)
	require.NoError(t, a.sn.OpenFolder())
	require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteLastBeaconSnapshot(tx, last-1)
	}))
	_, err := rebuildBeaconSnapshotIndex(t.Context(), a.mainDB, a.sn.BlocksAvailable, a.sn.ReadHeaderWithCoverage, antiquaryIndexBatchSlots, nil, a.logger)
	assert.ErrorContains(t, err, wantErr)
	require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		assert.Equal(t, uint64(last-1), progress)
		for _, slot := range []uint64{last - 1, last} {
			root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
			require.NoError(t, err)
			assert.Equal(t, pruneBlockRoot(slot), root)
		}
		return nil
	}))
}

func TestRebuildBeaconSnapshotIndexResumesAfterParent(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("knownParent=%t", known), func(t *testing.T) {
			a, _ := antiquaryWithBlockSegments(t, 0, 0)
			seedPruneBlocks(t, a, 4, 5, 6, 7, 8, 9, 11)
			parent := pruneBlockRoot(5)
			require.NoError(t, a.mainDB.Update(t.Context(), func(tx kv.RwTx) error {
				if known {
					require.NoError(t, beacon_indicies.WriteHeaderSlot(tx, parent, 5))
				}
				return beacon_indicies.WriteLastBeaconSnapshot(tx, 9)
			}))
			child := &cltypes.BeaconBlockHeader{Slot: 10, ParentRoot: parent}
			readHeader := func(slot uint64, _ kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, bool, error) {
				if slot == 9 {
					return nil, 0, common.Hash{}, true, nil
				}
				require.Equal(t, child.Slot, slot)
				return &cltypes.SignedBeaconBlockHeader{Header: child}, 0, common.Hash{}, true, nil
			}
			tip, err := rebuildBeaconSnapshotIndex(t.Context(), a.mainDB, func() uint64 { return 10 }, readHeader, antiquaryIndexBatchSlots, nil, a.logger)
			require.NoError(t, err)
			require.Equal(t, child.Slot, tip)
			childRoot, err := child.HashSSZ()
			require.NoError(t, err)
			require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
				for slot := uint64(4); slot <= 11; slot++ {
					want := pruneBlockRoot(slot)
					switch {
					case slot == 10:
						want = childRoot
					case slot == 9 || known && slot > 5 && slot < 10:
						want = common.Hash{}
					}
					got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
					require.NoError(t, err)
					assert.Equal(t, want, got, "slot %d", slot)
				}
				return nil
			}))
		})
	}
}

func TestRebuildClearsStaleRootsOnlyAtCoveredEmptySlots(t *testing.T) {
	const step = snaptype.CaplinMergeLimit
	for _, from := range []uint64{0, step} {
		t.Run(fmt.Sprint(from), func(t *testing.T) {
			to := from + step
			a, _ := antiquaryWithBlockSegments(t, 0, 0)
			source := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			var lastRoot common.Hash
			require.NoError(t, source.Update(t.Context(), func(tx kv.RwTx) error {
				for slot := from + 998; slot < to; slot += 1_000 {
					block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
					block.Block.Slot = slot
					block.Block.ParentRoot = lastRoot
					if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
						return err
					}
					var err error
					lastRoot, err = block.Block.HashSSZ()
					if err != nil {
						return err
					}
				}
				return nil
			}))
			require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), source, from, to, a.sn.Salt, a.dirs, 1, log.LvlDebug, a.logger))
			writeStateFixture(t, a.dirs.Snap, "beaconblocks", to+step, to+2*step, a.logger)

			covered := []uint64{to - 1, from + 5, to - 3}
			uncovered := []uint64{to, to + 5, to + step + 5}
			if from > 0 {
				uncovered = append(uncovered, 5, from-1)
			}
			seedPruneBlocks(t, a, append(covered, uncovered...)...)
			require.NoError(t, a.sn.OpenFolder())
			tip, err := rebuildBeaconSnapshotIndex(t.Context(), a.mainDB, a.sn.BlocksAvailable, a.sn.ReadHeaderWithCoverage, antiquaryIndexBatchSlots, nil, a.logger)
			require.NoError(t, err)
			require.Equal(t, to-1, tip)

			require.NoError(t, a.mainDB.View(t.Context(), func(tx kv.Tx) error {
				progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
				require.NoError(t, err)
				require.Equal(t, to, progress)
				root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, to-2)
				require.NoError(t, err)
				require.Equal(t, lastRoot, root)
				for _, slot := range covered {
					root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
					require.NoError(t, err)
					require.Equal(t, common.Hash{}, root, "covered empty slot %d", slot)
				}
				for _, slot := range uncovered {
					root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
					require.NoError(t, err)
					require.Equal(t, pruneBlockRoot(slot), root, "uncovered slot %d", slot)
				}
				return nil
			}))
		})
	}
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
