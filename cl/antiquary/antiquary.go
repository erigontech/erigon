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

package antiquary

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/chain"
)

const (
	safetyMargin             = 20_000 // We retire snapshots 20k blocks after the finalized head
	antiquaryIndexBatchSlots = snaptype.CaplinMergeLimit / 2
)

var (
	mxAntiquaryIndexBatchSeconds = metrics.GetOrCreateSummary(`caplin_antiquary_batch_seconds{phase="index"}`)
	mxAntiquaryPruneBatchSeconds = metrics.GetOrCreateSummary(`caplin_antiquary_batch_seconds{phase="prune"}`)
	mxAntiquaryIndexBatchSlots   = metrics.GetOrCreateGauge(`caplin_antiquary_batch_items{phase="index"}`)
	mxAntiquaryPruneBatchBlocks  = metrics.GetOrCreateGauge(`caplin_antiquary_batch_items{phase="prune"}`)
	mxBlobRetirementGapSlot      = metrics.GetOrCreateGauge(`caplin_antiquary_blob_retirement_gap_slot`) // gap slot the last completeness check found; 0 once a check passes
	mxAntiquaryPrunedBlocks      = metrics.GetOrCreateCounter("caplin_antiquary_pruned_blocks_total")
	warnNoRetention              sync.Once
)

// Antiquary is where the snapshots go, aka old history, it is what keep track of the oldest records.
type Antiquary struct {
	mainDB                         kv.RwDB                  // this is the main DB
	blobStorage                    blob_storage.BlobStorage // this is the blob storage
	dirs                           datadir.Dirs
	downloader                     dbservices.DownloaderClient
	logger                         log.Logger
	lastBlobGapLog                 time.Time
	lastCanonicalHeadCapLog        time.Time
	blobCheckedTo                  uint64 // every blob below it, from the next blob segment's start, was stored at the last scan
	sn                             *freezeblocks.CaplinSnapshots
	stateSn                        *snapshotsync.CaplinStateSnapshots
	snReader                       freezeblocks.BeaconSnapshotReader
	snBuildSema                    *semaphore.Weighted // semaphore for building only one type (blocks, caplin, v3) at a time
	ctx                            context.Context
	backfilled                     *atomic.Bool
	blobBackfilled                 *atomic.Bool
	cfg                            *clparams.BeaconChainConfig
	states, blocks, blobs, snapgen bool
	RetentionStored                bool
	blobsArchiveFromSlot           uint64
	currentSlot                    func() uint64

	validatorsTable *state_accessors.StaticValidatorTable
	genesisState    *state.CachingBeaconState
	syncedData      synced_data.SyncedData
	// set to nil
	currentState        *state.CachingBeaconState
	balances32          []byte
	rawBuf              []byte
	stateScannedThrough uint64
	stateMerges         retirementStep
	stateFilesSeeded    bool
	// maxSlotsPerCommit bounds how many slots the antiquary accumulates into one
	// mdbx transaction. A very large commit overflows libmdbx's gc_fill_returned
	// while serializing the transaction's retired-page list; bounding it avoids that.
	maxSlotsPerCommit uint64

	statePruneStartIdx   int
	statePruneDisabled   bool
	statePruneTimeout    time.Duration
	statePruneBoundaryFn func(table string) uint64
}

func StateHistoryEnabled(states, blocks bool, cfg *clparams.BeaconChainConfig) bool {
	return states && blocks && clparams.SupportBackfilling(cfg.DepositNetworkID)
}

func NewAntiquary(ctx context.Context, blobStorage blob_storage.BlobStorage, genesisState *state.CachingBeaconState, validatorsTable *state_accessors.StaticValidatorTable, cfg *clparams.BeaconChainConfig, dirs datadir.Dirs, downloaderClient dbservices.DownloaderClient, mainDB kv.RwDB, stateSn *snapshotsync.CaplinStateSnapshots, sn *freezeblocks.CaplinSnapshots, reader freezeblocks.BeaconSnapshotReader, syncedData synced_data.SyncedData, logger log.Logger, states, blocks, blobs, snapgen bool, blobsArchiveFromSlot uint64, currentSlot func() uint64, snBuildSema *semaphore.Weighted) *Antiquary {
	if currentSlot == nil {
		currentSlot = func() uint64 { return 0 }
	}
	backfilled := &atomic.Bool{}
	blobBackfilled := &atomic.Bool{}
	backfilled.Store(false)
	blobBackfilled.Store(false)
	s := &Antiquary{
		mainDB:          mainDB,
		blobStorage:     blobStorage,
		dirs:            dirs,
		downloader:      downloaderClient,
		logger:          logger,
		sn:              sn,
		ctx:             ctx,
		backfilled:      backfilled,
		blobBackfilled:  blobBackfilled,
		cfg:             cfg,
		states:          states,
		snReader:        reader,
		snBuildSema:     snBuildSema,
		validatorsTable: validatorsTable,
		genesisState:    genesisState,
		blocks:          blocks,
		blobs:           blobs,
		snapgen:         snapgen,
		stateSn:         stateSn,
		syncedData:      syncedData,

		blobsArchiveFromSlot: blobsArchiveFromSlot,
		currentSlot:          currentSlot,

		maxSlotsPerCommit:  stateAntiquaryMaxSlotsPerCommit,
		statePruneDisabled: dbg.EnvBool("CAPLIN_STATE_PRUNE_DISABLE", false),
		statePruneTimeout:  dbg.EnvDuration("CAPLIN_STATE_PRUNE_TIMEOUT", 0),
	}
	s.stateMerges = retirementStep{
		run:     s.mergeStates,
		onError: func(err error) { s.logger.Warn("[Antiquary] Failed to merge state segments", "err", err) },
		backoff: retirementBackoff{maxSkip: maxStateMergeSkipPasses},
	}
	return s
}

// Antiquate is the function that starts transactions seeding and shit, very cool but very shit too as a name.
func (s *Antiquary) Loop() error {
	if skip, err := s.skipBlockSnapshots(); err != nil || skip {
		return err
	}
	// Skip if we don't support backfilling for the current network
	if !clparams.SupportBackfilling(s.cfg.DepositNetworkID) {
		if !s.blocks && s.snapgen {
			s.logger.Warn("[Antiquary] --caplin.snapgen has no effect on this network", "depositNetworkID", s.cfg.DepositNetworkID)
		}
		return nil
	}
	if s.blocks && s.downloader != nil {
		reCheckTicker := time.NewTicker(3 * time.Second)
		defer reCheckTicker.Stop()

		// We need to make sure we 100% finish the download process.
		// 1) Define some time completionEpoch window
		completionEpoch := 2 * time.Minute
		// 2) Define a progress counter
		progress := time.Now()

		// Fist part of the antiquate is to download caplin snapshots
		for !time.Now().Add(completionEpoch).Before(progress) && !s.backfilled.Load() {
			select {
			case <-reCheckTicker.C:
				// We were waiting here previously for torrents to be completed, but they should be already
				// completed when added.
				progress = time.Now() // reset the progress if we are not completed
			case <-s.ctx.Done():
				return nil
			}
		}
	}

	if err := s.sn.BuildMissingIndices(s.ctx, s.logger); err != nil {
		return err
	}
	logInterval := time.NewTicker(30 * time.Second)
	defer logInterval.Stop()
	if err := s.sn.OpenFolder(); err != nil {
		return err
	}
	s.removeBlockOverlaps()
	if s.blocks && s.stateSn != nil {
		if err := s.stateSn.OpenFolder(); err != nil {
			return err
		}
		if err := s.stateSn.BuildMissingIndices(s.ctx, s.logger); err != nil {
			if s.shuttingDown() {
				return nil
			}
			s.logger.Warn("[Antiquary] Failed to index state segments", "err", err)
		}
	}

	indexedTo, err := rebuildBeaconSnapshotIndex(s.ctx, s.mainDB, s.sn.BlocksAvailable, s.sn.ReadHeader,
		antiquaryIndexBatchSlots, func(slot uint64) {
			select {
			case <-logInterval.C:
				s.logger.Info("[Antiquary] Processed snapshots", "progress", slot)
			case <-s.ctx.Done():
			default:
			}
		}, s.logger)
	if err != nil {
		return err
	}

	var stateBlocksAvailable uint64
	if s.blocks && s.stateSn != nil {
		if err := s.stateSn.OpenFolder(); err != nil {
			return err
		}
		stateBlocksAvailable = s.stateSn.BlocksAvailable()
	}
	log.Info("[Caplin] Stat", "blocks-static", s.sn.BlocksAvailable(), "states-static", stateBlocksAvailable, "blobs-static", s.sn.FrozenBlobs(),
		"state-history-enabled", s.states, "block-history-enabled", s.blocks, "blob-history-enabled", s.blobs, "snapgen", s.snapgen)

	pruneTo := indexedTo
	if !s.blocks && indexedTo != 0 {
		pruneTo++
	}
	if err := s.pruneVisibleBlocks(pruneTo, indexedTo, dir.FsyncDir); err != nil {
		return err
	}

	s.logger.Info("[Antiquary] Restarting Caplin")

	var states sync.WaitGroup
	if s.states {
		states.Go(func() { s.loopStates(s.ctx) })
	}
	err = s.retirementLoop()
	states.Wait()
	return err
}

func (s *Antiquary) skipBlockSnapshots() (bool, error) {
	if s.blocks || s.snapgen && s.RetentionStored {
		return false, nil
	}
	if s.snapgen {
		entries, err := os.ReadDir(s.dirs.Snap)
		isBlock := func(e os.DirEntry) bool { return !e.IsDir() && strings.HasSuffix(e.Name(), "-beaconblocks.seg") }
		if err != nil || !slices.ContainsFunc(entries, isBlock) {
			return false, err
		}
	}
	if marked, err := snaptype.HasPrivateMarker(s.dirs.Snap); err != nil || marked || !s.snapgen {
		return !marked, err
	}
	const warning = "[Antiquary] Skipping --caplin.snapgen because beacon block files exist without a private marker or stored retention. Start once with a prune flag such as --caplin.prune.mode=minimal to store the retention setting."
	warnNoRetention.Do(func() { s.logger.Warn(warning) })
	return true, nil
}

func (s *Antiquary) retirementLoop() error {
	blocks := &retirementStep{
		run:     s.antiquate,
		onError: func(err error) { log.Warn("[Antiquary] Failed to antiquate", "err", err) },
	}
	merges := &retirementStep{
		run:     s.mergeBlocks,
		onError: func(err error) { log.Warn("[Antiquary] Failed to merge beacon blocks", "err", err) },
	}
	blobs := &retirementStep{
		run:     s.antiquateBlobs,
		onError: func(err error) { log.Error("[Antiquary] Failed to antiquate blobs", "err", err) },
	}

	retirementTicker := time.NewTicker(12 * time.Second)
	defer retirementTicker.Stop()
	for {
		select {
		case <-retirementTicker.C:
			s.retirementTick(blocks, merges, blobs)
		case <-s.ctx.Done():
			return nil
		}
	}
}

func (s *Antiquary) retirementTick(blocks, merges, blobs *retirementStep) {
	if !s.backfilled.Load() {
		return
	}
	blocks.attempt(s.shuttingDown)
	merges.attempt(s.shuttingDown)

	if !s.blocks {
		return
	}
	if s.cfg.DenebForkEpoch == math.MaxUint64 {
		return
	}
	if !s.blobs && !s.blobBackfilled.Load() { // a node without a blob archive has pruned the blobs
		return
	}
	blobs.attempt(s.shuttingDown)
}

func (s *Antiquary) shuttingDown() bool { return s.ctx.Err() != nil }

type readBeaconSnapshotHeaderFunc func(slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error)

func clampBeaconSnapshotProgress(progress, available uint64) uint64 {
	if progress > available {
		return available
	}
	return progress
}

// rebuildBeaconSnapshotIndex indexes the visible snapshot range, resuming from the persisted
// cursor, which is the first slot not yet indexed.
func rebuildBeaconSnapshotIndex(ctx context.Context, db kv.RwDB, blocksAvailable func() uint64, readHeader readBeaconSnapshotHeaderFunc, batchSize uint64, onProgress func(slot uint64), logger log.Logger) (uint64, error) {
	var from uint64
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		from, err = beacon_indicies.ReadLastBeaconSnapshot(tx)
		return err
	}); err != nil {
		return 0, err
	}
	if available := blocksAvailable(); from > 0 && from-1 > available {
		logger.Warn("[Antiquary] Snapshot progress is ahead of visible snapshots", "progress", from, "available", available)
		from = clampBeaconSnapshotProgress(from, available)
	}
	indexedTo := uint64(0)
	if from > 0 {
		indexedTo = from - 1
	}
	for {
		tip := blocksAvailable()
		if tip == 0 || from > tip {
			return indexedTo, nil
		}
		logger.Info("[Antiquary] Stopping Caplin to process historical indicies", "from", from, "to", tip)
		// tip is the inclusive last readable slot and indexBeaconSnapshots takes an exclusive
		// bound, so the tip needs tip+1 to be indexed at all. It is served from the snapshot path,
		// which does not consult the canonical index, so leaving it out gives readers a block with
		// no root for as long as the tip stays put.
		if err := indexBeaconSnapshots(ctx, db, from, tip+1, batchSize, readHeader, onProgress); err != nil {
			return indexedTo, err
		}
		from, indexedTo = tip+1, tip
	}
}

func indexBeaconSnapshots(ctx context.Context, db kv.RwDB, from, to, batchSize uint64, readHeader readBeaconSnapshotHeaderFunc, onProgress func(slot uint64)) error {
	if batchSize == 0 {
		batchSize = antiquaryIndexBatchSlots
	}
	for batchFrom := from; batchFrom < to; batchFrom = nextBatchEnd(batchFrom, to, batchSize) {
		batchTo := nextBatchEnd(batchFrom, to, batchSize)
		start := time.Now()
		err := db.Update(ctx, func(tx kv.RwTx) error {
			if err := indexBeaconSnapshotBatch(tx, batchFrom, batchTo, readHeader, onProgress); err != nil {
				return err
			}
			if err := beacon_indicies.WriteLastBeaconSnapshot(tx, batchTo); err != nil {
				return err
			}
			return nil
		})
		mxAntiquaryIndexBatchSeconds.ObserveDuration(start)
		if err != nil {
			return err
		}
		mxAntiquaryIndexBatchSlots.SetUint64(batchTo - batchFrom)
	}
	return nil
}

func nextBatchEnd(from, to, batchSize uint64) uint64 {
	batchTo := from + batchSize
	if batchTo < from || batchTo > to {
		return to
	}
	return batchTo
}

func indexBeaconSnapshotBatch(tx kv.RwTx, from, to uint64, readHeader readBeaconSnapshotHeaderFunc, onProgress func(slot uint64)) error {
	for slot := from; slot < to; slot++ {
		header, elBlockNumber, elBlockHash, err := readHeader(slot, tx)
		if err != nil {
			return err
		}
		if header == nil {
			continue
		}
		blockRoot, err := header.Header.HashSSZ()
		if err != nil {
			return err
		}
		if err := beacon_indicies.MarkRootCanonical(tx, header.Header.Slot, blockRoot); err != nil {
			return err
		}
		// A block that was reorged out can still have a root at an empty slot. Clear the roots between
		// parent and child, because a nil header can also mean that no segment covers the slot.
		if err := beacon_indicies.DeleteCanonicalRootsAboveParent(tx, header.Header.ParentRoot, header.Header.Slot); err != nil {
			return err
		}
		if err := beacon_indicies.WriteHeaderSlot(tx, blockRoot, header.Header.Slot); err != nil {
			return err
		}
		if err := beacon_indicies.WriteStateRoot(tx, blockRoot, header.Header.Root); err != nil {
			return err
		}
		if err := beacon_indicies.WriteParentBlockRoot(tx, blockRoot, header.Header.ParentRoot); err != nil {
			return err
		}
		if err := beacon_indicies.WriteExecutionBlockNumber(tx, blockRoot, elBlockNumber); err != nil {
			return err
		}
		if err := beacon_indicies.WriteExecutionBlockHash(tx, blockRoot, elBlockHash); err != nil {
			return err
		}
		if onProgress != nil {
			onProgress(slot)
		}
	}
	return nil
}

func (s *Antiquary) pruneBeaconBlocksAndWriteProgress(pruneFrom, pruneTo, progress uint64) error {
	prune := beacon_indicies.PruneBlocksLimit
	if !s.blocks {
		prune = beacon_indicies.PruneCanonicalBlocksLimit
	}
	for {
		hasMore := false
		pruned := 0
		start := time.Now()
		if err := s.mainDB.Update(s.ctx, func(tx kv.RwTx) error {
			if pruneTo != 0 {
				deleted, more, err := prune(tx, pruneFrom, pruneTo, snaptype.CaplinMergeLimit)
				if err != nil {
					return err
				}
				pruned = deleted
				hasMore = more
			}
			if hasMore {
				return nil
			}
			return beacon_indicies.WriteLastBeaconSnapshot(tx, progress)
		}); err != nil {
			mxAntiquaryPruneBatchSeconds.ObserveDuration(start)
			return err
		}
		mxAntiquaryPruneBatchSeconds.ObserveDuration(start)
		mxAntiquaryPruneBatchBlocks.SetInt(pruned)
		if pruned != 0 {
			mxAntiquaryPrunedBlocks.AddInt(pruned)
		}
		if !hasMore {
			return nil
		}
	}
}

// weight for the semaphore to build only one type of snapshots at a time
// for now all of them have the same weight
// const caplinSnapshotBuildSemaWeight int64 = 1

// Antiquate will antiquate a specific block range (aka. retire snapshots), this should be ran in the background.
func (s *Antiquary) antiquate() error {
	return s.antiquateWithSync(dir.FsyncDir)
}

func (s *Antiquary) antiquateWithSync(syncDir func(string) error) error {
	if !s.snapgen {
		return nil
	}
	if skip, err := s.skipBlockSnapshots(); err != nil || skip {
		return err
	}
	var private, searchFirstRange bool
	var to, canonicalHead, progress, floor, diskEnd uint64
	if !s.blocks {
		var err error
		private, diskEnd, err = keepPrivateMarker(s.dirs)
		if err != nil {
			return err
		}
		if diskEnd > s.sn.BlocksAvailable()+1 {
			if err := s.sn.BuildMissingIndices(s.ctx, s.logger); err != nil {
				return err
			}
			if err := s.sn.OpenFolder(); err != nil {
				return err
			}
		}
	}

	available := s.sn.BlocksAvailable()
	from := available + 1
	if err := s.mainDB.View(s.ctx, func(roTx kv.Tx) error {
		// read the finalized head
		highest, err := beacon_indicies.ReadHighestFinalized(roTx)
		if err != nil {
			return err
		}
		to = highest
		canonicalHead, _, err = beacon_indicies.ReadCanonicalHead(roTx)
		if err != nil || s.blocks {
			return err
		}
		floor = s.cfg.BlockPruneSlot(min(canonicalHead, s.currentSlot()), to)
		searchFirstRange = available == 0 || floor > from
		if !searchFirstRange {
			if private {
				progress, err = beacon_indicies.ReadLastBeaconSnapshot(roTx)
			}
			return err
		}
		body, err := kv.FirstKey(roTx, kv.BeaconBlocks)
		if err != nil || body == nil {
			to = 0
			return err
		}
		from = max(binary.BigEndian.Uint64(body), floor+snaptype.CaplinMergeLimit-1)
		return nil
	}); err != nil {
		return err
	}
	if searchFirstRange && available != 0 {
		if err := s.removeBeaconFiles(func(f snaptype.FileInfo, _ bool) bool { return f.To <= floor }, !private); err != nil {
			return err
		}
		if err := s.sn.OpenFolder(); err != nil {
			return err
		}
	} else if private && progress < available {
		if err := s.pruneVisibleBlocks(available+1, available, syncDir); err != nil {
			return err
		}
	}

	from = (from / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	to -= min(to, safetyMargin) // We don't want to retire snapshots that are too close to the finalized head
	uncapped := to
	to = min(to, canonicalHead+1)
	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	s.sn.WalkDirtySegments(snaptype.CaplinEnums.BeaconBlocks, func(sn *snapshotsync.DirtySegment) bool {
		if segFrom, _ := sn.GetRange(); segFrom >= from && sn.IsIndexed() {
			to = min(to, segFrom)
			uncapped = min(uncapped, segFrom)
			return false
		}
		return true
	})
	uncapped = (uncapped / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	if uncapped > max(from, to) {
		s.reportCanonicalHeadCap(canonicalHead, uncapped, time.Now())
	}
	if !s.blocks {
		return s.antiquatePrivate(from, to, searchFirstRange, syncDir)
	}

	if from >= to || to-from < snaptype.CaplinMergeLimit {
		return nil
	}
	// if s.snBuildSema != nil {
	// 	if !s.snBuildSema.TryAcquire(caplinSnapshotBuildSemaWeight) {
	// 		return nil
	// 	}
	// 	defer s.snBuildSema.TryAcquire(caplinSnapshotBuildSemaWeight)
	// }

	s.logger.Info("[Antiquary] Antiquating", "from", from, "to", to)
	if err := freezeblocks.DumpBeaconBlocks(s.ctx, s.mainDB, from, to, s.sn.Salt, s.dirs, 1, log.LvlDebug, s.logger); err != nil {
		return err
	}
	if err := s.reopenAndPruneBlocks(to); err != nil {
		return err
	}
	s.removeBlockOverlaps()

	paths := s.sn.SegFileNames(from, to)
	if s.downloader != nil {
		// Notify bittorent to seed the new snapshots
		if err := s.downloader.Seed(s.ctx, paths); err != nil {
			s.logger.Warn("[Antiquary] Failed to add items to bittorent", "err", err)
		}
	}

	return nil
}

func (s *Antiquary) antiquatePrivate(from, to uint64, searchFirstRange bool, syncDir func(string) error) error {
	for from+snaptype.CaplinMergeLimit <= to {
		rangeFrom, rangeTo := from, from+snaptype.CaplinMergeLimit
		err := s.dumpPrivateRange(rangeFrom, rangeTo, syncDir)
		if errors.Is(err, snapshotsync.ErrRangeBuildInProgress) || errors.Is(err, freezeblocks.ErrBeaconBlocksRangeWait) {
			return nil
		}
		if errors.Is(err, freezeblocks.ErrBeaconBlocksData) {
			if searchFirstRange {
				from = rangeTo
				continue
			}
			return fmt.Errorf("failed to dump beacon blocks at range %d-%d: %w; %s", rangeFrom, rangeTo, err, privateResyncSteps(s.dirs))
		}
		if err != nil {
			return fmt.Errorf("failed to dump beacon blocks at range %d-%d: %w", rangeFrom, rangeTo, err)
		}
		if present, err := snaptype.HasPrivateMarker(s.dirs.Snap); err != nil {
			return err
		} else if !present {
			return fmt.Errorf("private Caplin marker missing in %s", s.dirs.Snap)
		}
		if err := syncDir(s.dirs.Snap); err != nil {
			return err
		}
		if err := s.sn.OpenFolder(); err != nil {
			return err
		}
		if err := s.pruneVisibleBlocks(rangeTo, rangeTo-1, nil); err != nil {
			return err
		}
		s.logger.Info("[Antiquary] Antiquating", "from", rangeFrom, "to", rangeTo)
		searchFirstRange = false
		from = max(rangeTo, (s.sn.BlocksAvailable()+1)/snaptype.CaplinMergeLimit*snaptype.CaplinMergeLimit)
	}
	return nil
}

func (s *Antiquary) dumpPrivateRange(from, to uint64, syncDir func(string) error) error {
	f := snaptype.BeaconBlocks.FileInfo(s.dirs.Snap, from, to)
	if !s.sn.TryAcquireRange(f.Type.Enum(), from, to) {
		return snapshotsync.ErrRangeBuildInProgress
	}
	defer s.sn.ReleaseRange(f.Type.Enum(), from, to)
	beforeRename := func() error {
		created, err := writePrivateMarker(s.dirs, from)
		if err != nil {
			return fmt.Errorf("private Caplin marker: %w", err)
		}
		if err = s.dropBlockDownloads(from, to); err == nil {
			err = s.removeBeaconFiles(func(info snaptype.FileInfo, torrent bool) bool {
				return info.From == from && info.To == to && !info.Version.Greater(f.Version) && (info.Name() == f.Name() || info.Ext == ".idx" || torrent)
			}, false)
		}
		if err == nil {
			err = syncDir(s.dirs.Snap)
		} else if created {
			err = errors.Join(err, dir.RemoveFile(filepath.Join(s.dirs.Snap, snaptype.PrivateMarkerName)), dir.FsyncDir(s.dirs.Snap))
		}
		return err
	}
	err := freezeblocks.DumpBeaconBlocksRange(s.ctx, s.mainDB, from, to, s.sn.Salt, s.dirs, 1, log.LvlDebug, s.logger, beforeRename)
	if err != nil {
		_, _, cleanupErr := keepPrivateMarker(s.dirs)
		return errors.Join(err, cleanupErr)
	}
	return nil
}

func (s *Antiquary) reopenAndPruneBlocks(to uint64) error {
	if err := s.sn.OpenFolder(); err != nil {
		return err
	}
	return s.pruneVisibleBlocks(to, to-1, dir.FsyncDir)
}

func (s *Antiquary) pruneVisibleBlocks(to, progress uint64, syncDir func(string) error) error {
	view := s.sn.View()
	segments := view.BeaconBlocks()
	var from, reach uint64
	if len(segments) != 0 {
		from, reach = segments[0].From(), segments[len(segments)-1].To()
	}
	view.Close()
	if reach < to {
		s.logger.Warn("[Antiquary] Visible beacon segments do not reach the prune bound, prune skipped", "to", to, "segments", len(segments))
		return nil
	}
	if to != 0 && syncDir != nil {
		if err := syncDir(s.dirs.Snap); err != nil {
			return err
		}
	}
	return s.pruneBeaconBlocksAndWriteProgress(from, to, progress)
}

func (s *Antiquary) removeBeaconFiles(remove func(snaptype.FileInfo, bool) bool, notifyDownloader bool) error {
	entries, err := os.ReadDir(s.dirs.Snap)
	if err != nil {
		return err
	}
	var paths, torrents, names, keepNames []string
	detach := make(map[string]bool)
	for _, entry := range entries {
		name, torrent := strings.CutSuffix(entry.Name(), ".torrent")
		f, _, ok := snaptype.ParseFileName(s.dirs.Snap, name)
		if entry.IsDir() || !ok || f.Type == nil || f.Type.Enum() != snaptype.CaplinEnums.BeaconBlocks || (f.Ext != ".seg" && f.Ext != ".idx") || !remove(f, torrent) {
			continue
		}
		if torrent {
			torrents = append(torrents, filepath.Join(s.dirs.Snap, entry.Name()))
		} else {
			paths = append(paths, f.Path)
			detach[name] = true
		}
		if notifyDownloader {
			names = append(names, name)
		}
	}
	if s.downloader != nil && len(names) != 0 {
		if err := s.downloader.Delete(s.ctx, slices.Compact(names)); err != nil {
			return err
		}
	}
	if len(detach) != 0 {
		for _, typ := range s.sn.Types() {
			s.sn.WalkDirtySegments(typ.Enum(), func(segment *snapshotsync.DirtySegment) bool {
				if !detach[segment.FileName()] && (segment.Index() == nil || !detach[segment.Index().FileName()]) {
					keepNames = append(keepNames, segment.FileName())
				}
				return true
			})
		}
		if err := s.sn.OpenList(keepNames, false); err != nil {
			return errors.Join(err, s.sn.OpenFolder())
		}
	}
	for _, path := range append(torrents, paths...) {
		if err := dir.RemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.Join(err, s.sn.OpenFolder())
		}
	}
	return nil
}

func (s *Antiquary) dropBlockDownloads(from, to uint64) error {
	if s.downloader == nil {
		return nil
	}
	blocks := snaptype.BeaconBlocks
	versions := blocks.Versions()
	var names []string
	for v := versions.Current; v.GreaterOrEqual(versions.MinSupported); v = v.Downgrade() {
		names = append(names, blocks.FileName(v, from, to), blocks.IdxFileName(v, from, to))
	}
	return s.downloader.Delete(s.ctx, names)
}

func (s *Antiquary) mergeBlocks() error {
	if !s.blocks || !s.snapgen {
		return nil
	}
	merger := snapshotsync.NewMerger(s.dirs.Tmp, 1, log.LvlDebug, nil, &chain.Config{}, s.logger)
	ranges := merger.FindMergeRanges(s.sn.Ranges(false), snaptype.CaplinEnums.BeaconBlocks)
	if len(ranges) == 0 {
		return nil
	}
	onMerge, onDelete := s.mergeHooks()
	if err := merger.Merge(s.ctx, &s.sn.BaseRoSnapshots, []snaptype.Type{snaptype.BeaconBlocks}, ranges[:1], s.sn.Dir(), true, onMerge, onDelete); err != nil {
		return err
	}
	s.removeBlockOverlaps()
	return nil
}

func (s *Antiquary) mergeHooks() (onMerge func([]string) error, onDelete func(context.Context, []string) error) {
	if s.downloader != nil {
		onMerge = func(l []string) error { return s.downloader.Seed(s.ctx, l) }
		onDelete = s.downloader.Delete
	}
	return onMerge, onDelete
}

func (s *Antiquary) removeBlockOverlaps() {
	s.removeBlockOverlapsWithSync(dir.FsyncDir)
}

func (s *Antiquary) removeBlockOverlapsWithSync(syncDir func(string) error) {
	if !s.blocks {
		if err := syncDir(s.dirs.Snap); err != nil {
			s.logger.Warn("[Antiquary] Failed to sync snapshot folder before removing block overlaps", "err", err)
			return
		}
	}
	var onDelete func(l []string) error
	if s.downloader != nil {
		onDelete = func(l []string) error { return s.downloader.Delete(s.ctx, l) }
	}
	if err := s.sn.RemoveOverlaps(onDelete); err != nil {
		s.logger.Warn("[Antiquary] Failed to remove block overlaps", "err", err)
	}
}

func (s *Antiquary) GenesisBlockRoot() (common.Hash, error) {
	if s.genesisState.Slot() != 0 {
		return common.Hash{}, nil
	}
	return s.genesisState.BlockRoot()
}

func (s *Antiquary) NotifyBackfilled() {
	// we set up the range for [lowestRawSlot, finalized]
	s.backfilled.Store(true) // this is the lowest slot not in snapshots
}

// Backfilled reports whether NotifyBackfilled has been called.
func (s *Antiquary) Backfilled() bool {
	return s.backfilled.Load()
}

func (s *Antiquary) NotifyBlobBackfilled(completed bool) {
	s.blobBackfilled.Store(completed)
}

// RetireBlobSnapshotsBelow drops blob snapshot segments that hold nothing at or above floor
// and stops seeding them.
func (s *Antiquary) RetireBlobSnapshotsBelow(floor uint64) error {
	if s == nil || s.sn == nil {
		return nil
	}
	var onDelete func([]string) error
	if s.downloader != nil {
		onDelete = func(paths []string) error { return s.downloader.Delete(s.ctx, paths) }
	}
	_, err := s.sn.RetireBlobsBelow(floor, onDelete)
	return err
}

const caplinSnapshotBuildSemaWeight int64 = 1

// blobCompressWorkers picks the compression parallelism for a dump, with a func to release the
// shared build limiter.
//
// One worker keeps steady-state retirement from competing with execution. Catching up may use the
// full estimate, but only while holding the limiter that admits one kind of snapshot build at a
// time, since EL retirement sizes its own workers from the same estimate of the host. A limiter it
// cannot take drops the dump to one worker rather than skipping it, since retiring slowly beats not
// retiring.
func (s *Antiquary) blobCompressWorkers(from, to uint64) (int, func()) {
	noop := func() {}
	if !isBlobBacklog(from, to) {
		return 1, noop
	}
	if s.snBuildSema == nil {
		return estimate.CompressSnapshot.Workers(), noop
	}
	if !s.snBuildSema.TryAcquire(caplinSnapshotBuildSemaWeight) {
		return 1, noop
	}
	return estimate.CompressSnapshot.Workers(), func() {
		s.snBuildSema.Release(caplinSnapshotBuildSemaWeight)
	}
}

// isBlobBacklog reports whether the pending range is a catch-up rather than the single chunk
// retired at the tip, which is what decides how many workers the compression may use.
func isBlobBacklog(from, to uint64) bool {
	return to >= from && to-from >= 2*snaptype.CaplinMergeLimit
}

type blobRetirementSnapshots interface {
	FrozenBlobs() uint64
	VisibleSegmentsMaxTo(snaptype.Enum) uint64
}

// nextBlobSegment returns the dump bounds of the next blob segment to retire and the end of
// the whole pending backlog, which decides the compression parallelism. Retiring one segment
// per attempt publishes each segment as soon as it is written, instead of after the backlog.
func nextBlobSegment(sn blobRetirementSnapshots, cfg *clparams.BeaconChainConfig, archiveFromSlot, floor uint64) (from, checkFrom, to, backlogTo uint64, ok bool) {
	// Both frontiers are exclusive segment ends: BlocksAvailable is the last frozen slot and
	// would hold every blob segment back by one block segment.
	frozenBlobs, frozenBlocks := sn.FrozenBlobs(), sn.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum())
	deneb := cfg.DenebForkEpoch * cfg.SlotsPerEpoch
	from = max(frozenBlobs, deneb/snaptype.CaplinMergeLimit*snaptype.CaplinMergeLimit)
	checkFrom = from
	if frozenBlobs == 0 && archiveFromSlot > 0 {
		from = snaptype.FirstBlobSegmentStart(deneb, archiveFromSlot)
		checkFrom = floor
	}
	if frozenBlocks < from+snaptype.CaplinMergeLimit {
		return 0, 0, 0, 0, false
	}
	return from, checkFrom, from + snaptype.CaplinMergeLimit, frozenBlocks, true
}

const blobRetirementGapLogInterval = 10 * time.Minute

// blobSegmentComplete reports whether [from, to) can retire. An unfillable gap keeps backfill incomplete, but the
// segments below it are still complete.
func (s *Antiquary) blobSegmentComplete(tx kv.Tx, from, to uint64, blobCount freezeblocks.BlobCountBySlotFn) (bool, error) {
	start := max(from, s.blobCheckedTo)
	for slot := start; slot < to; slot++ {
		want, skipped, err := blobCount(tx, slot)
		if err != nil {
			return false, err
		}
		if skipped {
			continue
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return false, err
		}
		stored, err := blob_storage.BlobsStored(s.ctx, s.blobStorage, slot, blockRoot, int(want))
		if err != nil {
			return false, err
		}
		if !stored {
			s.blobCheckedTo = slot
			s.reportBlobRetirementGap(from, slot, time.Now())
			return false, nil
		}
	}
	if start > from {
		s.blobCheckedTo = from
		return s.blobSegmentComplete(tx, from, to, blobCount)
	}
	mxBlobRetirementGapSlot.SetUint64(0)
	return true, nil
}

const canonicalHeadCapLogInterval = 10 * time.Minute

func (s *Antiquary) reportCanonicalHeadCap(canonicalHead, to uint64, now time.Time) {
	if now.Sub(s.lastCanonicalHeadCapLog) < canonicalHeadCapLogInterval {
		return
	}
	s.lastCanonicalHeadCapLog = now
	s.logger.Info("[Antiquary] Block freezing waits for the canonical index", "canonicalHead", canonicalHead, "freezeBound", to)
}

func (s *Antiquary) reportBlobRetirementGap(from, gap uint64, now time.Time) {
	mxBlobRetirementGapSlot.SetUint64(gap)
	if now.Sub(s.lastBlobGapLog) < blobRetirementGapLogInterval {
		return
	}
	s.lastBlobGapLog = now
	s.logger.Info("[Antiquary] Blob retirement waits for a missing blob slot", "segmentFrom", from, "gapSlot", gap)
}

func (s *Antiquary) antiquateBlobs() error {
	if !s.snapgen {
		return nil
	}
	// if s.snBuildSema != nil {
	// 	if !s.snBuildSema.TryAcquire(caplinSnapshotBuildSemaWeight) {
	// 		return nil
	// 	}
	// 	defer s.snBuildSema.TryAcquire(caplinSnapshotBuildSemaWeight)
	// }
	roTx, err := s.mainDB.BeginRo(s.ctx)
	if err != nil {
		return err
	}
	defer roTx.Rollback()
	// perform blob antiquation if it is time to.
	floor := uint64(0)
	if s.blobsArchiveFromSlot > 0 {
		backfillFloor := s.cfg.BlobBackfillFloor(s.currentSlot(), clparams.CaplinFloor{Archive: true, Slot: s.blobsArchiveFromSlot})
		floor = max(s.cfg.DenebForkEpoch*s.cfg.SlotsPerEpoch, backfillFloor)
	}
	currentBlobsProgress, checkFrom, to, backlogTo, ok := nextBlobSegment(s.sn, s.cfg, s.blobsArchiveFromSlot, floor)
	if !ok {
		return nil
	}
	finalized, err := beacon_indicies.ReadHighestFinalized(roTx)
	if err != nil || finalized == 0 {
		return err
	}
	blobCount := freezeblocks.BlobCountFromBlocks(s.ctx, s.sn, s.snReader)
	complete, err := s.blobSegmentComplete(roTx, checkFrom, to, blobCount)
	if err != nil {
		return err
	}
	if !complete {
		if s.blobCheckedTo < floor {
			return fmt.Errorf("blob snapshots end at slot %d and cannot be extended: the blobs of slot %d are missing and the backfill does not fetch them; "+
				"remove the blob snapshot files (freezing then starts at the next %d-slot boundary at or above the archive start), "+
				"or lower the start slot from %d to %d or less in the flag you already use (--caplin.prune.sidecars=from:<slot> or --caplin.blobs-archive-from-slot=<slot>), "+
				"with peers or a --caplin.blobs-backfill-endpoint that still serve these blobs. "+
				"If Caplin retention is stored, follow the reset steps in the Caplin retention docs before you lower the start slot",
				currentBlobsProgress, s.blobCheckedTo, snaptype.CaplinMergeLimit, s.blobsArchiveFromSlot, currentBlobsProgress)
		}
		return nil
	}
	roTx.Rollback()
	s.logger.Info("[Antiquary] Antiquating blobs", "from", currentBlobsProgress, "to", to, "backlogTo", backlogTo)
	// now, we need to retire the blobs
	// The build slot is held for the compression only: opening the folder, seeding and pruning
	// below draw nothing from the build budget, and EL retirement blocks on the same slot.
	if err := func() error {
		compressWorkers, releaseBuildSlot := s.blobCompressWorkers(currentBlobsProgress, backlogTo)
		defer releaseBuildSlot()
		return freezeblocks.DumpBlobsSidecar(s.ctx, s.blobStorage, s.mainDB, currentBlobsProgress, to, s.sn.Salt, s.dirs, compressWorkers, blobCount, log.LvlDebug, s.logger)
	}(); err != nil {
		return err
	}
	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	s.logger.Info("[Antiquary] Finished Antiquating blobs", "from", currentBlobsProgress, "to", to)
	if err := s.sn.OpenFolder(); err != nil {
		return err
	}
	s.removeBlockOverlaps()

	if frozen := s.sn.FrozenBlobs(); frozen < to {
		return fmt.Errorf("blob segment [%d, %d) is not visible, blob snapshots end at slot %d; it is not seeded and the hot blobs are kept", currentBlobsProgress, to, frozen)
	}

	paths := s.sn.SegFileNames(currentBlobsProgress, to)
	if s.downloader != nil {
		// Notify bittorent to seed the new snapshots
		if err := s.downloader.Seed(s.ctx, paths); err != nil {
			s.logger.Warn("[Antiquary] Failed to add items to bittorent", "err", err)
		}
	}

	roTx, err = s.mainDB.BeginRo(s.ctx)
	if err != nil {
		return err
	}
	defer roTx.Rollback()
	// now prune blobs from the database
	var removeFailures uint64
	var firstFailedSlot uint64
	var firstRemoveErr error
	for i := currentBlobsProgress; i < to; i++ {
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(roTx, i)
		if err != nil {
			return err
		}
		if err := s.blobStorage.RemoveBlobSidecars(s.ctx, i, blockRoot); err != nil {
			if s.ctx.Err() != nil {
				return s.ctx.Err()
			}
			removeFailures++
			if firstRemoveErr == nil {
				firstFailedSlot, firstRemoveErr = i, err
			}
		}
	}
	if removeFailures > 0 {
		// The loop spans at least CaplinMergeLimit slots and a storage fault hits every
		// one of them, so the failures are aggregated rather than warned per slot.
		s.logger.Warn("[Antiquary] Failed to remove blob sidecars", "slots", removeFailures, "firstSlot", firstFailedSlot, "err", firstRemoveErr)
	}
	return nil
}
