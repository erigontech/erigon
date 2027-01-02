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

package network

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/btree"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/blobfetch"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

const (
	blobDownloaderInterval      = 12 * time.Second
	blobLogInterval             = 30 * time.Second
	blobBackfillWarningInterval = 4 * time.Minute
	// PeerDAS batches four blocks per recovery task and has eight workers.
	blocksBatchSize = uint64(32)
	// Retry attempts are serial, so keep their per-cycle budget independent of
	// the larger concurrent scan batch.
	blobRetryBatchSize    = uint64(8)
	blobRetryCheckTimeout = time.Second
	blobRetryShardBits    = 10
	maxBlobRetryRanges    = 1 << blobRetryShardBits
	blobRetryShardShift   = 64 - blobRetryShardBits
	// bounds a fulu block's column recovery; columns past the custody window are
	// unfetchable and would otherwise block forever.
	blobColumnBackfillTimeout  = 30 * time.Second
	blobBackfillCompleteMetric = "caplin_blob_backfill_complete"
)

// Created on the first report, so a node that never runs blob backfill exports no misleading 0.
var blobBackfillCompleteGauge = sync.OnceValue(func() metrics.Gauge {
	return metrics.GetOrCreateGauge(blobBackfillCompleteMetric)
})

type blobRetryRange struct {
	start          uint64
	end            uint64
	cursor         uint64
	intervals      *btree.BTreeG[blobRetryInterval]
	intervalCursor uint64
	work           uint64
}

type blobRetryInterval struct {
	start  uint64
	end    uint64
	cursor uint64
}

// incompleteBlock pairs a block with the canonical root the index holds for its slot.
// ReadBeaconBlockBodyBySlot decodes blocks without their execution payload, so the block cannot
// supply that root itself: hashing it yields one that never existed on chain, and peers serve
// columns and sidecars by the real root.
type incompleteBlock struct {
	block *cltypes.SignedBeaconBlock
	root  common.Hash
	// payloadUnresolved marks a Gloas block for which blobfetch.ExpectedBlobs found no usable canonical child, so
	// whether it has blobs on the network is not known.
	payloadUnresolved bool
	// retry marks a slot from the retry list: retries visit scattered slots in their own order, so they do not count
	// toward an endpoint's window, which assumes the scan's descending order.
	retry bool
}

// rootedColumnBlock supplies the canonical root to the PeerDAS column request, which otherwise
// hashes the block it is given.
type rootedColumnBlock struct {
	*cltypes.SignedBeaconBlock
	root common.Hash
}

func (r rootedColumnBlock) BlockHashSSZ() ([32]byte, error) { return r.root, nil }

// SyncedChecker is an interface to check if the forkchoice is synced
type SyncedChecker interface {
	Synced() bool
}

// PeerDasGetter is an interface to get the PeerDas instance
type PeerDasGetter interface {
	GetPeerDas() das.PeerDas
}

type blobPeerClient interface {
	Peers() (uint64, error)
	blobRequester
}

type blobSnapshotReader interface {
	FrozenBlobs() uint64
	VisibleSegmentsMaxTo(snaptype.Enum) uint64
	ViewSingleFile(snaptype.Type, uint64) (*snapshotsync.VisibleSegment, bool, func())
}

// BlobHistoryDownloader downloads blob history backwards from a head slot
type BlobHistoryDownloader struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	beaconCfg   *clparams.BeaconChainConfig
	ethClock    eth_clock.EthereumClock
	rpc         blobPeerClient
	indiciesDB  kv.RoDB
	blobStorage blob_storage.BlobStorage
	blockReader freezeblocks.BeaconSnapshotReader
	sn          blobSnapshotReader

	// Beacon API endpoints asked for a block's blobs before peers.
	endpoints       []string
	endpointWorkers int
	endpointCPU     *semaphore.Weighted
	endpointMu      sync.Mutex
	endpointStates  []endpointState
	endpointNow     func() time.Time

	syncedChecker SyncedChecker
	peerDasGetter PeerDasGetter

	// headSlot is the slot we start downloading from (currentSlot + 1)
	headSlot atomic.Uint64
	// highestBackfilledSlot is the highest slot we've successfully backfilled to
	highestBackfilledSlot  atomic.Uint64
	nextBackfillTargetSlot uint64
	nextBackfillWarning    time.Time
	denebStartSlot         uint64
	retryRanges            []blobRetryRange
	retryRangeCursor       uint64
	// archiveBlobs indicates whether to archive all blobs or just recent ones
	archiveBlobs bool
	// archiveFromSlot bounds the archive backfill from below; zero archives from Deneb
	archiveFromSlot uint64
	// immediateBlobsBackfilling indicates whether to backfill blobs immediately
	immediateBlobsBackfilling bool
	// columnBackfillTimeout bounds one batched Fulu PeerDAS column recovery
	columnBackfillTimeout time.Duration
	verifyBlobSidecars    func([]*cltypes.BlobSidecar, clparams.StateVersion, func(*cltypes.SignedBeaconBlockHeader) error) error

	running           atomic.Bool
	backfillCompleted atomic.Bool
	logger            log.Logger

	notifyBlobBackfilled *BlobBackfilledNotifier
	notifyPending        bool
	notifyPendingValue   bool
	notifyRunning        bool

	mu sync.RWMutex
}

// BlobBackfilledNotifier identifies one blob backfill completion subscription.
type BlobBackfilledNotifier struct {
	notify func(bool)
}

// NewBlobBackfilledNotifier creates a blob backfill completion subscription.
func NewBlobBackfilledNotifier(notify func(bool)) *BlobBackfilledNotifier {
	if notify == nil {
		return nil
	}
	return &BlobBackfilledNotifier{notify: notify}
}

// NewBlobHistoryDownloader creates a new BlobHistoryDownloader
func NewBlobHistoryDownloader(
	ctx context.Context,
	beaconCfg *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
	rpc *rpc.BeaconRpcP2P,
	indiciesDB kv.RoDB,
	blobStorage blob_storage.BlobStorage,
	blockReader freezeblocks.BeaconSnapshotReader,
	sn *freezeblocks.CaplinSnapshots,
	syncedChecker SyncedChecker,
	peerDasGetter PeerDasGetter,
	archiveBlobs bool,
	archiveFromSlot uint64,
	immediateBlobsBackfilling bool,
	logger log.Logger,
) *BlobHistoryDownloader {
	if ethClock == nil {
		panic("ethClock is required")
	}
	targetSlot := beaconCfg.DenebForkEpoch * beaconCfg.SlotsPerEpoch
	ctx, cancel := context.WithCancel(ctx)
	return &BlobHistoryDownloader{
		ctx:                       ctx,
		cancel:                    cancel,
		beaconCfg:                 beaconCfg,
		ethClock:                  ethClock,
		rpc:                       rpc,
		indiciesDB:                indiciesDB,
		blobStorage:               blobStorage,
		blockReader:               blockReader,
		sn:                        sn,
		syncedChecker:             syncedChecker,
		peerDasGetter:             peerDasGetter,
		nextBackfillTargetSlot:    targetSlot,
		denebStartSlot:            targetSlot,
		archiveBlobs:              archiveBlobs,
		archiveFromSlot:           archiveFromSlot,
		immediateBlobsBackfilling: immediateBlobsBackfilling,
		columnBackfillTimeout:     blobColumnBackfillTimeout,
		verifyBlobSidecars:        blob_storage.VerifyBlobSidecars,
		logger:                    logger,
	}
}

const (
	endpointMissesBeforeCutoff  = 4
	endpointFailuresBeforePause = 3
	endpointPause               = 5 * time.Minute
)

// endpointState tracks one endpoint. The pass walks down from the head and a pruned endpoint serves only the slots
// above its window, so after endpointMissesBeforeCutoff slots in a row it did not serve, slots at or below the highest
// of them are not asked for again in this pass; a single gap does not end the window. An endpoint that fails in other
// ways (down, timing out, rate-limiting) costs a full retry cycle per block, so it is paused after a few failures.
type endpointState struct {
	unservedAt  uint64
	misses      int
	highestMiss uint64
	failures    int
	pausedUntil time.Time
}

// blobEndpointWorkers returns the configured worker count, or for 0 a quarter of cpus and at least one: each worker
// keeps about one CPU busy while it computes a missing proof.
func blobEndpointWorkers(configured, cpus int) int {
	if configured > 0 {
		return configured
	}
	return max(1, cpus/4)
}

// SetBlobEndpoints makes the backfill ask the beacon API endpoints for a block's blobs before peers. workers bounds the
// missing proofs computed at a time, and twice as many blocks are fetched at a time; 0 workers picks the count from
// GOMAXPROCS, which unlike NumCPU follows a container's CPU limit.
func (b *BlobHistoryDownloader) SetBlobEndpoints(endpoints []string, workers int) {
	b.endpoints = endpoints
	cpus := runtime.GOMAXPROCS(0)
	b.endpointWorkers = blobEndpointWorkers(workers, cpus)
	b.endpointCPU = semaphore.NewWeighted(int64(b.endpointWorkers))
	b.endpointStates = make([]endpointState, len(endpoints))
	b.endpointNow = time.Now
	hosts := make([]string, len(endpoints))
	for i, endpoint := range endpoints {
		hosts[i] = blobfetch.RedactEndpoint(endpoint)
	}
	b.logger.Info("[BlobHistoryDownloader] Blob backfill asks beacon API endpoints before peers", "endpoints", strings.Join(hosts, ","),
		"workers", b.endpointWorkers, "auto", workers <= 0, "usableCPUs", cpus,
		"tuning", "each worker uses about one CPU while it computes a missing proof; the default is a quarter of the usable CPUs, set --caplin.blobs-backfill-endpoint-workers to the CPUs the node can spare")
	if b.endpointWorkers > cpus {
		b.logger.Warn("[BlobHistoryDownloader] More blob backfill workers than usable CPUs: the backfill competes with chain-tip work",
			"workers", b.endpointWorkers, "usableCPUs", cpus)
	}
}

func (b *BlobHistoryDownloader) resetEndpointWindows() {
	b.endpointMu.Lock()
	defer b.endpointMu.Unlock()
	for i := range b.endpointStates {
		state := &b.endpointStates[i]
		state.unservedAt, state.misses, state.highestMiss = 0, 0, 0
	}
}

func (b *BlobHistoryDownloader) endpointUsable(i int, slot uint64) bool {
	b.endpointMu.Lock()
	defer b.endpointMu.Unlock()
	state := &b.endpointStates[i]
	return slot > state.unservedAt && !b.endpointNow().Before(state.pausedUntil)
}

// recordEndpointHealth counts failures as requests finish, so requests that start after a pause see it.
func (b *BlobHistoryDownloader) recordEndpointHealth(i int, err error) {
	b.endpointMu.Lock()
	defer b.endpointMu.Unlock()
	state := &b.endpointStates[i]
	switch {
	case err == nil || blobfetch.NotServed(err):
		state.failures = 0
	case b.ctx.Err() != nil:
	default:
		state.failures++
		if state.failures >= endpointFailuresBeforePause {
			state.failures = 0
			state.pausedUntil = b.endpointNow().Add(endpointPause)
			b.logger.Warn("[BlobHistoryDownloader] Blob backfill endpoint keeps failing, pausing it", "endpoint",
				blobfetch.RedactEndpoint(b.endpoints[i]), "pause", endpointPause, "err", err)
		}
	}
}

// recordEndpointWindow counts served and unserved scan slots; the caller applies them from the newest slot down.
func (b *BlobHistoryDownloader) recordEndpointWindow(i int, item incompleteBlock, err error) {
	if item.retry || item.payloadUnresolved {
		return
	}
	b.endpointMu.Lock()
	defer b.endpointMu.Unlock()
	state := &b.endpointStates[i]
	switch {
	case err == nil:
		state.misses, state.highestMiss = 0, 0
	case blobfetch.NotServed(err) && b.ctx.Err() == nil:
		state.misses++
		state.highestMiss = max(state.highestMiss, item.block.Block.Slot)
		if state.misses >= endpointMissesBeforeCutoff {
			state.unservedAt = max(state.unservedAt, state.highestMiss)
		}
	}
}

// fetchFromEndpoints stores the blobs of every block an endpoint serves and returns the blocks still incomplete.
func (b *BlobHistoryDownloader) fetchFromEndpoints(batch []incompleteBlock) []incompleteBlock {
	filled := make([]bool, len(batch))
	var resultsMu sync.Mutex
	var results []endpointResult
	record := func(r endpointResult) {
		resultsMu.Lock()
		defer resultsMu.Unlock()
		results = append(results, r)
	}
	// Requests mostly wait on the network, so twice as many run as there are workers; the CPU work they do is bounded
	// by endpointCPU, one slot per proof.
	var g errgroup.Group
	g.SetLimit(2 * b.endpointWorkers)
	for i, item := range batch {
		g.Go(func() error {
			filled[i] = b.fetchFromEndpoint(item, record)
			return nil
		})
	}
	_ = g.Wait()
	// Requests finish in any order, but a run of misses is a run of slots, so results apply from the newest slot down.
	slices.SortStableFunc(results, func(x, y endpointResult) int {
		return cmp.Compare(y.item.block.Block.Slot, x.item.block.Block.Slot)
	})
	for _, r := range results {
		b.recordEndpointWindow(r.endpoint, r.item, r.err)
	}
	remaining := make([]incompleteBlock, 0, len(batch))
	for i, item := range batch {
		if !filled[i] {
			remaining = append(remaining, item)
		}
	}
	return remaining
}

type endpointResult struct {
	endpoint int
	item     incompleteBlock
	err      error
}

func (b *BlobHistoryDownloader) fetchFromEndpoint(item incompleteBlock, record func(endpointResult)) bool {
	slot := item.block.Block.Slot
	for i, endpoint := range b.endpoints {
		if b.ctx.Err() != nil {
			return false
		}
		if !b.endpointUsable(i, slot) {
			continue
		}
		err := blobfetch.FetchAndStore(b.ctx, b.blobStorage, endpoint, item.root, item.block, b.readBlindedBlock(slot), b.endpointCPU)
		if errors.Is(err, blobfetch.ErrStoredBlock) {
			b.logger.Debug("[BlobHistoryDownloader] Could not read the stored block", "slot", slot, "endpoint", blobfetch.RedactEndpoint(endpoint), "err", err)
			continue
		}
		b.recordEndpointHealth(i, err)
		record(endpointResult{endpoint: i, item: item, err: err})
		if err == nil {
			return true
		}
		b.logger.Debug("[BlobHistoryDownloader] Endpoint did not fill block", "slot", slot, "endpoint", blobfetch.RedactEndpoint(endpoint), "err", err)
	}
	return false
}

func (b *BlobHistoryDownloader) readBlindedBlock(slot uint64) func(context.Context) (*cltypes.SignedBlindedBeaconBlock, error) {
	return func(ctx context.Context) (*cltypes.SignedBlindedBeaconBlock, error) {
		tx, err := b.indiciesDB.BeginRo(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		return b.blockReader.ReadBlindedBlockBySlot(ctx, tx, slot)
	}
}

// SetHeadSlot sets the head slot to download from (should be currentSlot + 1)
func (b *BlobHistoryDownloader) SetHeadSlot(slot uint64) {
	b.headSlot.Store(slot)
}

// SetNotifyBlobBackfilled sets the callback for blob backfilling completeness changes.
func (b *BlobHistoryDownloader) SetNotifyBlobBackfilled(notify *BlobBackfilledNotifier) {
	b.mu.Lock()
	sameNotify := b.notifyBlobBackfilled == notify
	b.notifyBlobBackfilled = notify
	if notify == nil {
		b.notifyPending = false
	} else if !b.notifyRunning || !sameNotify {
		b.notifyPending = true
		b.notifyPendingValue = b.backfillCompleted.Load()
	}
	start := b.startNotifyDrainLocked()
	b.mu.Unlock()
	if start {
		b.drainBlobBackfilledNotifications()
	}
}

func publishBackfillCompleted(completed bool) {
	if completed {
		blobBackfillCompleteGauge().SetUint64(1)
	} else {
		blobBackfillCompleteGauge().SetUint64(0)
	}
}

func (b *BlobHistoryDownloader) setBackfillCompleted(completed bool) {
	publishBackfillCompleted(completed)
	if b.backfillCompleted.Swap(completed) == completed {
		return
	}
	b.mu.Lock()
	if b.notifyBlobBackfilled != nil {
		b.notifyPending = true
		b.notifyPendingValue = completed
	}
	start := b.startNotifyDrainLocked()
	b.mu.Unlock()
	if start {
		b.drainBlobBackfilledNotifications()
	}
}

func (b *BlobHistoryDownloader) startNotifyDrainLocked() bool {
	if b.notifyRunning || !b.notifyPending || b.notifyBlobBackfilled == nil {
		return false
	}
	b.notifyRunning = true
	return true
}

func (b *BlobHistoryDownloader) drainBlobBackfilledNotifications() {
	for {
		b.mu.Lock()
		if !b.notifyPending || b.notifyBlobBackfilled == nil {
			b.notifyRunning = false
			b.mu.Unlock()
			return
		}
		notify := b.notifyBlobBackfilled
		completed := b.notifyPendingValue
		b.notifyPending = false
		b.mu.Unlock()
		notify.notify(completed)
	}
}

// HeadSlot returns the current head slot
func (b *BlobHistoryDownloader) HeadSlot() uint64 {
	return b.headSlot.Load()
}

// HighestBackfilledSlot returns the highest slot that has been backfilled
func (b *BlobHistoryDownloader) HighestBackfilledSlot() uint64 {
	return b.highestBackfilledSlot.Load()
}

// Running returns whether the downloader is currently running
func (b *BlobHistoryDownloader) Running() bool {
	return b.running.Load()
}

// Start begins the blob history download loop, querying every 12 seconds
func (b *BlobHistoryDownloader) Start() {
	if !b.archiveBlobs && !b.immediateBlobsBackfilling {
		return // nothing to do
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.running.Load() {
		return // already running
	}
	publishBackfillCompleted(b.backfillCompleted.Load())
	b.nextBackfillWarning = time.Now().Add(blobBackfillWarningInterval)
	if b.ctx.Err() != nil {
		return
	}

	b.running.Store(true)
	b.wg.Go(b.run)
}

func (b *BlobHistoryDownloader) Stop() {
	b.mu.Lock()
	b.cancel()
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *BlobHistoryDownloader) run() {
	defer b.running.Store(false)

	// Do an initial download immediately
	if err := b.downloadOnce(true); err != nil {
		b.logger.Error("[BlobHistoryDownloader] Error downloading blobs", "err", err)
	}

	downloadTimer := time.NewTimer(blobDownloaderInterval)
	defer downloadTimer.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-downloadTimer.C:
			b.warnBackfillIncomplete()
			if err := b.downloadOnce(false); err != nil {
				b.logger.Error("[BlobHistoryDownloader] Error downloading blobs", "err", err)
			}
			downloadTimer.Reset(blobDownloaderInterval)
		}
	}
}

func (b *BlobHistoryDownloader) warnBackfillIncomplete() {
	if b.backfillCompleted.Load() || time.Now().Before(b.nextBackfillWarning) {
		return
	}
	logCtx := []any{
		"currentSlot", b.headSlot.Load(), "highestBackfilled", b.highestBackfilledSlot.Load(),
		"frozenBlobsTo", b.sn.FrozenBlobs(), "frozenBlocksTo", b.sn.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum()),
	}
	if len(b.retryRanges) > 0 {
		var unresolved uint64
		for i := range b.retryRanges {
			unresolved += b.retryRanges[i].workCount()
		}
		logCtx = append(logCtx, "unresolvedSlots", unresolved,
			"lowestUnresolved", b.retryRanges[0].start, "highestUnresolved", b.retryRanges[len(b.retryRanges)-1].end)
	}
	b.logger.Warn("[BlobHistoryDownloader] Blob backfilling is not finished, some blobs might be unavailable", logCtx...)
	b.nextBackfillWarning = time.Now().Add(blobBackfillWarningInterval)
}

// downloadOnce performs a single download pass
func (b *BlobHistoryDownloader) downloadOnce(shouldLog bool) error {
	currentSlot := b.headSlot.Load()
	if currentSlot == 0 {
		return nil // not initialized yet
	}
	b.resetEndpointWindows()
	startSlot := currentSlot

	if !b.sourcesAvailable() {
		return nil
	}

	logInterval := time.NewTicker(blobLogInterval)
	defer logInterval.Stop()

	prevLogSlot := currentSlot
	prevTime := time.Now()
	retryPending := true
	targetSlot := b.nextBackfillTargetSlot
	retryFloor := uint64(0)
	blobRetentionFloor := uint64(0)
	fuluRetentionFloor := uint64(0)
	// in case of non-archive mode, we only backfill the last relevant epochs;
	// a bounded archive stops at its start slot or the serving window, whichever is lower
	if !b.archiveBlobs || b.archiveFromSlot > 0 {
		retentionSlot := b.ethClock.GetCurrentSlot()
		blobRetentionFloor = b.beaconCfg.BlobBackfillFloor(retentionSlot, clparams.CaplinFloor{Archive: b.archiveBlobs, Slot: b.archiveFromSlot})
		if !b.archiveBlobs {
			fuluRetentionFloor = b.beaconCfg.DataColumnSidecarServeRangeStartSlot(retentionSlot)
		}
		targetSlot = min(currentSlot, max(targetSlot, blobRetentionFloor))
		retryFloor = blobRetentionFloor
	}

	if shouldLog {
		b.logger.Info("[BlobHistoryDownloader] Downloading blobs backwards", "slot", currentSlot)
	}

	var scanning bool
	for currentSlot >= targetSlot {
		b.warnBackfillIncomplete()
		if !b.syncedChecker.Synced() {
			if err := common.Sleep(b.ctx, 5*time.Second); err != nil {
				return nil
			}
			continue
		}
		if retryPending {
			if err := b.retryFailedRecoveries(retryFloor, fuluRetentionFloor); err != nil {
				return err
			}
			if b.ctx.Err() != nil {
				return nil
			}
			retryPending = false
		}
		if currentSlot, scanning = b.skipBlobSegments(currentSlot, targetSlot); !scanning {
			break
		}
		// Admit a lagging head into the loop so retries can advance, but do not
		// recreate non-archive work that has already left the blob-serving range.
		if currentSlot < blobRetentionFloor {
			break
		}
		batch, visited, err := b.collectIncompleteBlocks(currentSlot, targetSlot, fuluRetentionFloor)
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			select {
			case <-b.ctx.Done():
				return b.ctx.Err()
			case <-logInterval.C:
				slotSec := float64(prevLogSlot-currentSlot) / time.Since(prevTime).Seconds()
				prevLogSlot = currentSlot
				prevTime = time.Now()
				progressFloor := b.unfrozenFrom(targetSlot)
				progress := 0.0
				if startSlot > progressFloor {
					processed := startSlot - min(currentSlot, startSlot)
					progress = float64(processed) / float64(startSlot-progressFloor) * 100
				}
				remaining := currentSlot - min(currentSlot, progressFloor)
				b.logger.Info("[BlobHistoryDownloader] Downloading blobs backwards",
					"slot", currentSlot, "to", progressFloor,
					"slots/sec", fmt.Sprintf("%.2f", slotSec),
					"progress", fmt.Sprintf("%.1f%%", progress),
					"eta", utils.ETA(remaining, slotSec))
			default:
			}
			if !b.sourcesAvailable() {
				return nil
			}
			if len(b.endpoints) > 0 {
				// Without peers the blocks the endpoints left wait for the next pass, which rescans them; recovering
				// them now would only queue every older block as a failed recovery.
				if batch = b.fetchFromEndpoints(batch); len(batch) > 0 && !b.peersAvailable() {
					return nil
				}
			}
			if b.recoverFromPeers(batch) {
				b.highestBackfilledSlot.Store(currentSlot)
			}
			if b.ctx.Err() != nil {
				return nil
			}
		}

		// Always advance so an uncompletable batch can't rebuild at the same slot forever.
		// step>=1 guarantees progress; stop once the distance left to the floor is below one
		// step. The loop guard keeps currentSlot>=targetSlot, so neither subtraction underflows.
		step := max(visited, 1)
		if currentSlot-targetSlot < step {
			break
		}
		currentSlot -= step
	}

	if shouldLog {
		b.logger.Info("[BlobHistoryDownloader] Blob history download finished successfully")
	}
	b.nextBackfillTargetSlot = max(b.denebStartSlot, startSlot-min(startSlot, b.beaconCfg.SlotsPerEpoch*2))

	if len(b.retryRanges) != 0 {
		b.setBackfillCompleted(false)
		return nil
	}
	b.setBackfillCompleted(true)
	return nil
}

func (b *BlobHistoryDownloader) blobSegmentHolds(slot uint64) bool {
	_, held, done := b.sn.ViewSingleFile(snaptype.BlobSidecars, slot)
	done()
	return held
}

func (b *BlobHistoryDownloader) skipBlobSegments(slot, floor uint64) (uint64, bool) {
	for b.blobSegmentHolds(slot) {
		if slot < snaptype.CaplinMergeLimit {
			return slot, false
		}
		slot = slot/snaptype.CaplinMergeLimit*snaptype.CaplinMergeLimit - 1
	}
	return slot, slot >= floor
}

func (b *BlobHistoryDownloader) unfrozenFrom(floor uint64) uint64 {
	if b.blobSegmentHolds(max(floor, b.denebStartSlot)) {
		return max(floor, b.sn.FrozenBlobs())
	}
	return floor
}

func (b *BlobHistoryDownloader) retryFailedRecoveries(retryFloor, fuluRetentionFloor uint64) error {
	if len(b.retryRanges) == 0 {
		return nil
	}
	b.trimRetryRanges(b.unfrozenFrom(retryFloor))
	attemptedSlots := make(map[uint64]struct{}, blobRetryBatchSize)
	for range blobRetryBatchSize {
		var slot uint64
		found := false
		for range len(b.retryRanges) {
			if len(b.retryRanges) == 0 {
				break
			}
			rangeIndex := int(b.retryRangeCursor % uint64(len(b.retryRanges)))
			retryRange := &b.retryRanges[rangeIndex]
			slot = retryRange.nextSlot()
			b.retryRangeCursor++
			if _, attempted := attemptedSlots[slot]; attempted {
				continue
			}
			attemptedSlots[slot] = struct{}{}
			found = true
			break
		}
		if !found {
			break
		}

		if b.blobSegmentHolds(slot) {
			b.resolveRetrySlot(slot)
			continue
		}

		item, expectsBlobs, err := b.readRetryBlock(slot)
		block, blockRoot := item.block, item.root
		if err != nil {
			if b.ctx.Err() != nil {
				return nil
			}
			b.logger.Warn("[BlobHistoryDownloader] Failed to read retry block", "slot", slot, "err", err)
			continue
		}
		if block == nil {
			b.resolveRetrySlot(slot)
			continue
		}
		if b.outsideFuluRetention(block, slot, fuluRetentionFloor) {
			b.resolveRetrySlot(slot)
			continue
		}
		if block.Version() < clparams.DenebVersion || block.GetBlobKzgCommitments() == nil {
			b.resolveRetrySlot(slot)
			continue
		}
		if blockRoot == (common.Hash{}) {
			// Without a canonical root the request would carry the payload-stripped hash, which no
			// peer can answer. The slot stays queued and is never trimmed, so log it: otherwise the
			// backfill reports incomplete forever with no output naming the cause.
			b.logger.Warn("[BlobHistoryDownloader] Retry slot has no canonical root", "slot", slot)
			continue
		}
		if !expectsBlobs {
			b.resolveRetrySlot(slot)
			continue
		}
		item.retry = true
		complete, err := b.retryBlock(item)
		if err != nil {
			if b.ctx.Err() != nil {
				return nil
			}
			b.logger.Warn("[BlobHistoryDownloader] Failed to retry blob recovery", "slot", slot, "err", err)
			continue
		}
		if complete {
			b.resolveRetrySlot(slot)
		}
		if b.ctx.Err() != nil {
			return nil
		}
	}
	return nil
}

// readRetryBlock reads the block at slot with its canonical root; expectsBlobs is false for a block with no blobs on
// the network.
func (b *BlobHistoryDownloader) readRetryBlock(slot uint64) (item incompleteBlock, expectsBlobs bool, err error) {
	tx, err := b.indiciesDB.BeginRo(b.ctx)
	if err != nil {
		return item, false, err
	}
	defer tx.Rollback()
	item.block, err = b.blockReader.ReadBeaconBlockBodyBySlot(b.ctx, tx, slot)
	if err != nil || item.block == nil {
		return item, false, err
	}
	if item.root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slot); err != nil || item.root == (common.Hash{}) {
		return item, true, err
	}
	expected, unresolved, err := blobfetch.ExpectedBlobs(b.ctx, tx, b.blockReader, item.root, item.block)
	item.payloadUnresolved = unresolved
	return item, expected > 0, err
}

func (b *BlobHistoryDownloader) retryBlock(item incompleteBlock) (bool, error) {
	block, blockRoot := item.block, item.root
	if block.Version() < clparams.FuluVersion {
		_, complete, err := b.storedBlobSidecarsComplete(b.ctx, block, blockRoot)
		if err != nil {
			b.logger.Warn("[BlobHistoryDownloader] Failed to read stored blob sidecars during retry", "slot", block.GetSlot(), "err", err)
			return false, nil
		}
		if complete {
			return true, nil
		}
	}
	return b.processBatch([]incompleteBlock{item}), nil
}

func (b *BlobHistoryDownloader) addRetrySlot(slot uint64) {
	b.setBackfillCompleted(false)
	shard := slot >> blobRetryShardShift
	index := sort.Search(len(b.retryRanges), func(i int) bool {
		return b.retryRanges[i].start>>blobRetryShardShift >= shard
	})
	if index < len(b.retryRanges) && b.retryRanges[index].start>>blobRetryShardShift == shard {
		b.retryRanges[index].add(slot)
		return
	}
	b.retryRanges = append(b.retryRanges, blobRetryRange{})
	copy(b.retryRanges[index+1:], b.retryRanges[index:])
	b.retryRanges[index] = blobRetryRange{start: slot, end: slot, cursor: slot}
}

func (r *blobRetryRange) nextSlot() uint64 {
	if r.intervals == nil {
		slot := r.cursor
		if slot == r.start {
			r.cursor = r.end
		} else {
			r.cursor--
		}
		return slot
	}
	interval, found := retryIntervalAtOrBefore(r.intervals, r.intervalCursor)
	var slot uint64
	if found && r.intervalCursor <= interval.end {
		slot = r.intervalCursor
	} else if interval, found = retryIntervalAtOrAfter(r.intervals, r.intervalCursor); found {
		slot = interval.start
	} else {
		interval, _ = r.intervals.Min()
		slot = interval.start
	}
	if slot == ^uint64(0) {
		r.intervalCursor = 0
	} else {
		r.intervalCursor = slot + 1
	}
	r.cursor = slot
	return slot
}

func (r blobRetryRange) contains(slot uint64) bool {
	if slot < r.start || slot > r.end {
		return false
	}
	if r.intervals == nil {
		return true
	}
	interval, found := retryIntervalAtOrBefore(r.intervals, slot)
	return found && slot <= interval.end
}

func (r blobRetryRange) workCount() uint64 {
	if r.intervals == nil {
		width := r.end - r.start
		if width == ^uint64(0) {
			return width
		}
		return width + 1
	}
	return r.work
}

func (r *blobRetryRange) add(slot uint64) {
	if r.intervals == nil {
		if r.start <= slot && slot <= r.end {
			return
		}
		if r.end != ^uint64(0) && slot == r.end+1 {
			r.end = slot
			return
		}
		if slot != ^uint64(0) && slot+1 == r.start {
			r.start = slot
			return
		}
		r.intervals = newBlobRetryIntervalTree()
		r.intervals.ReplaceOrInsert(blobRetryInterval{start: r.start, end: r.end, cursor: r.cursor})
		r.intervals.ReplaceOrInsert(blobRetryInterval{start: slot, end: slot, cursor: slot})
		r.work = r.workCountWithoutCache() + 1
		r.refreshBounds()
		return
	}
	previous, hasPrevious := retryIntervalAtOrBefore(r.intervals, slot)
	if hasPrevious && slot <= previous.end {
		return
	}
	next, hasNext := retryIntervalAtOrAfter(r.intervals, slot)
	mergePrevious := hasPrevious && previous.end != ^uint64(0) && previous.end+1 == slot
	mergeNext := hasNext && slot != ^uint64(0) && slot+1 == next.start
	switch {
	case mergePrevious && mergeNext:
		r.intervals.Delete(previous)
		r.intervals.Delete(next)
		previous.end = next.end
		r.intervals.ReplaceOrInsert(previous)
	case mergePrevious:
		r.intervals.Delete(previous)
		previous.end = slot
		r.intervals.ReplaceOrInsert(previous)
	case mergeNext:
		r.intervals.Delete(next)
		next.start = slot
		r.intervals.ReplaceOrInsert(next)
	default:
		r.intervals.ReplaceOrInsert(blobRetryInterval{start: slot, end: slot, cursor: slot})
	}
	if r.work != ^uint64(0) {
		r.work++
	}
	r.refreshBounds()
}

func newBlobRetryIntervalTree() *btree.BTreeG[blobRetryInterval] {
	return btree.NewG(8, func(left, right blobRetryInterval) bool { return left.start < right.start })
}

func retryIntervalAtOrBefore(tree *btree.BTreeG[blobRetryInterval], slot uint64) (blobRetryInterval, bool) {
	var interval blobRetryInterval
	found := false
	tree.DescendLessOrEqual(blobRetryInterval{start: slot}, func(item blobRetryInterval) bool {
		interval = item
		found = true
		return false
	})
	return interval, found
}

func retryIntervalAtOrAfter(tree *btree.BTreeG[blobRetryInterval], slot uint64) (blobRetryInterval, bool) {
	var interval blobRetryInterval
	found := false
	tree.AscendGreaterOrEqual(blobRetryInterval{start: slot}, func(item blobRetryInterval) bool {
		interval = item
		found = true
		return false
	})
	return interval, found
}

func (r *blobRetryRange) refreshBounds() {
	first, _ := r.intervals.Min()
	last, _ := r.intervals.Max()
	r.start = first.start
	r.end = last.end
}

func (r blobRetryRange) workCountWithoutCache() uint64 {
	width := r.end - r.start
	if width == ^uint64(0) {
		return width
	}
	return width + 1
}

func (b *BlobHistoryDownloader) addRetryBlocks(blocks []incompleteBlock) {
	for _, item := range blocks {
		b.addRetrySlot(item.block.GetSlot())
	}
}

func (b *BlobHistoryDownloader) resolveRetrySlot(slot uint64) {
	for i := range b.retryRanges {
		retryRange := &b.retryRanges[i]
		if !retryRange.contains(slot) {
			continue
		}
		if retryRange.remove(slot) {
			last := len(b.retryRanges) - 1
			copy(b.retryRanges[i:], b.retryRanges[i+1:])
			b.retryRanges[last] = blobRetryRange{}
			b.retryRanges = b.retryRanges[:last]
		}
		return
	}
}

func (r *blobRetryRange) remove(slot uint64) bool {
	if r.intervals == nil {
		if r.start == r.end {
			return true
		}
		switch {
		case slot == r.start:
			r.start++
		case slot == r.end:
			r.end--
		default:
			left := blobRetryInterval{start: r.start, end: slot - 1, cursor: r.cursor}
			if left.cursor < left.start || left.cursor > left.end {
				left.cursor = left.end
			}
			right := blobRetryInterval{start: slot + 1, end: r.end, cursor: r.end}
			r.intervals = newBlobRetryIntervalTree()
			r.intervals.ReplaceOrInsert(left)
			r.intervals.ReplaceOrInsert(right)
			r.work = r.workCountWithoutCache() - 1
			r.refreshBounds()
			return false
		}
		if r.cursor < r.start || r.cursor > r.end {
			r.cursor = r.end
		}
		return false
	}
	interval, found := retryIntervalAtOrBefore(r.intervals, slot)
	if !found || slot > interval.end {
		return false
	}
	r.intervals.Delete(interval)
	switch {
	case interval.start == interval.end:
	case slot == interval.start:
		interval.start++
		if interval.cursor < interval.start || interval.cursor > interval.end {
			interval.cursor = interval.end
		}
		r.intervals.ReplaceOrInsert(interval)
	case slot == interval.end:
		interval.end--
		if interval.cursor > interval.end {
			interval.cursor = interval.end
		}
		r.intervals.ReplaceOrInsert(interval)
	default:
		left := blobRetryInterval{start: interval.start, end: slot - 1, cursor: interval.cursor}
		if left.cursor < left.start || left.cursor > left.end {
			left.cursor = left.end
		}
		right := blobRetryInterval{start: slot + 1, end: interval.end, cursor: interval.end}
		r.intervals.ReplaceOrInsert(left)
		r.intervals.ReplaceOrInsert(right)
	}
	if r.work > 0 {
		r.work--
	}
	if r.intervals.Len() == 0 {
		return true
	}
	if r.intervals.Len() == 1 {
		interval, _ := r.intervals.Min()
		*r = blobRetryRange{start: interval.start, end: interval.end, cursor: interval.cursor}
		return false
	}
	r.refreshBounds()
	return false
}

func (b *BlobHistoryDownloader) trimRetryRanges(firstUnfrozenSlot uint64) {
	kept := b.retryRanges[:0]
	for _, retryRange := range b.retryRanges {
		if retryRange.end < firstUnfrozenSlot {
			continue
		}
		if retryRange.intervals != nil {
			retryRange.trimBefore(firstUnfrozenSlot)
			if retryRange.intervals != nil && retryRange.intervals.Len() == 0 {
				continue
			}
			kept = append(kept, retryRange)
			continue
		}
		if retryRange.start < firstUnfrozenSlot {
			retryRange.start = firstUnfrozenSlot
		}
		if retryRange.cursor < retryRange.start || retryRange.cursor > retryRange.end {
			retryRange.cursor = retryRange.end
		}
		kept = append(kept, retryRange)
	}
	clear(b.retryRanges[len(kept):])
	b.retryRanges = kept
}

func (r *blobRetryRange) trimBefore(floor uint64) {
	if floor == 0 || r.intervals == nil {
		return
	}
	remove := make([]blobRetryInterval, 0)
	r.intervals.AscendLessThan(blobRetryInterval{start: floor}, func(interval blobRetryInterval) bool {
		remove = append(remove, interval)
		return true
	})
	for _, interval := range remove {
		r.intervals.Delete(interval)
		removedEnd := min(interval.end, floor-1)
		removed := removedEnd - interval.start + 1
		if removed > r.work {
			r.work = 0
		} else {
			r.work -= removed
		}
		if interval.end >= floor {
			interval.start = floor
			if interval.cursor < interval.start || interval.cursor > interval.end {
				interval.cursor = interval.end
			}
			r.intervals.ReplaceOrInsert(interval)
		}
	}
	if r.intervals.Len() == 1 {
		interval, _ := r.intervals.Min()
		*r = blobRetryRange{start: interval.start, end: interval.end, cursor: interval.cursor}
		return
	}
	if r.intervals.Len() > 0 {
		r.refreshBounds()
	}
}

// sourcesAvailable reports whether a pass can fetch anything: endpoints do not need peers, and the peer steps check
// for peers themselves.
func (b *BlobHistoryDownloader) sourcesAvailable() bool {
	return len(b.endpoints) > 0 || b.peersAvailable()
}

func (b *BlobHistoryDownloader) peersAvailable() bool {
	peers, err := b.rpc.Peers()
	if err != nil {
		b.logger.Warn("[BlobHistoryDownloader] Failed to get peer count", "err", err)
		return false
	}
	if peers == 0 {
		b.logger.Debug("[BlobHistoryDownloader] Skipping iteration because no peers are available")
		return false
	}
	return true
}

// collectIncompleteBlocks scans backwards from currentSlot for Deneb+ blocks still
// missing blobs. Its read tx is released before the caller's network download.
func (b *BlobHistoryDownloader) collectIncompleteBlocks(currentSlot, targetSlot, fuluRetentionFloor uint64) (batch []incompleteBlock, visited uint64, err error) {
	tx, err := b.indiciesDB.BeginRo(b.ctx)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()

	batch = make([]incompleteBlock, 0, blocksBatchSize)
	for ; visited < blocksBatchSize; visited++ {
		if currentSlot < visited || currentSlot-visited < targetSlot || b.blobSegmentHolds(currentSlot-visited) {
			break
		}
		block, err := b.blockReader.ReadBeaconBlockBodyBySlot(b.ctx, tx, currentSlot-visited)
		if errors.Is(err, snapshotsync.ErrMissingWord) {
			b.addRetrySlot(currentSlot - visited)
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		if block == nil {
			continue
		}
		if block.Version() < clparams.DenebVersion {
			break
		}
		slot := currentSlot - visited
		if b.outsideFuluRetention(block, slot, fuluRetentionFloor) {
			continue
		}
		// The canonical root from the index, never block.Block.HashSSZ():
		// ReadBeaconBlockBodyBySlot strips the execution payload, so hashing the block yields a
		// root that never existed on chain and the blob-store lookup below always misses.
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return nil, 0, err
		}
		if blockRoot == (common.Hash{}) {
			// Below BlocksAvailable the reader goes straight to the segment without consulting the
			// canonical index, so a zero root means indexing has not caught up rather than an empty
			// slot. Failing the pass leaves the target and completion state intact; skipping would
			// count the slot as visited and let the pass report success with its blobs unfetched.
			return nil, 0, fmt.Errorf("no canonical block root for slot %d: snapshot indexing has not caught up", slot)
		}
		commitments := block.Block.Body.GetBlobKzgCommitments()
		if commitments == nil {
			// For GLOAS, nil means SignedExecutionPayloadBid is absent — unexpected for a valid block.
			// For pre-GLOAS this should not happen on Deneb+.
			b.logger.Warn("[BlobHistoryDownloader] skipping block with nil kzg commitments", "slot", block.Block.Slot, "version", block.Version())
			continue
		}
		expected, payloadUnresolved, err := blobfetch.ExpectedBlobs(b.ctx, tx, b.blockReader, blockRoot, block)
		if err != nil {
			return nil, 0, err
		}
		if expected == 0 && commitments.Len() > 0 {
			continue
		}
		blobsCount, err := b.blobStorage.KzgCommitmentsCount(b.ctx, blockRoot)
		if err != nil {
			return nil, 0, err
		}
		if commitments.Len() == int(blobsCount) {
			available, err := b.storedSidecarsAvailable(blockRoot, slot, commitments.Len())
			if err != nil {
				return nil, 0, err
			}
			if available {
				continue
			}
		}
		batch = append(batch, incompleteBlock{block: block, root: blockRoot, payloadUnresolved: payloadUnresolved})
	}
	return batch, visited, nil
}

func (b *BlobHistoryDownloader) outsideFuluRetention(block *cltypes.SignedBeaconBlock, slot, retentionFloor uint64) bool {
	return block.Version() >= clparams.FuluVersion && slot < retentionFloor
}

// storedSidecarsAvailable reports whether a count-equal slot is actually backed by files, since
// pruning drops sidecar files but leaves their count rows.
func (b *BlobHistoryDownloader) storedSidecarsAvailable(blockRoot common.Hash, slot uint64, commitments int) (bool, error) {
	for idx := range commitments {
		exists, err := b.blobStorage.BlobSidecarExists(b.ctx, slot, blockRoot, uint64(idx))
		if err != nil {
			return false, err
		}
		if !exists {
			return false, nil
		}
	}
	return true, nil
}

func (b *BlobHistoryDownloader) processBatch(batch []incompleteBlock) bool {
	if len(b.endpoints) > 0 {
		batch = b.fetchFromEndpoints(batch)
	}
	return b.recoverFromPeers(batch)
}

func (b *BlobHistoryDownloader) recoverFromPeers(batch []incompleteBlock) bool {
	if len(batch) == 0 {
		return true
	}
	fuluBlocks := make([]incompleteBlock, 0, len(batch))
	denebBlocks := make([]incompleteBlock, 0, len(batch))
	for _, item := range batch {
		if item.block.Version() >= clparams.FuluVersion {
			fuluBlocks = append(fuluBlocks, item)
		} else {
			denebBlocks = append(denebBlocks, item)
		}
	}
	complete := true
	if len(denebBlocks) > 0 {
		complete = b.recoverDenebBlobs(denebBlocks)
	}
	if b.ctx.Err() != nil {
		return false
	}
	if len(fuluBlocks) > 0 {
		complete = b.recoverFuluColumns(fuluBlocks) && complete
	}
	return complete
}

func (b *BlobHistoryDownloader) recoverDenebBlobs(blocks []incompleteBlock) bool {
	requestedBlocks := make([]incompleteBlock, 0, len(blocks))
	for _, item := range blocks {
		if item.block.GetBlobKzgCommitments().Len() == 0 {
			continue
		}
		requestedBlocks = append(requestedBlocks, item)
	}
	if len(requestedBlocks) == 0 {
		return true
	}
	req, err := blobsIdentifiersFromRootedBlocks(requestedBlocks, b.beaconCfg)
	if err != nil {
		b.logger.Debug("[BlobHistoryDownloader] Error generating blob identifiers", "err", err)
		b.addRetryBlocks(requestedBlocks)
		return false
	}
	batch, err := newDenebRecoveryBatch(requestedBlocks, req)
	if err != nil {
		b.addRetryBlocks(requestedBlocks)
		return false
	}
	if !b.peersAvailable() {
		b.addRetryBlocks(requestedBlocks)
		return false
	}
	_, err = requestBlobsForBackfill(b.ctx, b.rpc, batch.remaining, func(ctx context.Context, candidate *PeerAndSidecars) (bool, bool, error) {
		progress, err := batch.validate(candidate.requested, candidate.Responses)
		if err != nil {
			return false, false, err
		}
		stored, err := batch.store(ctx, b.blobStorage)
		if err != nil {
			return progress > 0 || batch.hasCompleteUnstoredGroup(), false, err
		}
		return progress > 0 || stored > 0, batch.complete(), nil
	})
	if err != nil {
		b.logger.Debug("[BlobHistoryDownloader] Error requesting blobs", "err", err)
		b.addRetryBlocks(requestedBlocks)
	}
	requestFailed := err != nil
	complete := !requestFailed
	for _, item := range blocks {
		block, blockRoot := item.block, item.root
		if requestFailed {
			group := batch.groups[blockRoot]
			if group == nil || !group.stored {
				continue
			}
		}
		_, blockComplete, err := b.storedBlobSidecarsComplete(b.ctx, block, blockRoot)
		if err != nil || !blockComplete {
			b.addRetrySlot(block.GetSlot())
			complete = false
		}
	}
	return complete
}

type blobIdentifierKey struct {
	root  common.Hash
	index uint64
}

type requestedBlobBlock struct {
	block    *cltypes.SignedBeaconBlock
	ids      []*cltypes.BlobIdentifier
	sidecars map[uint64]*cltypes.BlobSidecar
	stored   bool
}

type denebRecoveryBatch struct {
	groups   map[common.Hash]*requestedBlobBlock
	order    []common.Hash
	verifier func([]*cltypes.BlobSidecar, func(*cltypes.SignedBeaconBlockHeader) error) error
}

func newDenebRecoveryBatch(blocks []incompleteBlock, req *solid.ListSSZ[*cltypes.BlobIdentifier]) (*denebRecoveryBatch, error) {
	batch := &denebRecoveryBatch{
		groups: make(map[common.Hash]*requestedBlobBlock, len(blocks)),
		order:  make([]common.Hash, 0, len(blocks)),
		verifier: func(sidecars []*cltypes.BlobSidecar, verifySignatureFn func(*cltypes.SignedBeaconBlockHeader) error) error {
			return blob_storage.VerifyBlobSidecars(sidecars, clparams.DenebVersion, verifySignatureFn)
		},
	}
	blocksByRoot := make(map[common.Hash]*cltypes.SignedBeaconBlock, len(blocks))
	for _, item := range blocks {
		blocksByRoot[item.root] = item.block
	}
	for i := range req.Len() {
		id := req.Get(i)
		group := batch.groups[id.BlockRoot]
		if group == nil {
			group = &requestedBlobBlock{block: blocksByRoot[id.BlockRoot], sidecars: make(map[uint64]*cltypes.BlobSidecar)}
			batch.groups[id.BlockRoot] = group
			batch.order = append(batch.order, id.BlockRoot)
		}
		group.ids = append(group.ids, id)
	}
	return batch, nil
}

func (b *denebRecoveryBatch) validate(request *solid.ListSSZ[*cltypes.BlobIdentifier], sidecars []*cltypes.BlobSidecar) (int, error) {
	requested := make(map[blobIdentifierKey]struct{}, request.Len())
	for i := range request.Len() {
		id := request.Get(i)
		requested[blobIdentifierKey{root: id.BlockRoot, index: id.Index}] = struct{}{}
	}
	seen := make(map[blobIdentifierKey]struct{}, len(sidecars))
	newSidecars := make([]*cltypes.BlobSidecar, 0, len(sidecars))
	for _, sidecar := range sidecars {
		if sidecar == nil || sidecar.SignedBlockHeader == nil || sidecar.SignedBlockHeader.Header == nil {
			return 0, errors.New("blob response contains incomplete sidecar")
		}
		root, err := sidecar.SignedBlockHeader.Header.HashSSZ()
		if err != nil {
			return 0, err
		}
		key := blobIdentifierKey{root: root, index: sidecar.Index}
		if _, ok := requested[key]; !ok {
			return 0, fmt.Errorf("unrequested blob sidecar %x:%d", root, sidecar.Index)
		}
		group := b.groups[root]
		if group == nil || group.block == nil {
			return 0, fmt.Errorf("blob response block %x is not in batch", root)
		}
		if _, duplicate := seen[key]; duplicate {
			return 0, fmt.Errorf("duplicate blob sidecar %x:%d", root, sidecar.Index)
		}
		seen[key] = struct{}{}
		if group.sidecars[sidecar.Index] == nil {
			newSidecars = append(newSidecars, sidecar)
		}
	}
	if len(sidecars) == 0 {
		return 0, errors.New("empty blob response")
	}
	if len(newSidecars) == 0 {
		return 0, nil
	}
	if err := b.verifier(newSidecars, func(header *cltypes.SignedBeaconBlockHeader) error {
		root, err := header.Header.HashSSZ()
		if err != nil {
			return err
		}
		group := b.groups[root]
		if group == nil || group.block.Signature != header.Signature {
			return errors.New("signature mismatch between blob and stored block")
		}
		return nil
	}); err != nil {
		return 0, err
	}
	for _, sidecar := range newSidecars {
		root, _ := sidecar.SignedBlockHeader.Header.HashSSZ()
		b.groups[root].sidecars[sidecar.Index] = sidecar
	}
	return len(newSidecars), nil
}

func (b *denebRecoveryBatch) store(ctx context.Context, storage blob_storage.BlobStorage) (int, error) {
	stored := 0
	for _, root := range b.order {
		group := b.groups[root]
		if group.stored || len(group.sidecars) != len(group.ids) {
			continue
		}
		ordered := make([]*cltypes.BlobSidecar, 0, len(group.ids))
		for _, id := range group.ids {
			ordered = append(ordered, group.sidecars[id.Index])
		}
		if err := storage.WriteBlobSidecars(ctx, root, ordered); err != nil {
			return stored, err
		}
		group.stored = true
		stored++
	}
	return stored, nil
}

func (b *denebRecoveryBatch) hasCompleteUnstoredGroup() bool {
	for _, group := range b.groups {
		if !group.stored && len(group.sidecars) == len(group.ids) {
			return true
		}
	}
	return false
}

func (b *denebRecoveryBatch) complete() bool {
	for _, group := range b.groups {
		if !group.stored {
			return false
		}
	}
	return true
}

func (b *denebRecoveryBatch) remaining() *solid.ListSSZ[*cltypes.BlobIdentifier] {
	remaining := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](0, 40)
	for _, root := range b.order {
		group := b.groups[root]
		if group.stored {
			continue
		}
		for _, id := range group.ids {
			if group.sidecars[id.Index] == nil {
				remaining.Append(id)
			}
		}
	}
	return remaining
}

// recoverFuluColumns recovers a batch of blobs from PeerDAS columns. A single
// PeerDAS call lets its recovery workers process blocks concurrently; the batch
// timeout bounds the attempt so unavailable historical columns cannot block the
// backfill indefinitely.
func (b *BlobHistoryDownloader) recoverFuluColumns(blocks []incompleteBlock) bool {
	candidates := make([]incompleteBlock, 0, len(blocks))
	for i, item := range blocks {
		block, blockRoot := item.block, item.root
		commitments := block.GetBlobKzgCommitments()
		if commitments == nil {
			b.addRetryBlocks(blocks)
			b.logger.Warn("[BlobHistoryDownloader] Blob recovery completed without commitments", "slot", block.GetSlot())
			return false
		}
		if commitments.Len() == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(b.ctx, b.columnBackfillTimeout)
		_, complete, err := b.storedBlobSidecarsComplete(ctx, block, blockRoot)
		cancel()
		if err != nil {
			b.addRetryBlocks(append(candidates, blocks[i:]...))
			b.logger.Warn("[BlobHistoryDownloader] Failed to read stored blobs", "err", err, "slot", block.GetSlot())
			return false
		}
		if !complete {
			candidates = append(candidates, item)
		}
	}
	if len(candidates) == 0 {
		return true
	}
	if !b.peersAvailable() {
		b.addRetryBlocks(candidates)
		return false
	}

	columnBlocks := make([]cltypes.ColumnSyncableSignedBlock, 0, len(candidates))
	for _, item := range candidates {
		columnBlocks = append(columnBlocks, rootedColumnBlock{SignedBeaconBlock: item.block, root: item.root})
	}
	ctx, cancel := context.WithTimeout(b.ctx, b.columnBackfillTimeout)
	err := b.peerDasGetter.GetPeerDas().DownloadColumnsAndRecoverBlobs(ctx, columnBlocks)
	if err != nil {
		cancel()
		b.addRetryBlocks(candidates)
		b.logger.Warn("[BlobHistoryDownloader] Error recovering blobs from block batch", "err", err, "slots", blockSlots(candidates))
		return false
	}

	completeBatch := true
	for _, item := range candidates {
		stored, complete, err := b.waitForStoredBlobSidecars(ctx, item.block, item.root)
		if err != nil && ctx.Err() != nil && b.ctx.Err() == nil {
			// Re-check with a fresh context: the shared batch deadline must not
			// fail a block that is already durable.
			checkCtx, checkCancel := context.WithTimeout(b.ctx, blobRetryCheckTimeout)
			stored, complete, err = b.storedBlobSidecarsComplete(checkCtx, item.block, item.root)
			checkCancel()
		}
		if err != nil || !complete {
			b.addRetrySlot(item.block.GetSlot())
			completeBatch = false
			b.logger.Warn("[BlobHistoryDownloader] Blob recovery did not satisfy durable postcondition", "err", err, "slot", item.block.GetSlot(), "stored", stored, "expected", item.block.GetBlobKzgCommitments().Len())
			if b.ctx.Err() != nil {
				cancel()
				return false
			}
		}
	}
	cancel()
	return completeBatch
}

func blockSlots(blocks []incompleteBlock) []uint64 {
	slots := make([]uint64, 0, len(blocks))
	for _, item := range blocks {
		slots = append(slots, item.block.GetSlot())
	}
	return slots
}

func (b *BlobHistoryDownloader) waitForStoredBlobSidecars(ctx context.Context, block *cltypes.SignedBeaconBlock, blockRoot common.Hash) (uint32, bool, error) {
	ticker := time.NewTicker(requestBlobRetryInterval)
	defer ticker.Stop()
	for {
		stored, complete, err := b.storedBlobSidecarsComplete(ctx, block, blockRoot)
		if err != nil || complete {
			return stored, complete, err
		}
		select {
		case <-ctx.Done():
			return stored, false, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (b *BlobHistoryDownloader) storedBlobSidecarsComplete(ctx context.Context, block *cltypes.SignedBeaconBlock, blockRoot common.Hash) (uint32, bool, error) {
	commitments := block.GetBlobKzgCommitments()
	if commitments == nil {
		return 0, false, nil
	}
	if commitments.Len() == 0 {
		return 0, true, nil
	}
	stored, err := b.blobStorage.KzgCommitmentsCount(ctx, blockRoot)
	if err != nil || int(stored) != commitments.Len() {
		return stored, false, err
	}
	sidecars, found, err := b.blobStorage.ReadBlobSidecars(ctx, block.GetSlot(), blockRoot)
	if err != nil || !found || len(sidecars) != commitments.Len() {
		return stored, false, err
	}
	seen := make([]bool, commitments.Len())
	for _, sidecar := range sidecars {
		if sidecar == nil || sidecar.SignedBlockHeader == nil || sidecar.SignedBlockHeader.Header == nil || sidecar.Index >= uint64(commitments.Len()) || seen[sidecar.Index] {
			return stored, false, nil
		}
		root, err := sidecar.SignedBlockHeader.Header.HashSSZ()
		if err != nil || root != blockRoot || sidecar.SignedBlockHeader.Header.Slot != block.GetSlot() || sidecar.SignedBlockHeader.Signature != block.Signature || sidecar.KzgCommitment != common.Bytes48(*commitments.Get(int(sidecar.Index))) {
			return stored, false, nil
		}
		seen[sidecar.Index] = true
	}
	verify := b.verifyBlobSidecars
	if verify == nil {
		verify = blob_storage.VerifyBlobSidecars
	}
	if err := verify(sidecars, block.Version(), nil); err != nil {
		return stored, false, nil
	}
	return stored, true, nil
}
