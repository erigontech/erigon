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

package services

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

var (
	ErrInvalidSignature         = errors.New("invalid signature")
	ErrPublishedBlockJobExpired = errors.New("published block integration expired")
	ErrPublishedBlockJobStopped = errors.New("block service stopped")
	errBlockStorage             = errors.New("local block storage failed")
	errGossipImportPanicked     = errors.New("gossip block import panicked")
)

var publishedBlockJobSequence atomic.Uint64

var (
	gossipBlockQueueRejected         = pendingJobQueueRejectedCounter.WithLabelValues("gossip_block")
	gossipBlockProposerLimitRejected = pendingJobQueueRejectedCounter.WithLabelValues("gossip_block_proposer")
)

const (
	maxConcurrentBlockValidationContexts = 4
	maxConcurrentGossipBlockImports      = 8
	maxConcurrentParentEnvelopeFetches   = 4
)

var gossipBlockImportAfterAcceptCounter = metrics.GetOrCreateCounterVec(
	"caplin_gossip_block_import_after_accept_total",
	[]string{"result"},
	"Total outcomes of pre-Gloas gossip block imports that run after the block was accepted; dropped means that the retry job ended without a counted import result",
)

var gossipBlockImportInlineCounter = metrics.GetOrCreateCounter("caplin_gossip_block_import_inline_total")

// AcceptedBlockWriteError carries the exact signed copy accepted by fork choice
// so a failed database write can be retried even after its header is pruned.
type AcceptedBlockWriteError struct {
	Block *cltypes.SignedBeaconBlock
	Err   error
}

func (e *AcceptedBlockWriteError) Error() string {
	return fmt.Sprintf("%s: %v", errBlockStorage, e.Err)
}

func (e *AcceptedBlockWriteError) Unwrap() error { return e.Err }

func (e *AcceptedBlockWriteError) Is(target error) bool { return target == errBlockStorage }

type proposerIndexAndSlot struct {
	proposerIndex uint64
	slot          uint64
}

type blockJob struct {
	block            *cltypes.SignedBeaconBlock
	creationTime     time.Time
	scheduleSequence uint64
	// The start of the current wait for an attempt: creation, or the last tick that saw an attempt. After creation only
	// the service loop uses it.
	waitingSince time.Time

	mu                  sync.Mutex
	store               func(context.Context) error
	storeGeneration     uint64
	completedGeneration uint64
	terminal            bool
	running             bool
	attempt             *blockJobAttempt
	lastAttempt         *blockJobAttempt
	retryAfter          time.Time
	retryDelay          time.Duration
	waitsForColumns     bool
	storageErrorLogged  bool
	finishPayloadImport func()
	// An attempt must not release a claim that a schedule brought while the attempt ran.
	claimRefreshed bool
	// Block roots exclude the block signature, so different signed copies can share a job.
	// Retain the accepted copy to preserve its validated signature on retries.
	pendingBlockWrite *cltypes.SignedBeaconBlock
	// gossip marks a job that queueGossipBlock bounds: added by queueGossipBlock and not yet reused by a published or
	// accepted block. prioritized marks one whose proposer the parent state confirmed. cannotImport marks a
	// proposerCannotImport block, which the head lookahead never protects.
	gossip       bool
	prioritized  bool
	cannotImport bool
	// afterAccept marks a retry of a pre-Gloas gossip block imported after its accept, whose final outcome is counted.
	afterAccept bool
}

// proposerCheck is what gossip validation learned about the proposer of a block it could not validate fully.
type proposerCheck uint8

const (
	// proposerUnchecked: the parent state is not available; the head lookahead may give the block priority.
	proposerUnchecked proposerCheck = iota
	proposerConfirmed
	// proposerCannotImport: the parent state confirmed the proposer, but the parent payload is invalid or rejected.
	proposerCannotImport
)

type blockJobAttempt struct {
	done       chan struct{}
	generation uint64
	err        error
}

type publishedBlockJobHandle struct {
	job        *blockJob
	generation uint64
}

func (h *publishedBlockJobHandle) Wait(ctx context.Context) error {
	for {
		h.job.mu.Lock()
		if h.job.terminal && h.job.completedGeneration >= h.generation {
			err := h.job.lastAttempt.err
			h.job.mu.Unlock()
			return err
		}
		attempt := h.job.attempt
		h.job.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-attempt.done:
		}
	}
}

func newBlockJob(block *cltypes.SignedBeaconBlock, store func(context.Context) error) *blockJob {
	generation := uint64(0)
	if store != nil {
		generation = 1
	}
	now := time.Now()
	return &blockJob{
		block:            block,
		store:            store,
		storeGeneration:  generation,
		creationTime:     now,
		waitingSince:     now,
		scheduleSequence: publishedBlockJobSequence.Add(1),
		attempt:          &blockJobAttempt{done: make(chan struct{})},
	}
}

func newFailedBlockJob(block *cltypes.SignedBeaconBlock, store func(context.Context) error, afterAccept bool, err error) *blockJob {
	job := newBlockJob(block, store)
	job.afterAccept = afterAccept
	job.terminateLocked(err)
	return job
}

// The caller must hold job.mu once the job is shared with other goroutines.
func (job *blockJob) terminateLocked(err error) {
	if job.terminal {
		return
	}
	if job.afterAccept {
		gossipBlockImportAfterAcceptCounter.WithLabelValues(string(gossipImportDropped)).Inc()
	}
	job.attempt.err = err
	job.attempt.generation = job.storeGeneration
	job.lastAttempt = job.attempt
	job.completedGeneration = job.storeGeneration
	job.terminal = true
	close(job.attempt.done)
}

func (job *blockJob) logStorageErrorOnce(err error) {
	if !errors.Is(err, errBlockStorage) {
		return
	}
	job.mu.Lock()
	alreadyLogged := job.storageErrorLogged
	job.storageErrorLogged = true
	job.mu.Unlock()
	if !alreadyLogged {
		log.Warn("Failed to store beacon block", "slot", job.block.Block.Slot, "proposer", job.block.Block.ProposerIndex, "err", err)
	}
}

type blockReservation struct {
	pending    chan struct{}
	root       common.Hash
	version    uint64
	validators uint64
}

type seenBlock struct {
	signedRoot    common.Hash
	replayAllowed bool
}

type blockValidationContextKey struct {
	parentRoot common.Hash
	slot       uint64
}

type blockValidationContextCall struct {
	done    chan struct{}
	context *blockValidationContext
	err     error
}

type blockValidationContext struct {
	expectedProposer                   uint64
	latestBlockHash                    common.Hash
	latestExecutionPayloadBidBlockHash common.Hash
	hasLatestExecutionPayloadBid       bool
}

// elColumnsPublisher handles columns built from local EL blobs as if they arrived on gossip.
type elColumnsPublisher interface {
	PublishColumns(ctx context.Context, sidecars []*cltypes.DataColumnSidecar)
	ClaimColumns(sidecars []*cltypes.DataColumnSidecar) (publish func(context.Context))
	SetELColumnsImport(start func(context.Context, *cltypes.DataColumnSidecar))
}

// ParentEnvelopeFetcher fetches the execution payload envelope of a beacon block root from peers and returns the
// first response that validate accepts.
type ParentEnvelopeFetcher func(ctx context.Context, root common.Hash, validate func(*cltypes.SignedExecutionPayloadEnvelope) error) (*cltypes.SignedExecutionPayloadEnvelope, error)

type blockService struct {
	// ctx is independent of the gossip validator's context.
	ctx                  context.Context
	forkchoiceStore      forkchoice.ForkChoiceStorage
	engine               execution_client.ExecutionEngine
	dataColumns          elColumnsPublisher
	startELColumnsImport func(context.Context, *cltypes.SignedBeaconBlock)
	startGossipImport    func(func())
	importSlots          chan struct{}
	gossipImportTimeout  time.Duration
	syncedData           *synced_data.SyncedDataManager
	ethClock             eth_clock.EthereumClock
	beaconCfg            *clparams.BeaconChainConfig

	// reference: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md#beacon_block
	seenBlocksCache *lru.Cache[proposerIndexAndSlot, seenBlock]
	reservations    map[proposerIndexAndSlot]*blockReservation
	seenBlocksMu    sync.Mutex
	validationMu    sync.Mutex
	validationCache *lru.Cache[blockValidationContextKey, *blockValidationContext]
	validationCalls map[blockValidationContextKey]*blockValidationContextCall
	validationSlots chan struct{}

	elImportsStarted *lru.Cache[proposerIndexAndSlot, struct{}]
	// A column starts at most one EL import per proposer and slot. It does not take elImportsStarted, so the block
	// still starts its own import unless the columns are stored by then: at most two getBlobs calls per block.
	elImportsByColumn *lru.Cache[proposerIndexAndSlot, struct{}]
	// Roots eligible for one retry on envelope arrival. The retry claims a root with Remove and never re-adds it.
	elBlobRetryRoots *lru.Cache[common.Hash, struct{}]

	// blocks that should be scheduled for later execution (e.g missing blobs).
	emitter                          *beaconevents.EventEmitter
	blocksScheduledForLaterExecution sync.Map
	gossipQueueMu                    sync.Mutex
	blockJobsLifecycleMu             sync.RWMutex
	blockJobsStopped                 bool
	publishedBlockScheduled          chan common.Hash
	timelines                        *blockTimelines
	// store the block in db
	db kv.RwDB

	fetchParentEnvelope ParentEnvelopeFetcher
	envelopeFetchMu     sync.Mutex
	envelopeFetches     map[common.Hash]struct{}
}

// NewBlockService creates a new block service
func NewBlockService(
	ctx context.Context,
	db kv.RwDB,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	engine execution_client.ExecutionEngine,
	dataColumns elColumnsPublisher,
	syncedData *synced_data.SyncedDataManager,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	emitter *beaconevents.EventEmitter,
	fetchParentEnvelope ParentEnvelopeFetcher,
) BlockService {
	b := newBlockService(db, forkchoiceStore, syncedData, ethClock, beaconCfg, emitter)
	b.ctx = ctx
	b.engine = engine
	b.fetchParentEnvelope = fetchParentEnvelope
	b.dataColumns = dataColumns
	if dataColumns != nil {
		dataColumns.SetELColumnsImport(b.startELColumnsImportForColumn)
	}
	go b.stopPublishedBlockJobsOnContext(ctx)
	go b.loop(ctx)
	go b.timelines.run(ctx)
	return b
}

func newBlockService(
	db kv.RwDB,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	syncedData *synced_data.SyncedDataManager,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	emitter *beaconevents.EventEmitter,
) *blockService {
	seenBlocksCache, err := lru.New[proposerIndexAndSlot, seenBlock]("seenblocks", seenBlockCacheSize)
	if err != nil {
		panic(err)
	}
	validationCache, err := lru.New[blockValidationContextKey, *blockValidationContext]("block_validation_contexts", seenBlockCacheSize)
	if err != nil {
		panic(err)
	}
	elImportsStarted, err := lru.New[proposerIndexAndSlot, struct{}]("el_column_imports", seenBlockCacheSize)
	if err != nil {
		panic(err)
	}
	elBlobRetryRoots, err := lru.New[common.Hash, struct{}]("el_blob_retry_roots", seenBlockCacheSize)
	if err != nil {
		panic(err)
	}
	elImportsByColumn, err := lru.New[proposerIndexAndSlot, struct{}]("el_column_imports_by_column", seenBlockCacheSize)
	if err != nil {
		panic(err)
	}
	b := &blockService{
		ctx:                 context.Background(),
		forkchoiceStore:     forkchoiceStore,
		syncedData:          syncedData,
		ethClock:            ethClock,
		beaconCfg:           beaconCfg,
		seenBlocksCache:     seenBlocksCache,
		reservations:        make(map[proposerIndexAndSlot]*blockReservation),
		validationCache:     validationCache,
		validationCalls:     make(map[blockValidationContextKey]*blockValidationContextCall),
		validationSlots:     make(chan struct{}, maxConcurrentBlockValidationContexts),
		importSlots:         make(chan struct{}, maxConcurrentGossipBlockImports),
		gossipImportTimeout: executionPayloadImportTimeout,
		elImportsStarted:    elImportsStarted,
		elImportsByColumn:   elImportsByColumn,
		elBlobRetryRoots:    elBlobRetryRoots,
		emitter:             emitter,
		db:                  db,
		envelopeFetches:     make(map[common.Hash]struct{}),

		publishedBlockScheduled: make(chan common.Hash, publishedBlockWakeBuffer),
		timelines:               newBlockTimelines(ethClock, log.Root()),
	}
	b.startELColumnsImport = func(ctx context.Context, block *cltypes.SignedBeaconBlock) {
		go b.importColumnsFromELBlobs(context.WithoutCancel(ctx), block)
	}
	b.startGossipImport = func(f func()) { go f() }
	return b
}

func (b *blockService) fetchParentEnvelopeAsync(root common.Hash) {
	if b.fetchParentEnvelope == nil {
		return
	}
	b.envelopeFetchMu.Lock()
	if _, ok := b.envelopeFetches[root]; ok || len(b.envelopeFetches) >= maxConcurrentParentEnvelopeFetches {
		b.envelopeFetchMu.Unlock()
		return
	}
	b.envelopeFetches[root] = struct{}{}
	b.envelopeFetchMu.Unlock()
	go func() {
		defer func() {
			b.envelopeFetchMu.Lock()
			delete(b.envelopeFetches, root)
			b.envelopeFetchMu.Unlock()
		}()
		envelope, err := b.fetchParentEnvelope(b.ctx, root, b.validateFetchedEnvelope)
		if err != nil || envelope == nil {
			log.Debug("Failed to fetch parent envelope by root", "root", root, "err", err)
			return
		}
		b.emitter.NotifyEnvelopeArrived(root)
		ctx, cancel := context.WithTimeout(b.ctx, executionPayloadImportTimeout)
		defer cancel()
		if err := b.forkchoiceStore.OnExecutionPayload(ctx, envelope, true, b.engine != nil); err != nil {
			log.Debug("Failed to apply fetched parent envelope", "root", root, "err", err)
		}
	}()
}

// validateFetchedEnvelope accepts an envelope whose block state is unavailable, so OnExecutionPayload can queue it
// as pending as it does for gossip.
func (b *blockService) validateFetchedEnvelope(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if err := b.forkchoiceStore.ValidateExecutionPayloadEnvelopeForGossip(envelope); !errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable) {
		return err
	}
	return nil
}

func (b *blockService) Names() []string {
	return []string{gossip.TopicNameBeaconBlock}
}

func (b *blockService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameBeaconBlock
}

func (b *blockService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.SignedBeaconBlock, error) {
	obj := cltypes.NewSignedBeaconBlock(b.beaconCfg, version)
	if err := obj.DecodeSSZStrict(data, int(version)); err != nil {
		return nil, err
	}
	return obj, nil
}

// ProcessMessage processes a block message according to https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md#beacon_block
func (b *blockService) ProcessMessage(ctx context.Context, _ *uint64, msg *cltypes.SignedBeaconBlock) error {
	if msg == nil || msg.Block == nil || msg.Block.Body == nil {
		return errors.New("missing beacon block")
	}
	arrived := time.Now()
	log.Trace("Received block via gossip", "slot", msg.Block.Slot)

	// [IGNORE] The block is the first block with valid signature received for the proposer for the slot, signed_beacon_block.message.slot.
	if err := b.validateFirstGossip(ctx, msg, func(check proposerCheck) {
		b.timelines.seen(msg, arrived)
		b.queueGossipBlock(msg, check)
	}, true); err != nil {
		return err
	}
	b.timelines.seen(msg, arrived)
	b.publishBlockGossipEvent(msg)
	if !startsELColumnsImportAfterAdmission(msg) {
		b.startELColumnsImportOnce(ctx, msg)
	}
	if msg.Version() < clparams.GloasVersion {
		b.importAfterAccept(msg)
		return nil
	}
	_, err := b.importGossipBlock(ctx, msg, false)
	return err
}

type gossipImportResult string

const (
	gossipImportImported gossipImportResult = "imported"
	gossipImportSkipped  gossipImportResult = "skipped"
	gossipImportWaiting  gossipImportResult = "waiting"
	gossipImportRetry    gossipImportResult = "retry"
	gossipImportInvalid  gossipImportResult = "invalid"
	gossipImportPanic    gossipImportResult = "panic"
	gossipImportDropped  gossipImportResult = "dropped"
)

// importAfterAccept imports a block the gossip validator has already accepted. It never drops a block: without a free
// import slot the import runs on the caller.
func (b *blockService) importAfterAccept(msg *cltypes.SignedBeaconBlock) {
	finishPayloadImport := b.forkchoiceStore.BeginPayloadImport(msg.Block.Slot)
	select {
	case b.importSlots <- struct{}{}:
		b.startGossipImport(func() {
			defer func() { <-b.importSlots }()
			b.runAcceptedImport(msg, finishPayloadImport)
		})
	default:
		gossipBlockImportInlineCounter.Inc()
		b.runAcceptedImport(msg, finishPayloadImport)
	}
}

func (b *blockService) runAcceptedImport(msg *cltypes.SignedBeaconBlock, finishPayloadImport func()) {
	defer finishPayloadImport()
	defer func() {
		if r := recover(); r != nil {
			gossipBlockImportAfterAcceptCounter.WithLabelValues(string(gossipImportPanic)).Inc()
			log.Error("Panic while importing an accepted gossip block", "slot", msg.Block.Slot, "proposer", msg.Block.ProposerIndex, "panic", r, "stack", string(debug.Stack()))
			if root, err := msg.Block.HashSSZ(); err == nil {
				_, accepted := b.forkchoiceStore.GetHeader(root)
				b.scheduleBlockAfterAccept(msg, nil, false, accepted, true)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(b.ctx, b.gossipImportTimeout)
	defer cancel()
	result, err := b.importGossipBlock(ctx, msg, true)
	gossipBlockImportAfterAcceptCounter.WithLabelValues(string(result)).Inc()
	if result == gossipImportInvalid {
		root, _ := msg.Block.HashSSZ()
		log.Warn("Accepted gossip block failed import", "slot", msg.Block.Slot, "root", common.Hash(root), "proposer", msg.Block.ProposerIndex, "err", err)
	} else if err != nil {
		log.Debug("Accepted gossip block import failed, retrying", "slot", msg.Block.Slot, "proposer", msg.Block.ProposerIndex, "err", err)
	}
}

func (b *blockService) importGossipBlock(ctx context.Context, msg *cltypes.SignedBeaconBlock, afterAccept bool) (gossipImportResult, error) {
	accepted, err := b.processAndStoreBlock(ctx, msg, false)
	if accepted && startsELColumnsImportAfterAdmission(msg) {
		b.startELColumnsImportOnce(ctx, msg)
	}
	if err != nil {
		if waitsForBlockDependency(err) {
			job, _ := b.scheduleBlockAfterAccept(msg, nil, true, false, afterAccept)
			if errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable) {
				job.mu.Lock()
				job.waitsForColumns = true
				job.mu.Unlock()
				// Wake once for columns stored before the flag was set.
				if root, err := msg.Block.HashSSZ(); err == nil {
					b.emitter.NotifyDataColumnStored(root)
				}
			}
			return gossipImportWaiting, nil
		}
		if errors.Is(err, forkchoice.ErrBlockInvalid) && !shouldBackOffBlockRetry(err) && !isCallerCancellation(ctx, err) {
			return gossipImportInvalid, err
		}
		// Gossip validation has already marked the block as seen, so any other failure is retried.
		job, _ := b.scheduleBlockAfterAccept(msg, nil, shouldRetainBlockImportClaim(err), accepted, afterAccept)
		job.logStorageErrorOnce(err)
		if accepted {
			return gossipImportRetry, nil
		}
		return gossipImportRetry, fmt.Errorf("%w: %w", ErrIgnore, err)
	}
	if !accepted {
		return gossipImportSkipped, nil
	}
	return gossipImportImported, nil
}

// startsELColumnsImportAfterAdmission reports whether the EL column import waits for fork choice to admit the block:
// a Gloas data column sidecar is accepted only for a block that passed on_block.
func startsELColumnsImportAfterAdmission(block *cltypes.SignedBeaconBlock) bool {
	return block.Version() >= clparams.GloasVersion
}

// startELColumnsImportOnce starts the EL column import for the first block of a proposer and slot only, so equivocating
// blocks and retries of a queued block do not repeat the getBlobs call and the column work.
func (b *blockService) startELColumnsImportOnce(ctx context.Context, block *cltypes.SignedBeaconBlock) {
	// The importer's fork and engine checks give the same result for every block of a proposer and slot, its blob-count
	// check does not, so a block it would skip must not take the claim of a valid block of the same proposer and slot.
	// A queued Fulu block also gets here before gossip validation checked that count.
	if block.Version() >= clparams.FuluVersion && b.blobCountOutOfRange(block.Block.Slot, block.GetBlobKzgCommitments()) {
		return
	}
	if started, _ := b.elImportsStarted.ContainsOrAdd(blockGossipKey(block), struct{}{}); !started {
		b.startELColumnsImport(ctx, block)
	}
}

// blobCountOutOfRange reports whether a Fulu or Gloas block has no blobs or more than the blob limit of its epoch.
func (b *blockService) blobCountOutOfRange(slot uint64, commitments *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
	if commitments == nil {
		return true
	}
	blobs := uint64(commitments.Len())
	return blobs == 0 || blobs > b.beaconCfg.GetBlobParameters(slot/b.beaconCfg.SlotsPerEpoch).MaxBlobsPerBlock
}

// startELColumnsImportForColumn starts the EL column import of a Fulu block on its first valid gossip column, which
// usually arrives before the block.
func (b *blockService) startELColumnsImportForColumn(ctx context.Context, column *cltypes.DataColumnSidecar) {
	if b.engine == nil {
		return
	}
	header := column.SignedBlockHeader.Header
	key := proposerIndexAndSlot{proposerIndex: header.ProposerIndex, slot: header.Slot}
	if b.elImportsStarted.Contains(key) {
		return
	}
	if started, _ := b.elImportsByColumn.ContainsOrAdd(key, struct{}{}); started {
		return
	}
	go b.importColumnsFromELBlobsForColumn(context.WithoutCancel(ctx), column)
}

// importColumnsFromELBlobsForColumn is importColumnsFromELBlobsCore for the Fulu block of a gossip column.
func (b *blockService) importColumnsFromELBlobsForColumn(ctx context.Context, column *cltypes.DataColumnSidecar) {
	header := column.SignedBlockHeader.Header
	peerDas := b.forkchoiceStore.GetPeerDas()
	if peerDas == nil || b.blobCountOutOfRange(header.Slot, column.KzgCommitments) {
		return
	}
	blockRoot, err := header.HashSSZ()
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(b.beaconCfg.SecondsPerSlot)*time.Second)
	defer cancel()
	blobs, proofs, ok, _ := b.blobsFromEL(ctx, peerDas, header.Slot, blockRoot, column.Version(), column.KzgCommitments)
	if !ok {
		return
	}
	toPublish, err := peerDas.ImportFuluColumnsFromBlobs(ctx, column, blobs, proofs)
	if err != nil {
		log.Debug("[blockService] columns not imported from EL blobs", "slot", header.Slot, "blockRoot", common.Hash(blockRoot), "err", err)
		return
	}
	b.dataColumns.PublishColumns(context.WithoutCancel(ctx), toPublish)
	log.Debug("[blockService] imported columns from EL blobs on a column", "slot", header.Slot, "blockRoot", common.Hash(blockRoot), "blobs", len(blobs))
}

// blobsFromEL returns every blob of a block with its cell proofs from the EL's pool (engine_getBlobsV2). ok is false when
// the block's columns are available already or the EL cannot give every blob; needsRetry then reports the latter.
func (b *blockService) blobsFromEL(ctx context.Context, peerDas das.PeerDas, slot uint64, blockRoot common.Hash, version clparams.StateVersion, commitments *solid.ListSSZ[*cltypes.KZGCommitment]) (blobs [][]byte, proofs [][][]byte, ok, needsRetry bool) {
	if available, err := peerDas.IsDataAvailable(slot, blockRoot); err != nil || available {
		return nil, nil, false, false
	}
	versionedHashes := make([]common.Hash, 0, commitments.Len())
	for i := range commitments.Len() {
		hash, err := utils.KzgCommitmentToVersionedHash(common.Bytes48(*commitments.Get(i)))
		if err != nil {
			return nil, nil, false, false
		}
		versionedHashes = append(versionedHashes, hash)
	}
	blobs, proofs, err := b.engine.GetBlobs(ctx, versionedHashes, version)
	if err != nil {
		log.Debug("[blockService] engine_getBlobsV2 failed", "slot", slot, "blockRoot", blockRoot, "err", err)
		return nil, nil, false, true
	}
	nonEmptyBlobs := 0
	for _, blob := range blobs {
		if len(blob) > 0 {
			nonEmptyBlobs++
		}
	}
	if len(blobs) != len(versionedHashes) || nonEmptyBlobs != len(blobs) {
		log.Debug("[blockService] EL lacks some blobs", "slot", slot, "blockRoot", blockRoot, "expected", len(versionedHashes), "nonEmptyBlobs", nonEmptyBlobs)
		return nil, nil, false, true
	}
	return blobs, proofs, true, false
}

func (b *blockService) importColumnsFromELBlobs(ctx context.Context, block *cltypes.SignedBeaconBlock) {
	blockRoot, needsRetry := b.importColumnsFromELBlobsCore(ctx, block)
	if needsRetry && startsELColumnsImportAfterAdmission(block) {
		b.elBlobRetryRoots.Add(blockRoot, struct{}{})
	}
}

func (b *blockService) retryELColumnsImport(ctx context.Context, blockRoot common.Hash) {
	if !b.elBlobRetryRoots.Remove(blockRoot) {
		return
	}
	if block, ok := b.forkchoiceStore.GetBlock(blockRoot); ok && block != nil {
		b.importColumnsFromELBlobsCore(ctx, block)
	}
}

// importColumnsFromELBlobsCore builds the data columns of a Fulu or Gloas block from the blobs in the EL's pool
// (engine_getBlobsV2), stores the ones this node keeps and publishes those on its subscribed subnets, so the block need
// not wait for them on gossip.
func (b *blockService) importColumnsFromELBlobsCore(ctx context.Context, block *cltypes.SignedBeaconBlock) (blockRoot common.Hash, needsRetry bool) {
	if block.Version() < clparams.FuluVersion || b.engine == nil || b.blobCountOutOfRange(block.Block.Slot, block.GetBlobKzgCommitments()) {
		return
	}
	peerDas := b.forkchoiceStore.GetPeerDas()
	if peerDas == nil {
		return
	}
	root, err := block.Block.HashSSZ()
	if err != nil {
		return
	}
	blockRoot = root
	ctx, cancel := context.WithTimeout(ctx, time.Duration(b.beaconCfg.SecondsPerSlot)*time.Second)
	defer cancel()
	blobs, proofs, ok, needsRetry := b.blobsFromEL(ctx, peerDas, block.Block.Slot, blockRoot, block.Version(), block.GetBlobKzgCommitments())
	if !ok {
		return blockRoot, needsRetry
	}
	publishClaimed := func(context.Context) {}
	var claim func([]*cltypes.DataColumnSidecar)
	if block.Version() >= clparams.GloasVersion {
		claim = func(sidecars []*cltypes.DataColumnSidecar) {
			publishClaimed = b.dataColumns.ClaimColumns(sidecars)
		}
	}
	toPublish, err := peerDas.ImportColumnsFromBlobs(ctx, block, blobs, proofs, claim)
	// The EL wait may have used up the import deadline, but the columns must still be published.
	if claim != nil {
		publishClaimed(context.WithoutCancel(ctx))
		b.dataColumns.PublishColumns(context.WithoutCancel(ctx), toPublish)
	}
	if err != nil {
		// With a claim, the import returns columns together with an error only when their write failed.
		if len(toPublish) > 0 {
			log.Warn("[blockService] EL-built columns failed to be stored", "slot", block.Block.Slot, "blockRoot", blockRoot, "err", err)
		} else {
			log.Debug("[blockService] columns not imported from EL blobs", "slot", block.Block.Slot, "blockRoot", blockRoot, "err", err)
		}
		return
	}
	if claim == nil {
		b.dataColumns.PublishColumns(context.WithoutCancel(ctx), toPublish)
	}
	log.Debug("[blockService] imported columns from EL blobs", "slot", block.Block.Slot, "blockRoot", blockRoot, "blobs", len(blobs))
	return blockRoot, false
}

func waitsForBlockDependency(err error) bool {
	return errors.Is(err, forkchoice.ErrEIP4844DataNotAvailable) ||
		errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable) ||
		errors.Is(err, forkchoice.ErrParentEnvelopePending) ||
		errors.Is(err, forkchoice.ErrBlockTooEarly)
}

func shouldRetainBlockImportClaim(err error) bool {
	return waitsForBlockDependency(err) || shouldBackOffBlockRetry(err)
}

func shouldBackOffBlockRetry(err error) bool {
	return errors.Is(err, forkchoice.ErrNewPayloadNoStatus) || errors.Is(err, errBlockStorage)
}

func isCallerCancellation(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

func (b *blockService) ValidateGossip(ctx context.Context, msg *cltypes.SignedBeaconBlock) error {
	if msg == nil || msg.Block == nil || msg.Block.Body == nil {
		return errors.New("missing beacon block")
	}
	root, err := msg.HashSSZ()
	if err != nil {
		return err
	}
	key := blockGossipKey(msg)
	b.seenBlocksMu.Lock()
	claimed, claimErr := b.claimGossipReplayLocked(key, common.Hash(root))
	b.seenBlocksMu.Unlock()
	if claimErr != nil {
		return claimErr
	}
	if claimed {
		return nil
	}
	if err := b.validateGossip(ctx, msg, nil); err != nil {
		return err
	}
	return b.reserveGossipKey(key, common.Hash(root))
}

func (b *blockService) CommitGossipReservation(msg *cltypes.SignedBeaconBlock) {
	if msg == nil || msg.Block == nil {
		return
	}
	b.commitGossipKey(blockGossipKey(msg))
}

func (b *blockService) ReleaseGossipReservation(msg *cltypes.SignedBeaconBlock) {
	if msg == nil || msg.Block == nil {
		return
	}
	root, err := msg.HashSSZ()
	if err != nil {
		return
	}
	b.releaseGossipKey(blockGossipKey(msg), common.Hash(root))
}

func (b *blockService) validateFirstGossip(ctx context.Context, msg *cltypes.SignedBeaconBlock, schedule func(proposerCheck), waitForPending bool) error {
	key := blockGossipKey(msg)
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%w: block validation canceled: %w", ErrIgnore, err)
		}
		b.seenBlocksMu.Lock()
		if b.seenBlocksCache.Contains(key) {
			b.seenBlocksMu.Unlock()
			return fmt.Errorf("%w: block already seen for proposer and slot", ErrIgnore)
		}
		reservation := b.reservations[key]
		if reservation != nil && reservation.pending != nil {
			done := reservation.pending
			b.seenBlocksMu.Unlock()
			if !waitForPending {
				return fmt.Errorf("%w: block reservation pending for proposer and slot", ErrIgnore)
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("%w: block reservation pending: %w", ErrIgnore, ctx.Err())
			case <-done:
			}
			b.seenBlocksMu.Lock()
			committed := b.seenBlocksCache.Contains(key)
			b.seenBlocksMu.Unlock()
			if committed {
				return fmt.Errorf("%w: block already seen for proposer and slot", ErrIgnore)
			}
			continue
		}
		if reservation == nil {
			reservation = &blockReservation{}
			b.reservations[key] = reservation
		}
		reservationVersion := reservation.version
		reservation.validators++
		b.seenBlocksMu.Unlock()

		validationErr := b.validateGossip(ctx, msg, schedule)
		var root [32]byte
		if validationErr == nil && ctx.Err() == nil {
			root, validationErr = msg.HashSSZ()
		}

		b.seenBlocksMu.Lock()
		reservation.validators--
		if err := ctx.Err(); err != nil {
			b.cleanupReservationLocked(key, reservation)
			b.seenBlocksMu.Unlock()
			return fmt.Errorf("%w: block validation canceled: %w", ErrIgnore, err)
		}
		if reservation.version != reservationVersion {
			b.cleanupReservationLocked(key, reservation)
			b.seenBlocksMu.Unlock()
			continue
		}
		if validationErr != nil {
			b.cleanupReservationLocked(key, reservation)
			b.seenBlocksMu.Unlock()
			return validationErr
		}
		if b.seenBlocksCache.Contains(key) || reservation.pending != nil {
			b.cleanupReservationLocked(key, reservation)
			b.seenBlocksMu.Unlock()
			continue
		}
		b.seenBlocksCache.Add(key, seenBlock{signedRoot: common.Hash(root)})
		b.cleanupReservationLocked(key, reservation)
		b.seenBlocksMu.Unlock()
		return nil
	}
}

func (b *blockService) reserveGossipKey(key proposerIndexAndSlot, root common.Hash) error {
	b.seenBlocksMu.Lock()
	defer b.seenBlocksMu.Unlock()
	reservation := b.reservations[key]
	claimed, err := b.claimGossipReplayLocked(key, root)
	if err != nil {
		return err
	}
	if claimed {
		return nil
	}
	if reservation != nil && reservation.pending != nil {
		return fmt.Errorf("%w: block already seen for proposer and slot", ErrIgnore)
	}
	if reservation == nil {
		reservation = &blockReservation{}
		b.reservations[key] = reservation
	}
	reservation.pending = make(chan struct{})
	reservation.root = root
	reservation.version++
	return nil
}

func (b *blockService) commitGossipKey(key proposerIndexAndSlot) {
	b.seenBlocksMu.Lock()
	defer b.seenBlocksMu.Unlock()
	reservation := b.reservations[key]
	if reservation == nil || reservation.pending == nil {
		return
	}
	done := reservation.pending
	reservation.pending = nil
	reservation.version++
	b.seenBlocksCache.Add(key, seenBlock{signedRoot: reservation.root})
	close(done)
	b.cleanupReservationLocked(key, reservation)
}

func (b *blockService) releaseGossipKey(key proposerIndexAndSlot, root common.Hash) {
	b.seenBlocksMu.Lock()
	defer b.seenBlocksMu.Unlock()
	reservation := b.reservations[key]
	if reservation == nil || reservation.pending == nil {
		seen, ok := b.seenBlocksCache.Get(key)
		if ok && seen.signedRoot == root {
			seen.replayAllowed = true
			b.seenBlocksCache.Add(key, seen)
		}
		return
	}
	done := reservation.pending
	reservation.pending = nil
	reservation.version++
	close(done)
	b.cleanupReservationLocked(key, reservation)
}

func (b *blockService) claimGossipReplayLocked(key proposerIndexAndSlot, root common.Hash) (bool, error) {
	seen, ok := b.seenBlocksCache.Get(key)
	if !ok {
		return false, nil
	}
	if seen.signedRoot != root || !seen.replayAllowed {
		return false, fmt.Errorf("%w: block already seen for proposer and slot", ErrIgnore)
	}
	seen.replayAllowed = false
	b.seenBlocksCache.Add(key, seen)
	return true, nil
}

func (b *blockService) cleanupReservationLocked(key proposerIndexAndSlot, reservation *blockReservation) {
	if reservation.pending == nil && reservation.validators == 0 && b.reservations[key] == reservation {
		delete(b.reservations, key)
	}
}

func blockGossipKey(msg *cltypes.SignedBeaconBlock) proposerIndexAndSlot {
	return proposerIndexAndSlot{proposerIndex: msg.Block.ProposerIndex, slot: msg.Block.Slot}
}

func (b *blockService) validateGossip(ctx context.Context, msg *cltypes.SignedBeaconBlock, schedule func(proposerCheck)) error {
	if msg == nil || msg.Block == nil || msg.Block.Body == nil {
		return errors.New("missing beacon block")
	}
	if b.syncedData.Syncing() {
		return fmt.Errorf("%w: syncing", ErrIgnore)
	}
	// [REJECT] The block contains no attester slashings.
	if forkchoice.HasAttesterSlashings(msg.Block) && b.forkchoiceStore.RejectsAttesterSlashings(msg.Block.Slot) {
		return forkchoice.ErrAttesterSlashingsDisabled
	}
	currentSlot := b.ethClock.GetCurrentSlot()
	if currentSlot < msg.Block.Slot && !b.ethClock.IsSlotCurrentSlotWithMaximumClockDisparity(msg.Block.Slot) {
		return fmt.Errorf("%w: block is from a future slot: %d > %d", ErrIgnore, msg.Block.Slot, currentSlot)
	}
	if b.beaconCfg.SlotsPerEpoch == 0 {
		return errors.New("slots per epoch is zero")
	}
	epoch := msg.Block.Slot / b.beaconCfg.SlotsPerEpoch
	blockVersion := b.beaconCfg.GetCurrentStateVersion(epoch)
	if msg.Version() != blockVersion {
		return fmt.Errorf("%w: block schema does not match slot", ErrIgnore)
	}
	if blockVersion >= clparams.GloasVersion {
		if err := validateGloasBlockBodyLimits(b.beaconCfg, msg.Block.Body); err != nil {
			return err
		}
	}
	finalizedCheckpoint := b.forkchoiceStore.FinalizedCheckpoint()
	var executionEnabled bool
	var expectedTimestamp uint64

	if err := b.syncedData.ViewHeadStateForEpoch(epoch, func(headState *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		// [IGNORE] The block is from a slot greater than the latest finalized slot -- i.e. validate that signed_beacon_block.message.slot > compute_start_slot_at_epoch(store.finalized_checkpoint.epoch)
		// (a client MAY choose to validate and store such blocks for additional purposes -- e.g. slashing detection, archive nodes, etc).
		finalizedStartSlot, ok := safeMultiplyUint64(finalizedCheckpoint.Epoch, b.beaconCfg.SlotsPerEpoch)
		if !ok {
			return errors.New("finalized checkpoint slot is not representable")
		}
		if msg.Block.Slot <= finalizedStartSlot {
			return fmt.Errorf("%w: block slot %d is not after finalized slot %d", ErrIgnore, msg.Block.Slot, finalizedStartSlot)
		}
		if blockVersion >= clparams.IzarVersion {
			if err := validateIzarBlockSignatureCounts(b.beaconCfg, msg.Block.Body); err != nil {
				return err
			}
		}
		if ok, err := eth2.VerifyBlockSignature(headState, msg); err != nil {
			// The head state can predate the proposer, which only the parent's state is sure to know.
			if _, parentKnown := b.forkchoiceStore.GetHeader(msg.Block.ParentRoot); errors.Is(err, raw.ErrInvalidValidatorIndex) && !parentKnown {
				return fmt.Errorf("%w: proposer %d is not in the head state and parent %v is unknown", ErrIgnore, msg.Block.ProposerIndex, msg.Block.ParentRoot)
			}
			return err
		} else if !ok {
			return ErrInvalidSignature
		}
		if blockVersion >= clparams.BellatrixVersion && blockVersion < clparams.GloasVersion {
			if payload := msg.Block.Body.ExecutionPayload; payload != nil {
				// From Capella on, the timestamp check does not depend on is_execution_enabled.
				executionEnabled = blockVersion >= clparams.CapellaVersion
				if !executionEnabled {
					enabled, err := b.isExecutionEnabled(headState, payload)
					if err != nil {
						return err
					}
					executionEnabled = enabled
				}
				expectedTimestamp = state.ComputeTimestampAtSlot(headState, msg.Block.Slot)
			}
		}
		return nil
	}); err != nil {
		return err
	}

	preGloas := blockVersion < clparams.GloasVersion
	// [REJECT] The block's parent passes validation. Before Gloas this is [IGNORE] if the parent payload was processed (VALID or INVALIDATED).
	// It is also [IGNORE] if the parent is invalid for another reason than its state transition.
	if b.forkchoiceStore.IsBlockInvalid(msg.Block.ParentRoot) {
		if _, stored := b.forkchoiceStore.GetHeader(msg.Block.ParentRoot); !stored {
			failedTransition := b.forkchoiceStore.FailedStateTransition(msg.Block.ParentRoot)
			payloadProcessed := b.forkchoiceStore.IsPayloadProcessed(msg.Block.ParentRoot)
			if !failedTransition && !payloadProcessed {
				return fmt.Errorf("%w: parent %v was not validated", ErrIgnore, msg.Block.ParentRoot)
			}
			if blockVersion == clparams.BellatrixVersion {
				enabled, err := b.isExecutionEnabledAtJustified(msg.Block.Body.ExecutionPayload)
				if err != nil {
					return fmt.Errorf("%w: justified state: %w", ErrIgnore, err)
				}
				if !enabled {
					return fmt.Errorf("parent %v failed validation and execution is not enabled", msg.Block.ParentRoot)
				}
			}
			if !failedTransition || (preGloas && blockVersion >= clparams.BellatrixVersion && payloadProcessed) {
				return fmt.Errorf("%w: parent %v failed validation", ErrIgnore, msg.Block.ParentRoot)
			}
			return fmt.Errorf("parent %v failed validation", msg.Block.ParentRoot)
		}
	}

	// Only signature-verified blocks may reach the retry checks below.
	// [IGNORE] The block's parent (defined by block.parent_root) has been seen (via both gossip and non-gossip sources) (a client MAY queue blocks for processing once the parent block is retrieved).
	parentHeader, ok := b.forkchoiceStore.GetHeader(msg.Block.ParentRoot)
	if !ok {
		if schedule != nil {
			schedule(proposerUnchecked)
		}
		return fmt.Errorf("%w: parent header not found: %v", ErrIgnore, msg.Block.ParentRoot)
	}
	parentPayloadInvalidated := preGloas && b.isParentPayloadInvalidated(msg.Block.ParentRoot, parentHeader, finalizedCheckpoint.Epoch)
	// [IGNORE] [Capella..] The block's parent payload is not INVALIDATED, checked before the timestamp.
	if parentPayloadInvalidated && blockVersion >= clparams.CapellaVersion {
		return fmt.Errorf("%w: parent %v payload is invalidated", ErrIgnore, msg.Block.ParentRoot)
	}
	// [REJECT] block.body.execution_payload.timestamp == compute_timestamp_at_slot(state, block.slot), if execution is enabled for the block.
	if executionEnabled && msg.Block.Body.ExecutionPayload.Time != expectedTimestamp {
		return fmt.Errorf("invalid execution payload timestamp %d for slot %d", msg.Block.Body.ExecutionPayload.Time, msg.Block.Slot)
	}
	// [IGNORE] [Bellatrix] The block's parent passes all validation, including the execution node verification of its payload, when that is complete.
	if parentPayloadInvalidated && executionEnabled {
		return fmt.Errorf("%w: parent %v payload is invalidated", ErrIgnore, msg.Block.ParentRoot)
	}
	if parentHeader.Slot >= msg.Block.Slot {
		return ErrBlockYoungerThanParent
	}
	var gloasBid *cltypes.ExecutionPayloadBid
	parentIsFull := false
	if blockVersion >= clparams.GloasVersion {
		signedBid := msg.Block.Body.GetSignedExecutionPayloadBid()
		if signedBid == nil || signedBid.Message == nil {
			return errors.New("missing signed_execution_payload_bid in GLOAS block")
		}
		gloasBid = signedBid.Message
	}
	finalizedSlot, ok := safeMultiplyUint64(finalizedCheckpoint.Epoch, b.beaconCfg.SlotsPerEpoch)
	if !ok {
		return errors.New("finalized checkpoint slot is not representable")
	}
	if anchorSlot := b.forkchoiceStore.AnchorSlot(); finalizedSlot < anchorSlot {
		finalizedSlot = anchorSlot
	}
	if b.forkchoiceStore.Ancestor(msg.Block.ParentRoot, finalizedSlot).Root != finalizedCheckpoint.Root {
		return errors.New("finalized checkpoint is not an ancestor of block")
	}
	validationContext, err := b.blockValidationContext(ctx, msg.Block.ParentRoot, msg.Block.Slot)
	if err != nil {
		if schedule != nil {
			schedule(proposerUnchecked)
		}
		return err
	}
	if blockVersion >= clparams.GloasVersion {
		var parentBidBlockHash common.Hash
		var hasParentBid bool
		parentBlock, ok := b.forkchoiceStore.GetBlock(msg.Block.ParentRoot)
		parentBlockKnown := ok && parentBlock != nil && parentBlock.Block != nil && parentBlock.Block.Body != nil
		switch {
		case parentBlockKnown:
			parentBid := parentBlock.Block.Body.GetSignedExecutionPayloadBid()
			if parentBid != nil && parentBid.Message != nil {
				parentBidBlockHash = parentBid.Message.BlockHash
				hasParentBid = true
			}
		case msg.Block.ParentRoot == b.forkchoiceStore.AnchorRoot():
			parentBidBlockHash = validationContext.latestExecutionPayloadBidBlockHash
			hasParentBid = validationContext.hasLatestExecutionPayloadBid
		default:
			return errors.New("parent block not found")
		}
		parentIsFull = hasParentBid && gloasBid.ParentBlockHash == parentBidBlockHash
		if parentIsFull {
			status, seen := b.forkchoiceStore.GetRecentExecutionPayloadStatusByRoot(msg.Block.ParentRoot)
			if !seen || (status != execution_client.PayloadStatusValidated && status != execution_client.PayloadStatusNotValidated) {
				// The expected proposer is checked after this IGNORE, so a block of another proposer is ignored unqueued.
				if msg.Block.ProposerIndex == validationContext.expectedProposer {
					payloadCanArrive := !(seen && status == execution_client.PayloadStatusInvalidated) &&
						!b.forkchoiceStore.IsEnvelopeRejected(msg.Block.ParentRoot)
					if schedule != nil {
						check := proposerCannotImport
						if payloadCanArrive {
							check = proposerConfirmed
						}
						schedule(check)
					}
					if parentBlockKnown && payloadCanArrive {
						b.fetchParentEnvelopeAsync(msg.Block.ParentRoot)
					}
				}
				return fmt.Errorf("%w: parent payload is not verified", ErrIgnore)
			}
		}
	}
	if msg.Block.ProposerIndex != validationContext.expectedProposer {
		return fmt.Errorf("block proposer index %d does not match expected proposer %d", msg.Block.ProposerIndex, validationContext.expectedProposer)
	}

	var maxBlobsPerBlock uint64
	if blockVersion >= clparams.FuluVersion {
		maxBlobsPerBlock = b.beaconCfg.GetBlobParameters(epoch).MaxBlobsPerBlock
	} else {
		maxBlobsPerBlock = b.beaconCfg.MaxBlobsPerBlockByVersion(blockVersion)
	}

	// [Modified in Gloas:EIP7732] KZG commitments and execution payload validations moved from block.body to bid
	if blockVersion >= clparams.GloasVersion {
		// GLOAS: validate using bid = signed_execution_payload_bid.message
		// [REJECT] The length of KZG commitments is less than or equal to the limitation defined in Consensus Layer
		// i.e. validate that len(bid.blob_kzg_commitments) <= get_blob_parameters(get_current_epoch(state)).max_blobs_per_block
		if gloasBid.BlobKzgCommitments.Len() > int(maxBlobsPerBlock) {
			return ErrInvalidCommitmentsCount
		}

		// [REJECT] The bid's parent (defined by bid.parent_block_root) equals the block's parent (defined by block.parent_root)
		if gloasBid.ParentBlockRoot != msg.Block.ParentRoot {
			return errors.New("bid.parent_block_root does not match block.parent_root")
		}

		if !parentIsFull && gloasBid.ParentBlockHash != validationContext.latestBlockHash {
			return errors.New("bid does not build on the parent's execution head")
		}
	} else if msg.Block.Body.BlobKzgCommitments != nil && msg.Block.Body.BlobKzgCommitments.Len() > int(maxBlobsPerBlock) {
		// Pre-GLOAS: [REJECT] The length of KZG commitments is less than or equal to the limitation defined in Consensus Layer
		// i.e. validate that len(body.signed_beacon_block.message.blob_kzg_commitments) <= MAX_BLOBS_PER_BLOCK
		return ErrInvalidCommitmentsCount
	}
	return nil
}

// isParentPayloadInvalidated also reports a payload invalid only because an ancestor's payload is. It walks up to the
// first VALID ancestor, finality or a missing header; ancestors past a missing header are not checked.
func (b *blockService) isParentPayloadInvalidated(root common.Hash, header *cltypes.BeaconBlockHeader, finalizedEpoch uint64) bool {
	finalizedStartSlot, ok := safeMultiplyUint64(finalizedEpoch, b.beaconCfg.SlotsPerEpoch)
	if !ok {
		return false
	}
	for {
		if b.forkchoiceStore.IsBlockInvalid(root) {
			return true
		}
		status, seen := b.forkchoiceStore.GetRecentExecutionPayloadStatusByRoot(root)
		if seen && status == execution_client.PayloadStatusInvalidated {
			return true
		}
		if (seen && status == execution_client.PayloadStatusValidated) || header.Slot <= finalizedStartSlot {
			return false
		}
		root = header.ParentRoot
		if header, ok = b.forkchoiceStore.GetHeader(root); !ok {
			return false
		}
	}
}

func (b *blockService) isExecutionEnabledAtJustified(payload *cltypes.Eth1Block) (enabled bool, err error) {
	err = b.forkchoiceStore.ViewStateAtBlockRoot(b.forkchoiceStore.JustifiedCheckpoint().Root, func(justifiedState *state.CachingBeaconState) error {
		enabled, err = b.isExecutionEnabled(justifiedState, payload)
		return err
	})
	return enabled, err
}

// isExecutionEnabled is is_execution_enabled: the merge is complete, or the payload is not the default one.
func (b *blockService) isExecutionEnabled(s *state.CachingBeaconState, payload *cltypes.Eth1Block) (bool, error) {
	if state.IsMergeTransitionComplete(s) {
		return true, nil
	}
	payloadRoot, err := payload.HashSSZ()
	if err != nil {
		return false, err
	}
	defaultRoot, err := cltypes.NewEth1Block(payload.Version(), b.beaconCfg).HashSSZ()
	if err != nil {
		return false, err
	}
	return payloadRoot != defaultRoot, nil
}

func (b *blockService) blockValidationContext(ctx context.Context, parentRoot common.Hash, slot uint64) (*blockValidationContext, error) {
	key := blockValidationContextKey{parentRoot: parentRoot, slot: slot}
	b.validationMu.Lock()
	if validationContext, ok := b.validationCache.Get(key); ok {
		b.validationMu.Unlock()
		return validationContext, nil
	}
	call := b.validationCalls[key]
	b.validationMu.Unlock()
	if call != nil {
		return waitForBlockValidationContext(ctx, call)
	}

	select {
	case b.validationSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: block validation canceled: %w", ErrIgnore, ctx.Err())
	}

	b.validationMu.Lock()
	if validationContext, ok := b.validationCache.Get(key); ok {
		b.validationMu.Unlock()
		<-b.validationSlots
		return validationContext, nil
	}
	if call = b.validationCalls[key]; call != nil {
		b.validationMu.Unlock()
		<-b.validationSlots
		return waitForBlockValidationContext(ctx, call)
	}
	call = &blockValidationContextCall{done: make(chan struct{})}
	b.validationCalls[key] = call
	b.validationMu.Unlock()

	finished := false
	defer func() {
		if !finished {
			b.finishBlockValidationContext(key, call, nil, fmt.Errorf("%w: parent state validation panicked", ErrIgnore))
		}
		<-b.validationSlots
	}()
	validationContext, err := b.computeBlockValidationContext(parentRoot, slot)
	b.finishBlockValidationContext(key, call, validationContext, err)
	finished = true
	return validationContext, err
}

func waitForBlockValidationContext(ctx context.Context, call *blockValidationContextCall) (*blockValidationContext, error) {
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: block validation canceled: %w", ErrIgnore, ctx.Err())
	case <-call.done:
		return call.context, call.err
	}
}

func (b *blockService) computeBlockValidationContext(parentRoot common.Hash, slot uint64) (*blockValidationContext, error) {
	// Advancing the parent changes none of the values read here within an epoch. From Fulu on,
	// crossing an epoch without a fork upgrade only shifts the proposer lookahead. The header is
	// checked first because fetching a non-head parent state replays it.
	epoch := slot / b.beaconCfg.SlotsPerEpoch
	if parentHeader, ok := b.forkchoiceStore.GetHeader(parentRoot); ok &&
		parentStateReadableInPlace(b.beaconCfg, parentHeader.Slot/b.beaconCfg.SlotsPerEpoch, epoch) {
		var validationContext *blockValidationContext
		if err := b.forkchoiceStore.ViewStateAtBlockRoot(parentRoot, func(parentState *state.CachingBeaconState) error {
			if state.Epoch(parentState) == epoch {
				var err error
				validationContext, err = readBlockValidationContext(parentState, parentState.GetLatestExecutionPayloadBid(), slot)
				return err
			}
			version := b.beaconCfg.GetCurrentStateVersion(epoch)
			if parentState.Version() != version {
				return nil
			}
			expectedProposer, ok := parentState.ProposerIndexFromLookahead(slot)
			if !ok {
				return nil
			}
			validationContext = blockValidationContextFromState(parentState, parentState.GetLatestExecutionPayloadBid(), expectedProposer)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("%w: view parent block state: %w", ErrIgnore, err)
		}
		if validationContext != nil {
			return validationContext, nil
		}
	}

	parentState, release, err := b.forkchoiceStore.GetPooledStateAtBlockRoot(parentRoot)
	if err != nil {
		return nil, fmt.Errorf("%w: get parent block state: %w", ErrIgnore, err)
	}
	if parentState == nil {
		return nil, fmt.Errorf("%w: parent block state not found", ErrIgnore)
	}
	defer release()
	// The latest bid is read before advancing, as the fork upgrade may rewrite it.
	bid := parentState.GetLatestExecutionPayloadBid()
	if err := transition.DefaultMachine.ProcessSlots(parentState, slot); err != nil {
		return nil, fmt.Errorf("%w: process parent state to block slot: %w", ErrIgnore, err)
	}
	return readBlockValidationContext(parentState, bid, slot)
}

// parentStateReadableInPlace reports whether a parent state of parentEpoch gives the proposers of epoch without being
// advanced: in the same epoch, or from Fulu on within the proposer lookahead and without a fork upgrade in between.
func parentStateReadableInPlace(cfg *clparams.BeaconChainConfig, parentEpoch, epoch uint64) bool {
	if parentEpoch == epoch {
		return true
	}
	version := cfg.GetCurrentStateVersion(epoch)
	return parentEpoch < epoch && epoch-parentEpoch <= cfg.MinSeedLookahead &&
		version >= clparams.FuluVersion && cfg.GetCurrentStateVersion(parentEpoch) == version
}

// readBlockValidationContext reads the context from a state already in the epoch of slot.
func readBlockValidationContext(s *state.CachingBeaconState, bid *cltypes.ExecutionPayloadBid, slot uint64) (*blockValidationContext, error) {
	expectedProposer, err := s.GetBeaconProposerIndexForSlot(slot)
	if err != nil {
		return nil, fmt.Errorf("%w: get expected proposer: %w", ErrIgnore, err)
	}
	return blockValidationContextFromState(s, bid, expectedProposer), nil
}

func blockValidationContextFromState(s *state.CachingBeaconState, bid *cltypes.ExecutionPayloadBid, expectedProposer uint64) *blockValidationContext {
	validationContext := &blockValidationContext{
		expectedProposer: expectedProposer,
		latestBlockHash:  s.GetLatestBlockHash(),
	}
	if bid != nil {
		validationContext.latestExecutionPayloadBidBlockHash = bid.BlockHash
		validationContext.hasLatestExecutionPayloadBid = true
	}
	return validationContext
}

func (b *blockService) finishBlockValidationContext(key blockValidationContextKey, call *blockValidationContextCall, validationContext *blockValidationContext, err error) {
	b.validationMu.Lock()
	defer b.validationMu.Unlock()
	if b.validationCalls[key] != call {
		return
	}
	call.context = validationContext
	call.err = err
	delete(b.validationCalls, key)
	if err == nil {
		b.validationCache.Add(key, validationContext)
	}
	close(call.done)
}

func validateIzarBlockSignatureCounts(cfg *clparams.BeaconChainConfig, body *cltypes.BeaconBody) error {
	if !state.HasValidSignatureCounts(cfg, body) {
		return errors.New("too many signatures")
	}
	if err := solid.RangeErr(body.Attestations, func(_ int, att *solid.Attestation, _ int) error {
		if att == nil || att.AggregationBits == nil {
			return errors.New("attestation has the wrong number of signatures")
		}
		sigCount := 0
		if att.XMSSSignatures != nil {
			sigCount = att.XMSSSignatures.Len()
		}
		if sigCount != att.AggregationBits.SetBitCount() {
			return errors.New("attestation has the wrong number of signatures")
		}
		return nil
	}); err != nil {
		return err
	}
	return solid.RangeErr(body.AttesterSlashings, func(_ int, slashing *cltypes.AttesterSlashing, _ int) error {
		if slashing == nil {
			return errors.New("missing attester slashing")
		}
		for number, indexed := range [2]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
			if indexed == nil || indexed.AttestingIndices == nil {
				return fmt.Errorf("attester slashing attestation %d has the wrong number of signatures", number+1)
			}
			sigCount := 0
			if indexed.XMSSSignatures != nil {
				sigCount = indexed.XMSSSignatures.Len()
			}
			if sigCount != indexed.AttestingIndices.Length() {
				return fmt.Errorf("attester slashing attestation %d has the wrong number of signatures", number+1)
			}
		}
		return nil
	})
}

func validateGloasBlockBodyLimits(cfg *clparams.BeaconChainConfig, body *cltypes.BeaconBody) error {
	if cfg == nil || body == nil {
		return errors.New("missing Gloas block body configuration")
	}
	if body.ProposerSlashings == nil || body.AttesterSlashings == nil || body.Attestations == nil || body.Deposits == nil ||
		body.VoluntaryExits == nil || body.ExecutionChanges == nil || body.PayloadAttestations == nil {
		return errors.New("missing Gloas block body operation list")
	}
	maxAttesterSlashings := cfg.MaxAttesterSlashingsElectra
	maxAttestations := cfg.MaxAttestationsElectra
	if body.Version >= clparams.IzarVersion {
		maxAttesterSlashings = cfg.MaxAttesterSlashingsIzar
		maxAttestations = cfg.MaxAttestationsIzar
	}
	checks := []struct {
		name  string
		count int
		limit uint64
	}{
		{"proposer slashings", body.ProposerSlashings.Len(), cfg.MaxProposerSlashings},
		{"attester slashings", body.AttesterSlashings.Len(), maxAttesterSlashings},
		{"attestations", body.Attestations.Len(), maxAttestations},
		{"voluntary exits", body.VoluntaryExits.Len(), cfg.MaxVoluntaryExits},
		{"BLS to execution changes", body.ExecutionChanges.Len(), cfg.MaxBlsToExecutionChanges},
		{"payload attestations", body.PayloadAttestations.Len(), cfg.MaxPayloadAttestations},
	}
	if body.Deposits.Len() != 0 {
		return fmt.Errorf("deposits count %d exceeds Gloas limit 0", body.Deposits.Len())
	}
	for _, check := range checks {
		if uint64(check.count) > check.limit {
			return fmt.Errorf("%s count %d exceeds limit %d", check.name, check.count, check.limit)
		}
	}
	return validateExecutionRequestsLimits(cfg, body.ParentExecutionRequests)
}

func validateExecutionRequestsLimits(cfg *clparams.BeaconChainConfig, requests *cltypes.ExecutionRequests) error {
	if cfg == nil || requests == nil {
		return errors.New("missing execution requests")
	}
	if requests.Deposits == nil || requests.Withdrawals == nil || requests.Consolidations == nil ||
		requests.BuilderDeposits == nil || requests.BuilderExits == nil {
		return errors.New("missing execution request list")
	}
	checks := []struct {
		name  string
		count int
		limit uint64
	}{
		{"withdrawal requests", requests.Withdrawals.Len(), cfg.MaxWithdrawalRequestsPerPayload},
		{"consolidation requests", requests.Consolidations.Len(), cfg.MaxConsolidationRequestsPerPayload},
		{"builder deposit requests", requests.BuilderDeposits.Len(), cfg.MaxBuilderDepositRequestsPerPayload},
		{"builder exit requests", requests.BuilderExits.Len(), cfg.MaxBuilderExitRequestsPerPayload},
	}
	for _, check := range checks {
		if uint64(check.count) > check.limit {
			return fmt.Errorf("%s count %d exceeds limit %d", check.name, check.count, check.limit)
		}
	}
	return nil
}

// publishBlockGossipEvent publishes a block event which has not been processed yet
func (b *blockService) publishBlockGossipEvent(block *cltypes.SignedBeaconBlock) {
	if b.emitter == nil {
		return
	}
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		log.Debug("Failed to hash block", "block", block, "error", err)
		return
	}
	// publish block to event handler
	b.emitter.State().SendBlockGossip(&beaconevents.BlockGossipData{
		Slot:  block.Block.Slot,
		Block: common.Hash(blockRoot),
	})
}

// queueGossipBlock queues a gossip block that cannot be validated yet: its parent, the parent's state or the parent's
// payload is not available. Any validator key can sign many such blocks, so the queue is bounded, and one proposer can
// take only a part of it. When the queue is full, a block of the expected proposer replaces the oldest block whose
// proposer is not confirmed, and a block of the head lookahead proposer replaces the oldest block without priority.
func (b *blockService) queueGossipBlock(block *cltypes.SignedBeaconBlock, check proposerCheck) {
	root, err := block.Block.HashSSZ()
	if err != nil {
		log.Debug("Failed to hash gossip block", "slot", block.Block.Slot, "error", err)
		return
	}
	b.gossipQueueMu.Lock()
	defer b.gossipQueueMu.Unlock()
	if value, ok := b.blocksScheduledForLaterExecution.Load(root); ok {
		value.(*blockJob).applyProposerCheck(check)
		return
	}
	var candidates []gossipEvictionCandidate
	queued, fromProposer := 0, 0
	b.blocksScheduledForLaterExecution.Range(func(key, value any) bool {
		job := value.(*blockJob)
		job.mu.Lock()
		gossip, evictable, sequence, cannotImport := job.gossip, job.gossip && !job.prioritized && !job.running, job.scheduleSequence, job.cannotImport
		job.mu.Unlock()
		if !gossip {
			return true
		}
		queued++
		if job.block.Block.ProposerIndex == block.Block.ProposerIndex {
			fromProposer++
		}
		if evictable {
			candidates = append(candidates, gossipEvictionCandidate{key: key.([32]byte), job: job, sequence: sequence, cannotImport: cannotImport})
		}
		return true
	})
	if fromProposer >= maxQueuedGossipBlocksPerProposer {
		gossipBlockProposerLimitRejected.Inc()
		log.Debug("Gossip block not queued: proposer limit reached", "slot", block.Block.Slot, "proposer", block.Block.ProposerIndex, "fromProposer", fromProposer)
		return
	}
	if queued >= maxQueuedGossipBlocks {
		prioritized := check == proposerConfirmed
		if check == proposerUnchecked {
			// The lookahead gives only a priority, never a REJECT: the parent can be on a fork with another lookahead.
			_ = b.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
				if !isLookaheadProposer(headState, block.Block) {
					return nil
				}
				prioritized = true
				for i := range candidates {
					candidates[i].lookahead = !candidates[i].cannotImport && isLookaheadProposer(headState, candidates[i].job.block.Block)
				}
				return nil
			})
		}
		if !prioritized || !b.evictOldestGossipBlock(candidates) {
			gossipBlockQueueRejected.Inc()
			log.Debug("Gossip block not queued: queue full", "slot", block.Block.Slot, "proposer", block.Block.ProposerIndex, "queued", queued, "prioritized", prioritized)
			return
		}
	}
	job, _ := b.scheduleBlockRootForLaterProcessing(block, root, nil, false, false, true, false)
	job.applyProposerCheck(check)
}

func (job *blockJob) isGossipImportRetryLocked() bool {
	return job.store == nil && job.pendingBlockWrite == nil
}

func (job *blockJob) applyProposerCheck(check proposerCheck) {
	job.mu.Lock()
	defer job.mu.Unlock()
	switch check {
	case proposerConfirmed:
		job.prioritized = true
	case proposerCannotImport:
		job.cannotImport = true
	}
}

type gossipEvictionCandidate struct {
	key          [32]byte
	job          *blockJob
	sequence     uint64
	cannotImport bool
	lookahead    bool
}

// evictOldestGossipBlock replaces the oldest candidate whose proposer is not the lookahead proposer. A candidate that got
// priority or started processing after the scan is skipped.
func (b *blockService) evictOldestGossipBlock(candidates []gossipEvictionCandidate) bool {
	slices.SortFunc(candidates, func(x, y gossipEvictionCandidate) int { return cmp.Compare(x.sequence, y.sequence) })
	for _, c := range candidates {
		if !c.lookahead && b.evictGossipBlock(c.key, c.job) {
			return true
		}
	}
	return false
}

func isLookaheadProposer(headState *state.CachingBeaconState, block *cltypes.BeaconBlock) bool {
	proposer, ok := headState.ProposerIndexFromLookahead(block.Slot)
	return ok && proposer == block.ProposerIndex
}

func (b *blockService) evictGossipBlock(key [32]byte, job *blockJob) bool {
	job.mu.Lock()
	defer job.mu.Unlock()
	if job.terminal || !job.gossip {
		return true
	}
	if job.prioritized || job.running {
		return false
	}
	job.terminateLocked(ErrPublishedBlockJobExpired)
	b.removeScheduledBlock(key, job)
	return true
}

// ScheduleBlockForLaterProcessing schedules a block for later processing.
func (b *blockService) ScheduleBlockForLaterProcessing(block *cltypes.SignedBeaconBlock) {
	b.scheduleBlockForLaterProcessing(block, nil, true, false)
}

func (b *blockService) SchedulePublishedBlockForLaterProcessing(block *cltypes.SignedBeaconBlock, store func(context.Context) error) PublishedBlockJob {
	job, generation := b.scheduleBlockForLaterProcessing(block, store, true, false)
	return &publishedBlockJobHandle{job: job, generation: generation}
}

func (b *blockService) scheduleBlockForLaterProcessing(block *cltypes.SignedBeaconBlock, store func(context.Context) error, holdImport, accepted bool) (*blockJob, uint64) {
	return b.scheduleBlockAfterAccept(block, store, holdImport, accepted, false)
}

func (b *blockService) scheduleBlockAfterAccept(block *cltypes.SignedBeaconBlock, store func(context.Context) error, holdImport, accepted, afterAccept bool) (*blockJob, uint64) {
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		log.Debug("Failed to hash block", "block", block, "error", err)
		job := newFailedBlockJob(block, store, afterAccept, err)
		return job, job.storeGeneration
	}
	return b.scheduleBlockRootForLaterProcessing(block, blockRoot, store, holdImport, accepted, false, afterAccept)
}

func (b *blockService) scheduleBlockRootForLaterProcessing(block *cltypes.SignedBeaconBlock, blockRoot [32]byte, store func(context.Context) error, holdImport, accepted, orphan, afterAccept bool) (*blockJob, uint64) {
	// [Modified in Gloas:EIP7732] ExecutionPayload is not in block.body for GLOAS
	var blockNum uint64
	if block.Block.Body.ExecutionPayload != nil {
		blockNum = block.Block.Body.ExecutionPayload.BlockNumber
	}
	log.Trace("Block scheduled for later processing", "slot", block.Block.Slot, "block", blockNum)
	job := newBlockJob(block, store)
	job.gossip = orphan
	job.afterAccept = afterAccept
	if accepted {
		job.pendingBlockWrite = block
	}
	jobGeneration := job.storeGeneration
	b.blockJobsLifecycleMu.RLock()
	defer b.blockJobsLifecycleMu.RUnlock()
	if b.blockJobsStopped {
		job.terminateLocked(ErrPublishedBlockJobStopped)
		return job, job.storeGeneration
	}
	if holdImport {
		job.finishPayloadImport = b.forkchoiceStore.BeginPayloadImport(block.Block.Slot)
	}
	retained := false
	defer func() {
		if !retained && job.finishPayloadImport != nil {
			job.finishPayloadImport()
		}
	}()
	for {
		existingValue, loaded := b.blocksScheduledForLaterExecution.LoadOrStore(blockRoot, job)
		if !loaded {
			retained = true
			b.wakeForPublishedBlock(blockRoot, store)
			return job, jobGeneration
		}
		existing, generation := b.reuseScheduledBlockJob(blockRoot, existingValue.(*blockJob), job, store)
		if existing != nil {
			b.wakeForPublishedBlock(blockRoot, store)
			return existing, generation
		}
	}
}

func (b *blockService) wakeForPublishedBlock(root common.Hash, store func(context.Context) error) {
	if store == nil {
		return
	}
	select {
	case b.publishedBlockScheduled <- root:
	default:
	}
}

func (b *blockService) reuseScheduledBlockJob(key [32]byte, existing, job *blockJob, store func(context.Context) error) (*blockJob, uint64) {
	existing.mu.Lock()
	defer existing.mu.Unlock()
	current, ok := b.blocksScheduledForLaterExecution.Load(key)
	if !ok || current != existing {
		return nil, 0
	}
	if job.finishPayloadImport != nil {
		existing.claimRefreshed = true
		if existing.finishPayloadImport == nil {
			existing.finishPayloadImport = job.finishPayloadImport
			job.finishPayloadImport = nil
		}
	}
	if job.pendingBlockWrite != nil {
		existing.pendingBlockWrite = job.pendingBlockWrite
	}
	existing.gossip = existing.gossip && job.gossip
	existing.afterAccept = existing.afterAccept || job.afterAccept
	if store == nil {
		return existing, existing.storeGeneration
	}
	if job.scheduleSequence <= existing.scheduleSequence {
		return existing, existing.storeGeneration
	}
	existing.store = store
	existing.storeGeneration++
	existing.scheduleSequence = job.scheduleSequence
	existing.creationTime = time.Now()
	// Execution retry backoff belongs to the store generation that failed.
	existing.retryAfter = time.Time{}
	existing.retryDelay = 0
	if existing.terminal {
		existing.terminal = false
		existing.attempt = &blockJobAttempt{done: make(chan struct{})}
	}
	return existing, existing.storeGeneration
}

// processAndStoreBlock reports whether fork choice accepted the block, even if persistence fails.
// If accepted is true, block must be the exact copy previously accepted by fork choice;
// its header may already have been pruned.
func (b *blockService) processAndStoreBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, accepted bool) (bool, error) {
	finishImport := b.forkchoiceStore.BeginPayloadImport(block.Block.Slot)
	defer finishImport()
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return accepted, err
	}

	if !accepted {
		if _, accepted = b.forkchoiceStore.GetHeader(blockRoot); accepted {
			b.timelines.importedElsewhere(block, common.Hash(blockRoot))
		}
	}

	// Fork choice may already contain a block whose database write failed.
	// Check persistence separately so a retry can complete the write without reimporting it.
	persisted, err := b.isBlockPersisted(ctx, block, blockRoot)
	if err != nil {
		return accepted, err
	}
	if !accepted {
		start := time.Now()
		b.timelines.importStarted(block, start)
		err := b.forkchoiceStore.OnBlock(ctx, block, true, true, true)
		end := time.Now()
		if err == nil {
			_, accepted = b.forkchoiceStore.GetHeader(blockRoot)
		}
		b.timelines.importEnded(block, common.Hash(blockRoot), start, end, accepted, err)
		if err != nil {
			return false, err
		}
		if !accepted {
			return false, nil
		}
		go b.importBlockOperations(block)
	}
	return true, b.writeAcceptedBlock(ctx, block, persisted)
}

// recoverStoragePanic returns a panic as a storage error, so every caller keeps the block for a retry. It must be deferred.
func recoverStoragePanic(err *error, operation string, block *cltypes.SignedBeaconBlock) {
	if r := recover(); r != nil {
		log.Error("Panic in beacon block storage", "operation", operation, "slot", block.Block.Slot, "proposer", block.Block.ProposerIndex, "panic", r, "stack", string(debug.Stack()))
		*err = fmt.Errorf("%w: %s panicked: %v", errBlockStorage, operation, r)
	}
}

func (b *blockService) isBlockPersisted(ctx context.Context, block *cltypes.SignedBeaconBlock, blockRoot common.Hash) (persisted bool, err error) {
	defer recoverStoragePanic(&err, "read block index", block)
	if err := b.db.View(ctx, func(tx kv.Tx) error {
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
		persisted = slot != nil
		return err
	}); err != nil {
		if isCallerCancellation(ctx, err) {
			return false, err
		}
		return false, fmt.Errorf("%w: read block index: %w", errBlockStorage, err)
	}
	return persisted, nil
}

func (b *blockService) writeAcceptedBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, persisted bool) (err error) {
	defer recoverStoragePanic(&err, "write block", block)
	if !persisted {
		if err := b.db.Update(ctx, func(tx kv.RwTx) error {
			return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
		}); err != nil {
			if isCallerCancellation(ctx, err) {
				return err
			}
			return fmt.Errorf("%w: write block: %w", errBlockStorage, err)
		}
		b.emitter.NotifyBlockIndicesChanged()
	}

	if err := b.db.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, b.forkchoiceStore.FinalizedSlot())
	}); err != nil && !isCallerCancellation(ctx, err) {
		// Import has succeeded; failure to update this local index is not a peer fault.
		log.Warn("Failed to update highest finalized after block import", "slot", block.Block.Slot, "err", err)
	}
	return nil
}

// importBlockOperations imports block operations in parallel
func (b *blockService) importBlockOperations(block *cltypes.SignedBeaconBlock) {
	defer func() { // Would prefer this not to crash but rather log the error
		r := recover()
		if r != nil {
			log.Warn("recovered from panic", "err", r)
		}
	}()
	start := time.Now()
	block.Block.Body.AttesterSlashings.Range(func(idx int, a *cltypes.AttesterSlashing, total int) bool {
		if err := b.forkchoiceStore.OnBlockAttesterSlashing(a); err != nil && !errors.Is(err, forkchoice.ErrIgnore) {
			log.Debug("bad attester slashing received", "err", err)
		}
		return true
	})
	log.Trace("import operations", "time", time.Since(start))
}

func drainBlockRoots(queued <-chan common.Hash, first common.Hash) map[[32]byte]struct{} {
	roots := map[[32]byte]struct{}{[32]byte(first): {}}
	for range len(queued) {
		select {
		case root := <-queued:
			roots[[32]byte(root)] = struct{}{}
		default:
			return roots
		}
	}
	return roots
}

// loop is the main loop of the block service
func (b *blockService) loop(ctx context.Context) {
	ticker := time.NewTicker(blockJobsIntervalTick)
	defer ticker.Stop()
	dataColumnStored := b.emitter.DataColumnStored()
	envelopeArrived := b.emitter.EnvelopeArrived()
	publishedBlockScheduled := b.publishedBlockScheduled
	var storageRetryAfter time.Time
	var storageRetryDelay time.Duration
	updateStorageBackoff := func(attempt *blockJobAttempt) {
		if attempt == nil {
			return
		}
		if errors.Is(attempt.err, errBlockStorage) && !time.Now().Before(storageRetryAfter) {
			storageRetryDelay = min(max(2*storageRetryDelay, blockRetryInitialDelay), blockRetryMaxDelay)
			storageRetryAfter = time.Now().Add(storageRetryDelay)
		}
		if attempt.err == nil {
			storageRetryDelay = 0
		}
	}
	// Retries have their own slots, so they cannot push fresh gossip imports inline.
	retrySlots := make(chan struct{}, maxConcurrentGossipBlockImports)
	gossipRetryDone := make(chan *blockJobAttempt, cap(retrySlots))
	// A gossip import retry may wait on the execution client, so it runs on a retry slot instead of holding the loop.
	processScheduled := func(root [32]byte, job *blockJob, now time.Time) {
		job.mu.Lock()
		importRetry := job.isGossipImportRetryLocked()
		running := job.running
		notDue := running || job.terminal || now.Before(job.retryAfter)
		job.mu.Unlock()
		if running || !importRetry {
			job.waitingSince = now
		}
		if !importRetry {
			updateStorageBackoff(b.processScheduledBlock(ctx, root, job, now))
			return
		}
		if !notDue {
			select {
			case retrySlots <- struct{}{}:
				job.waitingSince = now
				go func() {
					defer func() { <-retrySlots }()
					if attempt := b.processScheduledBlock(ctx, root, job, now); attempt != nil {
						select {
						case gossipRetryDone <- attempt:
						case <-ctx.Done():
						}
					}
				}()
				return
			default:
			}
		}
		job.mu.Lock()
		b.expireScheduledBlockLocked(root, job, now)
		job.mu.Unlock()
	}
	for {
		select {
		case <-ctx.Done():
			b.stopPublishedBlockJobs()
			return
		case <-ticker.C:
			if time.Now().Before(storageRetryAfter) {
				continue
			}
			type scheduledJob struct {
				root        [32]byte
				job         *blockJob
				importRetry bool
			}
			var scheduled []scheduledJob
			b.blocksScheduledForLaterExecution.Range(func(key, value any) bool {
				job := value.(*blockJob)
				job.mu.Lock()
				importRetry := job.isGossipImportRetryLocked()
				job.mu.Unlock()
				scheduled = append(scheduled, scheduledJob{key.([32]byte), job, importRetry})
				return true
			})
			// Import retries run on their own slots, so they go first and cannot be starved by jobs that run on the
			// loop. Within a group the longest waiting go first to keep them from holding every retry slot.
			slices.SortFunc(scheduled, func(x, y scheduledJob) int {
				if x.importRetry != y.importRetry {
					if x.importRetry {
						return -1
					}
					return 1
				}
				return x.job.waitingSince.Compare(y.job.waitingSince)
			})
			for _, s := range scheduled {
				now := time.Now()
				// Storage failures delay further attempts for scheduled jobs, but expiry
				// checks must still run for the remaining jobs in this scan.
				if now.Before(storageRetryAfter) {
					s.job.mu.Lock()
					b.expireScheduledBlockLocked(s.root, s.job, now)
					s.job.mu.Unlock()
					continue
				}
				processScheduled(s.root, s.job, now)
			}
		case attempt := <-gossipRetryDone:
			updateStorageBackoff(attempt)
		case root := <-envelopeArrived:
			go b.retryELColumnsImport(ctx, root)
		case root := <-dataColumnStored:
			roots := drainBlockRoots(dataColumnStored, root)
			for root := range roots {
				if time.Now().Before(storageRetryAfter) {
					break
				}
				value, ok := b.blocksScheduledForLaterExecution.Load(root)
				if !ok {
					continue
				}
				job := value.(*blockJob)
				job.mu.Lock()
				waitsForColumns := job.waitsForColumns
				slot := job.block.Block.Slot
				job.mu.Unlock()
				if !waitsForColumns {
					continue
				}
				peerDas := b.forkchoiceStore.GetPeerDas()
				if peerDas == nil {
					continue
				}
				available, err := peerDas.IsDataAvailable(slot, root)
				if err != nil || !available {
					continue
				}
				processScheduled(root, job, time.Now())
			}
		case root := <-publishedBlockScheduled:
			for root := range drainBlockRoots(publishedBlockScheduled, root) {
				value, ok := b.blocksScheduledForLaterExecution.Load(root)
				if !ok {
					continue
				}
				job := value.(*blockJob)
				now := time.Now()
				if now.Before(storageRetryAfter) {
					log.Debug("Published block waits for storage retry backoff", "slot", job.block.Block.Slot, "root", common.Hash(root), "retryIn", storageRetryAfter.Sub(now))
					continue
				}
				updateStorageBackoff(b.processScheduledBlock(ctx, root, job, now))
			}
		}
	}
}

func (b *blockService) stopPublishedBlockJobsOnContext(ctx context.Context) {
	<-ctx.Done()
	b.stopPublishedBlockJobs()
}

func (b *blockService) stopPublishedBlockJobs() {
	b.blockJobsLifecycleMu.Lock()
	if b.blockJobsStopped {
		b.blockJobsLifecycleMu.Unlock()
		return
	}
	b.blockJobsStopped = true
	b.blockJobsLifecycleMu.Unlock()

	b.blocksScheduledForLaterExecution.Range(func(key, value any) bool {
		job := value.(*blockJob)
		job.mu.Lock()
		current, ok := b.blocksScheduledForLaterExecution.Load(key)
		if ok && current == job {
			job.terminateLocked(ErrPublishedBlockJobStopped)
			b.removeScheduledBlock(key.([32]byte), job)
		}
		job.mu.Unlock()
		return true
	})
}

func (b *blockService) expireScheduledBlockLocked(key [32]byte, job *blockJob, now time.Time) {
	// A pending write for an accepted block must survive job expiry until storage succeeds,
	// even if fork choice has since pruned the block's header.
	if job.running || job.pendingBlockWrite != nil || now.Sub(job.creationTime) <= blockJobExpiry {
		return
	}
	log.Debug("Scheduled block expired before import", "slot", job.block.Block.Slot, "root", common.Hash(key))
	job.terminateLocked(ErrPublishedBlockJobExpired)
	b.removeScheduledBlock(key, job)
}

func (b *blockService) processScheduledBlock(ctx context.Context, key [32]byte, job *blockJob, now time.Time) *blockJobAttempt {
	job.mu.Lock()
	b.expireScheduledBlockLocked(key, job, now)
	if job.running || job.terminal || now.Before(job.retryAfter) {
		job.mu.Unlock()
		return nil
	}
	job.running = true
	job.claimRefreshed = false
	job.waitsForColumns = false
	store := job.store
	generation := job.storeGeneration
	attempt := job.attempt
	needsImportClaim := job.finishPayloadImport == nil
	block := job.block
	hasPendingBlockWrite := job.pendingBlockWrite != nil
	if hasPendingBlockWrite {
		block = job.pendingBlockWrite
	}
	job.mu.Unlock()
	authenticated := false
	accepted := false
	var blockErr error
	gossipImport := store == nil
	if store == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.gossipImportTimeout)
		defer cancel()
		store = func(ctx context.Context) (err error) {
			defer func() {
				if r := recover(); r != nil {
					log.Error("Panic while retrying a gossip block import", "slot", job.block.Block.Slot, "root", common.Hash(key), "panic", r, "stack", string(debug.Stack()))
					err = fmt.Errorf("%w: %v", errGossipImportPanicked, r)
					blockErr = err
					if !accepted {
						// The panic may come after fork choice added the block, whose write must not be lost.
						_, accepted = b.forkchoiceStore.GetHeader(key)
					}
				}
			}()
			if !hasPendingBlockWrite && needsImportClaim {
				block := job.block.Block
				parentHeader, ok := b.forkchoiceStore.GetHeader(block.ParentRoot)
				if !ok {
					return fmt.Errorf("%w: parent header not found: %v", ErrIgnore, block.ParentRoot)
				}
				if parentHeader.Slot >= block.Slot {
					return fmt.Errorf("%w: %w", forkchoice.ErrBlockInvalid, ErrBlockYoungerThanParent)
				}
				validationContext, err := b.blockValidationContext(ctx, block.ParentRoot, block.Slot)
				if err != nil {
					return err
				}
				if block.ProposerIndex != validationContext.expectedProposer {
					return fmt.Errorf("%w: block proposer index %d does not match expected proposer %d", forkchoice.ErrBlockInvalid, block.ProposerIndex, validationContext.expectedProposer)
				}
				authenticated = true
				if !startsELColumnsImportAfterAdmission(job.block) {
					b.startELColumnsImportOnce(ctx, job.block)
				}
			}
			accepted, blockErr = b.processAndStoreBlock(ctx, block, hasPendingBlockWrite)
			if accepted && startsELColumnsImportAfterAdmission(job.block) {
				b.startELColumnsImportOnce(ctx, job.block)
			}
			return blockErr
		}
	} else if hasPendingBlockWrite {
		accepted, blockErr = b.processAndStoreBlock(ctx, block, true)
	}
	err := blockErr
	if err == nil {
		err = store(ctx)
	}
	if writeErr, ok := errors.AsType[*AcceptedBlockWriteError](err); ok {
		accepted, block, blockErr = true, writeErr.Block, err
	}
	job.logStorageErrorOnce(err)
	job.mu.Lock()
	job.running = false
	job.waitsForColumns = job.waitsForColumns || errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable)
	job.prioritized = job.prioritized || authenticated
	if job.terminal && job.completedGeneration >= generation {
		job.mu.Unlock()
		return attempt
	}
	if accepted {
		job.gossip = false
		if blockErr == nil {
			job.pendingBlockWrite = nil
		} else if job.pendingBlockWrite == nil {
			job.pendingBlockWrite = block
		}
	}
	attempt.err = err
	attempt.generation = generation
	close(attempt.done)
	job.lastAttempt = attempt
	latest := generation == job.storeGeneration
	// Each gossip import attempt cancels payload preparation for its slot, so a failed one backs off too; storage
	// failures share the loop's backoff. Preserve the accumulated delay across other errors so alternating failures
	// cannot bypass backoff.
	importFailed := gossipImport && blockErr != nil && !waitsForBlockDependency(blockErr) && !errors.Is(blockErr, errBlockStorage) && !errors.Is(blockErr, context.Canceled)
	if latest && (errors.Is(err, forkchoice.ErrNewPayloadNoStatus) || importFailed) {
		if job.retryDelay == 0 {
			job.retryDelay = blockRetryInitialDelay
		} else {
			job.retryDelay = min(2*job.retryDelay, blockRetryMaxDelay)
		}
		job.retryAfter = time.Now().Add(job.retryDelay)
	}
	terminal := latest && job.pendingBlockWrite == nil && (err == nil || errors.Is(err, forkchoice.ErrBlockInvalid) || (errors.Is(err, errGossipImportPanicked) && !job.claimRefreshed))
	if !terminal && authenticated && shouldRetainBlockImportClaim(err) && job.finishPayloadImport == nil {
		current, ok := b.blocksScheduledForLaterExecution.Load(key)
		if ok && current == job {
			job.finishPayloadImport = b.forkchoiceStore.BeginPayloadImport(job.block.Block.Slot)
		}
	}
	if gossipImport && !job.claimRefreshed && !needsImportClaim && job.pendingBlockWrite == nil && !shouldRetainBlockImportClaim(err) {
		job.finishPayloadImport()
		job.finishPayloadImport = nil
	}
	if terminal {
		job.completedGeneration = generation
		job.terminal = true
	} else {
		job.attempt = &blockJobAttempt{done: make(chan struct{})}
	}
	if terminal {
		b.removeScheduledBlock(key, job)
	}
	countOutcome := terminal && job.afterAccept
	job.mu.Unlock()
	failedAsInvalid := gossipImport && errors.Is(blockErr, forkchoice.ErrBlockInvalid) && !shouldBackOffBlockRetry(blockErr) && !isCallerCancellation(ctx, blockErr)
	if countOutcome {
		if !gossipImport && !accepted {
			_, accepted = b.forkchoiceStore.GetHeader(key)
		}
		result := gossipImportSkipped
		switch {
		case errors.Is(blockErr, errGossipImportPanicked):
			result = gossipImportPanic
		case gossipImport && errors.Is(err, forkchoice.ErrBlockInvalid):
			result = gossipImportInvalid
		case accepted:
			result = gossipImportImported
		case err != nil:
			result = gossipImportDropped
		}
		gossipBlockImportAfterAcceptCounter.WithLabelValues(string(result)).Inc()
	}
	if failedAsInvalid {
		log.Warn("Gossip block retry failed import", "slot", job.block.Block.Slot, "root", common.Hash(key), "proposer", job.block.Block.ProposerIndex, "err", blockErr)
	} else if err != nil {
		log.Trace("Failed to process and store block", "block", job.block, "error", err)
	}
	return attempt
}

func (b *blockService) removeScheduledBlock(key [32]byte, job *blockJob) {
	if b.blocksScheduledForLaterExecution.CompareAndDelete(key, job) && job.finishPayloadImport != nil {
		job.finishPayloadImport()
	}
}
