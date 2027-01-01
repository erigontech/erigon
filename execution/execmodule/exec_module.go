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

package execmodule

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/gammazero/workerpool"
	"github.com/holiman/uint256"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/lru"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

var ErrMissingChainSegment = errors.New("missing chain segment")

var inMemHistoryReads = dbg.EnvBool("ERIGON_IN_MEM_HISTORY", true)

func makeErrMissingChainSegment(blockHash common.Hash) error {
	return errors.Join(ErrMissingChainSegment, errors.New("block hash: "+blockHash.String()))
}

func GetBlockHashFromMissingSegmentError(err error) (common.Hash, bool) {
	if !errors.Is(err, ErrMissingChainSegment) {
		return common.Hash{}, false
	}
	// Otherwise, we assume the error is a joined error from makeErrMissingChainSegment.
	// We define an interface to get access to the underlying errors.
	type unwrapper interface {
		Unwrap() []error
	}
	uw, ok := err.(unwrapper)
	if !ok {
		return common.Hash{}, false
	}

	// iterate through suberrors to find one that contains the block hash info.
	var hashStr string
	const prefix = "block hash: "
	for _, subErr := range uw.Unwrap() {
		msg := subErr.Error()
		if after, ok := strings.CutPrefix(msg, prefix); ok {
			hashStr = after
			break
		}
	}
	if hashStr == "" {
		return common.Hash{}, false
	}

	// Convert the extracted string into a common.Hash.
	// This assumes the existence of common.ParseHash.
	return common.HexToHash(hashStr), true
}

// Cache bridges RPC reads to SharedDomains and the caller's DB tx.
// Pinned transactions keep their selected SD. Unpinned transactions select
// the exec module's current SD, or the published SD if none is available.
// The exec module's read lock protects selection of its current SD, not later reads.
//
// OnNewBlock is intentionally a no-op: in the embedded (non-remote) rpcdaemon
// the SD is the authoritative source, so the coherent cache's state-tracking
// machinery is unnecessary.
type Cache struct {
	execModule  *ExecModule
	publishedSD func() *execctx.SharedDomains // returns the latest published SD from Events
}

// SetPublishedSD sets the published SD provider used by unpinned transactions
// when no exec module is attached or its currentContext is nil.
func (c *Cache) SetPublishedSD(provider func() *execctx.SharedDomains) {
	c.publishedSD = provider
}

var (
	_ kvcache.Cache     = (*Cache)(nil)     // compile-time interface check
	_ kvcache.CacheView = (*CacheView)(nil) // compile-time interface check
)

func (c *Cache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	// A pinned read view must keep its selected state generation, including an
	// explicit no-overlay selection, even when a newer generation is published.
	overlay, pinned := membatchwithdb.ViewOverlay(tx)
	if pinned && overlay != nil {
		sd, ok := overlay.DomainReader.(*execctx.SharedDomains)
		if !ok {
			return nil, fmt.Errorf("unsupported selected domain reader %T", overlay.DomainReader)
		}
		return &CacheView{context: sd, getter: sd.AsSnapshotGetter(tx)}, nil
	}

	var stateCache *cache.StateCache
	if c.execModule != nil {
		stateCache = c.execModule.stateCache
	}
	var sd *execctx.SharedDomains
	if !pinned {
		if c.execModule != nil {
			c.execModule.lock.RLock()
			sd = c.execModule.currentContext
			c.execModule.lock.RUnlock()
		}
		// Fall back to the published SD from Events while an FCU commits
		// (currentContext is nil but the SD is still valid in memory).
		if sd == nil && c.publishedSD != nil {
			sd = c.publishedSD()
		}
	}

	if sd != nil {
		return &CacheView{context: sd, getter: sd.AsGetter(tx)}, nil
	}
	return &CacheView{getter: execctx.NewCachedTemporalTxStateGetter(tx, stateCache)}, nil
}

// CodeByHash is the execution's code store for RPC replays.
func (c *Cache) CodeByHash() state.CodeByHash {
	if c.execModule == nil || c.execModule.stateCache == nil {
		return nil
	}
	return c.execModule.stateCache
}

func (c *Cache) OnNewBlock(sc *remoteproto.StateChangeBatch) {}
func (c *Cache) Evict() int                                  { return 0 }
func (c *Cache) Len() int                                    { return 0 }
func (c *Cache) ValidateCurrentRoot(_ context.Context, _ kv.TemporalTx) (*kvcache.CacheValidationResult, error) {
	return &kvcache.CacheValidationResult{Enabled: false}, nil
}

type CacheView struct {
	context *execctx.SharedDomains
	// getter is built once per view: it carries the per-tx cache ReadView, so
	// per-read getter construction would cost an allocation on every call.
	getter kv.TemporalGetter
}

func (c *CacheView) Get(k []byte) ([]byte, error) {
	if len(k) == 20 {
		v, _, err := c.getter.GetLatest(kv.AccountsDomain, k, kv.GetLatestOptions{})
		return v, err
	}
	v, _, err := c.getter.GetLatest(kv.StorageDomain, k, kv.GetLatestOptions{})
	return v, err
}

func (c *CacheView) GetCode(address []byte) ([]byte, error) {
	if len(address) != length.Addr {
		return nil, fmt.Errorf("invalid code lookup address length %d", len(address))
	}
	v, _, err := c.getter.GetLatest(kv.CodeDomain, address, kv.GetLatestOptions{})
	return v, err
}

func (c *CacheView) GetAsOf(key []byte, ts uint64) (v []byte, ok bool, err error) {
	if c.context != nil {
		// Disabled in-memory history is not a cache miss: the backing
		// transaction may not contain the requested state.
		if len(key) == 20 {
			return c.context.GetAsOf(kv.AccountsDomain, key, ts)
		}
		return c.context.GetAsOf(kv.StorageDomain, key, ts)
	}
	return nil, false, nil
}

type ExecModule struct {
	backgroundCtx context.Context
	// Snapshots + MDBX
	blockReader dbservices.FullBlockReader

	// MDBX database
	db kv.TemporalRwDB // main database
	// semaphore is the module's single mutual-exclusion domain: it guards the
	// pipeline Sync and all FCU state. Ops either TryAcquire and report Busy
	// (retried by the CL) or block, and the background FCU commit/prune
	// goroutines inherit the semaphore, releasing it only when their work is done.
	semaphore *semaphore.Weighted
	// frozenBlocks gates inserts while a frozen-block pass holds the semaphore.
	frozenBlocks     frozenBlocksGate
	forkValidator    *ForkValidator
	pipelineExecutor *PipelineExecutor
	rejectedHeaders  lru.BasicLRU[common.Hash, headerRejection]

	badBlockPurges struct {
		mu      sync.Mutex
		pending map[common.Hash]struct{}
		pool    *workerpool.WorkerPool
	}

	logger log.Logger
	// Block building
	nextPayloadId       uint64
	builderFunc         builder.BlockBuilderFunc
	inclusionListFunc   builder.InclusionListFunc
	builders            map[uint64]*builderEntry
	buildersByTimestamp map[uint64]uint64

	// Changes accumulator
	hook  *stageloop.Hook
	accum *Accumulation

	// configuration
	config  *chain.Config
	syncCfg ethconfig.Sync
	// rules engine
	engine         rules.Engine
	balRegenerator *bal.Regenerator

	fcuBackgroundPrune      bool
	onlySnapDownloadOnStart bool
	nextForkActivated       bool
	// gas-weighted EWMA: accumulate gas and time separately so near-empty blocks don't skew the average
	accumGasMgas float64
	accumTimeSec float64

	lock           sync.RWMutex
	currentContext *execctx.SharedDomains
	publishedSD    func() *execctx.SharedDomains // fallback while an FCU commits

	// stateCache is a cache for state data (accounts, storage, code)
	stateCache    *cache.StateCache
	readAheader   *exec.BlockReadAheader
	mempoolWarmup *mempoolWarmup

	stopNode func() error

	// unwinder is the storage-layer admin unwind seam. Non-nil in
	// production (wired from node/eth/backend.go to a *storage.Provider
	// adapter); nil in the execmoduletester harness. See unwinder.go
	// for the interface contract. SetHead's call site lands in a
	// follow-up commit alongside snapshot-trim + trie-state extraction.
	unwinder Unwinder

	// adminUnwindInProgress is the engine-API SYNCING gate: set by
	// setHeadModeB before it starts the irreversible mode-B sub-op
	// chain, cleared after tx.Commit succeeds (or on early return).
	// EngineServer consults it via IsAdminUnwindInProgress() and
	// returns SyncingStatus from newPayload/forkchoiceUpdated when
	// set, so Caplin holds off pushing fresh FCU events while
	// Provider.Unwind runs. Without this, forward execution keeps
	// holding a SharedDomains context and mode B's waitForQuiescence
	// times out at 2 minutes.
	adminUnwindInProgress atomic.Bool

	// eventBus is the storage-flow event bus, set by backend.go via
	// SetEventBus during component wiring. SetHead publishes
	// flow.UnwindCompleted on it after a successful unwind commit so
	// the CL component (node/components/caplin) can restart Caplin
	// against the post-unwind EL head. Optional: harness/test paths
	// leave it nil and SetHead skips the publish. See
	// docs/plans/20260609-mode-b-cl-rewind-gap.md.
	eventBus eventBus

	// setHeadMaxDepthBlocks is the hard upper bound on how far back
	// SetHead is allowed to unwind, in EL blocks. Beyond it, Caplin
	// cannot reanchor (the consensus weak-subjectivity window bounds
	// what peers are required to serve), so the operator gets an
	// actionable error instead of a silent CL wedge. Set by backend.go
	// from the active beacon config. Zero = disabled (test/harness
	// paths that don't run Caplin).
	setHeadMaxDepthBlocks uint64

	// setHeadMaxModeBGapBlocks is the iter-1 stopgap cap on Mode-B
	// unwind depth past the snapshot tip. The Case C gap-prune path
	// assumes gap blocks live in snapshot files; that assumption
	// holds only when targetBlock ≤ frozenBlocks. Beyond it, the
	// gap-bridging fails silently post-FCU. Zero = disabled. See
	// docs/plans/20260614-deep-mode-b-gap-bridging.md.
	setHeadMaxModeBGapBlocks uint64

	// blockRetire is the cancellation lever SetHead uses to abort
	// an in-flight BlockRetire whose range crosses the unwind target.
	// Without this coordination retire keeps producing snapshot/.idx
	// files for blocks the unwind is about to remove (wasted work +
	// recovery wedge — iter 3 of the 5-iter mode-B soak 2026-06-14
	// reported inv_extras=3 + 1803s recovery timeout from exactly this
	// race). Wired by backend.go via SetBlockRetire; nil in harness /
	// standalone-exec paths.
	blockRetire retireCanceller
}

// eventBus is the publishing surface SetHead needs. Declared as a
// narrow interface so this package doesn't import node/app/event (a
// downstream package). The signature matches node/app/event.EventBus's
// Publish method (variadic, returns subscriber count) verbatim so a
// real bus satisfies it without an adapter.
type eventBus interface {
	Publish(payload ...any) int
}

// retireCanceller is the narrow surface SetHead needs from BlockRetire.
// Declared here (not imported from db/snapshotsync/freezeblocks) so the
// execmodule package keeps its dependency graph; *BlockRetire satisfies
// it directly via its Working / MaxScheduledBlock / CancelInFlight
// methods. Nil-safe by design — harness / standalone-exec paths leave
// the field unset and SetHead skips the coordination.
type retireCanceller interface {
	Working() bool
	MaxScheduledBlock() uint64
	CancelInFlight(timeout time.Duration) error
	// CleanOrphanSegsPastTarget removes v1.1-*.seg files past target
	// that have no .torrent companion — the post-cancel retire
	// residue. Called after CancelInFlight to unblock Mode-B's
	// preflight findInventoryOrphansPastBlock check.
	CleanOrphanSegsPastTarget(target uint64) ([]string, error)
}

var _ ExecutionModule = (*ExecModule)(nil) // compile-time interface check

// ExecModuleOption configures execution-module construction.
type ExecModuleOption func(*ExecModule)

// WithStateTransitionObserver enables deterministic execution lifecycle hooks
// for integration tests.
func WithStateTransitionObserver(observer StateTransitionObserver) ExecModuleOption {
	return func(module *ExecModule) {
		module.pipelineExecutor.stateTransitionObserver = observer
	}
}

func NewExecModule(
	ctx context.Context,
	blockReader dbservices.FullBlockReader,
	db kv.TemporalRwDB,
	pipelineExecutor *PipelineExecutor,
	currentBlockNumber uint64,
	config *chain.Config,
	builderFunc builder.BlockBuilderFunc,
	inclusionListFunc builder.InclusionListFunc,
	hook *stageloop.Hook,
	accum *Accumulation,
	stateCache *Cache,
	stateCacheBudget datasize.ByteSize,
	logger log.Logger,
	engine rules.Engine,
	syncCfg ethconfig.Sync,
	fcuBackgroundPrune bool,
	onlySnapDownloadOnStart bool,
	readAheader *exec.BlockReadAheader,
	stopNode func() error,
	unwinder Unwinder,
	opts ...ExecModuleOption,
) *ExecModule {
	domainCache := newDomainStateCache(stateCacheBudget)
	execctx.GuardAggregatorForCache(db, domainCache)
	forkValidator := newForkValidator(ctx, currentBlockNumber, pipelineExecutor, blockReader, syncCfg.MaxReorgDepth, syncCfg.SlowBlockThreshold)

	em := &ExecModule{
		blockReader:             blockReader,
		db:                      db,
		logger:                  logger,
		forkValidator:           forkValidator,
		rejectedHeaders:         lru.NewBasicLRU[common.Hash, headerRejection](BadHeaderCacheSize),
		pipelineExecutor:        pipelineExecutor,
		builders:                make(map[uint64]*builderEntry),
		buildersByTimestamp:     make(map[uint64]uint64),
		builderFunc:             builderFunc,
		inclusionListFunc:       inclusionListFunc,
		config:                  config,
		semaphore:               semaphore.NewWeighted(1),
		hook:                    hook,
		accum:                   accum,
		engine:                  engine,
		balRegenerator:          bal.NewRegenerator(blockReader, engine, logger),
		syncCfg:                 syncCfg,
		backgroundCtx:           ctx,
		fcuBackgroundPrune:      fcuBackgroundPrune,
		onlySnapDownloadOnStart: onlySnapDownloadOnStart,
		stateCache:              domainCache,
		readAheader:             readAheader,
		stopNode:                stopNode,
		unwinder:                unwinder,
	}
	for _, opt := range opts {
		opt(em)
	}

	// Wire the process-global state cache into the read-ahead so its
	// prefetches populate the same hashmap that SharedDomains.GetLatest
	// probes on the EVM hot path. Reth's "same hashmap" pattern.
	if readAheader != nil {
		readAheader.SetStateCache(domainCache)
	}

	if stateCache != nil {
		stateCache.execModule = em
	}
	return em
}

// WaitIdle blocks until any in-flight updateForkChoice goroutine finishes or
// ctx ends.
func (e *ExecModule) WaitIdle(ctx context.Context) {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return // context cancelled — best effort
	}
	e.semaphore.Release(1)
}

// Drain waits without a local timeout for serialized execution work to finish.
// Callers must stop producers first because backing resources are unsafe to
// close while execution still holds a transaction.
func (e *ExecModule) Drain() {
	q := &e.badBlockPurges
	q.mu.Lock()
	pool := q.pool
	q.pool = nil
	q.mu.Unlock()
	if pool != nil {
		pool.StopWait()
	}
	e.WaitIdle(context.Background())
	e.resetMempoolWarmup()
}

// newDomainStateCache is the module's one construction site of the domain
// state cache: USE_STATE_CACHE=false builds none, so nothing upstream can
// allocate a cache that would only be discarded. A budget > 0 overrides the
// production per-domain byte budget (test harnesses keep per-fixture modules
// small); 0 means the production default.
func newDomainStateCache(budget datasize.ByteSize) *cache.StateCache {
	if !dbg.UseStateCache {
		return nil
	}
	if budget > 0 {
		return cache.NewStateCache(budget, budget, budget, budget)
	}
	return cache.NewDefaultStateCache()
}

// Close closes and clears the module's execution context and releases the
// domain state cache's reservation in the shared memory envelope.
func (e *ExecModule) Close() {
	e.closeModuleContext()
	if e.stateCache != nil {
		e.stateCache.Close()
	}
}

// closeModuleContext closes and clears e.currentContext. The nil swap happens
// under e.lock first, so getters holding the read lock (beginOverlayOrRo) can
// never obtain a SharedDomains that is about to be closed.
func (e *ExecModule) closeModuleContext() {
	e.replaceModuleContext(nil)
}

func (e *ExecModule) replaceModuleContext(next *execctx.SharedDomains) {
	e.lock.Lock()
	old := e.currentContext
	e.currentContext = next
	e.lock.Unlock()
	if old != nil {
		old.Close()
	}
}

// ForkValidator returns the fork validator owned by this module.
func (e *ExecModule) ForkValidator() *ForkValidator { return e.forkValidator }

// SetPublishedSD wires the ExecModule to fall back to the published SD from Events
// when currentContext is nil (e.g. while an FCU commits).
func (e *ExecModule) SetPublishedSD(provider func() *execctx.SharedDomains) {
	e.publishedSD = provider
}

func (e *ExecModule) getHeader(ctx context.Context, tx kv.Tx, blockHash common.Hash, blockNumber uint64) (*types.Header, error) {
	if e.blockReader == nil {
		return rawdb.ReadHeader(tx, blockHash, blockNumber), nil
	}

	return e.blockReader.Header(ctx, tx, blockHash, blockNumber)
}

func (e *ExecModule) getTD(_ context.Context, tx kv.Tx, blockHash common.Hash, blockNumber uint64) (*uint256.Int, error) {
	return rawdb.ReadTd(tx, blockHash, blockNumber)
}

func (e *ExecModule) getRawBody(ctx context.Context, tx kv.Tx, blockHash common.Hash, blockNumber uint64) (*types.RawBody, error) {
	if e.blockReader == nil {
		return rawdb.ReadRawBody(tx, blockHash, blockNumber)
	}
	return e.blockReader.BodyWithRawTransactions(ctx, tx, blockHash, blockNumber)
}

func (e *ExecModule) canonicalHash(ctx context.Context, tx kv.Tx, blockNumber uint64) (common.Hash, error) {
	var canonical common.Hash
	var err error
	if e.blockReader == nil {
		canonical, err = rawdb.ReadCanonicalHash(tx, blockNumber)
		if err != nil {
			return common.Hash{}, err
		}
	} else {
		var ok bool
		canonical, ok, err = e.blockReader.CanonicalHash(ctx, tx, blockNumber)
		if err != nil {
			return common.Hash{}, err
		}
		if !ok {
			return common.Hash{}, nil
		}
	}

	return canonical, nil
}

// suspendReadAhead prevents raw-database warmup from filling the shared state
// cache while an unwind's staged state is being read or published. It returns
// the context error rather than allowing the unwind to proceed unsuspended.
func (e *ExecModule) suspendReadAhead(ctx context.Context) (func(), error) {
	if e.readAheader == nil {
		return func() {}, nil
	}
	return e.readAheader.SuspendWarmup(ctx)
}

// unwindToCommonCanonical keeps read-ahead suspended after staging an unwind.
// Its caller must resume only after all reads of the staged state have ended.
func (e *ExecModule) unwindToCommonCanonical(sd *execctx.SharedDomains, tx kv.TemporalRwTx, header *types.Header, ensureReadAheadSuspended func() error) error {
	currentHeader := header
	for {
		isCanonical, err := e.isCanonicalHash(e.backgroundCtx, tx, currentHeader.Hash())
		if err != nil {
			return err
		}
		if isCanonical {
			break
		}
		parentBlockHash, parentBlockNum := currentHeader.ParentHash, currentHeader.Number.Uint64()-1
		currentHeader, err = e.getHeader(e.backgroundCtx, tx, parentBlockHash, parentBlockNum)
		if err != nil {
			return err
		}
		if currentHeader == nil {
			return makeErrMissingChainSegment(parentBlockHash)
		}
	}
	// Check if you can skip unwind by comparing the current header number with the progress of all stages.
	// If they are equal, then we are safely already at the common canonical and can skip unwind.
	unwindPoint := currentHeader.Number.Uint64()
	commonProgress, allEqual, err := stages.GetStageProgressIfAllEqual(tx,
		stages.Headers, stages.Senders, stages.Execution)
	if err != nil {
		return err
	}
	if allEqual && commonProgress == unwindPoint {
		return nil
	}

	if err := ensureReadAheadSuspended(); err != nil {
		return fmt.Errorf("suspend read-ahead: %w", err)
	}
	return e.pipelineExecutor.UnwindForValidation(sd, tx, unwindPoint)
}

const nextForkBanner = `
:'######:::'##::::::::::'###::::'##::::'##::'######::'########:'########:'########::'########:::::'###::::'##::::'##:
'##... ##:: ##:::::::::'## ##::: ###::'###:'##... ##:... ##..:: ##.....:: ##.... ##: ##.... ##:::'## ##::: ###::'###:
 ##:::..::: ##::::::::'##:. ##:: ####'####: ##:::..::::: ##:::: ##::::::: ##:::: ##: ##:::: ##::'##:. ##:: ####'####:
 ##::'####: ##:::::::'##:::. ##: ## ### ##:. ######::::: ##:::: ######::: ########:: ##:::: ##:'##:::. ##: ## ### ##:
 ##::: ##:: ##::::::: #########: ##. #: ##::..... ##:::: ##:::: ##...:::: ##.. ##::: ##:::: ##: #########: ##. #: ##:
 ##::: ##:: ##::::::: ##.... ##: ##:.:: ##:'##::: ##:::: ##:::: ##::::::: ##::. ##:: ##:::: ##: ##.... ##: ##:.:: ##:
. ######::: ########: ##:::: ##: ##:::: ##:. ######::::: ##:::: ########: ##:::. ##: ########:: ##:::: ##: ##:::: ##:
:......::::........::..:::::..::..:::::..:::......::::::..:::::........::..:::::..::........:::..:::::..::..:::::..::
=============================================== GLAMSTERDAM ACTIVATED ===============================================
`

func (e *ExecModule) ValidateChain(ctx context.Context, block *types.Block) (ValidationResult, error) {
	defer validateChainDuration.ObserveDuration(time.Now())
	if !e.semaphore.TryAcquire(1) {
		e.logger.Trace("ethereumExecutionModule.ValidateChain: ExecutionStatus_Busy")
		return ValidationResult{
			ValidationStatus: ExecutionStatusBusy,
		}, nil
	}
	defer e.semaphore.Release(1)
	return e.validateChain(ctx, block, false)
}

func (e *ExecModule) ValidateChainAndView(ctx context.Context, block *types.Block, wait time.Duration, fn BlockStateView) (ValidationResult, func() error, error) {
	blockHash := block.Hash()
	valid := ValidationResult{ValidationStatus: ExecutionStatusSuccess, LatestValidHash: blockHash}
	if committed, view, err := e.viewCommittedBlock(ctx, blockHash, block.NumberU64(), fn); err != nil || committed {
		return valid, view, err
	}
	acquireCtx, cancel := context.WithTimeout(ctx, wait)
	err := e.semaphore.Acquire(acquireCtx, 1)
	cancel()
	if err != nil {
		// A forkchoice update is answered before its commit, which can land while the module stays busy.
		if committed, view, err := e.viewCommittedBlock(ctx, blockHash, block.NumberU64(), fn); err != nil || committed {
			return valid, view, err
		}
		e.logger.Trace("ethereumExecutionModule.ValidateChainAndView: ExecutionStatus_Busy")
		return ValidationResult{ValidationStatus: ExecutionStatusBusy}, nil, nil
	}
	defer e.semaphore.Release(1)
	if held, view, err := e.viewRetainedTip(ctx, blockHash, fn); err != nil || held {
		return valid, view, err
	}
	if committed, view, err := e.viewCommittedBlock(ctx, blockHash, block.NumberU64(), fn); err != nil || committed {
		return valid, view, err
	}
	start := time.Now()
	result, err := e.validateChain(ctx, block, true)
	validateChainDuration.ObserveDuration(start)
	if err != nil || result.ValidationStatus != ExecutionStatusSuccess {
		return result, nil, err
	}
	_, view, err := e.viewRetainedTip(ctx, blockHash, fn)
	return result, view, err
}

// closeWithoutView closes a resource that no returned view owns.
func closeWithoutView(view *func() error, close func()) {
	if *view == nil {
		close()
	}
}

// validateChain with revalidate executes again a non-canonical block that passed validation before, so the fork
// validator holds its state.
func (e *ExecModule) validateChain(ctx context.Context, block *types.Block, revalidate bool) (ValidationResult, error) {
	e.stopMempoolWarmup()
	blockHash, blockNumber := block.Hash(), block.NumberU64()
	if e.readAheader != nil {
		defer e.readAheader.CancelWarmup()
	}
	e.hook.LastNewBlockSeen(blockNumber) // used by eth_syncing
	e.currentContext.ResetPendingUpdates()
	e.forkValidator.ClearWithUnwind()
	e.logger.Trace("[execmodule] validating chain", "number", blockNumber, "hash", blockHash)
	header, body := block.HeaderNoCopy(), block.Body()
	var (
		currentBlockNumber *uint64
		payloadExecuted    bool
		canonical          bool
		missingSegment     bool
		err                error
	)
	// readCurrentBlockNumber is the storage-aware form of
	// rawdb.ReadCurrentBlockNumber: HeadHeaderHash is a small MDBX
	// marker (never retired) but its hash→number lookup can miss in
	// MDBX when the head briefly points at a retired block (setHead
	// unwind, deep FCU). blockReader.HeaderNumber falls through to
	// files. Returns nil when no head is set yet.
	readCurrentBlockNumber := func(tx kv.Getter) (*uint64, error) {
		headHash := rawdb.ReadHeadHeaderHash(tx)
		if headHash == (common.Hash{}) {
			return nil, nil
		}
		return e.blockReader.HeaderNumber(ctx, tx, headHash)
	}

	// Read header/body from the block overlay on currentContext if available
	// (block data written by InsertBlocks hasn't been flushed to DB yet),
	// falling back to a plain DB read otherwise.
	alreadyExecuted := func(tx kv.Getter) (bool, error) {
		var err error
		canonical, err = e.blockReader.IsCanonical(ctx, tx, blockHash, blockNumber)
		if err != nil || !canonical {
			return false, err
		}
		if blockNumber > rawdb.ReadForkchoiceFinalizedNum(tx) {
			return false, nil
		}
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		return progress >= blockNumber, err
	}
	if e.currentContext != nil && e.currentContext.BlockOverlay() != nil {
		overlay := e.currentContext.BlockOverlay()
		roTx, err := e.db.BeginTemporalRo(ctx)
		if err != nil {
			return ValidationResult{}, err
		}
		defer roTx.Rollback()
		overlay.UpdateTxn(roTx)
		storedHeader, err := e.blockReader.Header(ctx, overlay, blockHash, blockNumber)
		if err != nil {
			return ValidationResult{}, err
		}
		if storedHeader == nil {
			return ValidationResult{ValidationStatus: ExecutionStatusMissingSegment}, nil
		}
		e.readAheader.AddHeaderAndBody(ctx, e.db, overlay, header, body)
		currentBlockNumber, err = readCurrentBlockNumber(overlay)
		if err != nil {
			return ValidationResult{}, err
		}
		payloadExecuted, err = alreadyExecuted(overlay)
		if err != nil {
			return ValidationResult{}, err
		}
	} else {
		if err := e.db.View(ctx, func(tx kv.Tx) error {
			storedHeader, err := e.blockReader.Header(ctx, tx, blockHash, blockNumber)
			if err != nil {
				return err
			}
			if storedHeader == nil {
				missingSegment = true
				return nil
			}
			e.readAheader.AddHeaderAndBody(ctx, e.db, tx, header, body)
			currentBlockNumber, err = readCurrentBlockNumber(tx)
			if err != nil {
				return err
			}
			payloadExecuted, err = alreadyExecuted(tx)
			return err
		}); err != nil {
			return ValidationResult{}, err
		}
		if missingSegment {
			return ValidationResult{ValidationStatus: ExecutionStatusMissingSegment}, nil
		}
	}

	// currentBlockNumber can be nil when HeadHeaderHash isn't set yet or
	// its hash→number index is transiently missing (observed during
	// setHead unwind's window between clearing the old head and setting
	// the new one — leg-M verify6 2026-08-17 nil-ptr crash). Treat that
	// as ExecutionStatusMissingSegment to bounce validation back to the
	// caller instead of crashing; the downloader retries on next FCU
	// after head is set.
	if currentBlockNumber == nil {
		return ValidationResult{
			LatestValidHash:  common.Hash{},
			ValidationStatus: ExecutionStatusMissingSegment,
		}, nil
	}

	if math.AbsoluteDifference(*currentBlockNumber, blockNumber) >= e.syncCfg.MaxReorgDepth {
		return ValidationResult{
			ValidationStatus: ExecutionStatusTooFarAway,
			LatestValidHash:  common.Hash{},
		}, nil
	}
	// Finality fixes canonical hashes even after their unwind history is pruned.
	if payloadExecuted || (!canonical && !revalidate && e.forkValidator.IsValidated(blockHash)) {
		return ValidationResult{
			ValidationStatus: ExecutionStatusSuccess,
			LatestValidHash:  blockHash,
		}, nil
	}
	// Use the overlay-as-rwTx pattern: the validation pipeline writes through
	// a fresh BlockOverlay on a new SharedDomains. This mirrors updateForkChoice
	// (forkchoice.go:239-251) and is required by the parallel exec path —
	// executeBlocks opens its own roTx in a separate goroutine and reads
	// recently-inserted block data via te.doms.BlockOverlay().NewReadView,
	// which shares the overlay's mem layer. A plain BeginTemporalRwNosync
	// would leave doms with no overlay and the parallel goroutine could not
	// see uncommitted block headers/bodies.
	roTx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return ValidationResult{}, err
	}
	defer roTx.Rollback()
	doms, err := execctx.NewSharedDomains(ctx, roTx, e.logger, execctx.WithLocalCacheUnwind())
	if err != nil {
		if doms != nil {
			doms.Close()
		}
		if errors.Is(err, commitmentdb.ErrBehindCommitment) {
			return ValidationResult{ValidationStatus: ExecutionStatusTooFarAway}, nil
		}
		return ValidationResult{}, err
	}
	// Do not defer doms.Close(): ValidatePayload takes ownership and either keeps
	// it as forkValidator.sharedDom for later phases to close or closes it itself,
	// so we Close explicitly only on the early-return error paths below.
	doms.SetInMemHistoryReads(inMemHistoryReads)
	if err := doms.InitBlockOverlay(roTx); err != nil {
		doms.Close()
		return ValidationResult{}, fmt.Errorf("ValidateChain: init block overlay: %w", err)
	}
	var tx kv.TemporalRwTx = doms.BlockOverlay()
	// Chain the validation SD to the canonical generation (e.currentContext) for
	// any payload with a parent, not just head-extending ones: head-extending
	// payloads read its not-yet-committed domain state instead of stale MDBX, and
	// fork payloads reach the canonical generation's pastChangesAccumulator (via
	// GetDiffset's parent chain) to build the unwind set — without the link the
	// unwind runs empty, leaving the BranchCache unmasked and corrupting the root.
	if e.currentContext != nil {
		doms.SetParent(e.currentContext)
	}
	// Flush block overlay data (headers, bodies, TDs from InsertBlocks) into
	// the validation overlay so unwindToCommonCanonical and ValidatePayload —
	// and the parallel exec goroutine via NewReadView — see this block data.
	// The InsertBlocks overlay on e.currentContext retains its data unchanged.
	// Do NOT UpdateTxn on e.currentContext.BlockOverlay() here — that would
	// reassign its backing db to our soon-to-be-rolled-back roTx and leave
	// e.currentContext in an inconsistent state for UpdateForkChoice.
	if e.currentContext != nil && e.currentContext.BlockOverlay() != nil {
		if err := e.currentContext.BlockOverlay().Flush(ctx, tx); err != nil {
			doms.Close()
			return ValidationResult{}, fmt.Errorf("ValidateChain: flush overlay to validation tx: %w", err)
		}
	}
	// Set state cache in SharedDomains for use during state reading
	doms.SetStateCache(e.stateCache)
	// Either unwind path may run, and both can run in one validation. Share one
	// lazy suspension so it spans every staged-state read without penalising the
	// common case where validation needs no unwind.
	var resumeReadAhead func()
	var suspendReadAheadErr error
	var suspendReadAheadOnce sync.Once
	ensureReadAheadSuspended := func() error {
		suspendReadAheadOnce.Do(func() {
			e.waitMempoolWarmup()
			resumeReadAhead, suspendReadAheadErr = e.suspendReadAhead(ctx)
		})
		return suspendReadAheadErr
	}
	defer func() {
		if resumeReadAhead != nil {
			resumeReadAhead()
		}
	}()

	if err := e.unwindToCommonCanonical(doms, tx, header, ensureReadAheadSuspended); err != nil {
		doms.Close()
		if errors.Is(err, stagedsync.ErrTooDeepUnwind) {
			e.logger.Warn("ethereumExecutionModule.ValidateChain: cannot unwind to the fork point, block not validated", "hash", blockHash, "number", blockNumber, "err", err)
			return ValidationResult{ValidationStatus: ExecutionStatusMissingSegment}, nil
		}
		return ValidationResult{}, err
	}
	status, lvh, validationError, criticalError := e.forkValidator.ValidatePayload(ctx, doms, tx, header, body, revalidate, ensureReadAheadSuspended, e.logger)
	if criticalError != nil {
		return ValidationResult{}, criticalError
	}

	// Validation writes and cache unwind remain local until adoption.
	validationStatus := ExecutionStatusSuccess
	if status == engine_types.AcceptedStatus {
		validationStatus = ExecutionStatusMissingSegment
	}
	isInvalidChain := status == engine_types.InvalidStatus || status == engine_types.InvalidBlockHashStatus || validationError != nil
	if isInvalidChain {
		// Open a write transaction only for a segment we need to purge. Even an empty
		// MDBX commit can delay reuse of freed pages while read transactions are open.
		if lvh != (common.Hash{}) && lvh != blockHash {
			if err := e.purgeBlockData(ctx, roTx, func(tx kv.RwTx) error {
				return e.purgeBadChain(ctx, tx, lvh, blockHash, blockNumber)
			}); err != nil {
				return ValidationResult{}, err
			}
		}
		e.logger.Warn("ethereumExecutionModule.ValidateChain: chain is invalid", "hash", blockHash)
		validationStatus = ExecutionStatusBadBlock
	}
	if !e.nextForkActivated && validationStatus == ExecutionStatusSuccess && e.config.IsAmsterdam(header.Time) {
		e.nextForkActivated = true
		e.logger.Info(nextForkBanner)
	}
	result := ValidationResult{
		ValidationStatus: validationStatus,
		LatestValidHash:  lvh,
	}
	if validationError != nil {
		result.ValidationError = validationError.Error()
	}
	return result, nil
}

// viewRetainedTip views blockHash when it is the tip of the fork the fork validator retains, and must run under the
// module semaphore. A tip on any other parent than the committed head gets its parent state by unwinding, in memory,
// the tip's changeset from the fork's state.
func (e *ExecModule) viewRetainedTip(ctx context.Context, blockHash common.Hash, fn BlockStateView) (held bool, view func() error, err error) {
	head, number, sd := e.forkValidator.ExtendingFork()
	if sd == nil || head != blockHash {
		return false, nil, nil
	}
	tx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return false, nil, err
	}
	defer closeWithoutView(&view, tx.Rollback)
	blockTx := sd.BlockOverlayTemporalTx(tx)
	if blockTx == nil {
		return false, nil, nil
	}
	header, err := e.blockReader.Header(ctx, blockTx, blockHash, number)
	if err != nil || header == nil {
		return false, nil, err
	}
	executedTo, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return false, nil, err
	}
	if number == executedTo+1 {
		committedParent, err := rawdb.ReadCanonicalHash(tx, executedTo)
		if err != nil {
			return false, nil, err
		}
		if committedParent == header.ParentHash {
			return e.viewTipOverCommittedHead(ctx, tx, sd, blockTx, blockHash, number, fn)
		}
	}
	tip := sd.GetChangesetByHash(number, blockHash)
	if tip == nil {
		return false, nil, nil
	}
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	for d := range tip.Diffs {
		diffs[d] = tip.Diffs[d].GetDiffSet()
	}
	tipFrom, err := e.blockReader.TxnumReader().Min(ctx, blockTx, number)
	if err != nil {
		return false, nil, err
	}
	parentSD, err := execctx.NewSharedDomains(ctx, tx, e.logger, execctx.WithoutSharedBranchCache(), execctx.WithLocalCacheUnwind())
	if parentSD != nil {
		defer parentSD.Close()
	}
	if err != nil {
		return false, nil, err
	}
	// The parent state reads the fork validator's state, which the module drops once it is released.
	parentSD.SetParent(sd)
	parentSD.Unwind(tipFrom, &diffs)
	return true, nil, fn(blockTx, parentSD.AsSnapshotGetter(tx))
}

// viewTipOverCommittedHead views a tip whose parent is the committed head. The view copies the block overlay and the
// values the block writes, so it reads none of the fork validator's state and runs after the module is released. A
// returned view owns tx.
func (e *ExecModule) viewTipOverCommittedHead(ctx context.Context, tx kv.TemporalTx, sd *execctx.SharedDomains, blockTx kv.TemporalTx, blockHash common.Hash, number uint64, fn BlockStateView) (bool, func() error, error) {
	changes := sd.GetChangesetByHash(number, blockHash)
	if changes == nil {
		return true, nil, fn(blockTx, tx)
	}
	lastTxNum, err := e.blockReader.TxnumReader().Max(ctx, blockTx, number)
	if err != nil {
		return false, nil, err
	}
	written, err := newBlockEndState(sd, changes, lastTxNum+1)
	if err != nil {
		return false, nil, err
	}
	overlay, err := membatchwithdb.NewMemoryBatch(tx)
	if err != nil {
		return false, nil, err
	}
	if err := sd.BlockOverlay().Flush(ctx, overlay); err != nil {
		overlay.Close()
		return false, nil, err
	}
	overlay.DomainReader = written
	return true, func() error {
		defer tx.Rollback()
		defer overlay.Close()
		return fn(overlay.NewTemporalReadView(tx), tx)
	}, nil
}

// blockEndState holds the values a block leaves in the keys it writes. A read before the block end falls through to
// the database, which holds the parent state.
type blockEndState struct {
	end    uint64
	values [kv.DomainLen]map[string][]byte
}

func newBlockEndState(sd *execctx.SharedDomains, changes *changeset.StateChangeSet, end uint64) (*blockEndState, error) {
	s := &blockEndState{end: end}
	for d := range changes.Diffs {
		diffs := changes.Diffs[d].GetDiffSet()
		s.values[d] = make(map[string][]byte, len(diffs))
		for _, diff := range diffs {
			k := diff.Key[:len(diff.Key)-8]
			v, ok, err := sd.GetAsOf(kv.Domain(d), []byte(k), end)
			if errors.Is(err, kv.ErrInMemHistoryDisabled) {
				v, _, ok = sd.GetLatestFromMemory(kv.Domain(d), []byte(k))
			} else if err != nil {
				return nil, err
			}
			if ok {
				s.values[d][k] = bytes.Clone(v)
			}
		}
	}
	return s, nil
}

func (s *blockEndState) GetAsOf(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if ts < s.end {
		return nil, false, nil
	}
	v, ok := s.values[name][string(k)]
	return v, ok, nil
}

func (s *blockEndState) HistorySeek(kv.Domain, []byte, uint64) ([]byte, bool, error) {
	return nil, false, nil
}

// viewCommittedBlock reports whether blockHash is committed. It returns a view only when the changesets of the blocks from
// blockHash to the committed head are still kept for reorgs, and reads the parent state by unwinding them in memory.
// It reads one database snapshot, so it needs no module semaphore.
func (e *ExecModule) viewCommittedBlock(ctx context.Context, blockHash common.Hash, number uint64, fn BlockStateView) (committed bool, view func() error, err error) {
	tx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return false, nil, err
	}
	defer closeWithoutView(&view, tx.Rollback)
	executedTo, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return false, nil, err
	}
	if number == 0 || number > executedTo {
		return false, nil, nil
	}
	if canonical, err := e.blockReader.IsCanonical(ctx, tx, blockHash, number); err != nil || !canonical {
		return false, nil, err
	}
	var unwind *[kv.DomainLen][]kv.DomainEntryDiff
	for n := executedTo; n >= number; n-- {
		hash, err := rawdb.ReadCanonicalHash(tx, n)
		if err != nil {
			return false, nil, err
		}
		diffs, ok, err := changeset.ReadDiffSet(tx, n, hash)
		if err != nil || !ok {
			return true, nil, err
		}
		if unwind == nil {
			unwind = &diffs
			continue
		}
		for d := range diffs {
			unwind[d] = changeset.MergeDiffSets(unwind[d], diffs[d])
		}
	}
	unwindFrom, err := e.blockReader.TxnumReader().Min(ctx, tx, number)
	if err != nil {
		return false, nil, err
	}
	sd, err := execctx.NewSharedDomains(ctx, tx, e.logger, execctx.WithoutSharedBranchCache(), execctx.WithLocalCacheUnwind())
	if sd != nil {
		defer closeWithoutView(&view, sd.Close)
	}
	if err != nil {
		return false, nil, err
	}
	sd.Unwind(unwindFrom, unwind)
	return true, func() error {
		defer tx.Rollback()
		defer sd.Close()
		return fn(tx, sd.AsSnapshotGetter(tx))
	}, nil
}

const maxPendingBadBlockPurges = 128

func (e *ExecModule) ScheduleBadBlockPurge(hash common.Hash, number uint64) {
	q := &e.badBlockPurges
	q.mu.Lock()
	defer q.mu.Unlock()
	ctx := e.backgroundCtx
	if _, pending := q.pending[hash]; pending || ctx.Err() != nil {
		return
	}
	if len(q.pending) == maxPendingBadBlockPurges {
		e.logger.Debug("Bad block purge queue full", "hash", hash, "number", number)
		return
	}
	if q.pool == nil {
		q.pool = workerpool.New(1)
		q.pending = make(map[common.Hash]struct{})
	}
	q.pending[hash] = struct{}{}
	q.pool.Submit(func() {
		if err := e.semaphore.Acquire(ctx, 1); err == nil {
			defer e.semaphore.Release(1)
			if err := e.purgeBadBlock(ctx, hash, number); err != nil && ctx.Err() == nil {
				e.logger.Warn("Failed to purge bad block", "hash", hash, "number", number, "err", err)
			}
		}
		// Forget the hash before the next insertion can acquire the semaphore and store it again.
		q.mu.Lock()
		delete(q.pending, hash)
		q.mu.Unlock()
	})
}

// Check for the header under the execution semaphore. An insertion can hold it
// before the header is visible to readers.
func (e *ExecModule) purgeBadBlock(ctx context.Context, hash common.Hash, number uint64) error {
	header, err := e.GetHeader(ctx, &hash, &number)
	if err != nil || header == nil {
		return err
	}
	return e.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		// Catch-up can commit a canonical hash before execution reaches the block.
		// Keep its data while the canonical index still points to it.
		canonical, err := e.canonicalHash(ctx, tx, number)
		if err != nil || canonical == hash {
			return err
		}
		if err := e.forkValidator.discardForkContainingBlock(hash); err != nil {
			return err
		}
		return e.purgeNoncanonicalBlocks(ctx, tx, number, []common.Hash{hash})
	})
}

func (e *ExecModule) purgeRejectedBranch(ctx context.Context, headNumber uint64, hashes []common.Hash, canonicalHead bool) error {
	// Later forkchoice requests can use the cached rejection and never reach cleanup again.
	// Allow one retry across all storage operations.
	retried := false
	retryOnce := func(cleanup func() error) error {
		err := cleanup()
		if err != nil && !retried && ctx.Err() == nil {
			retried = true
			return cleanup()
		}
		return err
	}
	return retryOnce(func() error {
		// The parent walk stops at the first canonical block. Only the requested head
		// can be canonical here. Keep its data unless recovery moved the index back.
		if canonicalHead {
			checkpoint, err := e.pipelineExecutor.discardRejectedCanonicalTail(ctx, headNumber, hashes[0])
			if err != nil || checkpoint == nil {
				return err
			}
			e.forkValidator.NotifyCurrentHeight(checkpoint.number)
			canonicalHead = false
		}
		// The overlay needs the same pre-purge view even if the disk deletion already committed.
		return e.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			return retryOnce(func() error { return e.purgeNoncanonicalBlocks(ctx, tx, headNumber, hashes) })
		})
	})
}

// Callers must establish that every hash is noncanonical. The list starts at headNumber
// and follows successive parents. Both stores use the list because a child can be in the
// insertion overlay while its parent is on disk. Each store stops if it reaches its recorded head.
func (e *ExecModule) purgeNoncanonicalBlocks(ctx context.Context, baseTx kv.TemporalTx, headNumber uint64, hashes []common.Hash) error {
	return e.purgeBlockData(ctx, baseTx, func(store kv.RwTx) error {
		head := rawdb.ReadHeadBlockHash(store)
		for i, hash := range hashes {
			if hash == head {
				break
			}
			if err := rawdb.DeleteBadBlock(store, hash, headNumber-uint64(i)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Callers hold the execution semaphore to keep the insertion overlay in place through both purges.
func (e *ExecModule) purgeBlockData(ctx context.Context, baseTx kv.TemporalTx, purge func(kv.RwTx) error) error {
	// Commit the disk purge before changing the insertion overlay so a failed disk write can be retried.
	if err := e.db.UpdateNosync(ctx, purge); err != nil {
		return err
	}
	if e.currentContext != nil && e.currentContext.BlockOverlay() != nil {
		// The overlay may rely on disk for parent headers and the transaction ID range in each body.
		// Use the pre-purge snapshot for those reads, then restore the overlay's backing transaction
		// before the caller closes baseTx.
		overlay := e.currentContext.BlockOverlay()
		originalTx := overlay.UnderlyingTx()
		defer overlay.UpdateTxn(originalTx)
		overlay.UpdateTxn(baseTx)
		return purge(overlay)
	}
	return nil
}

func (e *ExecModule) purgeBadChain(ctx context.Context, tx kv.RwTx, latestValidHash, headHash common.Hash, currentNumber uint64) error {
	// Preserve the database head so forkchoice can reconnect to the canonical chain.
	dbHeadHash := rawdb.ReadHeadBlockHash(tx)
	currentHash := headHash
	for currentHash != latestValidHash && currentHash != dbHeadHash {
		currentHeader, err := e.getHeader(ctx, tx, currentHash, currentNumber)
		if err != nil || currentHeader == nil {
			return err
		}

		if err := rawdb.DeleteBadBlock(tx, currentHash, currentNumber); err != nil {
			return err
		}
		currentHash = currentHeader.ParentHash
		currentNumber--
	}
	return nil
}

// haltOnInitialSyncFailure reports whether a non-routine initial-sync failure
// must stop the process. Post-sync publication errors do not halt, and neither
// does a datadir the node repairs itself.
func haltOnInitialSyncFailure(err error) bool {
	return err != nil && !isRoutineInitialSyncStop(err) &&
		!isInitialSyncPublicationError(err) && !isSelfRepairingDatadir(err)
}

// isSelfRepairingDatadir reports a refusal the node lifts without an operator:
// the files are in the datadir and the index build makes them readable, so
// execution resumes on a later pass. Its sibling, a range in neither files nor
// DB, has no such pass and must halt.
func isSelfRepairingDatadir(err error) bool {
	return errors.Is(err, dbstate.ErrFilesUnreadable)
}

// gRPC client cancellation does not unwrap to context.Canceled, but errors.Is
// matches an equivalent status. Keep this target inside the all-causes check.
var grpcContextCanceled = status.FromContextError(context.Canceled).Err()

func isRoutineInitialSyncStop(err error) bool {
	return commonerrors.IsOnly(err, context.Canceled, common.ErrStopped, grpcContextCanceled)
}

func isInitialSyncPublicationError(err error) bool {
	var publicationErr *initialSyncPublicationError
	return errors.As(err, &publicationErr)
}

// FrozenBlocksQuiescent reports whether a frozen-block pass has completed and
// none is running. A pass holds the module semaphore for its whole duration,
// so a consensus layer inserting during one is starved; it should wait on this
// before each attempt to drive the chain, not once per process.
func (e *ExecModule) FrozenBlocksQuiescent() bool {
	return e.frozenBlocks.quiescent()
}

// processFrozenBlocks binds the state cache after the startup sync: its commit
// advances the state version without publishing to the cache.
func (e *ExecModule) processFrozenBlocks(ctx context.Context, hook *stageloop.Hook) error {
	err := e.pipelineExecutor.ProcessFrozenBlocks(ctx, hook, e.onlySnapDownloadOnStart)
	if e.stateCache != nil {
		initErr := execctx.InitStateCacheVersion(ctx, e.db, e.stateCache)
		if initErr != nil && !commonerrors.IsOnlyCanceled(initErr) {
			e.logger.Warn("[exec] state cache serves RPC only after the first executed block", "err", initErr)
		}
	}
	return err
}

func (e *ExecModule) Start(ctx context.Context, hook *stageloop.Hook) {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		if !commonerrors.IsOnlyCanceled(err) {
			e.logger.Error("Could not start execution service", "err", err)
		}
		return
	}
	defer e.semaphore.Release(1)

	e.frozenBlocks.begin()
	defer e.frozenBlocks.end()

	if err := e.processFrozenBlocks(ctx, hook); err != nil {
		if !isRoutineInitialSyncStop(err) {
			if isInitialSyncPublicationError(err) {
				e.logger.Error("Could not publish initial sync updates", "err", err)
			} else {
				e.logger.Error("Could not start execution service", "err", err)
			}
		}
		if haltOnInitialSyncFailure(err) {
			e.logger.Error("Initial sync failed — halting process")
			go func() {
				if stopErr := e.stopNode(); stopErr != nil {
					e.logger.Error("Could not stop node on initial sync failure", "err", stopErr)
				}
			}()
			return
		}
	}
	// Notify the fork validator of the current execution height after startup sync.
	if err := e.db.View(ctx, func(tx kv.Tx) error {
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		e.forkValidator.NotifyCurrentHeight(progress)
		return nil
	}); err != nil && !commonerrors.IsOnlyCanceled(err) {
		e.logger.Warn("Could not notify fork validator of current height", "err", err)
	}
}

// IsAdminUnwindInProgress reports whether a setHeadModeB call is
// currently mid-flight inside Provider.Unwind. EngineServer queries
// this in HandleNewPayload + forkchoiceUpdated to return SyncingStatus
// to the CL — that's what halts forward execution so mode B's
// waitForQuiescence can succeed. Cleared by setHeadModeB after
// tx.Commit (success) or on every early return (failure).
func (e *ExecModule) IsAdminUnwindInProgress() bool {
	return e.adminUnwindInProgress.Load()
}

// SetEventBus wires the storage-flow event bus into ExecModule so
// SetHead can publish flow.UnwindCompleted after a successful unwind.
// Called from backend.go during component construction, after the bus
// is built. Passing nil is a no-op (harness/test paths that don't run
// the bus). See docs/plans/20260609-mode-b-cl-rewind-gap.md.
func (e *ExecModule) SetEventBus(bus eventBus) {
	e.eventBus = bus
}

// SetSetHeadMaxDepthBlocks installs the WS-window cap. Called from
// backend.go during component wiring once the active beacon config is
// known (max-depth = MinEpochsForBlockRequests * SlotsPerEpoch). Zero
// disables the check (harness/test paths). See
// docs/plans/20260609-mode-b-cl-rewind-gap.md.
func (e *ExecModule) SetSetHeadMaxDepthBlocks(blocks uint64) {
	e.setHeadMaxDepthBlocks = blocks
}

// SetSetHeadMaxModeBGapBlocks installs the iter-1 stopgap cap on
// Mode-B unwind depth past the snapshot tip. Until the architectural
// fix from docs/plans/20260614-deep-mode-b-gap-bridging.md lands,
// targets past frozenBlocks deeper than this many blocks would
// silently wedge post-FCU; the cap converts that to an actionable
// refusal. Set by backend.go during component wiring. Zero =
// disabled (test/harness paths that don't run Caplin).
func (e *ExecModule) SetSetHeadMaxModeBGapBlocks(blocks uint64) {
	e.setHeadMaxModeBGapBlocks = blocks
}

// SetBlockRetire installs the cancellation lever SetHead uses to
// abort an in-flight BlockRetire whose range crosses the unwind
// target. Called from backend.go during component wiring with the
// production *BlockRetire; harness paths leave it nil and SetHead
// skips the coordination. Passing nil clears any previously-set
// handle (used by tests that swap the harness in and out).
func (e *ExecModule) SetBlockRetire(retire retireCanceller) {
	e.blockRetire = retire
}

func (e *ExecModule) Ready(ctx context.Context) (bool, error) {
	// setup a timeout for the context to avoid waiting indefinitely
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	if err := <-e.blockReader.Ready(ctxWithTimeout); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			e.logger.Trace("ethereumExecutionModule.Ready: context deadline exceeded")
			return false, nil
		}
		return false, err
	}

	if !e.semaphore.TryAcquire(1) {
		e.logger.Trace("ethereumExecutionModule.Ready: ExecutionStatus_Busy")
		return false, nil
	}
	defer e.semaphore.Release(1)
	return true, nil
}

func (e *ExecModule) AddSendersRecovery(blockHash common.Hash, recovery *exec.SendersRecovery) {
	e.readAheader.AddSendersRecovery(blockHash, recovery)
}

func (e *ExecModule) SenderCache() *types.SenderCache { return e.readAheader.SenderCache() }

func (e *ExecModule) HasBlock(ctx context.Context, blockHash *common.Hash, _ *uint64) (bool, error) {
	if blockHash == nil {
		return false, errors.New("block hash is nil, HasBlock supports lookup by hash only")
	}
	tx, err := e.db.BeginRo(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	num, _ := e.blockReader.HeaderNumber(ctx, tx, *blockHash)
	if num == nil {
		return false, nil
	}
	if *num <= e.blockReader.FrozenBlocks() {
		return true, nil
	}
	// Past the frozen tip a stale header can linger in chaindata after a
	// debug_setHead / mode-B unwind even though its hash is no longer the
	// canonical hash at this height. Without this check, CL callers treat
	// the stale hash as present, take the walker's early-exit, and skip
	// the re-fetch the recovery needs.
	canonical, err := e.canonicalHash(ctx, tx, *num)
	if err != nil {
		return false, err
	}
	if canonical != *blockHash {
		return false, nil
	}
	dbKey := dbutils.HeaderKey(*num, *blockHash)
	has, err := tx.Has(kv.Headers, dbKey)
	if err != nil {
		return false, err
	}
	if !has {
		return false, nil
	}
	has, err = tx.Has(kv.BlockBody, dbKey)
	if err != nil {
		return false, err
	}
	return has, nil
}
