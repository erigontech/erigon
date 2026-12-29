package stagedsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"runtime/pprof"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/receipts"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/chaos_monkey"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/shards"
)

/*
ExecV3 - parallel execution. Has many layers of abstractions - each layer does accumulate
state changes (updates) and can "atomically commit all changes to underlying layer of abstraction"

Layers from top to bottom:
- TransactionState - used to exec txs. It does store inside all updates of given txn.
Can understand if txn failed or OutOfGas - then revert all changes.
Each parallel-worker have own TransactionState.
TransactionState hands its changes to lower-abstraction-level by method `ts.FinalizedWrites()`

- versionedWriteCollector - txs which executed by parallel workers can conflict with each-other.
This writer collects updates as a flat VersionedWrites slice and sends them to conflict-resolution.
Until conflict-resolution succeeds - none of execution updates must pass to lower-abstraction-level.
Object TxTask it's just set of small buffers (readset + writeset) for each transaction.
Write to TxTask happens by code like `txTask.ReadLists = rw.stateReader.ReadSet()`.

- TxTask - objects coming from parallel-workers to conflict-resolution goroutine (ApplyLoop and method ReadsValid).
Flush of data to lower-level-of-abstraction is done by method `agg.ApplyState` (method agg.ApplyHistory exists
only for performance - to reduce time of RwLock on state, but by meaning `ApplyState+ApplyHistory` it's 1 method to
flush changes from TxTask to lower-level-of-abstraction).

- ParallelExecutionState - it's all updates which are stored in RAM - all parallel workers can see this updates.
Execution of txs always done on Valid version of state (no partial-updates of state).
Flush of updates to lower-level-of-abstractions done by method `ParallelExecutionState.Flush`.
On this level-of-abstraction also exists ReaderV3.
TransactionState does call ReaderV3, and ReaderV3 call ParallelExecutionState(in-mem-cache) or DB (RoTx).
WAL - also on this level-of-abstraction - agg.ApplyHistory does write updates from TxTask to WAL.
WAL it's like ParallelExecutionState just without reading api (can only write there). WAL flush to disk periodically (doesn't need much RAM).

- RoTx - see everything what committed to DB. Commit is done by rwLoop goroutine.
rwloop does:
  - stop all Workers
  - call ParallelExecutionState.Flush()
  - commit
  - open new RoTx
  - set new RoTx to all Workers
  - start WorkerContext start workers

When rwLoop has nothing to do - it does Prune, or flush of WAL to RwTx (agg.rotate+agg.Flush)
*/

type parallelExecutor struct {
	txExecutor
	// verdict and exhausted carry the apply loop's typed outcome as data, out of a
	// run whose executor stayed healthy. At most one is set, and neither is set when
	// exec() returns an operational error: operational outranks verdict outranks
	// exhaustion, so the stage boundary classifies on these fields, never by
	// errors.Is over a joined error.
	verdict     *blockVerdict
	exhausted   *ErrLoopExhausted
	execWorkers []*exec.WorkerContext
	stopWorkers func()
	// prevBlocks lists the finished-but-not-yet-committed blocks' versionMaps. A
	// worker executing block M reads blocks < M from this list in front of its raw
	// sd read, so it sees earlier blocks' writes that apply has not yet committed
	// to the shared domain. Dropped from the tail on commit; nil when the gate is off.
	prevBlocks *state.PrevBlockList
	// cancelExecLoop publishes the stop cause on execLoopCtx. Normal stops finish
	// work up to the coalesce block; failures can abort speculative work in progress.
	cancelExecLoop context.CancelCauseFunc
	// cancelWorkers stops the OCC worker pool via workersCtx (child of execLoopCtx):
	// the explicit ordered halt the exec loop calls once it has produced up to the
	// coalesce block.
	cancelWorkers context.CancelFunc
	pool          *taskPool
	runWG         sync.WaitGroup
	workersCtx    context.Context
	// results carries finished tasks from dispatchRunSelfLoop to the exec loop.
	results        chan *exec.TxResult
	workerCount    int
	blockExecutors map[uint64]*blockExecutor
	// io owns the per-block IO-component lifecycle (read-sets recycled at apply,
	// write-sets + versionMap at commit), durable across the per-block
	// blockExecutor, which is dropped at exec-done before commitment runs.
	io *ioCoordinator
	// consumers is the fan-out registry (apply loop + commitment calculator), set
	// before execLoop starts. The exec loop closes it on exit to drain the consumers.
	consumers   *resultStream
	maxBlockNum uint64 // set before execLoop; exec loop exits when reached
	accumulator *shards.Accumulator
	// reruns counts self-loop re-executions by cause (indexed by the rerun* consts).
	reruns [rerunCauses]atomic.Int64
	// changesetWindowStart is the first block of the batch that must capture a
	// changeset; blocks below it run without one.
	changesetWindowStart uint64
	// currentChangeSet is the block's changeset while it is being built: the exec
	// loop creates it and saves it by hash, then the apply fold binds it transiently
	// by hash under changesetMu and the committer's flush writes into its commitment
	// diff directly. Deliberately NOT installed as a
	// persistent live accumulator — the apply loop is the sole sd.mem writer, so a
	// global install would only race the fold's own transient bind.
	currentChangeSet *changeset.StateChangeSet
	// currentChangeSetBlock is the block currentChangeSet belongs to (0 == none).
	currentChangeSetBlock uint64
	// currentChangeSetHash is the hash currentChangeSet was last saved under.
	currentChangeSetHash common.Hash
}

// drainToClose empties both channels until their producers close them.
// mustDeliver ignores ctx, so after a non-clean exit the exec loop and the
// calculator stay blocked on full channels and pe.wait() hangs without it.
func drainToClose(applyResults <-chan applyResult, rootResults <-chan commitmentResult) {
	var wg sync.WaitGroup
	wg.Go(func() {
		for range applyResults {
		}
	})
	if rootResults != nil {
		wg.Go(func() {
			for range rootResults {
			}
		})
	}
	wg.Wait()
}

// stopKind classifies why the executor was asked to stop. The apply loop's close
// path maps it to the result of the batch.
type stopKind uint8

const (
	stopReachedMax  stopKind = iota // all requested work applied — clean batch end
	stopMoreWork                    // size/exhausted cut before maxBlock — resume next cycle
	stopBadBlock                    // wrong trie root — fail the implicated block and unwind
	stopOperational                 // infrastructure failure — abort without a block verdict
)

func (k stopKind) String() string {
	switch k {
	case stopReachedMax:
		return "reached-max"
	case stopMoreWork:
		return "more-work"
	case stopBadBlock:
		return "bad-block"
	case stopOperational:
		return "operational"
	default:
		return fmt.Sprintf("stopKind(%d)", uint8(k))
	}
}

// stopCause is the cancel cause published on the shared executor context. It
// carries the block the batch coalesces to (M) and the kind so every goroutine
// reads the same signal: exec produces state up to M then stops; the calculator
// caps fold-ahead at M and keeps computing to M on its own uncancelled context;
// the apply loop derives the commit boundary. A stopBadBlock cause aborts immediately.
type stopCause struct {
	block uint64
	kind  stopKind
	err   error
}

func (s *stopCause) Error() string {
	if s.err != nil {
		return fmt.Sprintf("parallel executor stop (kind=%s block=%d): %v", s.kind, s.block, s.err)
	}
	return fmt.Sprintf("parallel executor stop (kind=%s block=%d)", s.kind, s.block)
}

// stopCauseOf returns the stopCause published on ctx, if any.
func stopCauseOf(ctx context.Context) (*stopCause, bool) {
	if s, ok := errors.AsType[*stopCause](context.Cause(ctx)); ok {
		return s, true
	}
	return nil, false
}

// cancelOperational aborts the exec loop with an infrastructure-failure cause: a
// transient read/roTx error or a worker panic, not a block-validity verdict. It
// must not surface as ErrInvalidBlock (that would unwind a valid block).
func (pe *parallelExecutor) cancelOperational(blockNum uint64, err error) {
	pe.cancelExecLoop(&stopCause{block: blockNum, kind: stopOperational, err: err})
}

// ensureChangesetAccumulator makes pe.currentChangeSet point at a fresh,
// block-specific StateChangeSet, to be saved by hash and bound transiently by
// the apply fold and the committer. Idempotent; a no-op outside the changeset
// window. A zero blockHash defers the save to the first caller that knows it.
// Exec-loop only.
func (pe *parallelExecutor) ensureChangesetAccumulator(blockNum uint64, blockHash common.Hash) {
	if blockNum < pe.changesetWindowStart || blockNum == 0 || blockNum > pe.maxBlockNum {
		return
	}
	if pe.currentChangeSet == nil || pe.currentChangeSetBlock != blockNum {
		// A stale changeset for a different block was already saved by hash, so
		// overwriting it here loses nothing.
		pe.currentChangeSet = &changeset.StateChangeSet{}
		pe.currentChangeSetBlock = blockNum
		pe.currentChangeSetHash = common.Hash{}
	}
	// Save at block start, not only at its end: the calculator's mid-block
	// step-boundary checkpoint looks the changeset up by hash, and an unsaved one
	// drops those commitment writes from the unwind diff, leaving commitment ahead
	// of the state after a reorg.
	if blockHash != (common.Hash{}) && blockHash != pe.currentChangeSetHash {
		pe.currentChangeSetHash = blockHash
		pe.domains().SavePastChangesetAccumulator(blockHash, blockNum, pe.currentChangeSet)
	}
}

// clearChangesetAccumulator detaches the current changeset accumulator after
// its block's changeset has been saved. Exec-loop only.
func (pe *parallelExecutor) clearChangesetAccumulator() {
	pe.currentChangeSet = nil
	pe.currentChangeSetBlock = 0
	pe.currentChangeSetHash = common.Hash{}
}

// bindBlockChangesetForFold binds block N's saved changeset (by hash) so the
// apply fold's DomainPuts record account/storage/code diffs into it — letting
// unwind revert state, not just commitment. The bind is transient and
// self-restoring under changesetMu; nothing installs a persistent global.
// Returns a restore closure; a no-op if the block has no saved changeset.
func (pe *parallelExecutor) bindBlockChangesetForFold(blockNum uint64, blockHash common.Hash) (restore func()) {
	pe.domains().LockChangesetAccumulator()
	defer pe.domains().UnlockChangesetAccumulator()
	cs := pe.domains().GetChangesetByHash(blockNum, blockHash)
	if cs == nil {
		return func() {}
	}
	unswap := pe.domains().SwapChangesetAccumulatorLocked(cs)
	return func() {
		pe.domains().LockChangesetAccumulator()
		unswap()
		pe.domains().UnlockChangesetAccumulator()
	}
}

// foldTx applies one published tx's versionMap view and indexes to sd.mem.
// Finalize logs share the final virtual task's txNum. That task has already
// handled the receipt cache, so finalize indexes logs without changing it.
func (pe *parallelExecutor) foldTx(ctx context.Context, rwTx kv.TemporalTx, r *txResult) error {
	restoreCS := pe.bindBlockChangesetForFold(r.blockNum, r.blockHash)
	defer restoreCS()
	if err := pe.rs.ApplyStateWrites(ctx, rwTx, r.blockNum, r.txNum, r.writes); err != nil {
		return fmt.Errorf("fold state block=%d txNum=%d: %w", r.blockNum, r.txNum, err)
	}
	if err := pe.rs.ApplyTxIndexes(rwTx, r.txNum, r.receipt, r.cumulativeBlobGasUsed, r.logs, r.traceFroms, r.traceTos, r.isFinalize); err != nil {
		return fmt.Errorf("fold index block=%d txNum=%d: %w", r.blockNum, r.txNum, err)
	}
	return nil
}

func (pe *parallelExecutor) exec(ctx context.Context,
	startBlockNum uint64, offsetFromBlockBeginning uint64, maxBlockNum uint64, blockLimit uint64,
	initialTxNum uint64, inputTxNum uint64, initialCycle bool, rwTx kv.TemporalRwTx,
	stepsInDb float64, accumulator *shards.Accumulator, readAhead chan uint64, logEvery *time.Ticker,
) (*types.Header, kv.TemporalRwTx, error) {
	var (
		outHeader *types.Header
		outTx     kv.TemporalRwTx
		outErr    error
	)
	pprof.Do(ctx, pprof.Labels("phase", "pe-exec"), func(lctx context.Context) {
		outHeader, outTx, outErr = pe.execImpl(lctx, startBlockNum, offsetFromBlockBeginning,
			maxBlockNum, blockLimit, initialTxNum, inputTxNum, initialCycle, rwTx, stepsInDb, accumulator, readAhead, logEvery)
	})
	return outHeader, outTx, outErr
}

func (pe *parallelExecutor) execImpl(ctx context.Context,
	startBlockNum uint64, offsetFromBlockBeginning uint64, maxBlockNum uint64, blockLimit uint64,
	initialTxNum uint64, inputTxNum uint64, initialCycle bool, rwTx kv.TemporalRwTx,
	stepsInDb float64, accumulator *shards.Accumulator, readAhead chan uint64, logEvery *time.Ticker,
) (*types.Header, kv.TemporalRwTx, error) {
	// Deterministic bug-injection faults for this batch (chaos_monkey.WithFaults on the
	// run context). Read once here; every injection site additionally gates on
	// enableChaosMonkey, and incarnation-scoped faults fire only at the last valid
	// incarnation (the seal path) so induced failures are deterministic and traceable.
	pe.chaosFaults = chaos_monkey.FaultsFromContext(ctx)

	// Do NOT set pe.applyTx to the stageloop's rwTx — the rwTx is thread-bound
	// and cannot be shared with the execLoop goroutine, which opens its own roTx.

	// applyResults feeds the apply goroutine; commitResults feeds the commitment
	// calculator. Both are fed by the fan-out in the execLoop's blockExecutor.
	// Room for a whole 150M-gas block of transfers, so the exec loop does not stall
	// on a consumer that folds each tx as it is published.
	applyResults := make(chan applyResult, 16_384)
	commitResults := make(chan applyResult, 16_384)
	// Exec-only (DISCARD_COMMITMENT): nil the commit stream so no commitment work
	// runs — fan-out and batch-commit trigger no-op on a nil channel, and the
	// calculator exits immediately and closes rootResults.
	if pe.cfg.discardCommitment {
		commitResults = nil
	}
	// Only wire the BAL fold-ahead pipeline when BAL-driven commitment is on; a nil
	// channel leaves the per-block send and calculator select arm inert.
	var blockRequests chan *blockRequest
	if dbg.BALDrivenCommitment {
		blockRequests = make(chan *blockRequest, 2_048)
	}

	// rootResults receives per-block commitment roots from the calculator.
	rootResults := make(chan commitmentResult, 64)

	if blockLimit > 0 && min(startBlockNum+blockLimit, maxBlockNum) > startBlockNum+16 || maxBlockNum > startBlockNum+16 {
		lastBlock := maxBlockNum
		if blockLimit > 0 {
			lastBlock = min(startBlockNum+blockLimit-1, maxBlockNum)
		}
		log.Info(fmt.Sprintf("[%s] parallel starting", pe.logPrefix),
			"from", startBlockNum, "to", maxBlockNum, "limit", lastBlock, "initialTxNum", initialTxNum,
			"initialBlockTxOffset", offsetFromBlockBeginning, "initialCycle", initialCycle,
			"isForkValidation", pe.isForkValidation, "isApplyingBlocks", pe.isApplyingBlocks)
	}

	// restoreTxNum must run before pe.run() so doms.SetTxNum() completes before any
	// goroutine reads txNum. With an injected block source (ephemeral replay) the
	// caller owns range resolution, so the passed-in inputTxNum is used as-is.
	restoredTxNum := inputTxNum
	if pe.blockSrc == nil {
		var err error
		restoredTxNum, _, _, _, err = restoreTxNum(ctx, &pe.cfg, rwTx, inputTxNum, maxBlockNum)
		if err != nil {
			return nil, rwTx, err
		}
	}

	// Set accumulator before pe.run() so execLoop sees it without a race.
	pe.accumulator = accumulator

	// prevBlocks must exist before pe.run(): workers read it from their own goroutines.
	pe.prevBlocks = state.NewPrevBlockList()

	// Register the fan-out consumers and maxBlockNum BEFORE run() starts the execLoop
	// goroutine: execLoop's exit path (closeApplyChannels) reads pe.consumers, so
	// setting them after run() races that goroutine (same reason pe.prevBlocks is set
	// above). Registration order is publish order; close walks it in reverse (commit
	// before apply). blockRequests is not registered — it is closed by its sole sender
	// (the executeBlocks dispatch goroutine), not by execLoop.
	pe.consumers = newResultStream()
	pe.consumers.register("applyResults", applyResults)
	pe.consumers.register("commitResults", commitResults)
	pe.maxBlockNum = maxBlockNum

	executorContext, executorCancel, err := pe.run(ctx)
	defer executorCancel(nil)

	if err != nil {
		return nil, rwTx, err
	}

	pe.resetWorkers(pe.rs)

	// Disable inline TouchKey — the commitment calculator accumulates touches
	// via its own Updates buffer.
	pe.rs.Domains().SetDisableInlineTouchKey(true)
	defer pe.rs.Domains().SetDisableInlineTouchKey(false)
	// Restore the caller's InMemHistoryReads on exit; forcing it false breaks
	// post-exec callers (forkchoice GetAsOf, RPC reads) that need in-mem history.
	prevInMemHistoryReads := pe.rs.Domains().InMemHistoryReads()
	pe.rs.Domains().SetInMemHistoryReads(true)
	defer pe.rs.Domains().SetInMemHistoryReads(prevInMemHistoryReads)

	// The calculator installs its own asOfStateReader on the shared commitment
	// context; restore the prior reader on exit so it doesn't leak GetAsOf reads
	// into later foreground commitment reads.
	sdCtx := pe.rs.Domains().GetCommitmentContext()
	prevStateReader := sdCtx.StateReader()
	defer sdCtx.SetStateReader(prevStateReader)

	// Configure changeset capture and seed the initial accumulator BEFORE the exec
	// loop / executeBlocks goroutines start touching sd.mem. The exec loop owns all
	// subsequent accumulator transitions so apply-loop and exec-loop sd.mem writes
	// never race on SharedDomains.mem.
	pe.changesetWindowStart = changesetWindowStart(pe.cfg.syncCfg.AlwaysGenerateChangesets,
		pe.cfg.syncCfg.MaxReorgDepth, pe.cfg.blockReader.FrozenBlocks(), startBlockNum, maxBlockNum)
	pe.ensureChangesetAccumulator(startBlockNum, common.Hash{})

	// Start the commitment calculator. Blocks from the changeset window onward must
	// compute per-block — otherwise batch-mode dedupes branch updates across the
	// batch and flushes them all into one block's changeset, which fails on
	// subsequent reorgs. The calculator only publishes results; the apply loop is the
	// sole cancellation authority.
	forcePerBlockCompute := pe.cfg.syncCfg.KeepExecutionProofs
	// ctx runs the calculator's roTx/compute/publish; executorContext carries the
	// stopCause. Separating them lets a clean-stop cancel signal the calculator
	// without aborting an in-flight commitment.
	commitDomainReader := state.NewLayeredDomainReader(pe.rs.Domains(), nil, pe.prevBlocks)
	// committedTransactions=0: handleCommitResult already stored the absolute
	// lastCommittedTxNum, so the commit log must not re-add a delta.
	logCommit := func(p commitment.CommitProgress) { pe.LogCommitments(0, stepsInDb, p) }
	calculator, err := newCommitmentCalculator(ctx, executorContext, pe.rs.Domains(), pe.cfg.db, pe.cfg.chainConfig, pe.logPrefix, pe.logger, forcePerBlockCompute, pe.changesetWindowStart, commitResults, blockRequests, rootResults, commitDomainReader, logCommit)
	if err != nil {
		return nil, nil, err
	}
	calculator.io = pe.io
	calculator.Start(ctx)
	// Registered before calculator.Stop so LIFO runs it AFTER the committer
	// goroutine has joined: only then is it safe to reclaim the write side of
	// blocks that never got a committed(N) signal (e.g. the operational-abort
	// path, which discards commitmentResults).
	defer pe.io.forgetAll()
	defer calculator.Stop()

	if err := pe.executeBlocks(executorContext, startBlockNum, maxBlockNum, blockLimit, initialTxNum, restoredTxNum, readAhead, initialCycle, pe.consumers, blockRequests); err != nil {
		return nil, rwTx, err
	}

	var lastExecutedLog time.Time
	var lastBlockResult blockResult
	var lastHeader *types.Header
	var uncommittedBlocks int64
	var uncommittedTransactions uint64
	var uncommittedGas int64
	var hasLoggedExecution bool

	execErr := func() (err error) {
		defer func() {
			rec := recover()
			switch {
			case rec != nil:
				pe.logger.Warn("["+pe.logPrefix+"] rw panic", "rec", rec, "stack", dbg.Stack())
				// Surface the panic as the loop's error; otherwise execImpl returns
				// nil with sd.mem partly folded and the caller mistakes an internal
				// invariant failure for success.
				if err == nil {
					err = fmt.Errorf("apply loop panic: %v", rec)
				}
			case err != nil && !(errors.Is(err, context.Canceled) || errors.Is(err, &ErrLoopExhausted{})):
				pe.logger.Warn("["+pe.logPrefix+"] rw exit", "err", err, "stack", dbg.Stack())
			default:
				pe.logger.Debug("[" + pe.logPrefix + "] rw exit")
			}
			if rec != nil || err != nil {
				pe.cancelExecLoop(&stopCause{kind: stopOperational, err: err})
				drainToClose(applyResults, rootResults)
			}
		}()

		if pe.enableChaosMonkey && pe.chaosFaults.ApplyLoopPanic != nil {
			panic(pe.chaosFaults.ApplyLoopPanic)
		}

		// appliedBlocks tracks blockNums that completed full apply-loop processing
		// (including post-block validation). Compared at exit against txResultBlocks
		// to catch "channel closed cleanly but a block was silently missed" — its
		// blockResult never arrived, so the validator never fired and an invalid
		// block could become canonical.
		appliedBlocks := make(map[uint64]struct{})

		// txResultBlocks tracks every blockNum that had at least one tx-result reach
		// the apply loop. A block here but not in appliedBlocks is a silent failure.
		txResultBlocks := make(map[uint64]struct{})

		// rootResultsClosed records whether rootResults has closed. The select-arm is
		// disabled by setting the local rootResults to nil; the drain-after-close path
		// must then skip its `for cr := range rootResults` (which would hang on nil).
		rootResultsClosed := false

		// fail tracks the earliest block-validity failure across the exec
		// (blockResult.Err) and commit (ErrWrongTrieRoot) streams. Exec verdicts take
		// precedence over trie-root mismatches on the same block. With fold-ahead a
		// commit wrong-root can arrive before the block's exec verdict, so it is
		// recorded and surfaced only after applyResults closes.
		var fail failCandidate
		// finalized flips once the reported failure is decided. Remaining results are
		// then drained without re-validation so a post-cancel block can't mask it.
		finalized := false

		// blockUpdateCount/blockApplyCount count individual VersionedWrite entries;
		// used only for an internal consistency check (blockUpdateCount==ApplyCount)
		// and trace output.
		blockUpdateCount := 0
		blockApplyCount := 0
		// Collect per-tx writes to notify the accumulator AFTER StartChange (which
		// arrives with the blockResult, after all txResults).
		var pendingAccumulatorWrites []state.WriteSetView
		// balBuilder holds the current block's access list up to its last published tx.
		var balBuilder *state.BlockAccessListBuilder
		// foldErr is the first per-tx fold error of the current block, surfaced at
		// its blockResult.
		var foldErr error

		// handleCommitResult classifies a commitment result with NO unwind
		// side-effects: a wrong-root is routed through the fail/finalized machinery
		// so the reported failure and its block hash are chosen after exec has had
		// its say. The actual unwind happens at finalization.
		handleCommitResult := func(cr commitmentResult) error {
			if cr.err != nil {
				// Non-wrong-root calculator errors (lazy-load / ComputeCommitment)
				// must not be treated as a wrong-root — that would mark a valid block
				// bad and unwind valid state. Fail fast, preserving the original error.
				if !errors.Is(cr.err, ErrWrongTrieRoot) {
					return fmt.Errorf("[%s] commitment: %w", pe.logPrefix, cr.err)
				}
				pe.logWrongTrieRoot(fmt.Sprintf("[%s] Wrong trie root of block %d: %x (%v)",
					pe.logPrefix, cr.blockNum, cr.rootHash, cr.err))
				return fmt.Errorf("%w, block=%d", ErrWrongTrieRoot, cr.blockNum)
			}
			pe.txExecutor.lastCommittedBlockNum.Store(cr.blockNum)
			pe.txExecutor.lastCommittedTxNum.Store(cr.txNum)
			// The write side is reclaimed by the committer itself once it finishes
			// folding a block (committer.go), not here: a compute-ahead cr arrives
			// mid-stream, before the committer's last read of that block's writes.
			return nil
		}

		// deliberateCancel is the light context-cancel; teardown stays with execImpl's
		// deferred executorCancel so only the main goroutine drives cleanup.
		deliberateCancel := func() {
			pe.cancelExecLoop(&stopCause{block: fail.block, kind: stopBadBlock, err: fail.err})
		}
		// processCommit records a commit failure into `fail`. A wrong-root is deferred
		// so the block's own exec verdict can supersede it — except when exec has
		// already applied the block (an incremental, not fold-ahead, wrong-root): then
		// finalize and cancel eagerly rather than keep building on known-wrong state.
		processCommit := func(cr commitmentResult) {
			err := handleCommitResult(cr)
			if err == nil {
				return
			}
			fail.consider(cr.blockNum, cr.blockHash, false, err)
			if !errors.Is(err, ErrWrongTrieRoot) {
				// Infra fault: do NOT bare-return — that kills the apply loop while the
				// exec loop may be blocked on a mustDeliver send, wedging shutdown.
				// Record + cancel + keep draining; fail.err surfaces at channel close.
				finalized = true
				deliberateCancel()
				return
			}
			if _, applied := appliedBlocks[cr.blockNum]; applied {
				finalized = true
				deliberateCancel()
			}
		}

		// Apply loop: exits ONLY when applyResults is closed by the exec loop. Do NOT
		// add ctx.Done / executorContext.Done cases — the exec loop owns shutdown
		// sequencing, and exiting early leaves sd.mem inconsistent with the commitment
		// boundary.
		for {
			select {
			case applyResult, ok := <-applyResults:
				if !ok {
					// Exec loop closed the channel — batch complete. Drain calculator
					// results, then exit. Skip the drain if rootResults already closed
					// (ranging a nil channel hangs forever).
					if !rootResultsClosed {
						for cr := range rootResults {
							processCommit(cr)
						}
					}
					if lastBlockResult.BlockNum > 0 {
						pe.txExecutor.lastCommittedBlockNum.Store(lastBlockResult.BlockNum)
						pe.txExecutor.lastCommittedTxNum.Store(lastBlockResult.lastTxNum)
					}
					// Stopping after a failure can leave later blocks without a final
					// result. Report the earliest recorded failure before checking for
					// missing results. For a trie root mismatch, keep the block's hash
					// so the stage can identify the rejected block if it schedules an unwind.
					opStop, _ := stopCauseOf(executorContext)
					if fail.set {
						// A generic commit wrong-root can be a symptom of a concurrent
						// operational abort (incomplete state manufactures a wrong root):
						// surface the operational error instead so a valid block is not
						// marked bad. An authoritative exec verdict is returned regardless.
						if deferVerdictToOperational(fail.exec, opStop) {
							return opStop.err
						}
						// A definitive invalid-block verdict travels as typed data; a
						// commit-side infrastructure error (not an ErrInvalidBlock) is
						// operational and surfaces as the error return, no bad block.
						if errors.Is(fail.err, rules.ErrInvalidBlock) {
							pe.verdict = &blockVerdict{blockNum: fail.block, blockHash: fail.blockHash, err: fail.err}
							return nil
						}
						return fail.err
					}
					// An operational abort is an infrastructure failure, not a block
					// verdict: return it raw (retryable, no unwind) before the missing-block
					// guard, since it legitimately leaves later blocks unexecuted.
					if opStop != nil && opStop.kind == stopOperational {
						return opStop.err
					}
					// External cancellation can interrupt a block, so return its cause
					// before checking completeness. A normal batch stop still requires
					// a final result for every block that produced transaction results.
					if _, isStop := stopCauseOf(executorContext); !isStop && executorContext.Err() != nil {
						return context.Cause(executorContext)
					}
					if missing := applyLoopMissingBlocks(txResultBlocks, appliedBlocks); len(missing) > 0 {
						// Blocks produced tx-results but the loop exited before their final
						// result: an incomplete run, not a block verdict. Return it raw
						// (retryable, no unwind, not ErrInvalidBlock) so forkchoice re-executes;
						// a genuinely invalid block surfaces its real verdict on the re-run.
						return fmt.Errorf("apply loop exited (lastBlockResult=%d maxBlockNum=%d) but %d block(s) had tx-results without a blockResult: %v",
							lastBlockResult.BlockNum, pe.maxBlockNum, len(missing), missing)
					}
					// The stop kind rides in the shared context's cause: stopReachedMax
					// is a clean batch end (nil), stopMoreWork a partial batch to resume
					// (ErrLoopExhausted). stopBadBlock is handled by the fail branch above.
					if sc, ok := stopCauseOf(executorContext); ok {
						switch sc.kind {
						case stopReachedMax:
							return nil
						case stopMoreWork:
							pe.exhausted = &ErrLoopExhausted{From: startBlockNum, To: lastBlockResult.BlockNum, Reason: "block batch is full"}
							return nil
						}
					}
					// Without a stop cause, the range is complete if the loop applied
					// the last block or the range was already applied before it started.
					if applyLoopCloseIsClean(lastBlockResult.BlockNum, pe.maxBlockNum, len(txResultBlocks)) {
						return nil
					}
					pe.exhausted = &ErrLoopExhausted{From: startBlockNum, To: lastBlockResult.BlockNum, Reason: "block batch is full"}
					return nil
				}
				switch applyResult := applyResult.(type) {
				case *txResult:
					txResultBlocks[applyResult.blockNum] = struct{}{}
					uncommittedGas += applyResult.blockGasUsed
					uncommittedTransactions++
					writeCount := applyResult.writes.Count()
					if dbg.TraceApply && dbg.TraceBlock(applyResult.blockNum) {
						pe.rs.SetTrace(true)
						fmt.Println(applyResult.blockNum, "apply", applyResult.txNum, writeCount)
					}
					blockUpdateCount += writeCount
					// The apply loop is the sole sd.mem writer. Folding mid-block is safe:
					// every cell a published tx wrote is in the versionMap, so later txs
					// resolve it there and never read it from sd.mem.
					if !finalized && foldErr == nil {
						foldErr = pe.foldTx(ctx, rwTx, applyResult)
					}
					if applyResult.txIO != nil {
						if balBuilder == nil {
							balBuilder = state.NewBlockAccessListBuilder()
						}
						for balBuilder.Next()+1 < applyResult.balSealed {
							i := balBuilder.Next()
							balBuilder.Add(i, applyResult.txIO.ReadSet(i), state.WriteView(applyResult.txIO, i))
						}
					}
					if pe.accumulator != nil {
						pendingAccumulatorWrites = append(pendingAccumulatorWrites, applyResult.writes)
					}
					blockApplyCount += writeCount
					pe.rs.SetTrace(false)
				case *blockResult:
					built := balBuilder
					balBuilder = nil
					// A seed violation (execution diverged from a listed BAL value on a path the
					// computed-BAL hash cannot see) is an authoritative exec verdict for this block.
					// bal.Process below reports it too; surfacing it here before the finalized skip
					// covers the case where an earlier block's failure already finalized the loop,
					// so bal.Process would be skipped and the specific divergence lost.
					if svErr := bal.SeedViolationError(applyResult.TxIO, applyResult.BlockNum, applyResult.BlockHash, pe.logger); svErr != nil {
						fail.consider(applyResult.BlockNum, applyResult.BlockHash, true, svErr)
						appliedBlocks[applyResult.BlockNum] = struct{}{}
						finalized = true
						deliberateCancel()
						continue
					}
					if finalized {
						appliedBlocks[applyResult.BlockNum] = struct{}{}
						continue
					}
					// Keep draining so a commitment failure in an earlier block can
					// take precedence.
					if applyResult.Err != nil {
						appliedBlocks[applyResult.BlockNum] = struct{}{}
						pendingAccumulatorWrites = pendingAccumulatorWrites[:0]
						finalized = true
						// An infrastructure failure aborts the batch retryably without a
						// block verdict; a validity verdict goes through fail so it wins its
						// block over a concurrent commit wrong-root.
						if applyResult.Operational {
							pe.cancelOperational(applyResult.BlockNum, applyResult.Err)
						} else {
							fail.consider(applyResult.BlockNum, applyResult.BlockHash, true, applyResult.Err)
							deliberateCancel()
						}
						continue
					}
					// Keep draining after either an operational failure or an invalid-block
					// verdict. Exiting the apply loop early can block producers during shutdown.
					failInfra := func(err error) {
						appliedBlocks[applyResult.BlockNum] = struct{}{}
						fail.consider(applyResult.BlockNum, applyResult.BlockHash, true, err)
						finalized = true
						deliberateCancel()
					}
					if foldErr != nil {
						failInfra(foldErr)
						foldErr = nil
						continue
					}
					// This block's writes are now in the shared domain: drop it from the
					// tail of the prev-block list so later blocks read it from the domain.
					// The tail must be exactly the block just committed; a mismatch is a
					// push/remove desync that would drop the wrong overlay.
					if tb, ok := pe.prevBlocks.TailBlockNum(); ok && tb != applyResult.BlockNum {
						panic(fmt.Sprintf("prevBlocks tail block %d != committed block %d", tb, applyResult.BlockNum))
					}
					pe.prevBlocks.RemoveTail()
					var blockValidatorWaiter *blockValidator
					if applyResult.BlockNum > 0 && !applyResult.isPartial { // Disable check for genesis. Maybe need somehow improve it in future - to satisfy TestExecutionSpec
						checkBloom := !pe.cfg.vmConfig.StatelessExec && !pe.cfg.vmConfig.NoReceipts
						checkReceipts := checkBloom && pe.cfg.chainConfig.IsByzantium(applyResult.BlockNum)

						header, txs := applyResult.Header, applyResult.Txs
						if header == nil {
							b, _, err := pe.cfg.blockReader.BlockWithSenders(ctx, rwTx, applyResult.BlockHash, applyResult.BlockNum)
							if err != nil {
								failInfra(fmt.Errorf("can't retrieve block %d: for post validation: %w", applyResult.BlockNum, err))
								continue
							}
							if b == nil {
								failInfra(fmt.Errorf("nil block %d (hash %x)", applyResult.BlockNum, applyResult.BlockHash))
								continue
							}
							header, txs = b.HeaderNoCopy(), b.Transactions()
						}

						lastHeader = header

						if lastHeader.Number.Uint64() != applyResult.BlockNum {
							failInfra(fmt.Errorf("block numbers don't match expected: %d: got: %d for hash %x", applyResult.BlockNum, lastHeader.Number.Uint64(), applyResult.BlockHash))
							continue
						}

						if blockUpdateCount != applyResult.ApplyCount {
							failInfra(fmt.Errorf("block %d: applyCount mismatch: got: %d expected %d", applyResult.BlockNum, blockUpdateCount, applyResult.ApplyCount))
							continue
						}

						// Spawn per-block validation concurrently; joined via Wait() below
						// after the other per-result work has run alongside it.
						blockValidatorWaiter = newBlockValidator(pe.cfg.engine, applyResult.BlockGasUsed, applyResult.BlobGasUsed, checkReceipts, checkBloom, applyResult.Receipts,
							lastHeader, txs, pe.cfg.chainConfig, pe.logger)
					}

					isAmsterdam := pe.cfg.chainConfig.IsAmsterdam(applyResult.BlockTime)
					var computedBAL types.BlockAccessList
					var balErr error
					balDone := make(chan struct{})
					h, txIO, blockBAL := lastHeader, applyResult.TxIO, applyResult.BAL
					go func() {
						defer close(balDone)
						computedBAL, balErr = bal.Process(blockBAL, h, built, txIO, isAmsterdam, pe.cfg.chainConfig.IsBogota(applyResult.BlockTime), pe.cfg.dirs.DataDir, pe.logger)
					}()

					// StartChange + NotifyAccumulator both run in the apply goroutine to
					// keep accumulator access single-threaded. StartChange must precede
					// NotifyAccumulator: it initialises the latestChange entry the notify
					// writes into.
					if pe.accumulator != nil && applyResult.Header != nil {
						rawTxs, marshalErr := types.MarshalTransactionsBinary(applyResult.Txs)
						if marshalErr != nil {
							<-balDone
							failInfra(fmt.Errorf("marshal transactions for accumulator, block %d: %w", applyResult.BlockNum, marshalErr))
							continue
						}
						pe.accumulator.StartChange(applyResult.Header, rawTxs, false)
						notifyErr := pe.rs.NotifyAccumulator(pe.accumulator, rwTx, pendingAccumulatorWrites)
						pendingAccumulatorWrites = pendingAccumulatorWrites[:0]
						if notifyErr != nil {
							<-balDone
							failInfra(fmt.Errorf("notify accumulator, block %d: %w", applyResult.BlockNum, notifyErr))
							continue
						}
					}

					if applyResult.BlockNum > 0 && applyResult.receiptsComplete && applyResult.Header != nil &&
						pe.cfg.notifications != nil && pe.cfg.notifications.RecentReceipts != nil &&
						(!initialCycle || pe.cfg.notifications.Events.HasReceiptOrLogSubscribers()) {
						pe.cfg.notifications.RecentReceipts.Add(applyResult.Receipts, applyResult.Txs, applyResult.Header)
					}

					if applyResult.BlockNum > lastBlockResult.BlockNum {
						uncommittedBlocks++
						pe.doms.SetTxNum(applyResult.lastTxNum)
						lastBlockResult = *applyResult
						pe.doms.HandOffBuffered()
					}

					blockUpdateCount = 0
					blockApplyCount = 0

					<-balDone
					// Join the per-block validator spawned above; its verdict wins over
					// a bal.Process error.
					if err := blockValidatorWaiter.Wait(); err != nil {
						failInfra(fmt.Errorf("%w, block=%d, %w", rules.ErrInvalidBlock, applyResult.BlockNum, err))
						continue
					}

					if balErr != nil {
						failInfra(balErr)
						continue
					}
					if tracer := pe.cfg.vmConfig.Tracer; tracer != nil && tracer.OnBlockAccessList != nil {
						// Amsterdam already built and validated the BAL; otherwise build it
						// from the execution so the tracer can observe it on any fork.
						balForHook := computedBAL
						if balForHook == nil {
							balForHook = bal.Create(applyResult.BlockNum, built, txIO, pe.cfg.dirs.DataDir, pe.logger)
						}
						tracer.OnBlockAccessList(applyResult.BlockNum, balForHook)
					}

					appliedBlocks[applyResult.BlockNum] = struct{}{}

					// The BAL goroutine has joined and parent-state is copied: the block's
					// read-set components are done and can return to the pool for reuse.
					// Write-sets + versionMap wait for committed(N) — commitment is a later
					// consumer.
					pe.io.applied(applyResult.BlockNum)

					// A commit wrong-root deferred for this (or an earlier) block: exec
					// has now applied it cleanly, so the divergence is real. Finalize on
					// that earliest block and stop dispatching further work.
					if fail.set && !fail.exec && applyResult.BlockNum >= fail.block {
						finalized = true
						deliberateCancel()
					}

					if dbg.StopAfterBlock > 0 && applyResult.BlockNum == dbg.StopAfterBlock {
						pe.logger.Warn(fmt.Sprintf("[%s] STOP_AFTER_BLOCK reached, exiting without commit (debug mode)", pe.logPrefix), "block", applyResult.BlockNum)
						// Intentional os.Exit (debug only): returning would run deferred
						// commit/flush and overwrite the state we want to capture unchanged.
						os.Exit(0)
					}
				}

			case cr, ok := <-rootResults:
				if !ok {
					// rootResults closed by the calculator on Stop. Do NOT return: the
					// apply loop must keep draining applyResults until the exec loop
					// closes it, else we race sendResult and drop the trailing
					// blockResult (invalid block becomes canonical, validator never
					// fired). Nil the arm so it doesn't busy-spin; rootResultsClosed
					// makes the close branch skip its drain (which would hang on nil).
					rootResults = nil
					rootResultsClosed = true
					continue
				}
				processCommit(cr)
			case <-logEvery.C:
				if time.Since(lastExecutedLog) > logInterval-(logInterval/90) {
					hasLoggedExecution = true
					lastExecutedLog = time.Now()
					pe.LogExecution()
					agg := pe.cfg.db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
					if agg.HasBackgroundFilesBuild() {
						pe.logger.Info(fmt.Sprintf("[%s] Background files build", pe.logPrefix), "progress", agg.BackgroundProgress())
					}
				}
			}
		}
	}()

	executorCancel(nil)

	if !hasLoggedExecution {
		pe.LogExecution()
	}

	// Wait for all goroutines to complete before reading shared state.
	if waitErr := pe.wait(); waitErr != nil {
		if execErr == nil {
			execErr = waitErr
		} else {
			execErr = errors.Join(execErr, waitErr)
		}
	}

	// Sender recovery can fail before the apply loop receives a block result.
	// In that case pe.wait() returns an error wrapping rules.ErrInvalidBlock
	// even when pe.verdict is nil.
	if execErr != nil {
		if !errors.Is(execErr, context.Canceled) {
			if lastHeader != nil {
				pe.logger.Warn(fmt.Sprintf("[%s] Execution failed", pe.logPrefix), "err", execErr, "block", lastHeader.Number.Uint64(), "hash", lastHeader.Hash())
			} else {
				pe.logger.Warn(fmt.Sprintf("[%s] Execution failed", pe.logPrefix), "err", execErr)
			}
			return nil, rwTx, execErr
		}
	}

	return lastHeader, rwTx, execErr
}

func (pe *parallelExecutor) LogExecution() {
	pe.progress.LogExecution(pe.rs.StateV3, pe)
	pe.doms.PrintCacheStats(execLogLvl(pe.isForkValidation, log.LvlDebug))
	if domainMetrics := pe.domains().LogMetrics(); len(domainMetrics) > 0 {
		pe.logger.Info(fmt.Sprintf("[%s] domain reads", pe.logPrefix), domainMetrics...)
	}
	for domain, domainMetrics := range pe.domains().DomainLogMetrics() {
		pe.logger.Debug(fmt.Sprintf("[%s] %s", pe.logPrefix, domain), domainMetrics...)
	}
}

func (pe *parallelExecutor) LogCommitments(committedTransactions uint64, stepsInDb float64, lastProgress commitment.CommitProgress) {
	pe.txExecutor.lastCommittedTxNum.Add(committedTransactions)
	pe.progress.LogCommitments(pe.rs.StateV3, pe, stepsInDb, lastProgress)
	if domainMetrics := pe.domains().LogMetrics(); len(domainMetrics) > 0 {
		pe.logger.Info(fmt.Sprintf("[%s] domain reads", pe.logPrefix), domainMetrics...)
	}
	for domain, domainMetrics := range pe.domains().DomainLogMetrics() {
		pe.logger.Debug(fmt.Sprintf("[%s] %s", pe.logPrefix, domain), domainMetrics...)
	}
}

// triggerBatchCommitment queues the final commitment request before the exec loop
// closes the result channels. The send must not be cancelled: dropping the request
// could leave commitment out of sync with sd.mem. The calculator drains its input
// channel before exiting, so the send can safely wait for buffer space.
func (pe *parallelExecutor) triggerBatchCommitment() {
	if pe.consumers == nil {
		return
	}
	pe.consumers.sendControl("commitResults", &commitComputeRequest{})
}

func (pe *parallelExecutor) LogComplete(stepsInDb float64) {
	pe.progress.LogComplete(pe.rs.StateV3, pe, stepsInDb)
	if domainMetrics := pe.domains().LogMetrics(); len(domainMetrics) > 0 {
		pe.logger.Info(fmt.Sprintf("[%s] domains", pe.logPrefix), domainMetrics...)
	}
	for domain, domainMetrics := range pe.domains().DomainLogMetrics() {
		pe.logger.Debug(fmt.Sprintf("[%s] %s", pe.logPrefix, domain), domainMetrics...)
	}
}

func (pe *parallelExecutor) resetWorkers(rs *state.StateV3Buffered) {
	pe.Lock()
	defer pe.Unlock()

	for _, worker := range pe.execWorkers {
		// parallel workers hold thier own tx don't pass in an externals tx
		_ = worker.ResetState(rs, nil, nil)
		worker.EnablePrevBlockReads(pe.prevBlocks)
	}
}

// prevBlockBase wraps a freshly-built committed-base reader with the prev-block
// layers for blockNum, so those reads also see prior blocks' not-yet-committed
// writes — matching the per-task worker reader. Without this, coinbase
// materialization reads a stale sd.mem base and writes a stale account into the
// current block's versionMap.
func (pe *parallelExecutor) prevBlockBase(raw state.StateReader, blockNum uint64) state.StateReader {
	return state.PrevBlockBase(raw, pe.prevBlocks, blockNum)
}

// errBlockRejectionSent signals that an invalid-block result was already sent to the apply loop,
// so the exec loop should exit without reporting a further error.
var errBlockRejectionSent = errors.New("block rejection sent to apply loop")

func (pe *parallelExecutor) execLoop(ctx context.Context) (err error) {
	pprof.SetGoroutineLabels(pprof.WithLabels(ctx, pprof.Labels("sub", "exec-loop")))
	// The exec loop owns shutdown sequencing: on exit it closes commitResults then
	// applyResults, draining the calculator and apply loop. It owns the workers'
	// inner context too — whatever exit path it takes, the workers must not outlive it.
	defer pe.cancelWorkers()
	defer pe.closeApplyChannels()
	defer func() {
		// Close the exec loop's own RO tx — prevents leak across batches.
		if pe.applyTx != nil {
			pe.applyTx.Rollback()
			pe.applyTx = nil
		}
	}()
	defer func() {
		rec := recover()
		switch {
		case rec != nil:
			pe.logger.Warn("["+pe.logPrefix+"] exec loop panic", "rec", rec, "stack", dbg.Stack())
			// Propagate the panic as the loop's error; otherwise execLoopGroup.Wait
			// returns nil and the apply-loop heuristics can mistake it for a resumable
			// partial batch and spin. A loop panic is an internal invariant failure,
			// not a consensus-invalid block, so surface it as a plain error.
			if err == nil {
				err = fmt.Errorf("exec loop panic: %v", rec)
			}
		case errors.Is(err, errBlockRejectionSent):
			err = nil
		case err != nil && !errors.Is(err, context.Canceled):
			pe.logger.Warn("["+pe.logPrefix+"] exec loop error", "err", err)
		default:
			pe.logger.Debug("[" + pe.logPrefix + "] exec loop exit")
		}
		// The errgroup receives this loop's error only after the deferred calls
		// close the result channels. Publish operational errors first so the
		// apply loop can report the original cause even if the interruption
		// leaves missing results or causes a trie root mismatch.
		if err != nil && !errors.Is(err, rules.ErrInvalidBlock) {
			pe.cancelOperational(0, err)
		}
	}()

	pe.RLock()
	applyTx := pe.applyTx
	pe.RUnlock()

	// sizeCutPending: on a size-limit cut, execute one more block so state catches
	// up to any block the fold computed ahead, then stop where state and commitment
	// agree.
	sizeCutPending := false

	// np-phase exec-loop attribution: wall spent waiting for the next in-order
	// result vs serial per-tx processing. Reset per completed block.
	var npWait, npProc time.Duration
	var npWaitStart, npProcStart time.Time

	if pe.enableChaosMonkey && pe.chaosFaults.ExecLoopPanic != nil {
		panic(pe.chaosFaults.ExecLoopPanic)
	}

	for {
		if applyTx, err = pe.refreshApplyTx(ctx, applyTx); err != nil {
			return err
		}

		// Bound the blocks pending in pe.blockExecutors: processRequest is
		// non-blocking, so without this execRequests drains instantly and the map
		// grows unbounded, holding all decoded TxTask objects in RAM. A nil pendingCh
		// skips that select case, applying backpressure to executeBlocks.
		const maxPendingBlocks = 32
		pe.RLock()
		pendingBlocks := len(pe.blockExecutors)
		pe.RUnlock()
		var pendingCh chan *execRequest
		if pendingBlocks < maxPendingBlocks {
			pendingCh = pe.execRequests
		}

		if logNpPhases {
			npWaitStart = time.Now()
		}
		var blockResult *blockResult
		select {
		case exec := <-pendingCh:
			if err := pe.processRequest(exec, applyTx); err != nil {
				return err
			}
			continue
		case <-ctx.Done():
			for {
				select {
				case txResult, ok := <-pe.results:
					if !ok {
						return pe.execLoopExitCheck(ctx, "ctx-done-drain: results closed")
					}
					br, e := pe.processSingleResult(ctx, applyTx, txResult)
					if e != nil {
						return e
					}
					if br != nil {
						pe.RLock()
						blockExecutor, exists := pe.blockExecutors[br.BlockNum]
						pe.RUnlock()
						if exists {
							pe.lastExecutedBlockNum.Store(int64(br.BlockNum))
							if err := blockExecutor.sendResult(ctx, br, false); err != nil {
								return err
							}
							if br.Err != nil {
								return nil
							}
							pe.Lock()
							delete(pe.blockExecutors, br.BlockNum)
							pe.Unlock()
							if err := pe.scheduleNextPending(); err != nil {
								return err
							}
						}
					}
				default:
					return pe.execLoopExitCheck(ctx, "ctx-done-drain: no more results")
				}
			}
		case txResult, ok := <-pe.results:
			if !ok {
				return pe.execLoopExitCheck(ctx, "main-select: results closed")
			}
			if logNpPhases {
				npWait += time.Since(npWaitStart)
				npProcStart = time.Now()
			}
			blockResult, err = pe.processSingleResult(ctx, applyTx, txResult)
		}
		if logNpPhases {
			npProc += time.Since(npProcStart)
		}

		if err != nil {
			return err
		}

		if blockResult != nil {
			pe.RLock()
			blockExecutor, ok := pe.blockExecutors[blockResult.BlockNum]
			pe.RUnlock()

			if ok {
				pe.lastExecutedBlockNum.Store(int64(blockResult.BlockNum))
				pe.execCount.Add(blockExecutor.cntExec.Load())
				pe.keptCount.Add(blockExecutor.cntKept.Load())
				pe.invalidCount.Add(int64(blockExecutor.cntValidationFail))
				pe.abortCount.Add(blockExecutor.cntAbort.Load())
				ioReads, ioWrites := blockExecutor.ioCounts()
				pe.readCount.Add(ioReads)
				pe.writeCount.Add(ioWrites)

				pe.recordBlockExecMetrics(blockExecutor)
				if logNpPhases {
					busy := time.Duration(blockExecutor.execCpuNanos.Load())
					wall := npWait + npProc
					var occ float64
					if wall > 0 && pe.workerCount > 0 {
						occ = float64(busy) / (float64(pe.workerCount) * float64(wall))
					}
					pe.logger.Info("[np-phase] execloop", "blk", blockResult.BlockNum,
						"wait", npWait, "process", npProc,
						"busy", busy, "workers", pe.workerCount, "occ", fmt.Sprintf("%.2f", occ),
						"tasks", len(blockExecutor.tasks), "exec", blockExecutor.cntExec.Load(),
						"spec", blockExecutor.cntSpecExec,
						"valFail", blockExecutor.cntValidationFail,
						"finReval", blockExecutor.cntFinalizeReval,
						"spineUsPerIter", fmt.Sprintf("%.1f", float64(npProc.Nanoseconds())/float64(max(1, blockExecutor.cntExec.Load()))/1e3))
					npWait, npProc = 0, 0
				}
				// Covers an empty block that created no accumulator via a tx-result; the
				// save must land before the blockResult, else the calculator races ahead,
				// looks up an unsaved CS and leaks branch deltas into the next block's CS.
				pe.ensureChangesetAccumulator(blockResult.BlockNum, blockResult.BlockHash)

				// Hand the block's IO components to the coordinator before the
				// blockResult crosses to the apply loop (which recycles reads at
				// apply), and before the blockExecutor is dropped below.
				pe.io.handOff(blockResult.BlockNum, blockExecutor.slots, blockExecutor.blockState.VersionMap)

				// Decide the stop BEFORE sending, so a terminal stop publishes the
				// stopCause before blockResult(M) crosses the channel: the calculator
				// then holds the coalesce block M before blockResult(M) opens the fold
				// gate for M+1, otherwise a fold could advance commitment past the state
				// exec stops at (orphan → wrong root on restart).
				terminal, startCatchup := false, false
				if blockResult.Err == nil {
					// AfterCommitment estimate in per-block mode (commitment already
					// computed); BeforeCommitment in batch mode.
					var sizeEst uint64
					if dbg.BatchCommitments {
						sizeEst = pe.rs.SizeEstimateBeforeCommitment()
					} else {
						sizeEst = pe.rs.SizeEstimateAfterCommitment()
					}
					batchLimit := pe.cfg.batchSize.Bytes()
					switch execLoopShouldExit(blockResult, sizeEst, batchLimit, pe.maxBlockNum, dbg.StopAfterBlock) {
					case execLoopExitMaxReached, execLoopExitExhausted, execLoopExitStopAfter:
						terminal = true
					case execLoopExitSizeLimit:
						// Catch-up only matters when a block may have been folded ahead;
						// with BAL-driven commitment off nothing folds, so cut at the budget.
						if dbg.BALDrivenCommitment && !sizeCutPending && blockResult.Exhausted == nil && blockResult.BlockNum < pe.maxBlockNum {
							startCatchup = true
						} else {
							terminal = true
						}
					}
					if terminal {
						kind := stopMoreWork
						if blockResult.BlockNum >= pe.maxBlockNum {
							kind = stopReachedMax
						}
						pe.cancelExecLoop(&stopCause{block: blockResult.BlockNum, kind: kind})
						if drop := pe.chaosFaults.DropLastBlockResult; pe.enableChaosMonkey && drop != nil && drop(blockResult.BlockNum) {
							return nil
						}
					}
				}

				// mustDeliver: a terminal stop may have just cancelled ctx, but
				// blockResult(M) must still reach the apply loop.
				if err := blockExecutor.sendResult(ctx, blockResult, terminal); err != nil {
					return err
				}
				pe.clearChangesetAccumulator()

				// Leave failure reporting and cancellation to the apply loop so it can
				// still select an earlier commitment failure while draining results.
				if blockResult.Err != nil {
					return nil
				}

				pe.Lock()
				delete(pe.blockExecutors, blockResult.BlockNum)
				pe.Unlock()

				if terminal {
					// The calculator drains commitResults on its own uncancelled ctx;
					// trigger the batch commitment, then deferred closeApplyChannels
					// closes commitResults → applyResults.
					pe.triggerBatchCommitment()
					return nil
				}
				if startCatchup {
					sizeCutPending = true
				}
				if err := pe.scheduleNextPending(); err != nil {
					return err
				}
			}

			// No need to wait for the apply loop before scheduling the next block: its
			// reads layer over the prev-block versionMap overlay until the apply loop
			// (the sole sd.mem writer) folds this block's state.
			pe.RLock()
			blockExecutor, ok = pe.blockExecutors[blockResult.BlockNum+1]
			pe.RUnlock()

			if ok {
				// Fast-path install of the next block's changeset accumulator, still in
				// the exec loop (single-writer); lazily installed on first apply otherwise.
				pe.ensureChangesetAccumulator(blockExecutor.blockNum, blockExecutor.blockHash)
				pe.onBlockStart(ctx, blockExecutor.blockNum, blockExecutor.blockHash)
				if err := pe.startBlock(blockExecutor); err != nil {
					return err
				}
			}
		}
	}
}

// refreshApplyTx rolls back a stale local tx handle and (re)opens pe.applyTx
// if it was released, returning the tx this loop iteration should read through.
func (pe *parallelExecutor) refreshApplyTx(ctx context.Context, applyTx kv.TemporalTx) (kv.TemporalTx, error) {
	pe.Lock()
	defer pe.Unlock()
	if applyTx != pe.applyTx && applyTx != nil {
		applyTx.Rollback()
	}
	if pe.applyTx == nil {
		tx, err := pe.cfg.db.BeginTemporalRo(ctx) //nolint
		if err != nil {
			return applyTx, err
		}
		pe.applyTx = tx
		applyTx = tx
	}
	return applyTx, nil
}

func (pe *parallelExecutor) processRequest(execRequest *execRequest, applyTx kv.TemporalTx) (err error) {
	prevAccountTx := map[common.Address]int{}
	var blockStart state.StateReader
	var scheduleable *blockExecutor
	var executor *blockExecutor

	bc := execRequest.blockContext
	txCount := len(bc.Txs)
	i := 0
	for txIndex := -1; txIndex <= txCount; txIndex++ {
		txNum := execRequest.firstTxNum + uint64(txIndex+1)
		// Catch-up: skip tasks already executed before the resume point.
		if txNum > 0 && txNum <= execRequest.initialTxNum {
			continue
		}
		t := bc.NewTask(txNum, txIndex)
		t.Index = i
		t.Trace = dbg.TraceTx(execRequest.blockNum, txIndex)

		blockNum := t.Version().BlockNum

		if executor == nil {
			var ok bool
			executor, ok = pe.blockExecutors[blockNum]

			if !ok {
				executor = newBlockExec(blockNum, execRequest.blockHash, execRequest.gasPool, execRequest.accessList, execRequest.consumers, execRequest.profile, execRequest.exhausted)
				// Activate the incarnation frontier (R12): a self-loop re-run raises its tx's
				// high-water incarnation so a reader skips the prior run's superseded cells.
				// Without this the frontier is inert and a superseded write is never hidden.
				executor.blockState.VersionMap.InitStamps(txCount)
				executor.balSidecar = execRequest.balSidecar
				// Set the coinbase once, before any worker runs, so self-loop workers
				// can read it during validation without racing the exec loop.
				if h := t.BlockHeader(); h != nil {
					executor.coinbase = accounts.InternAddress(h.Coinbase)
				}
			}
			// Bind the block's shared store into the config once, and warm the rules
			// cache single-threaded before workers race to read it.
			bc.BlockState = executor.blockState
			t.Rules()
		}

		executor.tasks = append(executor.tasks, t)
		if len(executor.tasks) == 1 {
			v := t.Version()
			executor.blockState.SetBaseTxNum(v.BlockStartTxNum())
		}
		executor.slots = append(executor.slots, taskSlot{})
		executor.execFailed = append(executor.execFailed, 0)

		executor.execTasks.pushPending(i)

		switch {
		case len(t.Dependencies()) > 0:
			for _, depTxIndex := range t.Dependencies() {
				// Dependencies() are versionMap TxIndexes; translate to task-index space.
				depTask := executor.taskIndexOf(depTxIndex)
				if depTask >= i {
					panic(fmt.Sprintf("[self-loop] block %d: task %d declares dependency on HIGHER task %d (dep TxIndex %d) — forward dependency",
						executor.blockNum, i, depTask, depTxIndex))
				}
				executor.execTasks.addDependency(depTask, i)
			}
			executor.execTasks.clearPending(i)
		case len(execRequest.accessList) != 0:
			// if we have an access list we can assume that all
			// writes are already in the shared memory map so
			// we can go ahead and schedule all tx jobs
			// optimistically without needing to worry about
			// clashes, this should signifigatly improve tx
			// concurrency
		default:
			sender, err := t.TxSender()
			if err != nil {
				return err
			}
			addresses := make([]common.Address, 0, 2)
			txTask := t
			chargedAtValidation := txTask.ChargesSenderAtValidation(0)
			if !sender.IsNil() && !chargedAtValidation {
				addresses = append(addresses, sender.Value())
			}
			if tx := t.Tx(); tx != nil && !tx.GetValue().IsZero() && tx.GetTo() != nil {
				to := *tx.GetTo()
				// Crediting only decides whether this tx waits for the recipient's previous tx, so a
				// recipient that no lower tx touched is scheduled alike either way and is not read.
				_, recipientTouched := prevAccountTx[to]
				checkCredit := chargedAtValidation && recipientTouched
				if checkCredit && blockStart == nil {
					blockStart = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), execRequest.blockNum)
				}
				switch {
				case checkCredit && protocol.RecipientCreditedAtValidation(sender, accounts.InternAddress(to),
					executor.coinbase, *tx.GetValue(), txTask.Hooks, txTask.Rules(), blockStart):
					// The recipient is credited at validation rather than read here, so this tx need not
					// wait for its prior writer; a later user of the recipient still waits for this credit.
					prevAccountTx[to] = i
				case precompileCallRunsOutOfGas(txTask, accounts.InternAddress(to)):
					// The failed frame still reads the recipient: wait for its last writer, without becoming one.
					if prev, ok := prevAccountTx[to]; ok && executor.execTasks.addDependency(prev, i) {
						executor.execTasks.clearPending(i)
					}
				default:
					addresses = append(addresses, to)
				}
			}
			for _, address := range addresses {
				if tx, ok := prevAccountTx[address]; ok && executor.execTasks.addDependency(tx, i) {
					executor.execTasks.clearPending(i)
				}
				prevAccountTx[address] = i
			}
			// A sender charged at validation does not wait for its previous tx, but a later
			// transfer to it still waits for its charge.
			if chargedAtValidation && !sender.IsNil() {
				prevAccountTx[sender.Value()] = i
			}
		}

		if t.IsBlockEnd() {
			pe.Lock()
			if len(pe.blockExecutors) == 0 {
				pe.blockExecutors = map[uint64]*blockExecutor{
					blockNum: executor,
				}
				scheduleable = executor
			} else {
				pe.blockExecutors[t.Version().BlockNum] = executor
			}
			pe.Unlock()

			executor = nil
		}
		i++
	}

	if scheduleable != nil {
		return pe.startBlock(scheduleable)
	}

	return nil
}

func (pe *parallelExecutor) startBlock(be *blockExecutor) error {
	if be.execStarted.IsZero() && be.blockState.HasBAL {
		var reader state.StateReader = state.NewReaderV3(pe.domainsRead().AsGetter(pe.applyTx))
		first := be.tasks[0]
		v := first.Version()
		blockStartTxNum := v.BlockStartTxNum()
		// spec:deprecated:dependency_validation_sound (spec/cellstore/CellStore.lean) — seeding a
		// resumed block from block-start history to RE-DERIVE and post-check the block access list
		// is a redundant second copy of the in-line reader-catches-writer validation that is the
		// real authority (execution should fail in-line, not via a post-check). Restored to match
		// main pending removal; see #27630.
		if v.TxIndex >= 0 && be.blockNum != 0 && pe.cfg.chainConfig.IsAmsterdam(first.BlockTime()) {
			if err := state.RequireStateHistory(pe.applyTx.Debug(), blockStartTxNum, v.TxNum); err != nil {
				return fmt.Errorf("block %d resumed mid-block: cannot seed its block access list: %w", be.blockNum, err)
			}
		}
		if first.IsHistoric() || v.TxIndex >= 0 {
			reader = state.NewHistoryReaderV3WithSharedDomains(pe.applyTx, pe.domainsRead(), blockStartTxNum)
		}
		base := pe.prevBlockBase(reader, be.blockNum)
		if err := be.blockState.SeedEmptyRemovals(
			be.blockNum != 0 && pe.cfg.chainConfig.IsEIP161Enabled(be.blockNum),
			pe.cfg.chainConfig.Aura != nil,
			base); err != nil {
			return fmt.Errorf("seed EIP-161 removals of block %d: %w", be.blockNum, err)
		}
	}
	if be.execStarted.IsZero() {
		if pe.workerCount <= 1 {
			pe.reportExecutionPath(be.blockNum, be.blockHash, "sequential", "disabled", be.blockState.HasBAL)
		} else {
			pe.reportExecutionPath(be.blockNum, be.blockHash, "parallel", "", be.blockState.HasBAL)
		}
	}
	be.execStarted = time.Now()
	be.scheduleExecution(pe)
	return nil
}

// applyLoopMissingBlocks returns the blockNums in txResultBlocks that did not
// produce a corresponding blockResult — the per-block validator never fired for
// them and an invalid block could become canonical. Returns nil when every block
// whose tx-results arrived also produced a blockResult. Does NOT flag a short
// maxBlockNum: a size-limit-cut partial batch legitimately stops short and resumes
// via the stage loop's ErrLoopExhausted handling.
func applyLoopMissingBlocks(txResultBlocks, appliedBlocks map[uint64]struct{}) []uint64 {
	var missing []uint64
	for n := range txResultBlocks {
		if _, ok := appliedBlocks[n]; !ok {
			missing = append(missing, n)
		}
	}
	return missing
}

// blockVerdict is a definitive invalid-block verdict from the apply loop's
// fail-candidate decision point: err wraps rules.ErrInvalidBlock (a wrong trie
// root additionally matches ErrWrongTrieRoot). It travels as data, not as an
// error, and only out of a run whose executor stayed healthy — an operational
// failure in the same batch withholds it, because the machinery that produced the
// verdict was itself failing.
type blockVerdict struct {
	blockNum  uint64
	blockHash common.Hash
	err       error
}

// failCandidate is the apply loop's running "worst" block-validity failure across
// the exec (blockResult.Err) and commit (ErrWrongTrieRoot) streams. Fold-ahead
// lets a commit failure for block N be observed before N's exec verdict, so the
// loop can no longer assume exec is seen first; the kept failure is chosen by
// block number, with exec outranking commit on the same block.
type failCandidate struct {
	err       error
	block     uint64
	blockHash common.Hash // implicated block's hash — used to mark the bad block on a !initialCycle wrong-root unwind
	exec      bool        // exec verdict (specific, authoritative) vs commit wrong-root (generic)
	set       bool
}

// consider merges a newly observed failure. The reported failure is the one at
// the earliest block; on the same block an exec verdict wins, because it carries
// the specific validation error while the commit side only sees the wrong root.
func (fc *failCandidate) consider(block uint64, blockHash common.Hash, exec bool, err error) {
	if !fc.set || block < fc.block || (block == fc.block && exec && !fc.exec) {
		fc.err, fc.block, fc.blockHash, fc.exec, fc.set = err, block, blockHash, exec, true
	}
}

// deferVerdictToOperational reports whether a recorded failure should yield to a
// concurrent operational abort instead of surfacing as a block verdict. A generic
// commit wrong-root (failExec false) can be a symptom of an infrastructure failure
// that left state incomplete, so an in-flight operational stop supersedes it (the
// error is retryable, no bad block). An authoritative exec verdict never yields.
func deferVerdictToOperational(failExec bool, stop *stopCause) bool {
	return !failExec && stop != nil && stop.kind == stopOperational
}

// execLoopExitDecision is the result of evaluating the exec-loop's
// per-blockResult exit conditions. Values are ordered by precedence:
// later conditions only matter if no earlier one fired.
type execLoopExitDecision int

const (
	// execLoopContinue: keep processing — no exit condition met.
	execLoopContinue execLoopExitDecision = iota
	// execLoopExitSizeLimit: size estimate crossed the batch budget; partial-batch
	// flush path runs.
	execLoopExitSizeLimit
	// execLoopExitMaxReached: blockResult.BlockNum >= maxBlockNum; a stopReachedMax
	// cause makes the apply loop return nil (clean batch end).
	execLoopExitMaxReached
	// execLoopExitExhausted: executeBlocks dispatched its final blockResult with
	// .Exhausted set; without honoring this the exec loop parks forever.
	execLoopExitExhausted
	// execLoopExitStopAfter: dbg.StopAfterBlock crossed (debug only).
	execLoopExitStopAfter
)

// execLoopShouldExit evaluates the exec-loop's per-blockResult exit decision in
// priority order (size-limit > max-reached > exhausted > stop-after). Pure so the
// precedence is unit-testable: reordering silently changes which branch wins when
// two conditions overlap.
func execLoopShouldExit(blockResult *blockResult, sizeEst, batchLimit, maxBlockNum, stopAfterBlock uint64) execLoopExitDecision {
	if sizeEst > batchLimit {
		return execLoopExitSizeLimit
	}
	if blockResult.BlockNum >= maxBlockNum {
		return execLoopExitMaxReached
	}
	if blockResult.Exhausted != nil {
		return execLoopExitExhausted
	}
	if stopAfterBlock > 0 && blockResult.BlockNum >= stopAfterBlock {
		return execLoopExitStopAfter
	}
	return execLoopContinue
}

// applyLoopCloseIsClean reports whether an apply-loop close with no published
// stop cause is a clean end rather than a partial batch to resume. It is clean
// when the requested range was fully applied (lastBlockNum >= maxBlockNum) or
// when the loop executed nothing at all (no tx-results and no blockResult) —
// the range was already applied before this call, so there is no pending work.
func applyLoopCloseIsClean(lastBlockNum, maxBlockNum uint64, txResultCount int) bool {
	if lastBlockNum >= maxBlockNum {
		return true
	}
	return txResultCount == 0 && lastBlockNum == 0
}

// closeApplyChannels closes the apply-loop-bound channels in the required order:
// commitResults FIRST so the calculator drains and closes rootResults, then
// applyResults. The inverse order would let the apply loop exit while the
// calculator is still publishing, landing a trailing commitment write on a closed
// channel. Returns the close order (used by tests).
func (pe *parallelExecutor) closeApplyChannels() (closedOrder []string) {
	if pe.consumers == nil {
		return nil
	}
	return pe.consumers.close()
}

// A clean exit requires a result for every scheduled block. If work is
// missing, fork choice must be able to retry the same head.
func (pe *parallelExecutor) execLoopExitCheck(ctx context.Context, reason string) error {
	// A deliberate stop or cancellation explains any pending work.
	if ctx.Err() != nil {
		return nil
	}
	pe.RLock()
	pendingBlocks := len(pe.blockExecutors)
	var pendingNums []uint64
	if pendingBlocks > 0 {
		pendingNums = slices.Collect(maps.Keys(pe.blockExecutors))
	}
	pe.RUnlock()
	if pendingBlocks > 0 {
		return fmt.Errorf("parallel exec loop exited with %d block(s) still pending in pe.blockExecutors %v (reason=%s)",
			pendingBlocks, pendingNums, reason)
	}
	return nil
}

func (pe *parallelExecutor) recordBlockExecMetrics(be *blockExecutor) {
	if !be.execStarted.IsZero() {
		pe.blockExecMetrics.Duration.Add(time.Since(be.execStarted))
		pe.blockExecMetrics.BlockCount.Add(1)
	}
}

// scheduleNextPending starts the lowest-numbered block still queued in
// pe.blockExecutors. Called after a completed block is removed so a block enqueued
// by processRequest while the slot was busy gets scheduled — processRequest itself
// only schedules when the map was empty at insert time, so without this a block
// enqueued mid-flight would orphan in the map and never be validated.
func (pe *parallelExecutor) scheduleNextPending() error {
	pe.Lock()
	if len(pe.blockExecutors) == 0 {
		pe.Unlock()
		return nil
	}
	var nextNum uint64
	first := true
	for n := range pe.blockExecutors {
		if first || n < nextNum {
			nextNum = n
			first = false
		}
	}
	next := pe.blockExecutors[nextNum]
	pe.Unlock()
	if next == nil || !next.execStarted.IsZero() {
		// Already running (or scheduled).
		return nil
	}
	return pe.startBlock(next)
}

// processSingleResult routes one worker result to its block executor's
// nextResult.
func (pe *parallelExecutor) processSingleResult(ctx context.Context, applyTx kv.TemporalTx, txResult *exec.TxResult) (*blockResult, error) {
	pe.RLock()
	blockExecutor, ok := pe.blockExecutors[txResult.Version().BlockNum]
	pe.RUnlock()

	if !ok {
		return nil, fmt.Errorf("unknown block: %d", txResult.Version().BlockNum)
	}

	// Ensure this block's changeset accumulator is installed before its
	// writes are applied — covers blocks scheduled out of band (with no
	// preceding blockResult to trigger the fast-path install above).
	pe.ensureChangesetAccumulator(txResult.Version().BlockNum, blockExecutor.blockHash)

	return blockExecutor.nextResult(ctx, pe, txResult, applyTx)
}

func (pe *parallelExecutor) run(ctx context.Context) (context.Context, context.CancelCauseFunc, error) {
	// execRequests holds one entry per decoded block. A large buffer lets the
	// block-loader race far ahead of the apply loop, accumulating all decoded
	// transaction objects in memory; 128 keeps workers busy without that.
	pe.execRequests = make(chan *execRequest, 128)
	// Clear stale blockExecutors from a previous batch — leftovers after a "batch
	// full" exit would block the new batch's first block from being scheduled
	// (processRequest only schedules when the map is empty).
	pe.blockExecutors = nil

	pe.taskExecMetrics = exec.NewWorkerMetrics()
	pe.blockExecMetrics = newBlockExecMetrics()

	// execLoopCtx (outer) carries the stopCause signal and runs the exec loop.
	// workersCtx (inner, its child) runs the OCC workers, so the exec loop decides
	// when they halt via cancelWorkers rather than a worker sharing the controller's
	// context — the exit path calls cancelWorkers so workers can't outlive it.
	execLoopCtx, execLoopCtxCancel := context.WithCancelCause(ctx)
	pe.execLoopGroup, execLoopCtx = commonerrors.NewGroup(execLoopCtx)
	pe.cancelExecLoop = execLoopCtxCancel

	workersCtx, cancelWorkers := context.WithCancel(execLoopCtx)
	pe.cancelWorkers = cancelWorkers
	pe.workersCtx = workersCtx

	// The pool runs one worker beyond the configured count, except for a count
	// of one (--exec.serial), which must run one transaction at a time.
	poolSize := pe.workerCount + 1
	if pe.workerCount <= 1 {
		poolSize = 1
	}
	// Worker-pool startup fault: surface synchronously (before the apply loop waits on
	// results) so it aborts the batch cleanly rather than deadlocking on unclosed
	// channels. Deterministic — the fault is decided here, not in a speculative worker.
	if chaosErr := pe.chaosFaults.WorkerError; pe.enableChaosMonkey && chaosErr != nil {
		return execLoopCtx, execLoopCtxCancel, chaosErr
	}

	if pe.execWorkers = takeWorkers(pe.cfg.workers, poolSize); pe.execWorkers != nil {
		for _, w := range pe.execWorkers {
			w.Rebind(workersCtx, pe.taskExecMetrics)
		}
	} else {
		pe.execWorkers = make([]*exec.WorkerContext, poolSize)
		for i := range pe.execWorkers {
			pe.execWorkers[i] = exec.NewWorkerContext(workersCtx, true, pe.taskExecMetrics, pe.cfg.db, pe.cfg.blockReader, pe.cfg.chainConfig, pe.cfg.genesis, pe.cfg.engine, pe.cfg.dirs, pe.logger)
		}
	}
	workers := pe.execWorkers
	pe.stopWorkers = sync.OnceFunc(func() { putWorkers(pe.cfg.workers, workers) })

	pe.pool = newTaskPool(pe, pe.execWorkers)
	pe.execLoopGroup.Go(func() error {
		pe.resetWorkers(pe.rs)
		pe.results = make(chan *exec.TxResult, len(pe.execWorkers)*8)
		return pe.execLoop(execLoopCtx)
	})

	return execLoopCtx, func(cause error) {
		execLoopCtxCancel(cause)
		cancelWorkers()

		// Join the scheduler before draining workers: it may still add to runWG.
		_ = pe.wait()
		pe.runWG.Wait()
		pe.stopWorkers()
	}, nil
}

// wait blocks for the exec-loop group and returns its verdict. The caller
// cancels the executor context before calling wait, so the group is already
// unwinding; blocking on it (rather than racing a ctx.Done escape that returned
// nil) is what surfaces a real execLoop failure instead of hiding it.
func (pe *parallelExecutor) wait() error {
	if pe.execLoopGroup == nil {
		return nil
	}
	return pe.execLoopGroup.Wait()
}

type applyResult any

type blockResult struct {
	BlockNum         uint64
	BlockTime        uint64
	BlockHash        common.Hash
	StateRoot        common.Hash
	Err              error
	Operational      bool // Err is an infrastructure failure, not a block-validity verdict
	BlockGasUsed     uint64
	BlobGasUsed      uint64
	lastTxNum        uint64
	complete         bool
	isPartial        bool
	receiptsComplete bool
	ApplyCount       int
	TxIO             state.TxIO
	Receipts         types.Receipts
	Stats            map[int]ExecutionStat
	Deps             *state.DAG
	AllDeps          map[int]map[int]bool
	Exhausted        *ErrLoopExhausted
	Header           *types.Header      // for accumulator.StartChange in apply loop
	Txs              types.Transactions // for accumulator.StartChange in apply loop
	parentState      commitmentdb.ParentState
	BAL              *types.BlockAccessListSidecar

	// Exec window for newPayload wall attribution; the calculator pairs these with
	// its own commit-window timestamps to measure exec/commit overlap.
	execStartedAt time.Time
	execEndedAt   time.Time
}

type txResult struct {
	blockNum              uint64
	blockHash             common.Hash
	txNum                 uint64
	blockGasUsed          int64
	cumulativeBlobGasUsed uint64
	receipt               *types.Receipt
	logs                  []*types.Log
	traceFroms            map[accounts.Address]struct{}
	traceTos              map[accounts.Address]struct{}
	writes                state.WriteSetView
	versionMap            *state.VersionMap
	rules                 *chain.Rules
	// txIO and balSealed hand over the block's sealed reads and writes, tx indexes
	// −1..balSealed−2, so the apply loop builds the block access list while the block runs.
	txIO      state.TxIO
	balSealed int
	// isFinalize marks block-end writes and logs, which have no receipt.
	// The apply loop indexes these logs without changing the receipt cache.
	isFinalize bool
}

// Block-STM model: workers own execution AND validation. Each worker flushes its
// writes to the versionMap speculatively (as estimate), validates its own read-set,
// and loops — parking on the commit-frontier signal until every read-dependency has
// committed — returning only a stable-valid result. The exec loop is a pure in-order
// commit loop: flush the result's writes as complete, run the coinbase/finalize
// sweep, broadcast the advanced frontier.
//
// A read that observes an in-flight estimate aborts the run (result.Dep); the task
// is re-queued once the commit frontier reaches its predecessor.

// selfLoopFlush publishes the writes of the run to the versionMap as an estimate. A cell an
// earlier run of this tx left that this run no longer writes is below the incarnation frontier
// this flush raises, so a reader skips it — no reader-side drop is needed (R12/R16).
func (be *blockExecutor) selfLoopFlush(result *exec.TxResult) {
	// Raise the tx's incarnation frontier to this run's, even when it abandons every write, so a
	// reader skips the prior run's cells (a non-empty flush would carry the frontier on its own).
	be.blockState.RaiseFrontier(result.Version())
	// Flush as ESTIMATE (complete=false) so a downstream read observes the in-flight
	// dependency and pauses until this tx commits.
	be.blockState.FlushWrites(result.TxOut, false)
}

// taskIndexOf maps a versionMap block-TxIndex into this block's dense task-list
// index space (what waitDep/committedFrontier use), offsetting by the block's first
// task TxIndex. Without it a dependency's park target lands in versionMap space and
// can exceed the frontier's reach on a partial block, deadlocking the worker.
func (be *blockExecutor) taskIndexOf(versionTxIndex int) int {
	return versionTxIndex - be.tasks[0].Version().TxIndex
}

// recordReads/recordWrites publish a task's reads/writes to its slot, the single source
// the OCC path and the task-backed TxIO view both read from. slotReads/slotWrites read
// the slot by block-TxIndex.
func (be *blockExecutor) recordReads(v state.Version, rs *state.ReadSet) {
	be.slots[be.taskIndexOf(v.TxIndex)].reads = rs
}

func (be *blockExecutor) recordWrites(v state.Version, ws *state.WriteSet) {
	be.slots[be.taskIndexOf(v.TxIndex)].writes = ws
}

func (be *blockExecutor) slotReads(txIndex int) *state.ReadSet {
	return be.slots[be.taskIndexOf(txIndex)].reads
}

func (be *blockExecutor) slotWrites(txIndex int) *state.WriteSet {
	return be.slots[be.taskIndexOf(txIndex)].writes
}

// selfLoopEvaluate validates tv's read-set against the versionMap and, when valid,
// returns the commit target (task-index space) the tx must reach to be stable — the
// highest task it actually read from, so it can commit as soon as those deps commit,
// out of order rather than behind the whole linear prefix. valid=false forces
// re-exec; blocker is the highest stale writer to wait for.
func (be *blockExecutor) selfLoopEvaluate(tv *exec.TxTask, result *exec.TxResult) (valid bool, target int, blocker int, scanned bool) {
	stale, blocker, scanned := be.staleReadSet(tv.TxIndex, *result.TxIn)
	if stale {
		if blocker == -1 && scanned {
			// No writer named: take the highest in-flight ESTIMATE writer so the caller
			// waits for it — re-executing now would re-read the estimate and busy-loop.
			// Validation also cross-checks the account's ValuesPath and SelfDestructPath.
			noteEstimate := func(a accounts.Address, p state.AccountPath, k accounts.StorageKey) {
				rr := be.blockState.ReadStatus(a, p, k, tv.TxIndex)
				if rr.Status() == state.MVReadResultDependency {
					if b := be.taskIndexOf(rr.DepIdx()); b > blocker && b < tv.Index {
						blocker = b
					}
				}
			}
			result.TxIn.RangeFullHeaders(func(a accounts.Address, p state.AccountPath, k accounts.StorageKey, _ state.ReadHeader) bool {
				noteEstimate(a, p, k)
				noteEstimate(a, state.ValuesPath, accounts.NilKey)
				noteEstimate(a, state.SelfDestructPath, accounts.NilKey)
				return true
			})
		}
		return false, -1, blocker, scanned
	}
	target = -1
	result.TxIn.EachHeader(func(hdr state.ReadHeader) bool {
		if hdr.Source != state.MapRead {
			return true
		}
		if t := be.taskIndexOf(hdr.Version.TxIndex); t >= 0 && t < tv.Index && t > target {
			target = t
		}
		return true
	})
	return true, target, -1, true
}

// staleReadSet validates txIdx's read set, returning whether it is stale, the highest
// predecessor writer that invalidated it (-1 when none named), and whether the scan ran
// to completion (so the caller can tell a named-blocker miss from an early stop).
func (be *blockExecutor) staleReadSet(txIdx int, rs state.ReadSet) (stale bool, blocker int, scanned bool) {
	tx := be.taskIndexOf(txIdx)
	blocker = -1
	v := be.blockState.ValidateReadSet(txIdx, rs,
		func(rv, wv state.Version) state.VersionValidity {
			if rv == wv {
				return state.VersionValid
			}
			// A same-writer re-publication (same TxIndex, new incarnation) names no
			// blocker: parking would wait on a writer that will just re-publish, so
			// re-execute at once — the new value is already published. Only a version
			// moved by a different writer names a blocker: the higher of the two writers.
			// Invariant: a read can only be invalidated by a PREDECESSOR write. A blocker
			// >= this task is a forward dependency (a future write invalidating a past
			// read) — impossible in Block-STM; fail loud.
			if b := max(be.taskIndexOf(rv.TxIndex), be.taskIndexOf(wv.TxIndex)); (rv.TxIndex != wv.TxIndex || wv.Incarnation == -1) && b > blocker {
				if b >= tx {
					panic(fmt.Sprintf("[self-loop] block %d: task %d (TxIndex %d) invalidated by HIGHER task %d (writer TxIndex %d) — forward validation dependency",
						be.blockNum, tx, txIdx, b, wv.TxIndex))
				}
				blocker = b
			}
			return state.VersionStale
		}, false, "")
	return v != state.VersionValid, blocker, v == state.VersionValid || v == state.VersionStale
}

// blockRequest is the commitment calculator's per-block heads-up, sent on its own
// channel ahead of the block's txResult/blockResult stream so it is never trapped
// behind a prior block's results. Carries the block identity and BAL (nil when none).
type blockRequest struct {
	blockNum  uint64
	blockHash common.Hash
	stateRoot common.Hash
	// firstTxNum/lastTxNum bound the block's txNum range. lastTxNum positions
	// asOfReader/ComputeCommitment for the fold; the pair lets the calculator detect
	// a step-boundary-crossing block, which is left to the incremental path (the
	// atomic fold emits no mid-block step-boundary checkpoint).
	firstTxNum uint64
	lastTxNum  uint64
	blockTime  uint64
	bal        types.BlockAccessList
}

// calcMode is the commitment calculator's per-block strategy.
type calcMode uint8

const (
	// calcModeIncremental accumulates per-tx writes from the result stream
	// then computes — today's behaviour, and the fallback when a block has
	// no BAL.
	calcModeIncremental calcMode = iota
	// calcModeBALDriven loads the changed-key set from the block's BAL up
	// front so the trie fold need not wait for the per-tx stream. Selected
	// when the block carries a BAL and BAL I/O is enabled.
	calcModeBALDriven
)

type execResult struct {
	*exec.TxResult
	writes                state.WriteSetView
	cumulativeBlobGasUsed uint64
}

// isFeeRecipient returns a predicate that reports whether calcFees credits an address after the
// tx of result is validated: the coinbase, or the burnt-fee recipient.
func (be *blockExecutor) isFeeRecipient(result *execResult) func(accounts.Address) bool {
	burnt := result.ExecutionResult.BurntContractAddress
	return func(addr accounts.Address) bool { return addr == be.coinbase || addr == burnt }
}

func (result *execResult) finalize(cumulativeGasUsed uint64, firstLogIndex uint32, engine rules.Engine, vm *state.VersionMap, stateReader state.StateReader) (*types.Receipt, state.ReadSet, *state.WriteSet, error) {
	task := result.TxTask

	blockNum := task.Version().BlockNum
	txIndex := task.Version().TxIndex
	txIncarnation := task.Version().Incarnation

	txTrace := dbg.TraceTransactionIO &&
		(dbg.TraceTx(blockNum, txIndex) || traceAddr(result.Coinbase) || traceAddr(result.ExecutionResult.BurntContractAddress))

	if txTrace {
		tracePrefix := fmt.Sprintf("%d (%d.%d)", blockNum, txIndex, txIncarnation)
		fmt.Println(tracePrefix, "finalize")
		defer fmt.Println(tracePrefix, "done finalize")
	}

	if txIndex < 0 || task.IsBlockEnd() {
		// System/block-end txs carry no fee split. Strip coinbase/burnt since the
		// speculative run may have left stale balance writes, then hand the worker's
		// finalized writes/reads straight through: the version map is the state, so
		// no TransactionState rebuild or re-finalize is needed.
		txOut, _, _, _ := result.TxOut.StripBalanceWrite(result.Coinbase, *result.TxIn)
		result.TxOut = txOut
		txOut, _, _, _ = result.TxOut.StripBalanceWrite(result.ExecutionResult.BurntContractAddress, *result.TxIn)
		result.TxOut = txOut
		result.TxIn.Delete(result.Coinbase)
		result.TxIn.Delete(result.ExecutionResult.BurntContractAddress)
		return nil, *result.TxIn, result.TxOut, nil
	}

	return result.finalizeTx(task, cumulativeGasUsed, firstLogIndex, engine, vm, stateReader)
}

// finalizedBlockWrites is the block-end write-set. Deciding EIP-161 removals reads pre-block
// state, so a read failure there is checked here, after the write-set is built.
func finalizedBlockWrites(ts *state.TransactionState, rules *chain.Rules, blockNum uint64) (*state.WriteSet, error) {
	writes, stateErr := ts.FinalizedWrites(rules)
	if stateErr != nil {
		return nil, fmt.Errorf("can't finalize block %d: state read: %w", blockNum, stateErr)
	}
	return writes, nil
}

func (result *execResult) calcFees(
	task *exec.TxTask,
	vm *state.VersionMap,
	stateReader state.StateReader,
	chainRules *chain.Rules,
) (*state.WriteSet, error) {
	txIndex := task.Version().TxIndex
	taskVersion := task.Version()

	// Read at txIndex (floor txIndex-1): strictly prior tx, excluding this tx's own
	// prior incarnations that would double-apply the tip on re-execution. TxOut also
	// includes sender charges and deferred credits applied during validation.
	vsReader := state.NewVersionedStateReader(txIndex, state.ReadSet{}, vm, stateReader)

	coinbaseAcc, err := vsReader.ReadAccountData(result.Coinbase)
	if err != nil {
		return nil, err
	}
	// The tip credits only Balance, so seed the coinbase's whole-account origin into
	// the versionMap — else the apply compose has no base and wipes its committed
	// nonce/code/balance.
	state.SeedOrigin(vm, result.Coinbase, coinbaseAcc)
	var newCoinbaseBalance uint256.Int
	if coinbaseAcc != nil {
		newCoinbaseBalance = coinbaseAcc.Balance
	}
	burntAddr := result.ExecutionResult.BurntContractAddress
	hasBurnt := !burntAddr.IsNil()
	coinbaseFee := result.ExecutionResult.FeeTipped
	// Two entries for one account would overwrite each other, so a single entry carries both fees.
	if hasBurnt && burntAddr == result.Coinbase {
		if chainRules.IsLondon {
			coinbaseFee.Add(&coinbaseFee, &result.ExecutionResult.FeeBurnt)
		}
		hasBurnt = false
	}
	var newBurntBalance uint256.Int
	var burntAcc *accounts.Account
	if hasBurnt {
		burntAcc, err = vsReader.ReadAccountData(burntAddr)
		if err != nil {
			return nil, err
		}
		state.SeedOrigin(vm, burntAddr, burntAcc)
		if burntAcc != nil {
			newBurntBalance = burntAcc.Balance
		}
	}
	// TxOut can contain worker writes, sender charges and deferred credits. Track
	// Nonce and CodeHash alongside Balance for the EIP-161 empty-removal check.
	coinbaseNonce := uint64(0)
	coinbaseHasCodeHashWrite := false
	if coinbaseAcc != nil {
		coinbaseNonce = coinbaseAcc.Nonce
	}
	coinbaseEmptyCodeHash := coinbaseAcc == nil || coinbaseAcc.IsEmptyCodeHash()
	coinbaseSelfdestructed := false
	coinbaseCreatedContract := false
	cbOverride := false
	cbBalanceDeleted := false
	if bw, ok := result.TxOut.GetBalance(result.Coinbase); ok {
		newCoinbaseBalance = bw.Val
		cbOverride = true
		cbBalanceDeleted = bw.Deletes()
	}
	nw, cbNonceWritten := result.TxOut.GetNonce(result.Coinbase)
	if cbNonceWritten {
		coinbaseNonce = nw.Val
	}
	coinbaseCodeHash := accounts.EmptyCodeHash
	if cw, ok := result.TxOut.GetCodeHash(result.Coinbase); ok {
		// Only a real contract signal: deployed code (non-empty) or a removed
		// contract's code (ValueDeleted). An empty-codehash write from account
		// creation — e.g. a self-destruct beneficiary funding a new coinbase — is not.
		coinbaseHasCodeHashWrite = cw.Deletes() || !cw.Val.IsEmpty()
		coinbaseCodeHash = cw.Val
	}
	if sw, ok := result.TxOut.GetSelfDestruct(result.Coinbase); ok {
		coinbaseSelfdestructed = sw.Val
	}
	if cw, ok := result.TxOut.GetCreateContract(result.Coinbase); ok {
		coinbaseCreatedContract = cw.Val
	}
	burntOverride := false
	burntBalanceDeleted := false
	burntSelfdestructed := false
	burntWasContract := false
	burntCreatedContract := false
	burntNonce := uint64(0)
	burntHasCodeHashWrite := false
	burntEmptyCodeHash := burntAcc == nil || burntAcc.IsEmptyCodeHash()
	if burntAcc != nil {
		burntNonce = burntAcc.Nonce
	}
	if hasBurnt {
		if bw, ok := result.TxOut.GetBalance(burntAddr); ok {
			newBurntBalance = bw.Val
			burntOverride = true
			burntBalanceDeleted = bw.Deletes()
		}
		if sw, ok := result.TxOut.GetSelfDestruct(burntAddr); ok {
			burntSelfdestructed = sw.Val
		}
		if nw, ok := result.TxOut.GetNonce(burntAddr); ok {
			burntNonce = nw.Val
		}
		if cw, ok := result.TxOut.GetCodeHash(burntAddr); ok {
			burntHasCodeHashWrite = cw.Deletes() || !cw.Val.IsEmpty()
		}
		if _, ok := result.TxOut.GetCreateContract(burntAddr); ok {
			burntCreatedContract = true
		}
		// An EIP-161 touched-empty removal now carries a SelfDestruct marker too, so the
		// marker alone no longer proves a contract. The base code (pre-tx) is the real
		// signal: only a contract had code to SELFDESTRUCT.
		burntWasContract = !burntEmptyCodeHash || burntHasCodeHashWrite || burntCreatedContract
	}
	oldCoinbaseBalance := newCoinbaseBalance
	coinbaseWasContract := !coinbaseEmptyCodeHash || coinbaseHasCodeHashWrite || coinbaseCreatedContract
	burnCoinbaseTip := !chainRules.IsAmsterdam && coinbaseSelfdestructed && coinbaseWasContract
	// A contract coinbase self-destructed with no same-tx re-create is net-absent:
	// its code/nonce are wiped and a later fee credit revives it balance-only
	// (EmptyCodeHash). coinbaseAcc still carries the stale live code, so the emit
	// below must materialize the revived-codeless account rather than propagate it.
	coinbaseNetDestructed := burnCoinbaseTip && !coinbaseCreatedContract
	if !burnCoinbaseTip {
		newCoinbaseBalance.Add(&newCoinbaseBalance, &coinbaseFee)
	}
	// Before EIP-8246, a SELFDESTRUCT of a contract burnt recipient burns the fee
	// credited to it, like a destroyed coinbase tip. Mirrors burnCoinbaseTip.
	burnBurntFee := !chainRules.IsAmsterdam && burntSelfdestructed && burntWasContract
	burntNetDestructed := burnBurntFee && !burntCreatedContract
	oldBurntBalance := newBurntBalance
	if hasBurnt && chainRules.IsLondon && !burnBurntFee {
		newBurntBalance.Add(&newBurntBalance, &result.ExecutionResult.FeeBurnt)
	}

	// cbOverride means TxOut supplies the post-transaction balance. The fee write
	// must replace it even when the net balance change is zero.
	// The worker destroyed the coinbase (its balance write is stamped ValueDeleted) and
	// the destruct leaves it gone: either the fee left it empty, or it was a tip-burning
	// destruct (burnCoinbaseTip), which removes the account regardless of a non-zero
	// residual from a later same-tx credit. Emit the removal so the deletion verdict
	// rides the write-set directly — otherwise WriteSet.Merge copies this fee phase's
	// live balance over the worker's ValueDeleted and the deletion is lost.
	coinbaseNetDeleted := cbOverride && cbBalanceDeleted && (newCoinbaseBalance.IsZero() || burnCoinbaseTip)
	// Pre-EIP-161 the fee touch creates and persists the coinbase even at a zero tip, so a
	// later CALL sees it as existing (no new-account gas). EIP-161+ prunes the empty touch
	// instead (coinbaseEmptied below). Matching serial.
	coinbaseCreatedEmpty := !chainRules.IsEIP161Enabled() && coinbaseAcc == nil && !coinbaseSelfdestructed &&
		newCoinbaseBalance.IsZero() && !coinbaseNetDeleted
	emitCoinbase := (newCoinbaseBalance != oldCoinbaseBalance || (cbOverride && !coinbaseNetDestructed) || coinbaseCreatedEmpty) && !coinbaseNetDeleted
	// The fee credit touches the coinbase, so a zero tip removes an empty one (EIP-161).
	coinbaseEmptied := !emitCoinbase && !coinbaseNetDeleted && coinbaseAcc != nil && !coinbaseSelfdestructed && newCoinbaseBalance.IsZero() &&
		coinbaseNonce == 0 && coinbaseEmptyCodeHash && !coinbaseHasCodeHashWrite &&
		state.EIP161EmptyRemoval(chainRules.IsEIP161Enabled(), chainRules.IsAura, result.Coinbase)

	// A destroyed burnt recipient whose fee was burned (or left it empty) is removed,
	// matching serial; mirrors coinbaseNetDeleted.
	burntNetDeleted := burntOverride && burntBalanceDeleted && (newBurntBalance.IsZero() || burnBurntFee)
	emitBurnt := hasBurnt && (newBurntBalance != oldBurntBalance || (burntOverride && !burntNetDestructed)) && !burntNetDeleted
	// A zero base-fee transfer still touches the burnt recipient, so EIP-161 removes
	// an empty one with its storage. Mirrors coinbaseEmptied above.
	burntEmptied := hasBurnt && chainRules.IsLondon && !emitBurnt && !burntSelfdestructed && burntAcc != nil &&
		newBurntBalance.IsZero() && burntNonce == 0 && burntEmptyCodeHash && !burntHasCodeHashWrite &&
		state.EIP161EmptyRemoval(chainRules.IsEIP161Enabled(), chainRules.IsAura, burntAddr)

	addWrites := &state.WriteSet{}
	if coinbaseNetDeleted || coinbaseEmptied {
		if coinbaseWasContract {
			addWrites.SetContractRemoval(result.Coinbase, taskVersion)
		} else {
			addWrites.SetEmptyRemoval(result.Coinbase, taskVersion)
		}
	}
	if burntEmptied || burntNetDeleted {
		if burntWasContract {
			addWrites.SetContractRemoval(burntAddr, taskVersion)
		} else {
			addWrites.SetEmptyRemoval(burntAddr, taskVersion)
		}
	}
	if emitCoinbase {
		// A ValuesPath sibling mirrors serial's implicit account creation on first credit,
		// so a downstream tx reading the coinbase sees a record (else getAccount returns nil,
		// Empty() is true, and a mid-tx CALL-with-value is charged a stale CallNewAccountGas).
		// A live coinbase that already has a record can keep it.
		cbLifecycle, _, _, _ := vm.AccountLifecycleAt(result.Coinbase, txIndex)
		_, cbDeferred := result.DeferredCredits[result.Coinbase]
		stableCoinbase := !chainRules.IsAmsterdam && burntAddr.IsNil() && !cbNonceWritten && !coinbaseHasCodeHashWrite && (coinbaseNonce != 0 || !coinbaseEmptyCodeHash)
		skipAddress := (((vm.HasBAL || stableCoinbase) && !cbOverride) || cbDeferred) && coinbaseAcc != nil && !coinbaseNetDestructed && !coinbaseSelfdestructed && cbLifecycle == state.LifecycleLive
		addrAcc := emitResolvedBalance(addWrites, vm, result.Coinbase, taskVersion, txIndex,
			newCoinbaseBalance, coinbaseAcc, coinbaseNonce, coinbaseCodeHash,
			coinbaseNetDestructed, coinbaseSelfdestructed, coinbaseWasContract, skipAddress, chainRules.IsAmsterdam)
		if coinbaseCreatedContract {
			// The credit resolved the record from the floor (pre-recreate) account, so it
			// carries incarnation 0. The worker recreated the coinbase this tx: re-stamp the
			// record with its incarnation and create flag so the merge keeps them.
			if wv, ok := result.TxOut.GetAccountValues(result.Coinbase); ok {
				addrAcc.Incarnation = wv.Val.Incarnation()
			}
			addWrites.SetAccountValues(result.Coinbase, state.NewAccountValuesWrite(result.Coinbase, taskVersion, addrAcc))
			addWrites.SetCreateContract(result.Coinbase, &state.VersionedWrite[bool]{
				WriteHeader: state.WriteHeader{Address: result.Coinbase, Path: state.CreateContractPath, Version: taskVersion},
				Val:         true,
			})
		}
		// When the fee credit revives a coinbase absent from the committed domain, a
		// CodeHashPath read resolves from its own cell, not the ValuesPath account — so
		// without this sibling it reads back NilCodeHash instead of the revived account's
		// EmptyCodeHash and a later EXTCODEHASH is wrong. Gated to revival cases: an
		// unconditional emit would add a spurious block-access-list entry for a plain credit.
		coinbaseRevivedCodeless := !chainRules.IsAmsterdam && !coinbaseHasCodeHashWrite && cbLifecycle == state.LifecycleRevived && addrAcc.CodeHash == accounts.EmptyCodeHash
		if coinbaseAcc == nil || coinbaseNetDestructed || coinbaseRevivedCodeless {
			addWrites.SetCodeHash(result.Coinbase, &state.VersionedWrite[accounts.CodeHash]{
				WriteHeader: state.WriteHeader{
					Address: result.Coinbase,
					Path:    state.CodeHashPath,
					Version: taskVersion,
				},
				Val: addrAcc.CodeHash,
			})
		}
	}
	if emitBurnt {
		burntAddrAcc := emitResolvedBalance(addWrites, vm, burntAddr, taskVersion, txIndex,
			newBurntBalance, burntAcc, burntNonce, accounts.EmptyCodeHash,
			burntNetDestructed, burntSelfdestructed, burntWasContract, false, chainRules.IsAmsterdam)
		if burntCreatedContract {
			// Mirror the coinbase branch: the credit resolved the record from the floor (pre-recreate)
			// account at incarnation 0; the worker recreated the burnt recipient this tx, so re-stamp
			// its incarnation and create flag so the merge keeps them.
			if wv, ok := result.TxOut.GetAccountValues(burntAddr); ok {
				burntAddrAcc.Incarnation = wv.Val.Incarnation()
			}
			addWrites.SetAccountValues(burntAddr, state.NewAccountValuesWrite(burntAddr, taskVersion, burntAddrAcc))
			addWrites.SetCreateContract(burntAddr, &state.VersionedWrite[bool]{
				WriteHeader: state.WriteHeader{Address: burntAddr, Path: state.CreateContractPath, Version: taskVersion},
				Val:         true,
			})
		}
	}

	return addWrites, nil
}

// emitResolvedBalance records the absolute writes for one relative-credit target whose
// balance has already been resolved at the settled floor: the balance, a ValuesPath
// account record (unless the live target already has one), the retraction of a worker's
// EIP-161 removal that this credit revives, and a pre-Amsterdam nonce shadow. It returns
// the composed account so a caller can emit target-specific siblings (the coinbase
// revival codehash). This is the one per-target emit shared by the coinbase and burnt
// fee credits (and, generalized, any deferred credit).
func emitResolvedBalance(aw *state.WriteSet, vm *state.VersionMap, addr accounts.Address, ver state.Version, txIndex int,
	newBalance uint256.Int, acc *accounts.Account, nonceFallback uint64, codeHashInElse accounts.CodeHash,
	netDestructed, selfdestructed, wasContract, skipValuesPath, isAmsterdam bool,
) *accounts.Account {
	if selfdestructed && !wasContract {
		aw.ClearSelfDestruct(addr, ver)
	}
	aw.SetBalance(addr, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: addr, Path: state.BalancePath, Version: ver},
		Val:         newBalance,
	})
	addrAcc := &accounts.Account{Balance: newBalance}
	if acc != nil && !netDestructed {
		addrAcc.Nonce = acc.Nonce
		addrAcc.Incarnation = acc.Incarnation
		addrAcc.CodeHash = acc.CodeHash
	} else {
		addrAcc.CodeHash = accounts.EmptyCodeHash
		if !netDestructed {
			addrAcc.Nonce = nonceFallback
			addrAcc.CodeHash = codeHashInElse
		}
	}
	if !skipValuesPath {
		aw.SetAccountValues(addr, state.NewAccountValuesWrite(addr, ver, addrAcc))
	}
	if !isAmsterdam {
		if fn, fres, fok := vm.ReadNonce(addr, txIndex); fok && fres.Status() != state.MVReadResultNone && fn != addrAcc.Nonce {
			aw.SetNonce(addr, &state.VersionedWrite[uint64]{
				WriteHeader: state.WriteHeader{Address: addr, Path: state.NoncePath, Version: ver},
				Val:         addrAcc.Nonce,
			})
		}
	}
	return addrAcc
}

func (result *execResult) finalizeTx(
	task *exec.TxTask,
	cumulativeGasUsed uint64,
	firstLogIndex uint32,
	engine rules.Engine,
	vm *state.VersionMap,
	stateReader state.StateReader,
) (*types.Receipt, state.ReadSet, *state.WriteSet, error) {
	// Engine post-apply message hook.
	if err := result.runPostApplyMessageOnMinTS(task, engine, vm, stateReader); err != nil {
		return nil, state.ReadSet{}, nil, err
	}

	receipt, err := result.CreateReceipt(task.Version().TxIndex, cumulativeGasUsed+result.ExecutionResult.ReceiptGasUsed, firstLogIndex)
	if err != nil {
		return nil, state.ReadSet{}, nil, err
	}
	result.Receipt = receipt
	return receipt, state.ReadSet{}, nil, nil
}

// runPostApplyMessageOnMinTS runs the engine's PostApplyMessage callback on a
// minimal TransactionState (the log buffer) and appends the emitted logs to
// result.Logs so they reach the receipt.
func (result *execResult) runPostApplyMessageOnMinTS(
	task *exec.TxTask,
	engine rules.Engine,
	vm *state.VersionMap,
	stateReader state.StateReader,
) error {
	if engine == nil {
		return nil
	}
	postApplyMessageFunc := engine.GetPostApplyMessageFunc()
	if postApplyMessageFunc == nil {
		return nil
	}
	blockNum := task.Version().BlockNum
	txIndex := task.Version().TxIndex
	chainRules := task.EvmBlockContext.Rules(task.Config)
	execResult := result.ExecutionResult
	message, err := task.TxMessage()
	if err != nil {
		return err
	}
	ts := state.NewVersionedCall(state.NewVersionedStateReader(txIndex, *result.TxIn, vm, stateReader)).WithTxContext(blockNum, txIndex)
	defer ts.Close()
	postApplyMessageFunc(ts, message.From(), result.Coinbase, &execResult, chainRules)
	result.Logs = append(result.Logs, ts.GetLogs(task.TxIndex, task.TxHash(), blockNum, task.BlockHash())...)
	return nil
}

// touchedSenderAccount reports whether a run that charges the sender at validation read or wrote the sender's nonce or balance.
func touchedSenderAccount(txTask *exec.TxTask, result *exec.TxResult) bool {
	sender, err := txTask.TxSender()
	if err != nil {
		return true
	}
	_, readBalance := result.TxIn.GetBalance(sender)
	_, readNonce := result.TxIn.GetNonce(sender)
	_, wroteBalance := result.TxOut.GetBalance(sender)
	_, wroteNonce := result.TxOut.GetNonce(sender)
	return readBalance || readNonce || wroteBalance || wroteNonce
}

func precompileCallRunsOutOfGas(txTask *exec.TxTask, to accounts.Address) bool {
	if _, ok := vm.Precompiles(txTask.Rules())[to]; !ok {
		return false
	}
	msg, err := txTask.TxMessage()
	return err == nil && protocol.PrecompileCallRunsOutOfGas(msg, txTask.Rules())
}

// applyDeferredCredits returns the published balance writes for a deferred-credit
// batch. A nil write set means a recipient is absent before this tx, so the caller
// must re-run the tx without deferral.
func applyDeferredCredits(credits map[accounts.Address]uint256.Int, version state.Version, vm *state.VersionMap, stateReader state.StateReader) (*state.WriteSet, error) {
	writes := &state.WriteSet{}
	reader := vm.ApplyView(version.TxIndex, stateReader)
	for addr, amount := range credits {
		acc, err := reader.ReadAccountData(addr)
		if err != nil {
			return nil, err
		}
		if acc == nil {
			return nil, nil
		}
		balance := acc.Balance
		balance.Add(&balance, &amount)
		writes.SetBalance(addr, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: addr, Path: state.BalancePath, Version: version}, Val: balance})
	}
	return writes, nil
}

func chargeSenderAtValidation(txTask *exec.TxTask, result *execResult, version state.Version, vm *state.VersionMap, stateReader state.StateReader, ws *state.WriteSet) (*state.WriteSet, *accounts.Account, error) {
	msg, err := txTask.TxMessage()
	if err != nil {
		return nil, nil, err
	}
	sender := msg.From()
	reader := state.NewVersionedStateReader(version.TxIndex, state.ReadSet{}, vm, stateReader)
	acc, err := reader.ReadAccountData(sender)
	if err != nil {
		return nil, nil, err
	}
	if acc == nil || acc.Nonce != msg.Nonce() || acc.Nonce == math.MaxUint64 {
		return nil, nil, nil
	}
	// The charge writes only Balance and Nonce; the origin keeps the rest of the account.
	state.SeedOrigin(vm, sender, acc)
	limit, overflow := u256.MulOverflow(u256.U64(msg.Gas()), *msg.FeeCap())
	if !overflow {
		limit, overflow = u256.AddOverflow(limit, *msg.Value())
	}
	if overflow || acc.Balance.Lt(&limit) {
		return nil, nil, nil
	}
	charge := u256.Mul(u256.U64(result.ExecutionResult.ReceiptGasUsed), *msg.GasPrice())
	if result.ExecutionResult.Err == nil {
		charge = u256.Add(charge, *msg.Value())
	}
	if ws == nil {
		ws = &state.WriteSet{}
	}
	ws.SetBalance(sender, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: sender, Path: state.BalancePath, Version: version},
		Val:         u256.Sub(acc.Balance, charge),
	})
	ws.SetNonce(sender, &state.VersionedWrite[uint64]{
		WriteHeader: state.WriteHeader{Address: sender, Path: state.NoncePath, Version: version},
		Val:         acc.Nonce + 1,
	})
	// A run that skipped the transfer frame left the recipient credit to validation.
	if to := msg.To(); !to.IsNil() && to != sender && result.ExecutionResult.Err == nil && !msg.Value().IsZero() {
		_, deferred := result.DeferredCredits[to]
		if _, credited := result.TxOut.GetBalance(to); !credited && !deferred {
			recipient, err := reader.ReadAccountData(to)
			if err != nil {
				return nil, nil, err
			}
			if recipient == nil || !recipient.CodeHash.IsEmpty() {
				return nil, nil, nil
			}
			credit, overflow := u256.AddOverflow(recipient.Balance, *msg.Value())
			if overflow {
				return nil, nil, nil
			}
			state.SeedOrigin(vm, to, recipient)
			ws.SetBalance(to, &state.VersionedWrite[uint256.Int]{
				WriteHeader: state.WriteHeader{Address: to, Path: state.BalancePath, Version: version},
				Val:         credit,
			})
		}
	}
	return ws, acc, nil
}

type blockExecMetrics struct {
	BlockCount atomic.Int64
	Duration   blockDuration
}

func newBlockExecMetrics() *blockExecMetrics {
	return &blockExecMetrics{
		Duration: blockDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
	}
}

type blockDuration struct {
	atomic.Int64
	Ema *metrics.EMA[time.Duration]
}

func (d *blockDuration) Add(i time.Duration) {
	d.Int64.Add(int64(i))
	d.Ema.Update(i)
}

type execRequest struct {
	blockNum   uint64
	blockHash  common.Hash
	gasPool    *protocol.GasPool
	accessList types.BlockAccessList
	// blockContext is the per-block config; the executor builds the block's tasks from
	// it on init (txIndex -1..len(Txs)), skipping those at or below initialTxNum (catch-up).
	blockContext *exec.BlockContext
	firstTxNum   uint64
	initialTxNum uint64
	consumers    *resultStream
	profile      bool
	exhausted    *ErrLoopExhausted
	balSidecar   *types.BlockAccessListSidecar
}

// taskSlot is the executor-owned per-task home for a task's IO and result. The
// executor manages borrow/recycle of the IO buffers in one place — a buffer grows
// only when a second incarnation is in flight before the prior one is consumed.
type taskSlot struct {
	reads     *state.ReadSet
	writes    *state.WriteSet
	result    *execResult
	finalized *execResult
}

// slotTxIO is the task-backed state.TxIO: reads and writes come straight from the
// slots, so the executor exposes its per-tx IO to the BAL / parent-state / dep-graph
// consumers without exporting a VersionedIO. Addressed by block-TxIndex via taskIndexOf.
type slotTxIO struct {
	be *blockExecutor
}

func (be *blockExecutor) txIO() state.TxIO { return slotTxIO{be} }

func (s slotTxIO) Len() int {
	if len(s.be.tasks) == 0 {
		return 0
	}
	return s.be.tasks[len(s.be.tasks)-1].Version().TxIndex + 2
}

func (s slotTxIO) ReadSet(txIndex int) state.ReadSet {
	if i := s.be.taskIndexOf(txIndex); i >= 0 && i < len(s.be.slots) {
		if r := s.be.slots[i].reads; r != nil {
			return *r
		}
	}
	return state.ReadSet{}
}

func (s slotTxIO) WriteSet(txIndex int) *state.WriteSet {
	if i := s.be.taskIndexOf(txIndex); i >= 0 && i < len(s.be.slots) {
		return s.be.slots[i].writes
	}
	return nil
}

func (s slotTxIO) VersionMap() *state.VersionMap {
	if s.be.blockState == nil {
		return nil
	}
	return s.be.blockState.VersionMap
}

func (be *blockExecutor) ioCounts() (reads, writes int64) {
	for i := range be.slots {
		if be.slots[i].reads != nil {
			reads += int64(be.slots[i].reads.Len())
		}
		if be.slots[i].writes != nil {
			writes += int64(be.slots[i].writes.Count())
		}
	}
	return
}

type blockExecutor struct {
	sync.Mutex
	blockNum   uint64
	blockHash  common.Hash
	balSidecar *types.BlockAccessListSidecar

	tasks []*exec.TxTask

	// slots is the executor-owned per-task home for everything the executor tracks
	// about one task — reads, writes, result, and the storage lifecycle.
	slots []taskSlot

	// Execution tasks stores the state of each execution task
	execTasks execStatusList

	// Validate tasks stores the state of each validation task
	validateTasks execStatusList

	// Publish tasks stores the state tasks ready for publication
	publishTasks execStatusList

	// Multi-version map
	blockState *state.BlockState

	// Time records when the parallel execution starts
	begin time.Time

	// Enable profiling
	profile bool

	// Stats for debugging purposes
	cntSpecExec, cntValidationFail int
	// cntFinalizeReval counts stale committed readers caught by the unconditional
	// finalize re-validation (R12a) — the ones dirty-tracking would have missed.
	cntFinalizeReval int
	// cntExec counts every worker execution attempt, including in-pool reruns that
	// reuse the task with no new scheduler dispatch; cntKept counts the first run of
	// each tx (incarnation 0), so cntExec-cntKept is the exact re-run count; cntAbort
	// counts runs voided by reading an in-flight write. All are incremented by the
	// concurrent pool workers, so atomic unlike the apply-loop-only counters above.
	cntExec  atomic.Int64
	cntKept  atomic.Int64
	cntAbort atomic.Int64

	// blockExecutionGasUsed and blockStateGasUsed are tracked separately so
	// blockGasUsed = max(execution, state) matches EIP-8037 / EIP-7778 block-level
	// accounting and equals the builder's header.GasUsed via protocol.SetGasUsed.
	blockExecutionGasUsed uint64
	blockStateGasUsed     uint64
	blockGasUsed          uint64
	blobGasUsed           uint64
	gasPool               *protocol.GasPool

	execFailed []int

	// Stores the execution statistics for the last incarnation of each task
	stats map[int]ExecutionStat

	consumers *resultStream // fan-out to the apply loop + commitment calculator

	execStarted time.Time
	result      *blockResult
	applyCount  int
	exhausted   *ErrLoopExhausted

	// execCpuNanos sums exec CPU across ALL incarnations (NEWPAYLOAD_PHASES only)
	// for worker-occupancy attribution vs the npWait/npProc wall.
	execCpuNanos atomic.Int64

	// coinbase is the block's fee recipient, cached from the first tx result so
	// dependency-ordered validation can gate coinbase readers.
	coinbase accounts.Address

	// coinbaseFlushedUpTo is the contiguous tx prefix whose fee tips the calcFees
	// sweep has flushed to the versionMap. Coinbase readers gate on it; -1 == none.
	coinbaseFlushedUpTo int

	// writeChangedPrev holds the PREVIOUS write-set of a tx whose re-executed
	// write-set differs from the incarnation its dependents were validated against.
	// The old set is needed alongside the new one so a dependent that read a key the
	// new incarnation DROPPED is still re-checked.
	writeChangedPrev map[int]*state.WriteSet
	// readerByAddr: reverse index (address -> readers with the paths they read) so a
	// published write re-checks only txs that read a written path of its address, not
	// every later task. A per-cell index costs several map operations per read on the
	// serial execLoop; the exact cell is checked against the reader's read set instead.
	readerByAddr map[accounts.Address][]addrReader

	// committedFrontier is the highest contiguous finalized task (== coinbaseFlushedUpTo).
	// Fan-out: each worker waits for its actual dependency target, not the linear
	// predecessor. wakeAt maps a frontier value to its waiters; finalizing task F
	// re-queues exactly wakeAt[F] on the pool (directed, no broadcast).
	committedFrontier atomic.Int64
	wakeMu            sync.Mutex
	wakeAt            map[int][]*poolTask
	// wakeValidated maps a task to the named re-runs waiting for it to validate; a
	// waiter continues once the task's writes go Validated (signalValidated).
	wakeValidated map[int][]*poolTask
	// poolTasks[i] is task i's pool state. After sending its result a task is parked
	// (no goroutine); the committed-dependent re-check re-queues it to re-execute.
	poolTasks []*poolTask
	pool      *taskPool
	// runInc[i] is the highest incarnation ever RUN for task i, enforcing that each
	// execution uses a strictly ascending incarnation. Init -1.
	runInc            []atomic.Int64
	noDeferredCredits []atomic.Bool
	// selfLoopDispatched guards against re-dispatching a task the self-loop worker
	// already owns: the worker owns all re-execution, so the scheduler dispatches
	// each task exactly once. Touched only on the exec-loop goroutine.
	selfLoopDispatched map[int]bool
}

// readyForDepOrderValidation decides whether tx may be validated out of contiguous
// order: exec-complete and not already validated. The self-loop worker only sends a
// result once its read-set re-validates, so no dependency/coinbase gate is needed.
func (be *blockExecutor) readyForDepOrderValidation(tx int) bool {
	if !be.execTasks.checkComplete(tx) || be.validateTasks.checkComplete(tx) {
		return false
	}
	return true
}

// sendResult fans out an applyResult to every registered consumer. The
// backpressure, mustDeliver and closed-channel semantics live in the registry.
func (be *blockExecutor) sendResult(ctx context.Context, r applyResult, mustDeliver bool) error {
	return be.consumers.publish(ctx, r, mustDeliver)
}

func newBlockExec(blockNum uint64, blockHash common.Hash, gasPool *protocol.GasPool, accessList types.BlockAccessList, consumers *resultStream, profile bool, exhausted *ErrLoopExhausted) *blockExecutor {
	blockState := state.NewPooledBlockState(accessList)
	blockState.SeedAddresses()
	be := &blockExecutor{
		blockNum:            blockNum,
		blockHash:           blockHash,
		begin:               time.Now(),
		stats:               map[int]ExecutionStat{},
		blockState:          blockState,
		profile:             profile,
		consumers:           consumers,
		gasPool:             gasPool,
		exhausted:           exhausted,
		coinbaseFlushedUpTo: -1,
		writeChangedPrev:    map[int]*state.WriteSet{},
		readerByAddr:        map[accounts.Address][]addrReader{},
		selfLoopDispatched:  map[int]bool{},
		wakeAt:              map[int][]*poolTask{},
		wakeValidated:       map[int][]*poolTask{},
	}
	be.committedFrontier.Store(-1)
	return be
}

// indexReads records taskIdx as a reader of every address and path in rs. Entries and path
// bits only accumulate across incarnations, so the mask over-approximates the latest read
// set; the DependsOn re-check filters stale entries at the cost of a redundant check.
func (be *blockExecutor) indexReads(taskIdx int, rs state.ReadSet) {
	rs.RangeFullHeaders(func(a accounts.Address, p state.AccountPath, _ accounts.StorageKey, hdr state.ReadHeader) bool {
		paths := hdr.DependencyMask(p)
		l := be.readerByAddr[a]
		i, found := slices.BinarySearchFunc(l, taskIdx, cmpReaderTx)
		if found {
			l[i].paths |= paths
		} else {
			be.readerByAddr[a] = slices.Insert(l, i, addrReader{taskIdx, paths})
		}
		return true
	})
}

type addrReader struct {
	tx    int
	paths uint16
}

// A path of 16 or more would make pathBit 0 and hide its readers from every writer.
const _ uint16 = 1 << state.CreateContractPath

func pathBit(p state.AccountPath) uint16 { return 1 << p }

func cmpReaderTx(r addrReader, tx int) int { return cmp.Compare(r.tx, tx) }

// dispatchWindow bounds how far past the commit frontier a block dispatches tasks.
func dispatchWindow(workers int) int {
	return min(128, max(32, 8*workers))
}

// readersAbove returns the readers in the ascending list l that are > tx.
func readersAbove(l []addrReader, tx int) []addrReader {
	i, _ := slices.BinarySearchFunc(l, tx+1, cmpReaderTx)
	return l[i:]
}

// invalidBlockResult wraps a block-validity failure as a *blockResult carrying Err.
// Returning this (rather than (nil, err)) lets the apply loop see the block
// completed with a rejection rather than treating the dangling tx-results as a
// silent miss.
func (be *blockExecutor) invalidBlockResult(err error) *blockResult {
	return &blockResult{
		BlockNum:  be.blockNum,
		BlockHash: be.blockHash,
		Err:       err,
	}
}

// operationalBlockResult carries an infrastructure failure (transient read/roTx
// error, worker panic) that must fail the stage retryably rather than condemn
// the block. Err is left unwrapped by ErrInvalidBlock so the apply loop routes
// it through cancelOperational.
func (be *blockExecutor) operationalBlockResult(err error) *blockResult {
	return &blockResult{
		BlockNum:    be.blockNum,
		BlockHash:   be.blockHash,
		Err:         err,
		Operational: true,
	}
}

// finalizeValidatedTx runs the in-order finalize tail for a validated tx: receipt
// cumulative-gas offsets, block-gas accounting, finalize, write normalization, and
// queueing for publish. stateReader is the loop-shared reader, lazily created here
// when nil. Returns a non-nil *blockResult (or error) when the block must be
// rejected; (nil, nil) on success.
func (be *blockExecutor) finalizeValidatedTx(pe *parallelExecutor, applyTx kv.TemporalTx, tx int, txTask *exec.TxTask, txResult *execResult, txVersion state.Version, stateReader *state.StateReader) (*blockResult, error) {
	be.slots[tx].finalized = txResult

	// Chaos injection fires here, at the in-order finalize of the last valid
	// incarnation — never on a speculative execution that Block-STM may discard — so
	// an induced failure is deterministic and attributable rather than lost in
	// re-execution churn. A task panic is an executor fault, routed operationally
	// (not a block verdict); the random consensus fault is a block-invalid verdict.
	if pe.enableChaosMonkey && pe.chaosFaults.TaskPanic != nil {
		return be.operationalBlockResult(fmt.Errorf("exec task panic: %w", pe.chaosFaults.TaskPanic)), nil
	}
	if pe.cfg.syncCfg.ChaosMonkey && pe.enableChaosMonkey {
		if chaosErr := chaos_monkey.ThrowRandomConsensusError(false, txVersion.TxIndex, pe.cfg.badBlockHalt, txResult.Err); chaosErr != nil {
			pe.logger.Warn("[" + pe.logPrefix + "] monkey in consensus")
			return be.invalidBlockResult(chaosErr), nil
		}
	}

	var cumulativeGasUsed uint64
	var firstLogIndex uint32
	if txVersion.TxIndex > 0 && !txTask.IsBlockEnd() {
		if tx > 0 {
			// In-order finalization guarantees the previous regular tx already has its
			// receipt; a miss would persist corrupted offsets, so fail loudly.
			prevRes := be.slots[tx-1].finalized
			if prevRes == nil || prevRes.Receipt == nil {
				return nil, fmt.Errorf("parallel exec: missing finalized receipt for tx %d (task %d) in block %d", txVersion.TxIndex-1, tx-1, be.blockNum)
			}
			cumulativeGasUsed = prevRes.Receipt.CumulativeGasUsed
			firstLogIndex = prevRes.Receipt.FirstLogIndexWithinBlock + uint32(len(prevRes.Receipt.Logs))
		} else {
			cumGasUsed, cumBlobGasUsed, logIndexAfterTx, err := rawtemporaldb.ReceiptAsOf(applyTx, txVersion.TxNum)
			if err != nil {
				return nil, err
			}
			cumulativeGasUsed = cumGasUsed
			firstLogIndex = logIndexAfterTx
			be.blobGasUsed = cumBlobGasUsed
		}
	}

	if txn := txTask.Tx(); txn != nil {
		limits, err := protocol.TransactionGasLimits(txn, txTask.Rules().IsAmsterdam)
		if err != nil {
			return be.invalidBlockResult(fmt.Errorf("%w: invalid transaction gas limits at block=%d txIdx=%d: %w", rules.ErrInvalidBlock, be.blockNum, txVersion.TxIndex, err)), nil
		}
		if err := protocol.CheckBlockGasInclusion(be.gasPool, limits.Execution, limits.State, txn.GetBlobGas()); err != nil {
			return be.invalidBlockResult(fmt.Errorf("%w: block gas used overflow at block=%d txIdx=%d: %w", rules.ErrInvalidBlock, be.blockNum, txVersion.TxIndex, err)), nil
		}
	}

	if err := be.gasPool.ConsumeExecution(txResult.ExecutionResult.BlockExecutionGasUsed); err != nil {
		return be.invalidBlockResult(fmt.Errorf("%w, block=%d: block execution gas overflow", rules.ErrInvalidBlock, be.blockNum)), nil
	}
	if err := be.gasPool.ConsumeState(txResult.ExecutionResult.BlockStateGasUsed); err != nil {
		return be.invalidBlockResult(fmt.Errorf("%w, block=%d: block state gas overflow", rules.ErrInvalidBlock, be.blockNum)), nil
	}

	if txTask.Tx() != nil {
		blobGasUsed := txTask.Tx().GetBlobGas()
		if err := be.gasPool.SubBlobGas(blobGasUsed); err != nil {
			return be.invalidBlockResult(fmt.Errorf("%w, block=%d blob gas used overflow: %w", rules.ErrInvalidBlock, be.blockNum, err)), nil
		}
		be.blobGasUsed += blobGasUsed
	}

	if *stateReader == nil {
		if txTask.IsHistoric() {
			*stateReader = pe.prevBlockBase(state.NewHistoryReaderV3WithSharedDomains(applyTx, pe.domainsRead(), txTask.Version().TxNum), be.blockNum)
		} else {
			// finalize reads sd.mem for the committed base; the TransactionState's versionMap
			// composes the intra-block view.
			*stateReader = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), be.blockNum)
		}
	}

	_, addReads, finalizeWrites, err := txResult.finalize(cumulativeGasUsed, firstLogIndex, pe.cfg.engine, be.blockState.VersionMap, *stateReader)
	if err != nil {
		return nil, err
	}
	addWrites := finalizeWrites

	// Merge any additional reads/writes produced during finalize (fee calc, post apply, etc)
	if addReads.Len() > 0 {
		existing := be.slotReads(txVersion.TxIndex)
		existing.MergeFrom(addReads)
		be.recordReads(txVersion, existing)
	}
	if !addWrites.IsEmpty() {
		// Merge finalization writes with existing execution writes.
		existingWrites := be.slotWrites(txVersion.TxIndex)
		merged := existingWrites.Merge(addWrites)
		be.recordWrites(txVersion, merged)

		// Flush the merged writes (including fee changes) so subsequent per-tx
		// finalizations see the full post-tx state via the versionMap fallback chain.
		be.blockState.FlushWrites(merged, true)
	}

	// A read-only versionMap-slice view over the tx's raw write-set; apply and
	// the calculator resolve each account's base from the versionMap.
	rawWrites, err := state.WithoutVanished(be.slotWrites(txVersion.TxIndex), be.blockState.VersionMap, txVersion.TxIndex, txTask.Rules().IsAmsterdam, *stateReader)
	if err != nil {
		return nil, err
	}
	txResult.writes = state.NewVersionMapWriteView(rawWrites, be.blockState.VersionMap, txVersion.TxIndex)

	// Snapshot before pushing so the publish loop can't see a later incarnation if
	// be.slots[tx].result is overwritten by a concurrent worker.
	be.slots[tx].finalized = txResult
	txResult.cumulativeBlobGasUsed = be.blobGasUsed
	be.publishTasks.pushPending(tx)
	return nil, nil
}

// advanceCoinbaseAndFinalize runs the in-order tail over the contiguous validated
// prefix not yet finalized. For each tx it computes the calcFees coinbase credit
// (flushing the tip and advancing coinbaseFlushedUpTo, which coinbase readers gate
// on), then runs the finalize tail. Both need the contiguous validated prefix:
// The finalize tail needs the predecessor's receipt.
func (be *blockExecutor) advanceCoinbaseAndFinalize(pe *parallelExecutor, applyTx kv.TemporalTx, stateReader *state.StateReader) (*blockResult, error) {
	maxValidated := be.validateTasks.maxComplete()
	for tx := be.coinbaseFlushedUpTo + 1; tx <= maxValidated; tx++ {
		// Use the validated snapshot, not be.slots[tx].result: a concurrent worker may
		// have overwritten be.slots[tx].result with a later incarnation between passes.
		txTask := be.tasks[tx]
		txResult := be.slots[tx].finalized
		txVersion := txResult.TxTask.Version()

		// Authoritative re-validation at the finalize boundary: every predecessor
		// < tx is now final, so this is the last point a stale read can be caught. A
		// write is valid only if its read-set still matches the final predecessor
		// state, so re-validate every tx here rather than trusting dirty-tracking to
		// have flagged it (the incarnation frontier cannot guarantee that completeness
		// under concurrent re-run publication). If stale, un-commit and stop the sweep;
		// the fixpoint loop re-executes it.
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() && txResult.Err == nil {
			if !be.validateNow(txVersion.TxIndex) {
				be.cntFinalizeReval++
				if onFinalizeReval != nil {
					onFinalizeReval()
				}
				be.validateTasks.clearComplete(tx)
				be.signalSelfLoopReexec(tx, tx-1)
				break
			}
		}
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() && txResult.Err == nil {
			taskVer := txResult.TxTask
			if *stateReader == nil {
				if txTask.IsHistoric() {
					*stateReader = pe.prevBlockBase(state.NewHistoryReaderV3WithSharedDomains(applyTx, pe.domainsRead(), txTask.Version().TxNum), be.blockNum)
				} else {
					*stateReader = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), be.blockNum)
				}
			}
			var ownedWrites *state.WriteSet // a copy this loop made, so it can be extended in place, unlike the worker's TxOut
			var preFeeWrites *state.WriteSet
			var err error
			if len(txResult.DeferredCredits) > 0 {
				preFeeWrites, err = applyDeferredCredits(txResult.DeferredCredits, txVersion, be.blockState.VersionMap, *stateReader)
				if err != nil {
					return nil, err
				}
				if preFeeWrites == nil {
					be.noDeferredCredits[tx].Store(true)
					be.validateTasks.clearComplete(tx)
					be.signalSelfLoopReexec(tx, tx-1)
					break
				}
			}
			if txTask.ChargesSenderAtValidation(int(txVersion.Incarnation)) {
				var charged *accounts.Account
				preFeeWrites, charged, err = chargeSenderAtValidation(txTask, txResult, txVersion, be.blockState.VersionMap, *stateReader, preFeeWrites)
				if err != nil {
					return nil, err
				}
				if preFeeWrites == nil {
					be.validateTasks.clearComplete(tx)
					be.signalSelfLoopReexec(tx, tx-1)
					break
				}
				// Serial execution reads the sender before charging it; the block access list
				// needs that read to tell a balance spent to zero from a no-op touch.
				reads := be.slotReads(txVersion.TxIndex)
				if sender, err := txTask.TxSender(); err == nil {
					reads.SetBalance(sender, state.VersionedRead[uint256.Int]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: charged.Balance})
					reads.SetNonce(sender, state.VersionedRead[uint64]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: charged.Nonce})
				}
				be.recordReads(txVersion, reads)
			}
			if preFeeWrites != nil {
				be.blockState.FlushWrites(preFeeWrites, false)
				ownedWrites = be.slotWrites(txVersion.TxIndex).Merge(preFeeWrites)
				be.recordWrites(txVersion, ownedWrites)
				// A charge-at-validation sender's gas debit is not in the worker's TxOut, so
				// calcFees' coinbase/burnt override (which reads TxOut) would miss it and credit
				// the fee onto the stale pre-charge balance when the sender is the fee recipient.
				txResult.TxOut = ownedWrites
			}
			tipWrites, err := txResult.calcFees(taskVer, be.blockState.VersionMap, *stateReader, txTask.Rules())
			if err != nil {
				return nil, err
			}
			txResult.DeferredCredits = nil
			if !tipWrites.IsEmpty() {
				// Flush the tip as an Estimate; the whole tx is promoted to Done at the seal point below.
				be.blockState.FlushWrites(tipWrites, false)
				if ownedWrites != nil {
					ownedWrites.MergeFrom(tipWrites)
				} else {
					be.recordWrites(txVersion, be.slotWrites(txVersion.TxIndex).Merge(tipWrites))
				}
			}
		}
		be.coinbaseFlushedUpTo = tx
		// Promote the whole tx Estimate->Done and seal in one step. Done is granted
		// only at the seal frontier, so no committed-dependent re-exec can downgrade a
		// Done cell a reader already consumed, and a later write to a sealed cell trips
		// assertUnsealed. System/init and block-end txs are seal-exempt (final already).
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() {
			be.blockState.Seal(txVersion.TxIndex, be.slotWrites(txVersion.TxIndex))
		}

		if r, ferr := be.finalizeValidatedTx(pe, applyTx, tx, txTask, txResult, txVersion, stateReader); ferr != nil || r != nil {
			return r, ferr
		}
		be.signalCommitted(tx)
	}
	return nil, nil
}

// signalCommitted advances the commit frontier to tx and wakes exactly the tasks
// waiting for that frontier value — directed, no broadcast.
func (be *blockExecutor) signalCommitted(tx int) {
	be.wakeMu.Lock()
	be.committedFrontier.Store(int64(tx))
	waiters := be.wakeAt[tx]
	waiters = append(waiters, be.wakeValidated[tx]...)
	delete(be.wakeAt, tx)
	delete(be.wakeValidated, tx)
	be.wakeMu.Unlock()
	for _, pt := range waiters {
		be.pool.push(pt)
	}
}

// signalSelfLoopReexec re-queues the parked task of an already-sent tx to
// re-execute after target, or latches the request when the task is still running.
func (be *blockExecutor) signalSelfLoopReexec(tx, target int) {
	pt := be.poolTasks[tx]
	if pt == nil {
		return
	}
	pt.mu.Lock()
	if pt.fin {
		pt.mu.Unlock()
		return
	}
	if pt.parked {
		pt.parked = false
		target, _ = pt.rerunTarget(target)
		pt.mu.Unlock()
		be.pool.pe.reruns[rerunInvalid].Add(1)
		if !be.requeueAt(tx, target, pt, be.wakeAt) {
			be.pool.push(pt)
		}
		return
	}
	if !pt.pending || target > pt.pendingTarget {
		pt.pendingTarget = target
	}
	pt.pending = true
	pt.mu.Unlock()
}

// signalValidated wakes the named re-runs waiting for tx: its writes are now
// Validated, which a reader continues on.
func (be *blockExecutor) signalValidated(tx int) {
	be.wakeMu.Lock()
	waiters := be.wakeValidated[tx]
	delete(be.wakeValidated, tx)
	be.wakeMu.Unlock()
	for _, pt := range waiters {
		be.pool.push(pt)
	}
}

func (be *blockExecutor) finishTask(tx int) {
	if pt := be.poolTasks[tx]; pt != nil {
		pt.mu.Lock()
		pt.fin = true
		pt.parked = false
		pt.mu.Unlock()
	}
}

func (be *blockExecutor) frontier() int {
	return int(be.committedFrontier.Load())
}

// dispatchLimit is the last task that dispatch may enqueue now. It is at most window tasks past
// the commit frontier, so results arrive close to block order and the per-result reader scans
// stay short.
func (be *blockExecutor) dispatchLimit(workers int) int {
	return min(len(be.tasks)-1, be.frontier()+dispatchWindow(workers))
}

// requeueAt registers pt in queue (wakeAt or wakeValidated) under target. Returns
// false when the frontier is already there; the caller then continues in place.
func (be *blockExecutor) requeueAt(tx, target int, pt *poolTask, queue map[int][]*poolTask) bool {
	be.checkWaitTarget(tx, target)
	be.wakeMu.Lock()
	defer be.wakeMu.Unlock()
	if int(be.committedFrontier.Load()) >= target {
		return false
	}
	queue[target] = append(queue[target], pt)
	return true
}

func (be *blockExecutor) checkWaitTarget(tx, target int) {
	// A target beyond the last task can never be signalled — the worker would park
	// forever. That means a versionMap (block-TxIndex) dependency reached here
	// without a taskIndexOf translation; fail loud at the exact site.
	if target >= len(be.tasks) {
		panic(fmt.Sprintf("[self-loop] block %d: park target %d out of task range [-1,%d) for task %d — "+
			"a dependency reached requeueAt in versionMap space (missing taskIndexOf translation); "+
			"block start TxIndex=%d", be.blockNum, target, len(be.tasks), tx, be.tasks[0].Version().TxIndex))
	}
	// Invariant: a task never waits for a HIGHER task — a forward dependency the
	// in-order frontier can never satisfy (deadlock). Fail loud.
	if target > tx {
		panic(fmt.Sprintf("[self-loop] block %d: task %d waiting for HIGHER target %d (forward dependency — invariant violation); "+
			"block start TxIndex=%d", be.blockNum, tx, target, be.tasks[0].Version().TxIndex))
	}
}

// revalidateCommittedDependents re-checks changedTx's committed-but-not-published
// dependents against the current versionMap: a still-valid tx stays committed so
// maxValidated does not regress; one that now fails is un-committed and re-queued,
// cascading to its own dependents. Published txs are excluded (already streamed to
// commitment). A dependent is any committed tx reading a key in changedTx's OLD ∪
// NEW write-set — NEW for added/revalued keys, OLD for dropped ones. oldWrites is
// nil for a validation failure (no prior incarnation).
func (be *blockExecutor) revalidateCommittedDependents(changedTx int, oldWrites *state.WriteSet) {
	newWrites := be.slots[changedTx].writes
	for _, tx := range be.revalCandidates(changedTx, newWrites, oldWrites) {
		if !be.validateTasks.checkComplete(tx) || be.publishTasks.checkComplete(tx) {
			continue
		}
		rs := be.slots[tx].reads
		if rs == nil {
			continue
		}
		hasDep := state.HasReadDep(newWrites, *rs) || (oldWrites != nil && state.HasReadDep(oldWrites, *rs))
		// A task past the coinbase/finalize frontier is final: un-committing it would
		// leave coinbaseFlushedUpTo ahead of maxValidated and the sweep could never
		// re-finalize it (permanent stall). The finalize→publish window makes this
		// reachable.
		if tx <= be.coinbaseFlushedUpTo {
			continue
		}
		if !hasDep {
			continue
		}
		txResult := be.slots[tx].finalized
		if txResult == nil {
			continue
		}
		txVersion := txResult.TxTask.Version()
		valid, blocker := be.validateWithBlocker(txVersion.TxIndex)
		if valid {
			continue
		}
		be.cntValidationFail++
		be.execFailed[tx]++
		be.validateTasks.clearComplete(tx)
		// Signal the parked worker to re-execute in place; leave execTasks complete so
		// the re-sent result re-validates without going through the dispatch path.
		be.signalSelfLoopReexec(tx, blocker)
	}
}

// revalCandidates returns the task indices > changedTx to re-check: the readers the
// reverse index records for changedTx's changed keys (new ∪ old write-sets), sorted
// ascending so the cascade order matches the scan.
func (be *blockExecutor) revalCandidates(changedTx int, newWrites, oldWrites *state.WriteSet) []int {
	set := map[int]struct{}{}
	seen := map[accounts.Address]struct{}{}
	add := func(ws *state.WriteSet, skipBALSeeded bool) {
		if ws == nil {
			return
		}
		for h := range ws.AllHeaders() {
			if skipBALSeeded && h.Path.BALSeeded() {
				continue
			}
			if _, ok := seen[h.Address]; ok {
				continue
			}
			seen[h.Address] = struct{}{}
			for _, r := range readersAbove(be.readerByAddr[h.Address], changedTx) {
				set[r.tx] = struct{}{}
			}
		}
	}
	// A BAL-seeded cell the tx still writes already holds its final value, so a reader of
	// it stays valid; a wrong BAL fails the block. A dropped write may not be in the BAL,
	// so its readers are always re-checked.
	add(newWrites, be.blockState.HasBAL)
	add(oldWrites, false)
	return slices.Sorted(maps.Keys(set))
}

// validateWithBlocker re-validates tx's read set and, when stale, names the highest stale
// writer to wait for: the re-run then depends on its writer and re-runs as soon as that writer
// validates, instead of waiting for the whole lower prefix to commit. Falls back to tx-1 when
// the scan named no writer.
func (be *blockExecutor) validateWithBlocker(txIdx int) (bool, int) {
	rs := be.slotReads(txIdx)
	if rs == nil {
		return true, be.taskIndexOf(txIdx) - 1
	}
	stale, blocker, scanned := be.staleReadSet(txIdx, *rs)
	if !scanned || blocker < 0 {
		blocker = be.taskIndexOf(txIdx) - 1
	}
	return !stale, blocker
}

func (be *blockExecutor) validateNow(txIdx int) bool {
	rs := be.slotReads(txIdx)
	if rs == nil {
		return true
	}
	return be.blockState.ValidateReadSet(txIdx, *rs,
		func(rv, wv state.Version) state.VersionValidity {
			if rv != wv {
				return state.VersionInvalid
			}
			return state.VersionValid
		}, false, "") == state.VersionValid
}

// runDepOrderValidation is the dependency-ordered validation pass. It finalizes the
// contiguous validated-but-not-finalized prefix, then validates the dependency-ready
// txs out of order, committing each or cascading a re-validation of successors on
// failure. It does NOT use the contiguous VersionTooEarly gate (inherently in-order,
// would block every out-of-order tx); read stability for base reads is instead
// enforced by the write-change re-validation in nextResult.
func (be *blockExecutor) runDepOrderValidation(pe *parallelExecutor, applyTx kv.TemporalTx, stateReader *state.StateReader) (*blockResult, error) {
	// Run to a fixpoint: advancing the frontier at the end of a pass can unblock more
	// txs, which would otherwise wait for a worker result that may never arrive once
	// the pipeline drains (the dep-order hang). Loop until a pass validates nothing
	// and the frontier is stable.
	for {
		beforeCb := be.coinbaseFlushedUpTo
		if r, ferr := be.advanceCoinbaseAndFinalize(pe, applyTx, stateReader); ferr != nil || r != nil {
			return r, ferr
		}

		toValidate := be.validateTasks.takePendingWhere(func(t int) bool {
			return be.readyForDepOrderValidation(t)
		})

		for _, tx := range toValidate {
			txResult := be.slots[tx].result
			txVersion := txResult.TxTask.Version()

			// Validation is unconditional: a verdict also depends on the unstamped origin layer, so a quiet
			// write stamp does not imply an unchanged read set.
			valid, blocker := be.validateWithBlocker(txVersion.TxIndex)

			if valid {
				// A regular OCC tx's writes go Validated here, not Done: a reader
				// continues on them (early break) but they stay revertible until the
				// in-order seal promotes them to Done. System and block-end txs are
				// seal-exempt and final now.
				if txVersion.TxIndex < 0 || be.tasks[tx].IsBlockEnd() {
					be.blockState.MarkWritesComplete(be.slotWrites(txVersion.TxIndex))
				} else {
					be.blockState.MarkWritesValidated(be.slotWrites(txVersion.TxIndex), be.isFeeRecipient(txResult))
				}
				be.validateTasks.markComplete(tx)
				be.signalValidated(tx)
				be.slots[tx].finalized = txResult
				// This tx's writes are now flushed. A committed dependent may have
				// validated earlier against the pre-flush state (reading a key from base,
				// or against an older incarnation carried in writeChangedPrev), so
				// re-check dependents against both the new and old write-sets.
				prev, ok := be.writeChangedPrev[tx]
				if ok {
					delete(be.writeChangedPrev, tx)
				}
				be.revalidateCommittedDependents(tx, prev)
				continue
			}

			be.cntValidationFail++
			be.execFailed[tx]++
			be.validateTasks.clearInProgress(tx)
			be.revalidateCommittedDependents(tx, nil)
			// Signal the parked worker whose stale verdict we rejected to re-exec in
			// place; leave execTasks complete so the re-sent result re-validates
			// without going through the dispatch path.
			be.signalSelfLoopReexec(tx, blocker)
		}

		if r, ferr := be.advanceCoinbaseAndFinalize(pe, applyTx, stateReader); ferr != nil || r != nil {
			return r, ferr
		}
		// Fixpoint reached: this pass validated nothing and the frontier did not
		// advance, so no further validation can proceed without a fresh worker result.
		if len(toValidate) == 0 && be.coinbaseFlushedUpTo == beforeCb {
			return nil, nil
		}
	}
}

func (be *blockExecutor) nextResult(ctx context.Context, pe *parallelExecutor, res *exec.TxResult, applyTx kv.TemporalTx) (result *blockResult, err error) {
	task := res.TxTask

	tx := task.Index
	if be.publishTasks.checkComplete(tx) {
		if res.Err != nil {
			pe.logger.Warn("[parallel] dropped a failed result for a published tx", "block", be.blockNum, "tx", res.Version().TxIndex, "incarnation", res.Version().Incarnation, "err", res.Err)
		} else {
			pe.logger.Debug("[parallel] dropped a result for a published tx", "block", be.blockNum, "tx", res.Version().TxIndex, "incarnation", res.Version().Incarnation)
		}
		return nil, nil
	}
	be.slots[tx].result = &execResult{TxResult: res}
	if res.Err != nil {
		// The worker sends an error only after executing against the full committed
		// prefix, so it is authoritative. Surface through blockResult.Err, not
		// (nil, err) which would race the channel-close check. An infrastructure
		// failure (Operational) fails the stage retryably; anything else is a
		// block-validity verdict.
		txVersion := res.Version()
		if res.Operational {
			return be.operationalBlockResult(fmt.Errorf("could not apply tx %d:%d [%d:%v]: %w", be.blockNum, txVersion.TxIndex, txVersion.TxNum, task.TxHash(), res.Err)), nil
		}
		return be.invalidBlockResult(fmt.Errorf("%w: could not apply tx %d:%d [%d:%v]: %w", rules.ErrInvalidBlock, be.blockNum, txVersion.TxIndex, txVersion.TxNum, task.TxHash(), res.Err)), nil
	}

	txVersion := res.Version()

	be.recordReads(txVersion, res.TxIn)
	be.indexReads(tx, *res.TxIn)

	if res.Version().Incarnation == 0 {
		be.recordWrites(txVersion, res.TxOut)
	} else {
		prevWrites := be.slotWrites(txVersion.TxIndex)
		// A write this run added or dropped relative to the previous one changes what a
		// committed dependent saw; HasNewWrite in both directions catches added and dropped.
		hasWriteChange := res.TxOut.HasNewWrite(prevWrites) || prevWrites.HasNewWrite(res.TxOut)

		be.recordWrites(txVersion, res.TxOut)

		if hasWriteChange {
			// Defer dependent re-validation until this tx's new writes are
			// flushed during validation (they aren't in the versionMap yet).
			if _, ok := be.writeChangedPrev[tx]; !ok {
				be.writeChangedPrev[tx] = prevWrites
			}
		}
	}

	if dbg.TraceTransactionIO && dbg.TraceTx(be.blockNum, txVersion.TxIndex) {
		tracePrefix := fmt.Sprintf("%d (%d.%d)", be.blockNum, txVersion.TxIndex, txVersion.Incarnation)
		fmt.Println(tracePrefix, "RD", be.slotReads(txVersion.TxIndex).Len(), "WRT", be.slotWrites(txVersion.TxIndex).Count())
		be.slotReads(txVersion.TxIndex).TraceReads(tracePrefix)
		for h := range be.slotWrites(txVersion.TxIndex).AllHeaders() {
			fmt.Println(tracePrefix, "WRT", h.String())
		}
	}

	be.validateTasks.pushPending(tx)
	// A re-executed self-loop result already has execTasks complete (only its
	// validation was cleared); markComplete would panic on the non-in-progress task,
	// so skip it and let the re-validation below re-commit it.
	if !be.execTasks.checkComplete(tx) {
		be.execTasks.markComplete(tx)
		be.execTasks.removeDependency(tx)
	}

	// do validations ...
	var stateReader state.StateReader

	if r, derr := be.runDepOrderValidation(pe, applyTx, &stateReader); derr != nil || r != nil {
		return r, derr
	}

	maxValidated := be.validateTasks.maxComplete()
	be.scheduleExecution(pe)

	if be.publishTasks.minPending() != -1 {
		toPublish := make(sort.IntSlice, 0, 2)

		for be.publishTasks.minPending() <= maxValidated && be.publishTasks.minPending() >= 0 {
			toPublish = append(toPublish, be.publishTasks.takeNextPending())
		}

		for i := 0; i < len(toPublish); i++ {
			tx := toPublish[i]
			task := be.tasks[tx]
			// Use the finalized snapshot — be.slots[tx].result may have been
			// overwritten by a later incarnation from a concurrent worker.
			result := be.slots[tx].finalized

			applyResult := txResult{
				blockNum:              be.blockNum,
				blockHash:             be.blockHash,
				traceFroms:            result.TraceFroms,
				traceTos:              result.TraceTos,
				txNum:                 task.Version().TxNum,
				rules:                 task.Rules(),
				cumulativeBlobGasUsed: result.cumulativeBlobGasUsed,
			}

			if result.Receipt != nil {
				// EIP-8037 / EIP-7778: block-level gas is max(cum execution, cum state),
				// NOT the sum of per-tx receipt gas — summing receipt gas (which carries
				// refunds and the post-Amsterdam FloorGasCost) bears no fixed relation to
				// header.GasUsed.
				be.blockExecutionGasUsed += result.ExecutionResult.BlockExecutionGasUsed
				be.blockStateGasUsed += result.ExecutionResult.BlockStateGasUsed
				be.blockGasUsed = max(be.blockExecutionGasUsed, be.blockStateGasUsed)
				// Per-tx contribution for progress / uncommittedGas tracking.
				applyResult.blockGasUsed = int64(result.Receipt.GasUsed)

				applyResult.receipt = result.Receipt.Copy()
				applyResult.logs = applyResult.receipt.Logs
				pe.executedGas.Add(int64(applyResult.blockGasUsed))
			}

			be.publishTasks.markComplete(tx)
			// Published: the re-check no longer considers tx, so its parked worker can
			// never be re-signalled — release it. Closing earlier (at finalize) would
			// let a re-check in the finalize→publish window signal an exited worker.
			if tx >= 0 && tx < len(be.poolTasks) {
				be.finishTask(tx)
			}

			// The final task's sets are recorded again at block end, so it is left to the block result.
			finalIndex := be.tasks[len(be.tasks)-1].Version().TxIndex
			if task.Rules().IsAmsterdam && be.tasks[0].Version().TxIndex == -1 {
				applyResult.txIO = be.txIO()
				applyResult.balSealed = min(task.Version().TxIndex+2, finalIndex+1)
			}

			pe.lastExecutedTxNum.Store(int64(applyResult.txNum))
			applyResult.versionMap = be.blockState.VersionMap
			if result.writes != nil {
				applyResult.writes = result.writes
				be.applyCount += applyResult.writes.Count()
			}

			if err := be.sendResult(ctx, &applyResult, false); err != nil {
				return nil, err
			}
		}
	}

	if be.publishTasks.countComplete() == len(be.tasks) && be.execTasks.countComplete() == len(be.tasks) {
		var allDeps map[int]map[int]bool

		var deps state.DAG

		if be.profile {
			allDeps = state.GetDep(be.txIO())
			deps = state.BuildDAG(be.txIO(), pe.logger)
		}

		isPartial := len(be.tasks) > 0 && be.tasks[0].Version().TxIndex != -1

		txTask := be.tasks[len(be.tasks)-1]

		var blockReceipts types.Receipts
		for i := range be.slots {
			// Prefer the finalized snapshot: a worker may overwrite be.slots[i].result
			// with a later receiptless incarnation after finalize set the receipt on
			// be.slots[i].finalized. Falls back to be.slots[i].result when unfinalized.
			txResult := be.slots[i].finalized
			if txResult == nil {
				txResult = be.slots[i].result
			}
			if receipt := txResult.Receipt; receipt != nil {
				blockReceipts = append(blockReceipts, receipt)
			}
		}

		header := txTask.Header
		txs := txTask.Txs

		receiptsComplete := !isPartial
		if isPartial && be.blockNum > 0 && header != nil {
			startTxIndex := be.tasks[0].Version().TxIndex
			blockStartTxNum := be.tasks[0].Version().BlockStartTxNum()
			receiptsComplete = startTxIndex == 0
			if startTxIndex > 0 && len(txs) > 0 {
				priorReceipts, err := pe.reconstructPriorReceipts(ctx, applyTx, header, txs, startTxIndex, blockStartTxNum+1)
				if err != nil {
					pe.logger.Warn("["+pe.logPrefix+"] failed to reconstruct prior receipts for partial block",
						"block", be.blockNum, "startTxIndex", startTxIndex, "err", err)
				} else {
					blockReceipts = append(priorReceipts, blockReceipts...)
					receiptsComplete = true
				}
			}
			// The post-exec validator fills receipt blooms for full blocks but skips
			// partial ones — do it here (the suffix receipts still need blooms).
			receipts.DeriveFields(blockReceipts, be.blockHash)

			if pe.cfg.chainConfig.IsAmsterdam(header.Time) {
				err := state.RequireStateHistory(applyTx.Debug(), blockStartTxNum, be.tasks[0].Version().TxNum)
				var block *types.Block
				if err == nil {
					block, _, err = pe.cfg.blockReader.BlockWithSenders(ctx, applyTx, be.blockHash, be.blockNum)
				}
				if err == nil && block == nil {
					err = fmt.Errorf("block %d %x not found", be.blockNum, be.blockHash)
				}
				var built *state.BlockAccessListBuilder
				if err == nil {
					built, err = bal.RederiveFromHistory(ctx, pe.cfg.chainConfig, pe.cfg.engine, pe.cfg.blockReader, applyTx, block, blockStartTxNum, pe.logger)
				}
				if err == nil {
					_, err = bal.Process(be.balSidecar, header, built, nil, true, pe.cfg.chainConfig.IsBogota(header.Time), pe.cfg.dirs.DataDir, pe.logger)
				}
				if errors.Is(err, rules.ErrInvalidBlock) {
					return be.invalidBlockResult(fmt.Errorf("block %d resumed mid-block: %w", be.blockNum, err)), nil
				}
				if err != nil {
					return be.operationalBlockResult(fmt.Errorf("block %d resumed mid-block: cannot validate its block access list: %w", be.blockNum, err)), nil
				}
			}
		}

		// Block finalize: run engine.Finalize so finalize writes land in the
		// versionMap and the block writeset.
		var finalizeWrites state.WriteSetView
		var blockEndLogs []*types.Log
		if be.blockNum > 0 {
			lastResult := be.slots[len(be.slots)-1].result
			finalTask := be.tasks[len(be.tasks)-1]
			finalVersion := finalTask.Version()

			pe.RLock()
			var reader state.StateReader
			if finalTask.IsHistoric() {
				// Historic finalize chains sd.mem → applyTx so withdrawals see prior-tx in-block writes.
				reader = pe.prevBlockBase(state.NewHistoryReaderV3WithSharedDomains(applyTx, pe.domainsRead(), finalVersion.TxNum), be.blockNum)
			} else {
				reader = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), be.blockNum)
			}
			pe.RUnlock()

			ts := state.NewWithVersionMap(reader, be.blockState.VersionMap).WithTxContext(finalVersion.BlockNum, finalVersion.TxIndex)
			defer ts.Close()
			ts.SetVersion(finalVersion.Incarnation)
			// This fresh finalize state carries no tracer hooks, so pass the BAL-tracer
			// request explicitly: a pre-Amsterdam tracer still needs finalization's
			// access-only addresses recorded.
			balTracer := pe.cfg.vmConfig != nil && pe.cfg.vmConfig.Tracer != nil && pe.cfg.vmConfig.Tracer.OnBlockAccessList != nil
			ts.StartAccessRecording(pe.cfg.chainConfig.IsAmsterdam(header.Time) || balTracer)

			if tt := finalTask; tt != nil {
				// Syscalls share the main ts so their writes land in
				// ts.VersionedWrites and reach finalizeWrites. A separate syscallTS
				// would strand those writes and never feed them to the commitment
				// calculator, producing a wrong trie root when an EIP-7002/7251 SSTORE
				// changes a previously-untouched slot.
				syscallTS := ts

				var chainTx kv.Tx = applyTx
				if overlay := pe.doms.BlockOverlay(); overlay != nil {
					chainTx = overlay.NewReadView(applyTx)
				}
				chainReader := consensuschain.NewReader(pe.cfg.chainConfig, chainTx, pe.cfg.blockReader, pe.logger)
				getHash := protocol.GetHashFnFromChain(tt.Header, chainReader)

				syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
					ret, err := protocol.SysCallContract(contract, data, pe.cfg.chainConfig, syscallTS, tt.Header, pe.cfg.engine, false, *pe.cfg.vmConfig, getHash)
					if err != nil {
						return nil, err
					}
					lastResult.Logs = append(lastResult.Logs, syscallTS.GetRawLogs(tt.TxIndex)...)
					return ret, err
				}

				_, finErr := pe.cfg.engine.Finalize(
					pe.cfg.chainConfig, types.CopyHeader(tt.Header), ts, tt.Uncles, blockReceipts,
					tt.Withdrawals, chainReader, syscall, false, pe.logger,
				)
				// A system-contract read can fail during Finalize and be applied as a
				// zero value without surfacing through finErr; treat it as an
				// infrastructure failure, not an invalid block.
				if stateErr := ts.StateReadError(); stateErr != nil {
					return be.operationalBlockResult(fmt.Errorf("can't finalize block %d: state read: %w", be.blockNum, stateErr)), nil
				}
				if finErr != nil {
					return be.invalidBlockResult(fmt.Errorf("%w: can't finalize block %d: %w", rules.ErrInvalidBlock, be.blockNum, finErr)), nil
				}

				// Block-end logs belong to no receipt, so the per-tx publish loop,
				// which indexes receipt logs only, never sees them. Carry them on the
				// finalize result so the apply loop — now the sole sd.mem writer —
				// indexes them; doing it here on the exec loop would race the apply
				// loop on the NotThreadSafe inverted-index writer.
				blockEndLogs = syscallTS.GetRawLogs(tt.TxIndex)

				be.recordReads(finalVersion, ts.Reads())

				ivw, err := finalizedBlockWrites(ts, tt.Rules(), be.blockNum)
				if err != nil {
					return be.operationalBlockResult(err), nil
				}
				if !ivw.IsEmpty() {
					be.recordWrites(finalVersion, ivw)
					be.blockState.FlushWrites(ivw, true)
				}

				// A read-only versionMap-slice view over the finalize write-set.
				finalizeWrites = state.NewVersionMapWriteView(ivw, be.blockState.VersionMap, finalVersion.TxIndex)
				be.applyCount += finalizeWrites.Count()
			}
		}

		// Send the finalize txResult; the apply loop folds its state writes and
		// indexes its block-end logs at block end. Sent when there are finalize
		// writes OR block-end logs to index (a block-end syscall may emit logs
		// without a net state change).
		if (finalizeWrites != nil && !finalizeWrites.IsEmpty()) || len(blockEndLogs) > 0 {
			lastResult := be.slots[len(be.slots)-1].result
			// The final virtual task has already published its receipt-cache update.
			// Keep the block-end logs separate so folding them does not write receipts.
			if err := be.sendResult(ctx, &txResult{
				blockNum:   be.blockNum,
				blockHash:  be.blockHash,
				txNum:      txTask.Version().TxNum,
				rules:      lastResult.Rules(),
				writes:     finalizeWrites,
				versionMap: be.blockState.VersionMap,
				logs:       blockEndLogs,
				isFinalize: true,
			}, false); err != nil {
				return nil, err
			}
		}

		pe.prevBlocks.PushHead(be.blockNum, txTask.Version().TxNum, be.blockState.VersionMap)

		be.result = &blockResult{
			BlockNum:         be.blockNum,
			BlockTime:        txTask.BlockTime(),
			BlockHash:        txTask.BlockHash(),
			StateRoot:        txTask.BlockRoot(),
			BlockGasUsed:     be.blockGasUsed,
			BlobGasUsed:      be.blobGasUsed,
			lastTxNum:        txTask.Version().TxNum,
			complete:         true,
			isPartial:        isPartial,
			ApplyCount:       be.applyCount,
			TxIO:             be.txIO(),
			Receipts:         blockReceipts,
			receiptsComplete: receiptsComplete,
			Stats:            be.stats,
			Deps:             &deps,
			AllDeps:          allDeps,
			Exhausted:        be.exhausted,
			Header:           header,
			Txs:              txs,
			BAL:              be.balSidecar,
			execStartedAt:    be.execStarted,
			execEndedAt:      time.Now(),
		}
		if !isPartial && len(be.tasks) > 0 && commitmentdb.ParentReadsWanted() && !slices.ContainsFunc(be.tasks, func(t *exec.TxTask) bool { return t.IsHistoric() }) {
			be.result.parentState = parentStateFromReads(be.txIO())
		}
		return be.result, nil
	}

	// Block not yet complete — the caller only acts on complete blockResults.
	return nil, nil
}

func (be *blockExecutor) scheduleExecution(pe *parallelExecutor) {
	if be.poolTasks == nil && len(be.tasks) > 0 {
		be.poolTasks = make([]*poolTask, len(be.tasks))
		be.pool = pe.pool
		be.runInc = make([]atomic.Int64, len(be.tasks))
		be.noDeferredCredits = make([]atomic.Bool, len(be.tasks))
		for i := range be.runInc {
			be.runInc[i].Store(-1)
		}
		be.wakeAt = map[int][]*poolTask{}
		be.wakeValidated = map[int][]*poolTask{}
	}

	maxValidated := be.validateTasks.maxComplete()

	// Queue tasks within the dispatch window; later tasks stay pending until the
	// committed frontier advances.
	dispatch := func() (dispatched int) {
		if be.execTasks.minPending() < 0 {
			return 0
		}
		budget := len(be.tasks)
		lastTx := be.dispatchLimit(pe.workerCount)
		for {
			nextTx := be.execTasks.minPending()
			if nextTx < 0 || nextTx > lastTx {
				break
			}
			if budget <= 0 {
				break
			}
			be.execTasks.takeNextPending()
			isNextValidated := nextTx == maxValidated+1

			// Re-execution reuses the existing pool task, so the scheduler must not
			// create another task for the same transaction.
			if be.selfLoopDispatched[nextTx] {
				dispatched++
				continue
			}
			be.selfLoopDispatched[nextTx] = true
			// The task is already fully configured at build (Index set; the shared
			// BlockContext carries BlockState and DeferFinalization).
			pe.dispatchPoolTask(be, be.tasks[nextTx])
			budget--

			if !isNextValidated {
				be.cntSpecExec++
			}
			dispatched++
		}
		return dispatched
	}

	dispatch()
}

// traceAddr keeps NilAddress (no burn contract) apart from the zero address, which TRACE_ACCOUNTS may name.
func traceAddr(a accounts.Address) bool { return !a.IsNil() && dbg.TraceAccount(a.Value()) }

// takeWorkers returns the parked worker set held in p when it has exactly n workers,
// clearing p so a concurrent run can't take the same set; a set of the wrong size is
// closed and nil returned so the caller builds a fresh pool.
func takeWorkers(p *atomic.Pointer[[]*exec.WorkerContext], n int) []*exec.WorkerContext {
	if p == nil {
		return nil
	}
	ws := p.Swap(nil)
	if ws != nil && len(*ws) == n {
		return *ws
	}
	if ws != nil {
		closeWorkers(*ws)
	}
	return nil
}

// putWorkers parks workers that no task runs on and keeps them in p for the next
// take, or closes them when p is nil or already holds a set. A set is parked before
// it is published, so a taker never gets a worker that is still bound to a run.
func putWorkers(p *atomic.Pointer[[]*exec.WorkerContext], workers []*exec.WorkerContext) {
	if p == nil || p.Load() != nil {
		closeWorkers(workers)
		return
	}
	for _, w := range workers {
		w.Park()
	}
	if !p.CompareAndSwap(nil, &workers) {
		closeWorkers(workers)
	}
}

func closeWorkers(workers []*exec.WorkerContext) {
	for _, w := range workers {
		w.Close()
	}
}
