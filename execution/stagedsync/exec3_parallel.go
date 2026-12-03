package stagedsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"github.com/erigontech/erigon/db/state/execctx"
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
	"github.com/erigontech/erigon/db/datadir"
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
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/calltracer"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/shards"
)

/*
ExecV3 - parallel execution. Has many layers of abstractions - each layer does accumulate
state changes (updates) and can "atomically commit all changes to underlying layer of abstraction"

Layers from top to bottom:
- IntraBlockState - used to exec txs. It does store inside all updates of given txn.
Can understand if txn failed or OutOfGas - then revert all changes.
Each parallel-worker have own IntraBlockState.
IntraBlockState does commit changes to lower-abstraction-level by method `ibs.MakeWriteSet()`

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
IntraBlockState does call ReaderV3, and ReaderV3 call ParallelExecutionState(in-mem-cache) or DB (RoTx).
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
	// consumers is the fan-out registry (apply loop + commitment calculator), set
	// before execLoop starts. The exec loop closes it on exit to drain the consumers.
	consumers   *resultStream
	maxBlockNum uint64 // set before execLoop; exec loop exits when reached
	// roundStop is the round's own cancellation: closed means schedule nothing more and keep what executed (exec3_stop.go).
	roundStop   roundStop
	txProgress  exec.TxProgress
	blockGas    *exec.BlockGas
	accumulator *shards.Accumulator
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

// stopKind classifies why the executor was asked to stop. It maps directly
// to the stage return: done→nil, more→ErrLoopExhausted, bad→fail.err+unwind.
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
	var chainID *uint256.Int
	if r.rules != nil {
		chainID = r.rules.ChainID
	}
	pe.rs.ObserveTx(rwTx, r.txNum, r.receipt, r.logs, r.traceFroms, r.traceTos, r.blockNum, 0, chainID, r.isFinalize)
	return nil
}

var execShutdownStallRounds atomic.Uint64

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
	calculatorOut := rootResults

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

	pe.txProgress = exec.TxProgressFrom(ctx)
	pe.blockGas = nil
	if g, ok := exec.BlockGasFrom(ctx); ok {
		pe.blockGas = &g
	}

	// A disposable round gives the executor back as soon as it is abandoned; after that the
	// deferred teardown below belongs to the SD's owner.
	detachable := pe.isForkValidation && pe.doms != nil && pe.doms.CanDetachOnCancel()
	var detached bool
	// The round's own cancellation stops dispatch only; the workers, the apply loop and the
	// calculator run until the abort (exec3_stop.go).
	outer := exec.Outer(ctx)
	if outer != ctx {
		pe.roundStop.done = ctx.Done()
		pe.roundStop.end, _ = ctx.Deadline()
		defer func() { pe.roundStop = roundStop{} }()
	}
	roundCtx := ctx
	ctx = exec.UntilAbort(ctx)

	executorContext, executorCancel, err := pe.run(ctx)
	defer func() {
		if !detached {
			executorCancel(nil)
		}
	}()

	if err != nil {
		return nil, rwTx, err
	}

	pe.resetWorkers(pe.rs)

	// Disable inline TouchKey — the commitment calculator accumulates touches
	// via its own Updates buffer.
	pe.rs.Domains().SetDisableInlineTouchKey(true)
	defer func() {
		if !detached {
			pe.rs.Domains().SetDisableInlineTouchKey(false)
		}
	}()
	// Restore the caller's InMemHistoryReads on exit; forcing it false breaks
	// post-exec callers (forkchoice GetAsOf, RPC reads) that need in-mem history.
	prevInMemHistoryReads := pe.rs.Domains().InMemHistoryReads()
	pe.rs.Domains().SetInMemHistoryReads(true)
	defer func() {
		if !detached {
			pe.rs.Domains().SetInMemHistoryReads(prevInMemHistoryReads)
		}
	}()

	// The calculator installs its own asOfStateReader on the shared commitment
	// context; restore the prior reader on exit so it doesn't leak GetAsOf reads
	// into later foreground commitment reads.
	sdCtx := pe.rs.Domains().GetCommitmentContext()
	prevStateReader := sdCtx.StateReader()
	defer func() {
		if !detached {
			sdCtx.SetStateReader(prevStateReader)
		}
	}()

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
	calculator.Start(ctx)
	defer func() {
		if !detached {
			calculator.Stop()
		}
	}()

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
			case err != nil && !(isCancellation(err) || errors.Is(err, &ErrLoopExhausted{})):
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
				// An in-progress flashblock header carries an all-zero output side, so its root is a placeholder;
				// the block was executed, so execution progress still advances with it.
				if pe.isForkValidation && (cr.inProgress || dbg.FlashblockSkipPostValidation) {
					pe.logger.Debug("[flashblock] skip wrong-trie-root", "block", cr.blockNum, "computed", cr.rootHash)
					pe.txExecutor.lastCommittedBlockNum.Store(cr.blockNum)
					pe.txExecutor.lastCommittedTxNum.Store(cr.txNum)
					return nil
				}
				pe.logWrongTrieRoot(fmt.Sprintf("[%s] Wrong trie root of block %d: %x (%v)",
					pe.logPrefix, cr.blockNum, cr.rootHash, cr.err))
				return fmt.Errorf("%w, block=%d", ErrWrongTrieRoot, cr.blockNum)
			}
			pe.txExecutor.lastCommittedBlockNum.Store(cr.blockNum)
			pe.txExecutor.lastCommittedTxNum.Store(cr.txNum)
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
		// A detachable round that is aborted discards its results, so it need not wait for the calculator.
		var abandoned <-chan struct{}
		if detachable {
			abandoned = outer.Done()
		}
		for {
			select {
			case <-abandoned:
				return outer.Err()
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
					// Completeness check: every block whose tx-results arrived must also
					// have produced a blockResult, else the per-block validator never
					// fired for it and an invalid block could become canonical.
					// txResultBlocks minus appliedBlocks is that silent-failure set.
					//
					// Surface the earliest recorded failure ahead of the missing-blocks
					// check: a deliberate cancel manufactures a missing-block condition
					// that would otherwise mask it. A deferred commit wrong-root does its
					// unwind here (not inline) so a !initialCycle reorg marks the bad
					// block with the implicated block's OWN hash.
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
					// A plain (non-stopCause) context cancellation — shutdown, or the CL
					// cancelling the payload — is operational, not a block verdict: return
					// it raw before the missing-block guard, which a cancel would otherwise
					// trip into a spurious ErrInvalidBlock reported to the CL as INVALID.
					// A stopCause cancellation falls through to the switch below, which
					// maps stopReachedMax/stopMoreWork to their proper results.
					if _, isStop := stopCauseOf(executorContext); !isStop && executorContext.Err() != nil {
						return context.Cause(executorContext)
					}
					if missing := applyLoopMissingBlocks(txResultBlocks, appliedBlocks); len(missing) > 0 {
						verdictErr := fmt.Errorf("%w: apply loop exited (lastBlockResult=%d maxBlockNum=%d) but %d block(s) had tx-results without a blockResult: %v",
							rules.ErrInvalidBlock, lastBlockResult.BlockNum, pe.maxBlockNum, len(missing), missing)
						if cause := context.Cause(roundCtx); errors.Is(cause, context.DeadlineExceeded) {
							verdictErr = fmt.Errorf("%w: %w", verdictErr, cause)
						}
						pe.verdict = &blockVerdict{blockNum: lastBlockResult.BlockNum, err: verdictErr}
						return nil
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
					// Fallback for exit paths that publish no cause (single-block
					// fork-validation, or shutdown via context.Canceled). A fully-applied
					// range — or an empty loop that executed nothing because the range was
					// already applied — is a clean end; otherwise there is more work.
					if applyLoopCloseIsClean(lastBlockResult.BlockNum, pe.maxBlockNum, len(txResultBlocks)) {
						return nil
					}
					pe.exhausted = &ErrLoopExhausted{From: startBlockNum, To: lastBlockResult.BlockNum,
						Reason: fmt.Sprintf("block batch is full (last=%d max=%d missingResults=%d)",
							lastBlockResult.BlockNum, pe.maxBlockNum, len(applyLoopMissingBlocks(txResultBlocks, appliedBlocks)))}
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
							balBuilder.Add(i, applyResult.txIO.ReadSet(i), applyResult.txIO.WriteSet(i))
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
					switch {
					case pe.isForkValidation && pe.doms != nil && applyResult.isPartial:
						pe.doms.AppendFlashblockAccess(flashblockAccess{io: txIO, txs: len(applyResult.Receipts)})
						close(balDone)
					case pe.isForkValidation && pe.doms != nil && isInProgressHeader(h):
						computedBAL, balErr = flashblockAccessList(pe.doms, applyResult.BlockNum, h, txIO, isAmsterdam, pe.cfg.dirs.DataDir, pe.logger)
						close(balDone)
					default:
						go func() {
							defer close(balDone)
							computedBAL, balErr = bal.Process(blockBAL, h, built, txIO, isAmsterdam, pe.cfg.experimentalBAL, pe.cfg.dirs.DataDir, pe.logger)
						}()
					}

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

					// Flashblock rounds accumulate their receipts in body order on the maintained SD, partial rounds included.
					if pe.isForkValidation && pe.doms != nil {
						pe.doms.AppendFlashblockReceipts(applyResult.Receipts)
					}

					if applyResult.BlockNum > lastBlockResult.BlockNum {
						uncommittedBlocks++
						pe.doms.SetTxNum(applyResult.lastTxNum)
						lastBlockResult = *applyResult
					}

					blockUpdateCount = 0
					blockApplyCount = 0

					<-balDone
					// Join the per-block validator spawned above; its verdict wins over
					// a bal.Process error.
					if err := blockValidatorWaiter.Wait(); err != nil {
						if pe.isForkValidation && (isInProgressHeader(lastHeader) || dbg.FlashblockSkipPostValidation) {
							pe.logger.Debug("[flashblock] skip post-validation error", "block", applyResult.BlockNum, "err", err)
						} else {
							failInfra(fmt.Errorf("%w, block=%d, %w", rules.ErrInvalidBlock, applyResult.BlockNum, err))
							continue
						}
					}

					if balErr != nil {
						failInfra(balErr)
						continue
					}
					if (isAmsterdam || pe.cfg.experimentalBAL) && pe.cfg.balSink != nil && computedBAL != nil {
						pe.cfg.balSink(applyResult.BlockNum, computedBAL)
					}

					appliedBlocks[applyResult.BlockNum] = struct{}{}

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

	shutdown := func() {
		if stall := dbg.ExecShutdownStall; stall > 0 && pe.isForkValidation && pe.doms != nil && pe.doms.FlashblockAccumulating() {
			if every := uint64(max(dbg.ExecShutdownStallEvery, 1)); execShutdownStallRounds.Add(1)%every == 0 {
				time.Sleep(stall)
			}
		}
		executorCancel(nil)
	}
	if !detachable {
		shutdown()
	} else {
		// Worker shutdown waits for every worker's current transaction; a round whose results are
		// discarded hands that wait to the SD's owner once it is aborted.
		done := make(chan struct{})
		go func() {
			defer close(done)
			shutdown()
		}()
		select {
		case <-done:
		case <-outer.Done():
			detached = true
			pe.doms.DetachOnCancel(func() {
				<-done
				for range calculatorOut {
				}
				calculator.Stop()
			})
			return nil, rwTx, outer.Err()
		}
	}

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

	// Commitment is computed per-block by the calculator. Stage progress
	// is updated in handleCommitResult when results are consumed.

	// execErr now carries only an operational failure or cancellation — a block
	// verdict and a resumable boundary ride pe.verdict / pe.exhausted as data. A
	// concurrent operational failure (incl. a worker drain error joined above)
	// therefore outranks a recorded verdict at the stage boundary.
	if execErr != nil {
		if !errors.Is(execErr, context.Canceled) {
			execLog, msg := pe.logger.Warn, "Execution failed"
			if isCancellation(execErr) {
				execLog, msg = pe.logger.Debug, "Execution stopped by its caller"
			}
			if lastHeader != nil {
				execLog(fmt.Sprintf("[%s] %s", pe.logPrefix, msg), "err", execErr, "block", lastHeader.Number.Uint64(), "hash", lastHeader.Hash())
			} else {
				execLog(fmt.Sprintf("[%s] %s", pe.logPrefix, msg), "err", execErr)
			}
			return nil, rwTx, execErr
		}
	}

	return lastHeader, rwTx, execErr
}

func (pe *parallelExecutor) LogExecution() {
	pe.progress.LogExecution(pe.rs.StateV3, pe)
	pe.doms.PrintCacheStats()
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
		_ = worker.ResetState(rs, nil, nil, state.NewNoopWriter(), nil)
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
		if rec := recover(); rec != nil {
			pe.logger.Warn("["+pe.logPrefix+"] exec loop panic", "rec", rec, "stack", dbg.Stack())
			// Propagate the panic as the loop's error; otherwise execLoopGroup.Wait
			// returns nil and the apply-loop heuristics can mistake it for a resumable
			// partial batch and spin. A loop panic is an internal invariant failure,
			// not a consensus-invalid block, so surface it as a plain error.
			if err == nil {
				err = fmt.Errorf("exec loop panic: %v", rec)
			}
		} else if err != nil && !isCancellation(err) {
			pe.logger.Warn("["+pe.logPrefix+"] exec loop error", "err", err)
		} else {
			pe.logger.Debug("[" + pe.logPrefix + "] exec loop exit")
		}
		// The errgroup cancels with err only after closeApplyChannels; publish it first
		// so the apply loop does not read the leftover tx results as an invalid block.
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

	// Read once: a stop with transactions out is driven by their results, and re-arming a closed channel would spin.
	roundStop := pe.roundStop.done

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
		case <-roundStop:
			roundStop = nil
			if pe.nothingInFlight() {
				return errRoundStopped
			}
			continue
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
				pe.execCount.Add(int64(blockExecutor.cntExec))
				pe.invalidCount.Add(int64(blockExecutor.cntValidationFail))
				pe.readCount.Add(blockExecutor.blockIO.ReadCount())
				pe.writeCount.Add(blockExecutor.blockIO.WriteCount())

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
						"tasks", len(blockExecutor.tasks), "exec", blockExecutor.cntExec,
						"spec", blockExecutor.cntSpecExec,
						"valFail", blockExecutor.cntValidationFail,
						"spineUsPerIter", fmt.Sprintf("%.1f", float64(npProc.Nanoseconds())/float64(max(1, blockExecutor.cntExec))/1e3))
					npWait, npProc = 0, 0
				}
				// Covers an empty block that created no accumulator via a tx-result; the
				// save must land before the blockResult, else the calculator races ahead,
				// looks up an unsaved CS and leaks branch deltas into the next block's CS.
				pe.ensureChangesetAccumulator(blockResult.BlockNum, blockResult.BlockHash)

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
					decision := execLoopShouldExit(blockResult, sizeEst, batchLimit, pe.maxBlockNum, dbg.StopAfterBlock)
					if decision == execLoopExitSizeLimit || (pe.isForkValidation && decision != execLoopContinue) {
						pe.logger.Warn("[exec-exit]", "decision", decision, "blockNum", blockResult.BlockNum,
							"maxBlockNum", pe.maxBlockNum, "sizeEst", sizeEst, "batchLimit", batchLimit,
							"forkValidation", pe.isForkValidation, "overBy", int64(sizeEst)-int64(batchLimit))
					}
					switch decision {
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

	for i, txTask := range execRequest.tasks {
		t := &execTask{
			Task:               txTask,
			index:              i,
			shouldDelayFeeCalc: true,
		}

		blockNum := t.Version().BlockNum

		if executor == nil {
			var ok bool
			executor, ok = pe.blockExecutors[blockNum]

			if !ok {
				executor = newBlockExec(blockNum, execRequest.blockHash, execRequest.gasPool, execRequest.accessList, execRequest.consumers, execRequest.profile, execRequest.exhausted)
				pe.adoptRoundState(executor)
				executor.balSidecar = execRequest.balSidecar
				// Set the coinbase once, before any worker runs, so self-loop workers
				// can read it during validation without racing the exec loop.
				if h := txTask.BlockHeader(); h != nil {
					executor.coinbase = accounts.InternAddress(h.Coinbase)
				}
			}
		}

		executor.tasks = append(executor.tasks, t)
		if len(executor.tasks) == 1 {
			v := t.Version()
			executor.versionMap.SetBaseTxNum(v.TxNum - uint64(v.TxIndex) - 1)
		}
		executor.results = append(executor.results, nil)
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
			txTask, ok := t.Task.(*exec.TxTask)
			chargedAtValidation := ok && txTask.ChargesSenderAtValidation(0)
			if !sender.IsNil() && !chargedAtValidation {
				addresses = append(addresses, sender.Value())
			}
			if tx := t.Tx(); tx != nil && !tx.GetValue().IsZero() && tx.GetTo() != nil {
				if chargedAtValidation && blockStart == nil {
					blockStart = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), execRequest.blockNum)
				}
				if to := *tx.GetTo(); chargedAtValidation && protocol.RecipientCreditedAtValidation(sender, accounts.InternAddress(to),
					executor.coinbase, *tx.GetValue(), txTask.Hooks, txTask.Rules(), blockStart) {
					// Credited at validation: a later user of the recipient still waits for it.
					prevAccountTx[to] = i
				} else if ok && precompileCallRunsOutOfGas(txTask, accounts.InternAddress(to)) {
					// The failed frame still reads the recipient: wait for its last writer, without becoming one.
					if prev, ok := prevAccountTx[to]; ok && executor.execTasks.addDependency(prev, i) {
						executor.execTasks.clearPending(i)
					}
				} else {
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
			executor.blockIO = state.NewVersionedIO(t.Version().TxIndex + 1)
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
	}

	if scheduleable != nil {
		return pe.startBlock(scheduleable)
	}

	return nil
}

func (pe *parallelExecutor) startBlock(be *blockExecutor) error {
	if be.execStarted.IsZero() && be.versionMap.HasBAL {
		var reader state.StateReader = state.NewReaderV3(pe.domainsRead().AsGetter(pe.applyTx))
		if first := be.tasks[0]; first.IsHistoric() {
			reader = state.NewHistoryReaderV3WithSharedDomains(pe.applyTx, pe.domainsRead(), first.Version().TxNum)
		}
		base := pe.prevBlockBase(reader, be.blockNum)
		if err := be.versionMap.SeedEmptyRemovals(
			be.blockNum != 0 && pe.cfg.chainConfig.IsEIP161Enabled(be.blockNum),
			pe.cfg.chainConfig.Aura != nil,
			base); err != nil {
			return fmt.Errorf("seed EIP-161 removals of block %d: %w", be.blockNum, err)
		}
	}
	if be.execStarted.IsZero() {
		if pe.workerCount <= 1 {
			pe.reportExecutionPath(be.blockNum, be.blockHash, "sequential", "disabled", be.versionMap.HasBAL)
		} else {
			pe.reportExecutionPath(be.blockNum, be.blockHash, "parallel", "", be.versionMap.HasBAL)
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

func (d execLoopExitDecision) String() string {
	switch d {
	case execLoopContinue:
		return "continue"
	case execLoopExitSizeLimit:
		return "size-limit"
	case execLoopExitMaxReached:
		return "max-reached"
	case execLoopExitExhausted:
		return "exhausted"
	case execLoopExitStopAfter:
		return "stop-after"
	}
	return "unknown"
}

// execLoopShouldExit evaluates the exec-loop's per-blockResult exit decision in
// priority order (size-limit > max-reached > exhausted > stop-after). Pure so the
// precedence is unit-testable: reordering silently changes which branch wins when
// two conditions overlap. A zero batchLimit is no budget, not a budget of zero.
func execLoopShouldExit(blockResult *blockResult, sizeEst, batchLimit, maxBlockNum, stopAfterBlock uint64) execLoopExitDecision {
	if batchLimit > 0 && sizeEst > batchLimit {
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

// execLoopExitCheck enforces the completeness invariant for the exec loop's clean
// exit paths: pe.blockExecutors must be drained. A non-empty map means a block was
// scheduled but never produced a blockResult (post-validation never fired, so an
// invalid block could be accepted) — surface it as a loud InvalidBlock error. The
// reason argument tags the call site in the failure log.
func (pe *parallelExecutor) execLoopExitCheck(ctx context.Context, reason string) error {
	// A deliberate stopCause, or any context cancellation (shutdown, parent/CL
	// cancel), explains the exit — pending blocks are then not a silent miss.
	// Cancellation is operational, never a block-validity verdict. Only an
	// uncancelled exit with blocks still pending is a genuine silent miss.
	if _, ok := stopCauseOf(ctx); ok {
		return nil
	}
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
		return fmt.Errorf("%w: parallel exec loop exited with %d block(s) still pending in pe.blockExecutors %v (reason=%s)",
			rules.ErrInvalidBlock, pendingBlocks, pendingNums, reason)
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
	var err error
	pe.execWorkers, _, pe.stopWorkers, err = exec.NewWorkersPool(
		workersCtx, nil, true, pe.cfg.db, nil, nil, nil,
		pe.cfg.blockReader, pe.cfg.chainConfig, pe.cfg.genesis, pe.cfg.engine,
		poolSize, pe.taskExecMetrics, pe.cfg.dirs, pe.logger,
	)
	if err != nil {
		return execLoopCtx, execLoopCtxCancel, err
	}

	// Worker-pool startup fault: surface synchronously (before the apply loop waits on
	// results) so it aborts the batch cleanly rather than deadlocking on unclosed
	// channels. Deterministic — the fault is decided here, not in a speculative worker.
	if chaosErr := pe.chaosFaults.WorkerError; pe.enableChaosMonkey && chaosErr != nil {
		return execLoopCtx, execLoopCtxCancel, chaosErr
	}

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
	TxIO             *state.VersionedIO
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
	txIO      *state.VersionedIO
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

// selfLoopFlush publishes the writes of the run at version to the versionMap, after dropping the
// writes of the previous run that this run no longer makes.
func (be *blockExecutor) selfLoopFlush(version state.Version, result *exec.TxResult, prevWrites *state.WriteSet) {
	if prevWrites != nil {
		be.dropUnwritten(version, prevWrites, result.TxOut)
	}
	// Flush as ESTIMATE (complete=false) so a downstream read observes the in-flight
	// dependency and pauses until this tx commits.
	be.versionMap.FlushVersionedWrites(result.TxOut, false)
}

// dropUnwritten drops the writes that an earlier run made and the run at version does not (see
// VersionMap.DropWrite), and reports whether there were any. A net-zero storage write was never
// materialized, so dropping it is a no-op.
func (be *blockExecutor) dropUnwritten(version state.Version, prev, cur *state.WriteSet) (dropped bool) {
	for h := range prev.AllHeaders() {
		if !cur.Has(h) {
			be.versionMap.DropWrite(h.Address, h.Path, h.Key, version)
			dropped = true
		}
	}
	return dropped
}

// taskIndexOf maps a versionMap block-TxIndex into this block's dense task-list
// index space (what waitDep/committedFrontier use), offsetting by the block's first
// task TxIndex. Without it a dependency's park target lands in versionMap space and
// can exceed the frontier's reach on a partial block, deadlocking the worker.
func (be *blockExecutor) taskIndexOf(versionTxIndex int) int {
	return versionTxIndex - be.tasks[0].Version().TxIndex
}

// selfLoopEvaluate validates tv's read-set against the versionMap and, when valid,
// returns the commit target (task-index space) the tx must reach to be stable — the
// highest task it actually read from, so it can commit as soon as those deps commit,
// out of order rather than behind the whole linear prefix. valid=false forces
// re-exec; blocker is the highest stale writer to wait for.
func (be *blockExecutor) selfLoopEvaluate(tv *taskVersion, result *exec.TxResult) (valid bool, target int, blocker int) {
	blocker = -1
	v := be.versionMap.ValidateReadSet(tv.version.TxIndex, result.TxIn,
		func(rv, wv state.Version) state.VersionValidity {
			if rv != wv {
				// A same-writer re-publication (same TxIndex, new incarnation) names no
				// blocker: parking would wait on a writer that will just re-publish, so
				// re-execute at once — the new value is already published. Only a different
				// writer that moved the version is a blocker to wait for.
				if b := be.taskIndexOf(wv.TxIndex); rv.TxIndex != wv.TxIndex && b > blocker {
					// Invariant: a read can only be invalidated by a PREDECESSOR write.
					// A blocker >= this task is a forward dependency (a future write
					// invalidating a past read) — impossible in Block-STM; fail loud.
					if b >= tv.index {
						panic(fmt.Sprintf("[self-loop] block %d: task %d (TxIndex %d) invalidated by HIGHER task %d (writer TxIndex %d) — forward validation dependency",
							be.blockNum, tv.index, tv.version.TxIndex, b, wv.TxIndex))
					}
					blocker = b
				}
				return state.VersionInvalid
			}
			return state.VersionValid
		}, false, "")
	if v != state.VersionValid {
		if blocker == -1 {
			// Invalid but no Done writer named: the invalidation is an in-flight
			// ESTIMATE (MVReadResultDependency), which ValidateReadSet resolves without
			// calling checkVersion. Find the estimate's writer so the caller waits for
			// it — re-executing now would re-read the estimate and busy-loop. Validation
			// also cross-checks the account's AddressPath and SelfDestructPath.
			noteEstimate := func(a accounts.Address, p state.AccountPath, k accounts.StorageKey) {
				rr := be.versionMap.ReadStatus(a, p, k, tv.version.TxIndex)
				if rr.Status() == state.MVReadResultDependency {
					if b := be.taskIndexOf(rr.DepIdx()); b > blocker && b < tv.index {
						blocker = b
					}
				}
			}
			result.TxIn.RangeFullHeaders(func(a accounts.Address, p state.AccountPath, k accounts.StorageKey, _ state.ReadHeader) bool {
				noteEstimate(a, p, k)
				noteEstimate(a, state.AddressPath, accounts.NilKey)
				noteEstimate(a, state.SelfDestructPath, accounts.NilKey)
				return true
			})
		}
		return false, -1, blocker
	}
	target = -1
	result.TxIn.EachHeader(func(hdr state.ReadHeader) bool {
		if hdr.Source != state.MapRead {
			return true
		}
		if t := be.taskIndexOf(hdr.Version.TxIndex); t >= 0 && t < tv.index && t > target {
			target = t
		}
		return true
	})
	return true, target, -1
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

type execTask struct {
	exec.Task
	index              int
	shouldDelayFeeCalc bool
}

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
	task, ok := result.Task.(*taskVersion)

	if !ok {
		return nil, state.ReadSet{}, nil, fmt.Errorf("unexpected task type: %T", result.Task)
	}

	blockNum := task.Version().BlockNum
	txIndex := task.Version().TxIndex
	txIncarnation := task.Version().Incarnation

	txTrace := dbg.TraceTransactionIO &&
		(dbg.TraceTx(blockNum, txIndex) || dbg.TraceAccount(result.Coinbase.Handle()) || dbg.TraceAccount(result.ExecutionResult.BurntContractAddress.Handle()))

	if txTrace {
		tracePrefix := fmt.Sprintf("%d (%d.%d)", blockNum, txIndex, txIncarnation)
		fmt.Println(tracePrefix, "finalize")
		defer fmt.Println(tracePrefix, "done finalize")
	}

	txTask, ok := task.Task.(*exec.TxTask)

	if !ok {
		return nil, state.ReadSet{}, nil, nil
	}

	if txIndex < 0 || task.IsBlockEnd() {
		// System TXs use full IBS reconstruction (no worker path, so no fee split).
		// Strip coinbase/burnt since they may carry stale writes.
		txOut, _, _, _ := result.TxOut.StripBalanceWrite(result.Coinbase, result.TxIn)
		result.TxOut = txOut
		txOut, _, _, _ = result.TxOut.StripBalanceWrite(result.ExecutionResult.BurntContractAddress, result.TxIn)
		result.TxOut = txOut
		result.TxIn.Delete(result.Coinbase)
		result.TxIn.Delete(result.ExecutionResult.BurntContractAddress)
		return result.finalizeSystemTx(task, txTask, vm, stateReader)
	}

	return result.finalizeTx(task, txTask, cumulativeGasUsed, firstLogIndex, engine, vm, stateReader)
}

// finalizeSystemTx handles block-end and system TXs (txIndex < 0) via full
// IBS reconstruction. These are infrequent (1 per block) so the overhead is
// acceptable.
func (result *execResult) finalizeSystemTx(
	task *taskVersion,
	txTask *exec.TxTask,
	vm *state.VersionMap,
	stateReader state.StateReader,
) (*types.Receipt, state.ReadSet, *state.WriteSet, error) {
	blockNum := task.Version().BlockNum
	txIndex := task.Version().TxIndex
	txIncarnation := task.Version().Incarnation

	// Empty ReadSet so all reads go through the versionMap (which holds all prior TX
	// writes). result.TxIn may be stale if the system TX ran speculatively before the
	// regular TXs completed, returning pre-block values instead of the post-block
	// state syscalls (withdrawal/consolidation) need.
	ibs := state.NewWithVersionMap(state.NewVersionedStateReader(txIndex, state.ReadSet{}, vm, stateReader), vm)
	defer ibs.Close()
	ibs.SetTxContext(blockNum, txIndex)
	ibs.SetVersion(txIncarnation)
	if err := ibs.ApplyVersionedWrites(result.TxOut); err != nil {
		return nil, state.ReadSet{}, nil, err
	}
	ibs.SetTrace(txTask.Trace)

	rules := txTask.Rules()
	if blockNum == 0 {
		// Genesis runs with empty rules, so its alloc keeps empty accounts (EIP-161 off).
		rules = &chain.Rules{}
	}
	writes, stateErr := ibs.FinalizedWrites(rules)
	if stateErr != nil {
		return nil, state.ReadSet{}, nil, fmt.Errorf("finalize system tx block %d: state read: %w", blockNum, stateErr)
	}
	return nil, ibs.VersionedReads(), writes, nil
}

// finalizedBlockWrites is the block-end write-set. Deciding EIP-161 removals reads pre-block
// state, so a read failure there is checked here, after the write-set is built.
func finalizedBlockWrites(ibs *state.IntraBlockState, rules *chain.Rules, blockNum uint64) (*state.WriteSet, error) {
	writes, stateErr := ibs.FinalizedWrites(rules)
	if stateErr != nil {
		return nil, fmt.Errorf("can't finalize block %d: state read: %w", blockNum, stateErr)
	}
	return writes, nil
}

func (result *execResult) calcFees(
	task *taskVersion,
	vm *state.VersionMap,
	stateReader state.StateReader,
	chainRules *chain.Rules,
) (*state.WriteSet, error) {
	txIndex := task.Version().TxIndex
	taskVersion := task.Version()

	// Read at txIndex (floor txIndex-1): strictly prior tx, excluding this tx's own
	// prior incarnations that would double-apply the tip on re-execution. Current-tx
	// worker writes are picked up below via TxOut.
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
	// The worker writes coinbase/burnt to TxOut when sender matches. Track Nonce /
	// CodeHash alongside Balance so the EIP-161 empty-removal check below sees the
	// worker's post-write coinbase state, not the stale pre-tx snapshot.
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
	if nw, ok := result.TxOut.GetNonce(result.Coinbase); ok {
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

	// cbOverride: a sender==coinbase tx's worker wrote the coinbase balance directly
	// (the gas debit). calcFees must then re-materialize the coinbase (Balance + its
	// AddressPath sibling) even when the net change is zero, else the worker's raw
	// gas-debit value is left behind and a later whole-account read gets a stale balance.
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
		{
			// A fee credit revives an EOA coinbase a worker removed (EIP-161); retract the
			// removal. A genuine contract self-destruct keeps its wipe.
			if coinbaseSelfdestructed && !coinbaseWasContract {
				addWrites.SetSelfDestruct(result.Coinbase, &state.VersionedWrite[bool]{
					WriteHeader: state.WriteHeader{Address: result.Coinbase, Path: state.SelfDestructPath, Version: taskVersion},
				})
			}
			addWrites.SetBalance(result.Coinbase, &state.VersionedWrite[uint256.Int]{
				WriteHeader: state.WriteHeader{
					Address: result.Coinbase,
					Path:    state.BalancePath,
					Version: taskVersion,
					Reason:  tracing.BalanceIncreaseRewardTransactionFee,
				},
				Val: newCoinbaseBalance,
			})
			// Emit an AddressPath sibling so downstream txs reading this address see
			// an account record. Serial's AddBalance implicitly creates the account on
			// first credit; without mirroring that, getVersionedAccount returns nil for
			// a freshly-credited coinbase and Empty() returns true — charging a stale
			// CallNewAccountGas for a mid-tx CALL-with-value to the coinbase.
			cbLifecycle, _, _, _ := vm.AccountLifecycleAt(result.Coinbase, txIndex)
			// On a BAL block the record of a live coinbase already exists; re-emitting it each tx
			// misses the pre-seeded cells and takes the coinbase's write lock on every validation.
			skipAddress := vm.HasBAL && coinbaseAcc != nil && !coinbaseNetDestructed && !cbOverride && !coinbaseSelfdestructed && cbLifecycle == state.LifecycleLive
			addrAcc := &accounts.Account{Balance: newCoinbaseBalance}
			if coinbaseAcc != nil && !coinbaseNetDestructed {
				addrAcc.Nonce = coinbaseAcc.Nonce
				addrAcc.Incarnation = coinbaseAcc.Incarnation
				addrAcc.CodeHash = coinbaseAcc.CodeHash
			} else {
				addrAcc.CodeHash = accounts.EmptyCodeHash
				if !coinbaseNetDestructed {
					addrAcc.Nonce = coinbaseNonce
					addrAcc.CodeHash = coinbaseCodeHash
				}
			}
			if !skipAddress {
				addWrites.SetAddress(result.Coinbase, &state.VersionedWrite[*accounts.Account]{
					WriteHeader: state.WriteHeader{
						Address: result.Coinbase,
						Path:    state.AddressPath,
						Version: taskVersion,
					},
					Val: addrAcc,
				})
			}
			// When the fee credit revives a coinbase absent from the committed domain,
			// a CodeHashPath read resolves from its own cell, not the AddressPath
			// account — so without this sibling it reads back NilCodeHash instead of
			// the revived account's EmptyCodeHash, and a later EXTCODEHASH is wrong. The
			// per-path revival check needs a CodeHashPath write strictly above the
			// destruct. Gated to revival cases: an unconditional emit would add a
			// spurious block-access-list entry for an ordinary fee credit.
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
			// A fee credit reviving the coinbase leaves a stale pre-destruct nonce in the
			// version-map floor; shadow it with the revived nonce so per-path commitment
			// doesn't resurrect it. Skipped on a BAL block, where the nonce reset is not an
			// access-list entry and emitting one would diverge from the sealed map.
			if !chainRules.IsAmsterdam {
				if fn, fres, fok := vm.ReadNonce(result.Coinbase, txIndex); fok && fres.Status() != state.MVReadResultNone && fn != addrAcc.Nonce {
					addWrites.SetNonce(result.Coinbase, &state.VersionedWrite[uint64]{
						WriteHeader: state.WriteHeader{
							Address: result.Coinbase,
							Path:    state.NoncePath,
							Version: taskVersion,
						},
						Val: addrAcc.Nonce,
					})
				}
			}
		}
	}
	if emitBurnt {
		// Retract a worker's EIP-161 removal of the burnt recipient that this fee credit
		// revives (see the coinbase case above).
		if burntSelfdestructed && !burntWasContract {
			addWrites.SetSelfDestruct(burntAddr, &state.VersionedWrite[bool]{
				WriteHeader: state.WriteHeader{Address: burntAddr, Path: state.SelfDestructPath, Version: taskVersion},
			})
		}
		addWrites.SetBalance(burntAddr, &state.VersionedWrite[uint256.Int]{
			WriteHeader: state.WriteHeader{
				Address: burntAddr,
				Path:    state.BalancePath,
				Version: taskVersion,
				Reason:  tracing.BalanceDecreaseGasBuy,
			},
			Val: newBurntBalance,
		})
		// Mirror the AddressPath emission above for the burnt address.
		burntAddrAcc := &accounts.Account{Balance: newBurntBalance}
		if burntAcc != nil && !burntNetDestructed {
			burntAddrAcc.Nonce = burntAcc.Nonce
			burntAddrAcc.Incarnation = burntAcc.Incarnation
			burntAddrAcc.CodeHash = burntAcc.CodeHash
		} else {
			burntAddrAcc.CodeHash = accounts.EmptyCodeHash
			if !burntNetDestructed {
				burntAddrAcc.Nonce = burntNonce
			}
		}
		addWrites.SetAddress(burntAddr, &state.VersionedWrite[*accounts.Account]{
			WriteHeader: state.WriteHeader{
				Address: burntAddr,
				Path:    state.AddressPath,
				Version: taskVersion,
			},
			Val: burntAddrAcc,
		})
		if !chainRules.IsAmsterdam {
			if fn, fres, fok := vm.ReadNonce(burntAddr, txIndex); fok && fres.Status() != state.MVReadResultNone && fn != burntAddrAcc.Nonce {
				addWrites.SetNonce(burntAddr, &state.VersionedWrite[uint64]{
					WriteHeader: state.WriteHeader{Address: burntAddr, Path: state.NoncePath, Version: taskVersion},
					Val:         burntAddrAcc.Nonce,
				})
			}
		}
	}

	return addWrites, nil
}

func (result *execResult) finalizeTx(
	task *taskVersion,
	txTask *exec.TxTask,
	cumulativeGasUsed uint64,
	firstLogIndex uint32,
	engine rules.Engine,
	vm *state.VersionMap,
	stateReader state.StateReader,
) (*types.Receipt, state.ReadSet, *state.WriteSet, error) {
	// Engine post-apply message hook.
	if err := result.runPostApplyMessageOnMinIBS(task, txTask, engine, vm, stateReader); err != nil {
		return nil, state.ReadSet{}, nil, err
	}

	receipt, err := result.CreateReceipt(task.Version().TxIndex, cumulativeGasUsed+result.ExecutionResult.ReceiptGasUsed, firstLogIndex)
	if err != nil {
		return nil, state.ReadSet{}, nil, err
	}
	result.Receipt = receipt
	return receipt, state.ReadSet{}, nil, nil
}

// runPostApplyMessageOnMinIBS runs the engine's PostApplyMessage callback on a
// minimal IntraBlockState (the log buffer) and appends the emitted logs to
// result.Logs so they reach the receipt.
func (result *execResult) runPostApplyMessageOnMinIBS(
	task *taskVersion,
	txTask *exec.TxTask,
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
	chainRules := txTask.EvmBlockContext.Rules(txTask.Config)
	execResult := result.ExecutionResult
	message, err := task.TxMessage()
	if err != nil {
		return err
	}
	ibs := state.New(state.NewVersionedStateReader(txIndex, result.TxIn, vm, stateReader))
	defer ibs.Close()
	ibs.SetTxContext(blockNum, txIndex)
	postApplyMessageFunc(ibs, message.From(), result.Coinbase, &execResult, chainRules)
	result.Logs = append(result.Logs, ibs.GetLogs(txTask.TxIndex, txTask.TxHash(), blockNum, txTask.BlockHash())...)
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

// chargeSenderAtValidation returns the sender charge writes and the account it charged, or nil when the sender's nonce or balance after prior txs rejects the tx.
func chargeSenderAtValidation(txTask *exec.TxTask, result *execResult, version state.Version, vm *state.VersionMap, stateReader state.StateReader) (*state.WriteSet, *accounts.Account, error) {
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
	ws := &state.WriteSet{}
	ws.SetBalance(sender, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: sender, Path: state.BalancePath, Version: version, Reason: tracing.BalanceDecreaseGasBuy},
		Val:         u256.Sub(acc.Balance, charge),
	})
	nonceReason := tracing.NonceChangeEoACall
	if msg.To().IsNil() {
		nonceReason = tracing.NonceChangeContractCreator
	}
	ws.SetNonce(sender, &state.VersionedWrite[uint64]{
		WriteHeader: state.WriteHeader{Address: sender, Path: state.NoncePath, Version: version, NonceReason: nonceReason},
		Val:         acc.Nonce + 1,
	})
	// A run that skipped the transfer frame left the recipient credit to validation.
	if to := msg.To(); !to.IsNil() && to != sender && result.ExecutionResult.Err == nil && !msg.Value().IsZero() {
		if _, credited := result.TxOut.GetBalance(to); !credited {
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
				WriteHeader: state.WriteHeader{Address: to, Path: state.BalancePath, Version: version, Reason: tracing.BalanceChangeTransfer},
				Val:         credit,
			})
		}
	}
	return ws, acc, nil
}

type taskVersion struct {
	*execTask
	version      state.Version
	versionMap   *state.VersionMap
	profile      bool
	stats        map[int]ExecutionStat
	statsMutex   *sync.Mutex
	execCpuNanos *atomic.Int64
	progress     exec.TxProgress
}

// TaskDone hands a regular transaction's measured run time to the round; the worker calls it, so a run
// finishing after its round was cut is still reported.
func (ev *taskVersion) TaskDone(result *exec.TxResult) {
	if ev.progress == nil || result.Err != nil {
		return
	}
	if h := ev.execTask.TxHash(); h != (common.Hash{}) {
		ev.progress.TxExecuted(h, result.Duration)
	}
}

func (ev *taskVersion) Trace() bool {
	return ev.Task.(*exec.TxTask).Trace
}

func (ev *taskVersion) Execute(evm *vm.EVM,
	engine rules.Engine,
	genesis *types.Genesis,
	ibs *state.IntraBlockState,
	stateWriter state.StateWriter,
	chainConfig *chain.Config,
	chainReader rules.ChainReader,
	dirs datadir.Dirs,
	calcFees bool,
) (result *exec.TxResult) {
	var start time.Time
	if ev.profile || logNpPhases {
		start = time.Now()
	}

	// Don't run post apply message during the state transition it is handled in finalize
	postApplyMessage := evm.Context.PostApplyMessage
	evm.Context.PostApplyMessage = nil
	defer func() { evm.Context.PostApplyMessage = postApplyMessage }()

	if stall := dbg.ExecTxStall; stall > 0 && ev.execTask.TxHash() != (common.Hash{}) {
		time.Sleep(stall)
	}

	result = ev.execTask.Execute(evm, engine, genesis, ibs, stateWriter,
		chainConfig, chainReader, dirs, !ev.shouldDelayFeeCalc)

	// Occupancy accounting: sum every incarnation's exec CPU (including aborts) so
	// occupancy reveals whether workers are starved or compute-bound.
	if logNpPhases && ev.execCpuNanos != nil {
		ev.execCpuNanos.Add(time.Since(start).Nanoseconds())
	}

	// Carry the read-dependency verdict: >= 0 means the tx read an in-flight or
	// mid-execution-changed value and must re-execute once that predecessor commits
	// — a scheduler verdict, not an execution error.
	result.Dep = ibs.DepTxIndex()

	if result.Err != nil {
		return result
	}

	if ev.profile {
		end := time.Now()
		ev.statsMutex.Lock()
		ev.stats[ev.version.TxIndex] = ExecutionStat{
			TxIdx:       ev.version.TxIndex,
			Incarnation: int(ev.version.Incarnation),
			Duration:    end.Sub(start),
		}
		ev.statsMutex.Unlock()
	}

	return result
}

func (ev *taskVersion) Reset(evm *vm.EVM, ibs *state.IntraBlockState, callTracer *calltracer.CallTracer) error {
	if err := ev.execTask.Reset(evm, ibs, callTracer); err != nil {
		return err
	}
	ibs.SetVersionMap(ev.versionMap)
	// Point the per-task reader at this task's block: it reads finished-but-uncommitted
	// blocks < this one in front of the raw base.
	if r, ok := ibs.StateReader().(*state.PrevBlockReader); ok {
		r.SetBlock(ev.version.BlockNum)
	}
	// A history reader at the task's own txNum already holds the writes of the block's earlier
	// tasks, which the version map supplies; reading where the block's first task starts keeps
	// the origins it seeds the same for every task.
	if h, ok := state.HistoryReaderOf(ibs.StateReader()); ok {
		h.SetTxNum(ev.version.TxNum - uint64(ev.index))
	}
	ibs.SetVersion(ev.version.Incarnation)
	return nil
}

func (ev *taskVersion) Version() state.Version {
	return ev.version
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
	tasks      []exec.Task
	consumers  *resultStream
	profile    bool
	exhausted  *ErrLoopExhausted
	balSidecar *types.BlockAccessListSidecar
}

type blockExecutor struct {
	sync.Mutex
	blockNum   uint64
	blockHash  common.Hash
	balSidecar *types.BlockAccessListSidecar

	tasks   []*execTask
	results []*execResult

	// Execution tasks stores the state of each execution task
	execTasks execStatusList

	// Validate tasks stores the state of each validation task
	validateTasks execStatusList

	// Publish tasks stores the state tasks ready for publication
	publishTasks execStatusList

	// Multi-version map
	versionMap *state.VersionMap

	// Stores the inputs and outputs of the last incarnation of all transactions
	blockIO *state.VersionedIO

	// Time records when the parallel execution starts
	begin time.Time

	// Enable profiling
	profile bool

	// Stats for debugging purposes
	cntExec, cntSpecExec, cntValidationFail int

	// finalizedResults stores the finalized execResult snapshot per TX, so the
	// publish loop can't see a different incarnation if be.results[tx] is overwritten
	// between finalize and publish.
	finalizedResults map[int]*execResult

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

	// revalidate[tx]: since tx last passed validation, a write to a cell it read has
	// published, so it must be re-validated at the finalize boundary. A clean tx is
	// provably still valid there — every predecessor is final and any write to one of
	// its read cells went through markReadersDirty. Maintained only on the execLoop
	// (the single result-processing/finalize goroutine), like readerByAddr, so no lock.
	revalidate map[int]bool

	// committedFrontier is the highest contiguous finalized task (== coinbaseFlushedUpTo).
	// Fan-out: each worker waits for its actual dependency target, not the linear
	// predecessor. wakeAt maps a frontier value to its waiters; finalizing task F
	// re-queues exactly wakeAt[F] on the pool (directed, no broadcast).
	committedFrontier atomic.Int64
	wakeMu            sync.Mutex
	wakeAt            map[int][]*poolTask
	// poolTasks[i] is task i's pool state. After sending its result a task is parked
	// (no goroutine); the committed-dependent re-check re-queues it to re-execute.
	poolTasks []*poolTask
	pool      *taskPool
	// runInc[i] is the highest incarnation ever RUN for task i, enforcing that each
	// execution uses a strictly ascending incarnation. Init -1.
	runInc []atomic.Int64
	// selfLoopDispatched guards against re-dispatching a task the self-loop worker
	// already owns: the worker owns all re-execution, so the scheduler dispatches
	// each task exactly once. Touched only on the exec-loop goroutine.
	selfLoopDispatched map[int]bool

	// cut marks a round the caller stopped, shortened to its first cutLen tasks (exec3_stop.go).
	cut    bool
	cutLen int
	// gasFull marks a round that ended because the block had no room for its next transaction.
	gasFull   bool
	onGasFull func()
	// stopSeen and stopInFlight record when the stop was first observed and how many tasks were out then.
	stopSeen     time.Time
	stopInFlight int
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

// adoptRoundState gives a new block executor the round's remaining block gas and, for a flashblock
// accumulation round, the versioned state carried on the SD across the rounds of one block.
func (pe *parallelExecutor) adoptRoundState(be *blockExecutor) {
	if g := pe.blockGas; g != nil {
		be.gasPool = protocol.NewBlockGasPool(g.Regular, g.State, g.Blob)
		be.onGasFull = g.Full
	}
	if !pe.isForkValidation || pe.doms == nil || !pe.doms.FlashblockAccumulating() {
		return
	}
	if v, ok := pe.doms.GetVersionedIO().(*state.VersionedIO); ok && v != nil {
		be.blockIO = v
	}
	if v, ok := pe.doms.GetVersionMap().(*state.VersionMap); ok && v != nil {
		be.versionMap = v
	}
	pe.doms.SetVersionedIO(be.blockIO)
	pe.doms.SetVersionMap(be.versionMap)
}

// taskCount is the number of tasks the block keeps: all of them, or the prefix a stopped round was cut to.
func (be *blockExecutor) taskCount() int {
	if be.cut {
		return be.cutLen
	}
	return len(be.tasks)
}

// sendResult fans out an applyResult to every registered consumer. The
// backpressure, mustDeliver and closed-channel semantics live in the registry.
func (be *blockExecutor) sendResult(ctx context.Context, r applyResult, mustDeliver bool) error {
	return be.consumers.publish(ctx, r, mustDeliver)
}

func newBlockExec(blockNum uint64, blockHash common.Hash, gasPool *protocol.GasPool, accessList types.BlockAccessList, consumers *resultStream, profile bool, exhausted *ErrLoopExhausted) *blockExecutor {
	versionMap := state.NewVersionMap(accessList)
	versionMap.SeedAddresses()
	be := &blockExecutor{
		blockNum:            blockNum,
		blockHash:           blockHash,
		begin:               time.Now(),
		stats:               map[int]ExecutionStat{},
		finalizedResults:    map[int]*execResult{},
		blockIO:             &state.VersionedIO{},
		versionMap:          versionMap,
		profile:             profile,
		consumers:           consumers,
		gasPool:             gasPool,
		exhausted:           exhausted,
		coinbaseFlushedUpTo: -1,
		writeChangedPrev:    map[int]*state.WriteSet{},
		readerByAddr:        map[accounts.Address][]addrReader{},
		revalidate:          map[int]bool{},
		selfLoopDispatched:  map[int]bool{},
	}
	be.committedFrontier.Store(-1)
	return be
}

// indexReads records taskIdx as a reader of every address and path in rs. Entries and path
// bits only accumulate across incarnations, so the mask over-approximates the latest read
// set; the DependsOn re-check filters stale entries at the cost of a redundant check.
func (be *blockExecutor) indexReads(taskIdx int, rs state.ReadSet) {
	rs.RangeFullHeaders(func(a accounts.Address, p state.AccountPath, _ accounts.StorageKey, _ state.ReadHeader) bool {
		l := be.readerByAddr[a]
		i, found := slices.BinarySearchFunc(l, taskIdx, cmpReaderTx)
		if found {
			l[i].paths |= pathBit(p)
		} else {
			be.readerByAddr[a] = slices.Insert(l, i, addrReader{taskIdx, pathBit(p)})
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

// markReadersDirty flags every successor reader (> writerTx) of a cell writerTx
// just published as needing finalize-boundary re-validation: a value it read may
// have changed. Only successors can be invalidated by writerTx's write. Runs only
// on the execLoop, so the readerByAddr read and revalidate write need no lock. A missed
// reader is unsafe; the finalize oracle (ERIGON_ASSERT) guards against that.
func (be *blockExecutor) markReadersDirty(writerTx int, ws *state.WriteSet) {
	if ws == nil {
		return
	}
	written := map[accounts.Address]uint16{}
	for h := range ws.AllHeaders() {
		if h.Path.AffectsAccountLifecycle() {
			written[h.Address] = ^uint16(0) // invalidates a read of any path at the address
		} else {
			written[h.Address] |= pathBit(h.Path)
		}
	}
	for addr, paths := range written {
		readers := readersAbove(be.readerByAddr[addr], writerTx)
		if len(readers) == 0 || be.versionMap.WritesAlreadySeeded(addr, ws) {
			continue
		}
		for _, r := range readers {
			if r.paths&paths != 0 && !be.revalidate[r.tx] && be.blockIO.ReadSet(be.tasks[r.tx].Task.Version().TxIndex).DependsOnAt(ws, addr) {
				be.revalidate[r.tx] = true
			}
		}
	}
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
func (be *blockExecutor) finalizeValidatedTx(pe *parallelExecutor, applyTx kv.TemporalTx, tx int, txTask exec.Task, txResult *execResult, txVersion state.Version, stateReader *state.StateReader) (*blockResult, error) {
	be.finalizedResults[tx] = txResult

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
	// Receipt offsets only exist for real chain txs; other task types (tests) carry
	// no receipt.
	_, isChainTx := txTask.(*exec.TxTask)
	if isChainTx && txVersion.TxIndex > 0 && !txTask.IsBlockEnd() {
		if tx > 0 {
			// In-order finalization guarantees the previous regular tx already has its
			// receipt; a miss would persist corrupted offsets, so fail loudly.
			prevRes := be.finalizedResults[tx-1]
			if prevRes == nil || prevRes.Receipt == nil {
				return nil, fmt.Errorf("parallel exec: missing finalized receipt for tx %d (task %d) in block %d", txVersion.TxIndex-1, tx-1, be.blockNum)
			}
			cumulativeGasUsed = prevRes.Receipt.CumulativeGasUsed
			firstLogIndex = prevRes.Receipt.FirstLogIndexWithinBlock + uint32(len(prevRes.Receipt.Logs))
		} else if base, ok := pe.preExecReceiptBase(); ok {
			cumulativeGasUsed = base.CumulativeGasUsed
			firstLogIndex = base.NextLogIndex
			be.blobGasUsed = base.BlobGasUsed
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
			// finalize reads sd.mem for the committed base; the IBS's versionMap
			// composes the intra-block view.
			*stateReader = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), be.blockNum)
		}
	}

	_, addReads, finalizeWrites, err := txResult.finalize(cumulativeGasUsed, firstLogIndex, pe.cfg.engine, be.versionMap, *stateReader)
	if err != nil {
		return nil, err
	}
	addWrites := finalizeWrites

	// Merge any additional reads/writes produced during finalize (fee calc, post apply, etc)
	if addReads.Len() > 0 {
		existing := be.blockIO.ReadSet(txVersion.TxIndex)
		existing.MergeFrom(addReads)
		be.blockIO.RecordReads(txVersion, existing)
	}
	if !addWrites.IsEmpty() {
		// Merge finalization writes with existing execution writes.
		existingWrites := be.blockIO.WriteSet(txVersion.TxIndex)
		merged := existingWrites.Merge(addWrites)
		be.blockIO.RecordWrites(txVersion, merged)

		// Flush the merged writes (including fee changes) so subsequent per-tx
		// finalizations see the full post-tx state via the versionMap fallback chain.
		be.versionMap.FlushVersionedWrites(merged, true)
		be.markReadersDirty(tx, merged)
	}

	// A read-only versionMap-slice view over the tx's raw write-set; apply and
	// the calculator resolve each account's base from the versionMap.
	rawWrites, err := state.WithoutVanished(be.blockIO.WriteSet(txVersion.TxIndex), be.versionMap, txVersion.TxIndex, txTask.Rules().IsAmsterdam, *stateReader)
	if err != nil {
		return nil, err
	}
	txResult.writes = state.NewVersionMapWriteView(rawWrites, be.versionMap, txVersion.TxIndex)

	// Snapshot before pushing so the publish loop can't see a later incarnation if
	// be.results[tx] is overwritten by a concurrent worker.
	be.finalizedResults[tx] = txResult
	txResult.cumulativeBlobGasUsed = be.blobGasUsed
	be.publishTasks.pushPending(tx)
	return nil, nil
}

// advanceCoinbaseAndFinalize runs the in-order tail over the contiguous validated
// prefix not yet finalized. For each tx it computes the calcFees coinbase credit
// (flushing the tip and advancing coinbaseFlushedUpTo, which coinbase readers gate
// on), then runs the finalize tail. Both need the contiguous validated prefix:
// calcFees needs FeeTipped final, the finalize tail needs the predecessor's receipt.
func (be *blockExecutor) advanceCoinbaseAndFinalize(pe *parallelExecutor, applyTx kv.TemporalTx, stateReader *state.StateReader) (*blockResult, error) {
	maxValidated := be.validateTasks.maxComplete()
	for tx := be.coinbaseFlushedUpTo + 1; tx <= maxValidated; tx++ {
		// Use the validated snapshot, not be.results[tx]: a concurrent worker may
		// have overwritten be.results[tx] with a later incarnation between passes.
		txTask := be.tasks[tx].Task
		txResult := be.finalizedResults[tx]
		txVersion := txResult.Task.Version()

		// Authoritative re-validation at the finalize boundary: every predecessor
		// < tx is now final, so this is the last point a stale read can be caught.
		// Incremental: a tx untouched since it validated (no write to a cell it read
		// has published — tracked via markReadersDirty) is provably still valid here,
		// so only dirty txs are re-checked. Under ERIGON_ASSERT clean txs are checked
		// too and a failure panics, proving the dirty-tracking is complete. If stale,
		// un-commit and stop the sweep; the fixpoint loop re-executes it.
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() && txResult.Err == nil {
			dirty := be.revalidate[tx]
			if dirty || dbg.AssertEnabled {
				if !be.validateNow(txVersion.TxIndex) {
					if !dirty {
						panic(fmt.Sprintf("revalidate oracle: clean tx %d failed finalize re-validation", tx))
					}
					be.validateTasks.clearComplete(tx)
					be.signalSelfLoopReexec(tx)
					break
				}
				delete(be.revalidate, tx)
			}
		}
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() && txResult.Err == nil && pe.stoppableRound() && !be.fitsBlockGas(txTask) {
			be.gasFull = true
			if be.onGasFull != nil {
				be.onGasFull()
			}
			break
		}
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() && txResult.Err == nil {
			taskVer, ok := txResult.Task.(*taskVersion)
			if !ok {
				return nil, fmt.Errorf("apply loop: unexpected task type for tx %d: result.Task=%T", tx, txResult.Task)
			}
			if *stateReader == nil {
				if txTask.IsHistoric() {
					*stateReader = pe.prevBlockBase(state.NewHistoryReaderV3WithSharedDomains(applyTx, pe.domainsRead(), txTask.Version().TxNum), be.blockNum)
				} else {
					*stateReader = pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(applyTx)), be.blockNum)
				}
			}
			var ownedWrites *state.WriteSet // a copy this loop made, so it can be extended in place, unlike the worker's TxOut
			if chainTx, ok := txTask.(*exec.TxTask); ok && chainTx.ChargesSenderAtValidation(int(txVersion.Incarnation)) {
				senderWrites, charged, err := chargeSenderAtValidation(chainTx, txResult, txVersion, be.versionMap, *stateReader)
				if err != nil {
					return nil, err
				}
				if senderWrites == nil {
					be.validateTasks.clearComplete(tx)
					be.signalSelfLoopReexec(tx)
					break
				}
				// Serial execution reads the sender before charging it; the block access list
				// needs that read to tell a balance spent to zero from a no-op touch.
				reads := be.blockIO.ReadSet(txVersion.TxIndex)
				if sender, err := chainTx.TxSender(); err == nil {
					reads.SetBalance(sender, state.VersionedRead[uint256.Int]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: charged.Balance})
					reads.SetNonce(sender, state.VersionedRead[uint64]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: charged.Nonce})
				}
				be.blockIO.RecordReads(txVersion, reads)
				be.versionMap.FlushVersionedWrites(senderWrites, false)
				ownedWrites = be.blockIO.WriteSet(txVersion.TxIndex).Merge(senderWrites)
				be.blockIO.RecordWrites(txVersion, ownedWrites)
				be.markReadersDirty(tx, senderWrites)
				// A charge-at-validation sender's gas debit is not in the worker's TxOut, so
				// calcFees' coinbase/burnt override (which reads TxOut) would miss it and credit
				// the fee onto the stale pre-charge balance when the sender is the fee recipient.
				txResult.TxOut = ownedWrites
			}
			tipWrites, err := txResult.calcFees(taskVer, be.versionMap, *stateReader, txTask.Rules())
			if err != nil {
				return nil, err
			}
			if !tipWrites.IsEmpty() {
				// Flush the tip as an Estimate; the whole tx is promoted to Done at the
				// seal point below.
				be.versionMap.FlushVersionedWrites(tipWrites, false)
				if ownedWrites != nil {
					ownedWrites.MergeFrom(tipWrites)
				} else {
					be.blockIO.RecordWrites(txVersion, be.blockIO.WriteSet(txVersion.TxIndex).Merge(tipWrites))
				}
				be.markReadersDirty(tx, tipWrites)
			}
		}
		be.coinbaseFlushedUpTo = tx
		// Promote the whole tx Estimate->Done and seal in one step. Done is granted
		// only at the seal frontier, so no committed-dependent re-exec can downgrade a
		// Done cell a reader already consumed, and a later write to a sealed cell trips
		// assertUnsealed. System/init and block-end txs are seal-exempt (final already).
		if txVersion.TxIndex >= 0 && !txTask.IsBlockEnd() {
			be.versionMap.MarkWritesComplete(be.blockIO.WriteSet(txVersion.TxIndex))
			be.versionMap.SealUpTo(txVersion.TxIndex)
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
	delete(be.wakeAt, tx)
	be.wakeMu.Unlock()
	for _, pt := range waiters {
		be.pool.push(pt)
	}
}

// signalSelfLoopReexec re-queues the parked task of an already-sent tx to
// re-execute, or latches the request when the task is still running.
func (be *blockExecutor) signalSelfLoopReexec(tx int) {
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
		pt.mu.Unlock()
		if !be.requeueAt(tx, tx-1, pt) {
			be.pool.push(pt)
		}
		return
	}
	pt.pending = true
	pt.mu.Unlock()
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

// requeueAt registers pt to be re-queued when the frontier reaches target. Returns
// false when the frontier is already there; the caller then continues in place.
func (be *blockExecutor) requeueAt(tx, target int, pt *poolTask) bool {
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
	be.wakeMu.Lock()
	defer be.wakeMu.Unlock()
	if int(be.committedFrontier.Load()) >= target {
		return false
	}
	be.wakeAt[target] = append(be.wakeAt[target], pt)
	return true
}

// revalidateCommittedDependents re-checks changedTx's committed-but-not-published
// dependents against the current versionMap: a still-valid tx stays committed so
// maxValidated does not regress; one that now fails is un-committed and re-queued,
// cascading to its own dependents. Published txs are excluded (already streamed to
// commitment). A dependent is any committed tx reading a key in changedTx's OLD ∪
// NEW write-set — NEW for added/revalued keys, OLD for dropped ones. oldWrites is
// nil for a validation failure (no prior incarnation).
func (be *blockExecutor) revalidateCommittedDependents(changedTx int, oldWrites *state.WriteSet) {
	// be.tasks / status lists are keyed by task index; be.blockIO by block-level
	// TxIndex. They differ by the block's leading system tx, so blockIO reads map
	// through be.tasks[i].Task.Version().TxIndex.
	newWrites := be.blockIO.WriteSet(be.tasks[changedTx].Task.Version().TxIndex)
	for _, tx := range be.revalCandidates(changedTx, newWrites, oldWrites) {
		if !be.validateTasks.checkComplete(tx) || be.publishTasks.checkComplete(tx) {
			continue
		}
		rs := be.blockIO.ReadSet(be.tasks[tx].Task.Version().TxIndex)
		hasDep := state.HasReadDep(newWrites, rs) || (oldWrites != nil && state.HasReadDep(oldWrites, rs))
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
		txResult := be.finalizedResults[tx]
		if txResult == nil {
			continue
		}
		txVersion := txResult.Task.Version()
		if be.validateNow(txVersion.TxIndex) {
			continue
		}
		be.cntValidationFail++
		be.execFailed[tx]++
		be.validateTasks.clearComplete(tx)
		// Signal the parked worker to re-execute in place; leave execTasks complete so
		// the re-sent result re-validates without going through the dispatch path.
		be.signalSelfLoopReexec(tx)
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
	add(newWrites, be.versionMap.HasBAL)
	add(oldWrites, false)
	return slices.Sorted(maps.Keys(set))
}

// fitsBlockGas reports whether the block has room for txTask's declared gas limits.
func (be *blockExecutor) fitsBlockGas(txTask exec.Task) bool {
	txn := txTask.Tx()
	if txn == nil {
		return true
	}
	limits, err := protocol.TransactionGasLimits(txn, txTask.Rules().IsAmsterdam)
	if err != nil {
		return true
	}
	return protocol.CheckBlockGasInclusion(be.gasPool, limits.Execution, limits.State, txn.GetBlobGas()) == nil
}

func (be *blockExecutor) validateNow(txIdx int) bool {
	return be.versionMap.ValidateVersion(txIdx, be.blockIO,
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
			txResult := be.results[tx]
			txVersion := txResult.Task.Version()

			// Validation is unconditional: a verdict also depends on the unstamped origin layer, so a quiet
			// write stamp does not imply an unchanged read set.
			valid := be.validateNow(txVersion.TxIndex)

			if valid {
				// A regular OCC tx's writes go Validated here, not Done: a reader
				// continues on them (early break) but they stay revertible until the
				// in-order seal promotes them to Done. System and block-end txs are
				// seal-exempt and final now.
				if txVersion.TxIndex < 0 || be.tasks[tx].Task.IsBlockEnd() {
					be.versionMap.MarkWritesComplete(be.blockIO.WriteSet(txVersion.TxIndex))
				} else {
					be.versionMap.MarkWritesValidated(be.blockIO.WriteSet(txVersion.TxIndex), be.isFeeRecipient(txResult))
				}
				be.validateTasks.markComplete(tx)
				// Validated against current state; only a later write to one of its
				// read cells (markReadersDirty) re-flags it for finalize re-validation.
				delete(be.revalidate, tx)
				be.finalizedResults[tx] = txResult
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
			be.signalSelfLoopReexec(tx)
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
	task, ok := res.Task.(*taskVersion)

	if !ok {
		return nil, fmt.Errorf("unexpected task type: %T", res.Task)
	}

	tx := task.index
	if be.cut && tx >= be.cutLen {
		return nil, nil
	}
	if be.publishTasks.checkComplete(tx) {
		if res.Err != nil {
			pe.logger.Warn("[parallel] dropped a failed result for a published tx", "block", be.blockNum, "tx", res.Version().TxIndex, "incarnation", res.Version().Incarnation, "err", res.Err)
		} else {
			pe.logger.Debug("[parallel] dropped a result for a published tx", "block", be.blockNum, "tx", res.Version().TxIndex, "incarnation", res.Version().Incarnation)
		}
		return nil, nil
	}
	be.results[tx] = &execResult{TxResult: res}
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

	be.blockIO.RecordReads(txVersion, res.TxIn)
	be.indexReads(tx, res.TxIn)
	// This tx's writes just published; flag any successor that already read one of
	// its cells for finalize-boundary re-validation.
	be.markReadersDirty(tx, res.TxOut)

	if res.Version().Incarnation == 0 {
		be.blockIO.RecordWrites(txVersion, res.TxOut)
	} else {
		prevWrites := be.blockIO.WriteSet(txVersion.TxIndex)
		hasWriteChange := res.TxOut.HasNewWrite(prevWrites)

		if be.dropUnwritten(txVersion, prevWrites, res.TxOut) {
			hasWriteChange = true
		}

		be.blockIO.RecordWrites(txVersion, res.TxOut)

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
		fmt.Println(tracePrefix, "RD", be.blockIO.ReadSet(txVersion.TxIndex).Len(), "WRT", be.blockIO.WriteSet(txVersion.TxIndex).Count())
		be.blockIO.ReadSet(txVersion.TxIndex).TraceReads(tracePrefix)
		for h := range be.blockIO.WriteSet(txVersion.TxIndex).AllHeaders() {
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
			task := be.tasks[tx].Task
			// Use the finalized snapshot — be.results[tx] may have been
			// overwritten by a later incarnation from a concurrent worker.
			result := be.finalizedResults[tx]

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
			finalIndex := be.tasks[len(be.tasks)-1].Task.Version().TxIndex
			if (task.Rules().IsAmsterdam || pe.cfg.experimentalBAL) && be.tasks[0].Task.Version().TxIndex == -1 {
				applyResult.txIO = be.blockIO
				applyResult.balSealed = min(task.Version().TxIndex+2, finalIndex+1)
			}

			pe.lastExecutedTxNum.Store(int64(applyResult.txNum))
			applyResult.versionMap = be.versionMap
			if result.writes != nil {
				applyResult.writes = result.writes
				be.applyCount += applyResult.writes.Count()
			}

			if err := be.sendResult(ctx, &applyResult, false); err != nil {
				return nil, err
			}
		}
	}

	be.cutIfStopped(pe)
	if be.gasFull && !be.cut && be.execTasks.inProgressCount() == 0 {
		return nil, errRoundGasFull
	}

	if n := be.taskCount(); be.publishTasks.countComplete() == n && be.execTasks.countComplete() == n {
		var allDeps map[int]map[int]bool

		var deps state.DAG

		if be.profile {
			allDeps = state.GetDep(be.blockIO)
			deps = state.BuildDAG(be.blockIO, pe.logger)
		}

		isPartial := len(be.tasks) > 0 && be.tasks[0].Version().TxIndex != -1
		// A flashblock accumulation round is partial (folded, never root-checked); its close is the complete block.
		accumulating := pe.isForkValidation && pe.doms != nil && pe.doms.FlashblockAccumulating()
		if pe.isForkValidation && pe.doms != nil {
			isPartial = accumulating
		}

		txTask := be.tasks[be.taskCount()-1].Task

		var blockReceipts types.Receipts
		for i := range be.results[:be.taskCount()] {
			// Prefer the finalized snapshot: a worker may overwrite be.results[i]
			// with a later receiptless incarnation after finalize set the receipt on
			// finalizedResults[i]. Falls back to be.results[i] when unfinalized.
			txResult := be.finalizedResults[i]
			if txResult == nil {
				txResult = be.results[i]
			}
			if receipt := txResult.Receipt; receipt != nil {
				blockReceipts = append(blockReceipts, receipt)
			}
		}

		var header *types.Header
		var txs types.Transactions
		if tt, ok := txTask.(*exec.TxTask); ok {
			header = tt.Header
			txs = tt.Txs
		}

		receiptsComplete := !isPartial
		if isPartial && !accumulating && be.blockNum > 0 && header != nil {
			startTxIndex := be.tasks[0].Version().TxIndex
			blockStartTxNum := be.tasks[0].Version().TxNum - uint64(startTxIndex) - 1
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
				var vio *state.VersionedIO
				if err == nil {
					vio, err = bal.RederiveFromHistory(ctx, pe.cfg.chainConfig, pe.cfg.engine, pe.cfg.blockReader, applyTx, block, blockStartTxNum, pe.logger)
				}
				if err == nil {
					_, err = bal.Process(be.balSidecar, header, nil, vio, true, false, pe.cfg.dirs.DataDir, pe.logger)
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
		if be.blockNum > 0 && !be.cut {
			lastResult := be.results[len(be.results)-1]
			finalTask := be.tasks[len(be.tasks)-1].Task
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

			ibs := state.NewWithVersionMap(reader, be.versionMap)
			defer ibs.Close()
			ibs.SetVersion(finalVersion.Incarnation)
			ibs.SetTxContext(finalVersion.BlockNum, finalVersion.TxIndex)
			ibs.StartAccessRecording()

			if tt, ok := lastResult.Task.(*taskVersion).Task.(*exec.TxTask); ok {
				// Syscalls share the main ibs so their writes land in
				// ibs.VersionedWrites and reach finalizeWrites. A separate syscallIBS
				// would strand those writes and never feed them to the commitment
				// calculator, producing a wrong trie root when an EIP-7002/7251 SSTORE
				// changes a previously-untouched slot.
				syscallIBS := ibs

				syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
					ret, err := protocol.SysCallContract(contract, data, pe.cfg.chainConfig, syscallIBS, tt.Header, pe.cfg.engine, false, *pe.cfg.vmConfig)
					if err != nil {
						return nil, err
					}
					lastResult.Logs = append(lastResult.Logs, syscallIBS.GetRawLogs(tt.TxIndex)...)
					return ret, err
				}

				chainReader := consensuschain.NewReader(pe.cfg.chainConfig, applyTx, pe.cfg.blockReader, pe.logger)
				// The block-end of a flashblock runs once, at its close, not on every accumulation round.
				var finErr error
				if !accumulating {
					_, finErr = pe.cfg.engine.Finalize(
						pe.cfg.chainConfig, types.CopyHeader(tt.Header), ibs, tt.Uncles, blockReceipts,
						tt.Withdrawals, chainReader, syscall, false, pe.logger,
					)
				}
				// A system-contract read can fail during Finalize and be applied as a
				// zero value without surfacing through finErr; treat it as an
				// infrastructure failure, not an invalid block.
				if stateErr := ibs.StateReadError(); stateErr != nil {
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
				blockEndLogs = syscallIBS.GetRawLogs(tt.TxIndex)

				be.blockIO.RecordReads(finalVersion, ibs.VersionedReads())

				ivw, err := finalizedBlockWrites(ibs, tt.Rules(), be.blockNum)
				if err != nil {
					return be.operationalBlockResult(err), nil
				}
				if !ivw.IsEmpty() {
					be.blockIO.RecordWrites(finalVersion, ivw)
					be.versionMap.FlushVersionedWrites(ivw, true)
				}

				// A read-only versionMap-slice view over the finalize write-set.
				finalizeWrites = state.NewVersionMapWriteView(ivw, be.versionMap, finalVersion.TxIndex)
				be.applyCount += finalizeWrites.Count()
			}
		}

		// Send the finalize txResult; the apply loop folds its state writes and
		// indexes its block-end logs at block end. Sent when there are finalize
		// writes OR block-end logs to index (a block-end syscall may emit logs
		// without a net state change).
		if (finalizeWrites != nil && !finalizeWrites.IsEmpty()) || len(blockEndLogs) > 0 {
			lastResult := be.results[len(be.results)-1]
			// The final virtual task has already published its receipt-cache update.
			// Keep the block-end logs separate so folding them does not write receipts.
			if err := be.sendResult(ctx, &txResult{
				blockNum:   be.blockNum,
				blockHash:  be.blockHash,
				txNum:      txTask.Version().TxNum,
				rules:      lastResult.Rules(),
				writes:     finalizeWrites,
				versionMap: be.versionMap,
				logs:       blockEndLogs,
				isFinalize: true,
			}, false); err != nil {
				return nil, err
			}
		}

		pe.prevBlocks.PushHead(be.blockNum, txTask.Version().TxNum, be.versionMap)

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
			TxIO:             be.blockIO,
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
		if !isPartial && len(be.tasks) > 0 && commitmentdb.ParentReadsWanted() && !slices.ContainsFunc(be.tasks, func(t *execTask) bool { return t.Task.IsHistoric() }) {
			be.result.parentState = parentStateFromReads(be.blockIO)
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
		for i := range be.runInc {
			be.runInc[i].Store(-1)
		}
		be.wakeAt = map[int][]*poolTask{}
	}

	if be.stopping(pe) {
		return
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
			execTask := be.tasks[nextTx]
			isNextValidated := nextTx == maxValidated+1

			tv := &taskVersion{
				execTask:     execTask,
				versionMap:   be.versionMap,
				profile:      be.profile,
				stats:        be.stats,
				statsMutex:   &be.Mutex,
				execCpuNanos: &be.execCpuNanos,
				progress:     pe.txProgress,
			}

			// Re-execution reuses the existing pool task, so the scheduler must not
			// create another task for the same transaction.
			if be.selfLoopDispatched[nextTx] {
				be.cntExec++
				dispatched++
				continue
			}
			be.selfLoopDispatched[nextTx] = true
			version := execTask.Version()
			version.Incarnation = 0
			tv.version = version
			pe.dispatchPoolTask(be, tv)
			budget--

			if !isNextValidated {
				be.cntSpecExec++
			}
			be.cntExec++
			dispatched++
		}
		return dispatched
	}

	dispatch()
}

// isCancellation reports whether err is the caller having stopped the run (cancelled or past its deadline) rather than a failure.
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// isInProgressHeader reports a flashblock header still being assembled: its receipt root is all-zero, which no real header carries.
// flashblockAccess is one round's record for the block access list: its IO, and how many transactions it added to the body.
type flashblockAccess struct {
	io  *state.VersionedIO
	txs int
}

// flashblockAccessList builds a round-built block's access list at its close, from the rounds' records and the
// block end's IO; the header it closes under is in progress, so the list is the block's output, not checked against it.
func flashblockAccessList(doms *execctx.SharedDomains, blockNum uint64, h *types.Header, closeIO *state.VersionedIO,
	isAmsterdam bool, dataDir string, logger log.Logger) (types.BlockAccessList, error) {
	b := state.NewBlockAccessListBuilder()
	for _, r := range doms.FlashblockAccess() {
		round := r.(flashblockAccess)
		if b.Next() < 0 {
			b.Add(-1, round.io.ReadSet(-1), round.io.WriteSet(-1))
		}
		for end := b.Next() + round.txs; b.Next() < end; {
			i := b.Next()
			b.Add(i, round.io.ReadSet(i), round.io.WriteSet(i))
		}
	}
	list := bal.Create(blockNum, b, closeIO, dataDir, logger)
	if err := list.Validate(); err != nil {
		return nil, fmt.Errorf("block %d: invalid computed block access list: %w", blockNum, err)
	}
	if isAmsterdam {
		if err := list.ValidateMaxItems(h.GasLimit); err != nil {
			return nil, fmt.Errorf("%w, block %d: %w", rules.ErrInvalidBlock, blockNum, err)
		}
	}
	doms.SetFlashblockAccessList(list)
	return list, nil
}

func isInProgressHeader(h *types.Header) bool {
	return h != nil && h.ReceiptHash == (common.Hash{})
}

// preExecReceiptBase is where a pre-exec round that resumes mid-block continues its receipts from: the receipt
// cache does not hold the earlier rounds' transactions as of this round's start.
func (pe *parallelExecutor) preExecReceiptBase() (execctx.ReceiptBase, bool) {
	if !pe.isForkValidation || pe.doms == nil {
		return execctx.ReceiptBase{}, false
	}
	return pe.doms.PreExecReceiptBase()
}
