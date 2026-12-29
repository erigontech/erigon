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
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execfinality"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

// PipelineExecutor centralises all staged sync pipeline invocations:
// ProcessFrozenBlocks (startup), RunLoop (FCU catchup), and ValidateBlock
// (fork validation). It is created once and stored on ExecModule.
type PipelineExecutor struct {
	sync                    *stagedsync.Sync
	db                      kv.TemporalRwDB
	blockReader             dbservices.FullBlockReader
	chainConfig             *chain.Config
	engine                  rules.Engine
	validationSync          *stagedsync.Sync
	validationNotifications *shards.Notifications
	stateTransitionObserver StateTransitionObserver
	dispatcher              *Dispatcher
	logger                  log.Logger

	// initialStateReady, when non-nil, is awaited in ProcessFrozenBlocks
	// BEFORE BeginTemporalRw. The storage component (in V2 mode,
	// --snap.lifecycle-driven-by-storage) owns post-download MDBX
	// seeding (OpenFolder, FillDBFromSnapshots, etc.) and runs those
	// in its own RW tx via the orchestrator's postIndexed callback.
	// MDBX is single-writer; if ProcessFrozenBlocks opens its tx
	// BEFORE the orchestrator's postIndexed completes, the two
	// writers deadlock. Set via SetInitialStateReady from production
	// wiring (backend.go) after the storage Provider's Initialize.
	// nil → no wait (legacy mode, non-V2 paths).
	initialStateReady <-chan struct{}

	// initialStateGateReport, when non-nil, describes why
	// initialStateReady has not fired. The text carries the gate's own
	// counts, so the watchdog reads a change in it as progress.
	initialStateGateReport func() string

	// pendingSnapshotReconcile is set by the mode-B unwind path after
	// it has trimmed snapshot files. The next RunLoop reads + clears it
	// and passes FirstCycle=true to Sync.Run so OtterSync's
	// DownloadAndIndexSnapshotsIfNeed (gated on IsFirstCycle in
	// stage_snapshots.go) re-runs ReconcilePreverifiedAgainstDisk and
	// re-fetches the trimmed files. Without this signal a mid-life
	// mode-B unwind leaves a permanent snapshot gap — OtterSync's
	// reconciliation only runs on the very first cycle of the process.
	pendingSnapshotReconcile atomic.Bool
}

// SetInitialStateReady installs the orchestrator's "post-download work
// complete" signal. ProcessFrozenBlocks awaits this BEFORE opening its
// RW tx so the storage component's postIndexed callback (which needs
// its own RW tx to run FillDBFromSnapshots) can complete first. Must
// be called before any ProcessFrozenBlocks invocation; production
// wires this in backend.go after storage.Initialize.
func (pe *PipelineExecutor) SetInitialStateReady(ch <-chan struct{}) {
	pe.initialStateReady = ch
}

// SetInitialStateGateReport installs a description of why the storage
// gate is still shut, used to tell a slow start from a stalled one.
func (pe *PipelineExecutor) SetInitialStateGateReport(fn func() string) {
	pe.initialStateGateReport = fn
}

// SignalSnapshotReconcileNeeded marks the next RunLoop cycle as
// requiring a snapshot reconciliation pass. Called by the mode-B
// unwind path after it trims snapshot files. Idempotent.
func (pe *PipelineExecutor) SignalSnapshotReconcileNeeded() {
	pe.pendingSnapshotReconcile.Store(true)
}

// takeSnapshotReconcileSignal atomically reads and clears the pending
// flag. The caller passes the returned value as FirstCycle to the next
// Sync.Run so OtterSync's DownloadAndIndexSnapshotsIfNeed runs.
func (pe *PipelineExecutor) takeSnapshotReconcileSignal() bool {
	return pe.pendingSnapshotReconcile.Swap(false)
}

// NewPipelineExecutor creates a new executor. validationSync may be nil
// if fork validation is not needed (e.g. in tests that skip ValidateChain).
// validationNotifications must be the same object that was passed to
// NewInMemoryExecution when creating validationSync, so that state changes
// accumulated during fork validation are visible to the ForkValidator.
func NewPipelineExecutor(
	sync *stagedsync.Sync,
	db kv.TemporalRwDB,
	blockReader dbservices.FullBlockReader,
	chainConfig *chain.Config,
	engine rules.Engine,
	validationSync *stagedsync.Sync,
	validationNotifications *shards.Notifications,
	dispatcher *Dispatcher,
	logger log.Logger,
) *PipelineExecutor {
	return &PipelineExecutor{
		sync:                    sync,
		db:                      db,
		blockReader:             blockReader,
		chainConfig:             chainConfig,
		engine:                  engine,
		validationSync:          validationSync,
		validationNotifications: validationNotifications,
		dispatcher:              dispatcher,
		logger:                  logger,
	}
}

// ValidationNotifications returns notifications collected during fork validation.
// On adoption, state changes are appended after pending canonical unwind changes.
func (pe *PipelineExecutor) ValidationNotifications() *shards.Notifications {
	return pe.validationNotifications
}

// Dispatcher returns the notification dispatcher for sending state-change
// notifications. Used by FCU commit paths and Hook.
func (pe *PipelineExecutor) Dispatcher() *Dispatcher {
	return pe.dispatcher
}

// Sync returns the main pipeline Sync object. Needed for PrevUnwindPoint().
func (pe *PipelineExecutor) Sync() *stagedsync.Sync {
	return pe.sync
}

// UnwindTo sets the unwind point on the main pipeline.
func (pe *PipelineExecutor) UnwindTo(unwindPoint uint64, reason stagedsync.UnwindReason, tx kv.Tx) error {
	return pe.sync.UnwindTo(unwindPoint, reason, tx)
}

// RunUnwind executes a pending unwind on the main pipeline.
func (pe *PipelineExecutor) RunUnwind(sd *execctx.SharedDomains, tx kv.TemporalRwTx) error {
	return pe.sync.RunUnwind(sd, tx)
}

// UnwindForValidation keeps speculative progress and notifications off the main pipeline.
func (pe *PipelineExecutor) UnwindForValidation(sd *execctx.SharedDomains, tx kv.TemporalRwTx, unwindPoint uint64) error {
	if err := pe.validationSync.UnwindTo(unwindPoint, stagedsync.ExecUnwind, tx); err != nil {
		return err
	}
	return pe.validationSync.RunUnwind(sd, tx)
}

// RunPrune executes pruning on the main pipeline and returns the last txnum state files may now hold.
func (pe *PipelineExecutor) RunPrune(ctx context.Context, tx kv.RwTx, initialCycle bool, timeout time.Duration) (uint64, error) {
	retireToBlock, err := pe.pruneStages(ctx, pe.sync, tx, initialCycle, timeout)
	if err != nil {
		return 0, err
	}
	return execfinality.CollateToTxNum(ctx, tx, pe.blockReader.TxnumReader(), retireToBlock)
}

// pruneStages prunes through sync, which the startup path supplies as a
// prune-only copy of pe.sync so that pruning runs alongside execution.
func (pe *PipelineExecutor) pruneStages(ctx context.Context, sync *stagedsync.Sync, tx kv.RwTx, initialCycle bool, timeout time.Duration) (retireToBlock uint64, err error) {
	if retireToBlock, err = execfinality.Resolve(tx, sync.Cfg().MaxReorgDepth, initialCycle); err != nil {
		return 0, err
	}
	return retireToBlock, sync.RunPrune(ctx, tx, initialCycle, retireToBlock, timeout)
}

// CommitCycleFn commits the cycle. If another cycle will run after ShouldBreak,
// hasMore is true. The callback can return a fresh transaction and shared domains
// or leave either nil to keep the current one.
type CommitCycleFn func(ctx context.Context, hasMore bool, sd *execctx.SharedDomains) (kv.TemporalRwTx, *execctx.SharedDomains, error)

// PruneFn replaces the in-loop pe.sync.RunPrune call. It is called after
// pe.sync.Run and before CommitCycle. Implementations typically close the
// read-side tx (if separate) and run pruning on a tx of their choosing.
type PruneFn func(ctx context.Context, initialCycle bool, rwtx kv.TemporalRwTx, sd *execctx.SharedDomains) error

// ShouldBreakFn is an optional callback to stop the loop early (return true).
type ShouldBreakFn func(tx kv.TemporalRwTx) (bool, error)

// RunLoopConfig configures a single RunLoop invocation.
type RunLoopConfig struct {
	InitialCycle bool
	FirstCycle   bool
	CommitCycle  CommitCycleFn
	PruneFn      PruneFn
	ShouldBreak  ShouldBreakFn // optional
}

// RunLoop runs sync.Run → PruneFn → ShouldBreak → CommitCycle in a hasMore loop.
// Exits when Run returns hasMore=false, ShouldBreak returns true, or on error.
// Returns the final tx and operational SD, owned by the caller (commit if CommitCycle didn't, then close). Intermediate SDs are closed here.
//
// Watchdog: if hasMore keeps saying "more work" but stages.Execution isn't
// advancing across runLoopStuckAbort iterations, aborts with an error. Prior
// history: post-mode-B recovery where a stage returned ErrLoopExhausted every
// iteration while exec applied zero blocks, silently starving concurrent
// callers of the exec semaphore for 5.4h before the soak's own timeout fired.
func (pe *PipelineExecutor) RunLoop(ctx context.Context, sd *execctx.SharedDomains, tx kv.TemporalRwTx, cfg RunLoopConfig) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
	var stuckIters uint64
	lastExecProgress, _ := stages.GetStageProgress(tx, stages.Execution)
	for hasMore := true; hasMore; {
		var err error
		hasMore, err = pe.sync.Run(sd, tx, cfg.InitialCycle, cfg.FirstCycle)
		if err != nil {
			return tx, sd, err
		}

		if err := cfg.PruneFn(ctx, cfg.InitialCycle, tx, sd); err != nil {
			return tx, sd, err
		}

		if cfg.ShouldBreak != nil {
			stop, err := cfg.ShouldBreak(tx)
			if err != nil {
				return tx, sd, err
			}
			hasMore = hasMore && !stop
		}

		newTx, newSD, err := cfg.CommitCycle(ctx, hasMore, sd)
		if err != nil {
			return tx, sd, err
		}
		if newTx != nil {
			tx = newTx
		}
		// CommitCycle committed sd and handed back a fresh one for the next
		// iteration: close the spent SD and continue on the fresh one. The exit
		// SD (newSD == nil) is returned for the caller to finalize, never closed
		// here.
		if newSD != nil {
			sd.Close()
			sd = newSD
		}

		if hasMore {
			curExecProgress, _ := stages.GetStageProgress(tx, stages.Execution)
			var action watchdogAction
			stuckIters, lastExecProgress, action = watchdogStep(stuckIters, lastExecProgress, curExecProgress)
			switch action {
			case watchdogWarn:
				snapshot := snapshotStageProgress(tx)
				pe.logger.Warn("[PipelineExecutor] RunLoop hasMore=true with no exec progress",
					"iterations", stuckIters, "stages.Execution", curExecProgress,
					"lastMoreStage", pe.sync.LastMoreStage(),
					"stageProgress", snapshot,
					"initialCycle", cfg.InitialCycle, "firstCycle", cfg.FirstCycle)
			case watchdogAbort:
				snapshot := snapshotStageProgress(tx)
				return tx, sd, fmt.Errorf("PipelineExecutor.RunLoop: watchdog: %d iterations with hasMore=true and stages.Execution stalled at %d, lastMoreStage=%s, stageProgress=%s",
					stuckIters, curExecProgress, pe.sync.LastMoreStage(), snapshot)
			}
		}
	}
	return tx, sd, nil
}

// runLoopStuckWarn / runLoopStuckAbort bound the RunLoop watchdog. Cheap
// stages take ~400µs, so 1000 iterations ≈ 400ms of stall (WARN) and 10000
// ≈ 4s (ABORT). Real work that legitimately spans many iterations advances
// stages.Execution and resets the counter.
const (
	runLoopStuckWarn  uint64 = 1000
	runLoopStuckAbort uint64 = 10000
)

type watchdogAction int

const (
	watchdogContinue watchdogAction = iota
	watchdogWarn
	watchdogAbort
)

// watchdogStep advances the RunLoop stall counter and reports the action the
// caller should take. Progress advance resets the counter; the WARN action
// fires exactly once at runLoopStuckWarn, ABORT fires at every iteration
// from runLoopStuckAbort on so the caller can't accidentally suppress it.
func watchdogStep(stuckIters, lastExecProgress, curExecProgress uint64) (uint64, uint64, watchdogAction) {
	if curExecProgress > lastExecProgress {
		return 0, curExecProgress, watchdogContinue
	}
	stuckIters++
	switch {
	case stuckIters >= runLoopStuckAbort:
		return stuckIters, lastExecProgress, watchdogAbort
	case stuckIters == runLoopStuckWarn:
		return stuckIters, lastExecProgress, watchdogWarn
	default:
		return stuckIters, lastExecProgress, watchdogContinue
	}
}

// initialStateStallWarn / initialStateStallAbort bound the wait on the
// storage gate. A first start holds the gate shut for as long as the
// initial file set takes to download, so the bound is on the gate's report
// standing still rather than on how long the gate has been shut.
const (
	initialStateStallWarn  = 10 * time.Minute
	initialStateStallAbort = 30 * time.Minute
)

type gateWatchdogAction int

const (
	gateContinue gateWatchdogAction = iota
	gateWarn
	gateAbort
)

// gateWatchdogStep advances the storage-gate stall clock by one tick and
// reports the action the caller should take. A changed report is progress
// and resets the clock; WARN fires once, ABORT on every tick from the
// bound on so the caller cannot accidentally suppress it.
func gateWatchdogStep(stalled time.Duration, last, cur string, tick time.Duration) (time.Duration, string, gateWatchdogAction) {
	if cur != last {
		return 0, cur, gateContinue
	}
	stalled += tick
	switch {
	case stalled >= initialStateStallAbort:
		return stalled, last, gateAbort
	case stalled >= initialStateStallWarn && stalled-tick < initialStateStallWarn:
		return stalled, last, gateWarn
	default:
		return stalled, last, gateContinue
	}
}

// awaitInitialState waits for the storage component's post-download work.
// Every gate in that stack retries on the next inventory ChangeSet and so
// has no exit of its own; this wait is the one place their failures can
// surface, and it surfaces them as an error the caller halts the node on
// through its ordinary stop path.
func (pe *PipelineExecutor) awaitInitialState(ctx context.Context) error {
	if pe.initialStateReady == nil {
		return nil
	}
	const tick = 30 * time.Second
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	var stalled time.Duration
	var last string
	for {
		select {
		case <-pe.initialStateReady:
			pe.logger.Info("[exec] storage signalled initialStateReady, opening framework tx")
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			cur := "(no gate report wired)"
			if pe.initialStateGateReport != nil {
				cur = pe.initialStateGateReport()
			}
			var action gateWatchdogAction
			stalled, last, action = gateWatchdogStep(stalled, last, cur, tick)
			switch action {
			case gateWarn:
				pe.logger.Warn("[exec] storage gate has not advanced", "stalled", stalled, "gate", last)
			case gateAbort:
				return fmt.Errorf("PipelineExecutor.ProcessFrozenBlocks: storage gate shut and unchanged for %s: %s", stalled, last)
			}
		}
	}
}

// snapshotStageProgress returns a compact "stage=N stage=N ..." string of
// every AllStages entry's current progress. Diagnostic-only, used by the
// RunLoop watchdog to show which stages advanced vs stalled.
func snapshotStageProgress(tx kv.Tx) string {
	var b strings.Builder
	for i, id := range stages.AllStages {
		p, err := stages.GetStageProgress(tx, id)
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(string(id))
		b.WriteByte('=')
		if err != nil {
			b.WriteString("err")
			continue
		}
		fmt.Fprintf(&b, "%d", p)
	}
	return b.String()
}

type initialSyncPublicationError struct {
	err error
}

func (e *initialSyncPublicationError) Error() string {
	return e.err.Error()
}

func (e *initialSyncPublicationError) Unwrap() error {
	return e.err
}

// ProcessFrozenBlocks downloads block snapshots at startup. Unless onlySnapDownload
// is set, it also executes pending canonical blocks, including those recorded by
// an interrupted forkchoice. After a rejection, startup can keep the last committed
// execution checkpoint if discarding the unexecuted suffix preserves frozen blocks
// and the last accepted chain.
func (pe *PipelineExecutor) ProcessFrozenBlocks(ctx context.Context, hook *stageloop.Hook, onlySnapDownload bool) error {
	sawZeroBlocksTimes := 0

	// In V2 mode (storage owns post-download), wait for the storage
	// component's InitialStateReady before opening our RW tx. The
	// orchestrator's postIndexed callback runs FillDBFromSnapshots in
	// its own RW tx during this window; opening ours concurrently
	// would deadlock MDBX's single-writer slot (observed 2026-05-19:
	// goroutine 142 stuck in mdbx_txn_begin for 43min behind
	// stage_snapshots.go's open tx). By the time the signal fires,
	// storage has committed all its writes; we open a fresh tx and
	// run stages normally.
	if err := pe.awaitInitialState(ctx); err != nil {
		return err
	}

	tx, err := pe.db.BeginTemporalRw(ctx)
	if err != nil {
		return err
	}
	// Closure form: CommitCycle reassigns tx across iterations, so we need
	// to roll back the current value at function exit, not the original.
	defer func() { tx.Rollback() }()

	// Notifications follow database commit boundaries. Earlier committed cycles
	// must survive a later failure.
	restoreNotifications := hook.CheckpointNotifications()
	defer func() {
		if restoreNotifications != nil {
			restoreNotifications()
		}
	}()

	// Drop the snapshots stage's download-completion pin on every exit (see
	// Notifications.ClearSnapshotDownloadPin for its lifecycle). Registered
	// before the stage so a failure inside it, after the pin is published, is
	// covered too; the publish runs on a non-cancelled ctx because the failure
	// often IS a cancellation. Skipped when only downloading — execution, and
	// with it the handoff the pin bridges, happens elsewhere.
	defer func() {
		if onlySnapDownload {
			return
		}
		hook.ClearSnapshotDownloadPin()
		// Publish unconditionally: a publish inside the pipeline reports the pin's
		// commitment block from an uncommitted Execution bump, which a failure then
		// rolls back, so subscribers need the honest drop pushed to them either way.
		// PublishSyncState dedups, so an unchanged reply costs a ro-tx.
		if viewErr := pe.db.View(context.WithoutCancel(ctx), func(tx kv.Tx) error {
			hook.NotifySyncState(tx)
			return nil
		}); viewErr != nil {
			pe.logger.Warn("[OtterSync] sync-state publish after dropping the download pin failed", "err", viewErr)
		}
	}()

	// Run snapshots stage — downloads block files.
	if err := pe.sync.RunSnapshots(nil, tx); err != nil {
		return err
	}
	if onlySnapDownload {
		return nil
	}

	// If domains are ahead of block files, nothing to execute.
	if execctx.IsDomainAheadOfBlocks(ctx, tx, pe.logger) {
		if err := tx.Commit(); err != nil {
			return err
		}
		restoreNotifications = nil
		return nil
	}

	// The module's cache is bound only after startup (see processFrozenBlocks), so the batches get their own. The
	// module already guards the aggregator of this db for a fill-enabled cache.
	stateCache := newDomainStateCache(0)
	if stateCache != nil {
		defer stateCache.Close()
	}
	doms, err := execctx.NewSharedDomains(ctx, tx, pe.logger)
	if err != nil {
		return err
	}
	defer func() { doms.Close() }() // RunLoop rotates doms; close whichever is current at exit
	doms.SetStateCache(stateCache)

	var finishStageBeforeSync uint64
	if hook != nil {
		finishStageBeforeSync, err = stages.GetStageProgress(tx, stages.Finish)
		if err != nil {
			return err
		}
		hook.NotifySyncState(tx)
	}

	const initialCycle = true
	pruneSync := pe.sync.PruneCopy()
	prune := func(ctx context.Context, tx kv.RwTx) error {
		_, err := pe.pruneStages(ctx, pruneSync, tx, initialCycle, 0)
		return err
	}
	// From the second batch on, a batch executes over roTx while writer prunes, then flushes the batch's writes into
	// the batch's write tx and commits it at the batch end.
	var roTx kv.TemporalTx
	var writer *startupWriter
	releaseRoTx := func() {
		if roTx != nil {
			roTx.Rollback()
			roTx = nil
		}
	}
	stopWriter := func() {
		if writer != nil {
			writer.stop()
			writer = nil
		}
		releaseRoTx()
	}
	defer stopWriter()
	tx, doms, err = pe.RunLoop(ctx, doms, tx, RunLoopConfig{
		InitialCycle: initialCycle,
		PruneFn: func(ctx context.Context, initialCycle bool, rwtx kv.TemporalRwTx, sd *execctx.SharedDomains) error {
			if roTx != nil {
				return nil
			}
			return prune(ctx, rwtx)
		},
		CommitCycle: func(ctx context.Context, hasMore bool, sd *execctx.SharedDomains) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
			// The boundary is read after the flush: the batch's own changesets keep their blocks out of the files.
			var collateToTxNum uint64
			commit := func(tx kv.TemporalRwTx) error {
				return sd.Commit(ctx, tx, func(tx kv.RwTx) (err error) {
					collateToTxNum, err = execfinality.ResolveTxNum(ctx, tx, pe.sync.Cfg().MaxReorgDepth, initialCycle, pe.blockReader.TxnumReader())
					return err
				}, func(kv.RwTx) error {
					pe.observeStateTransition(ctx, StateTransitionStartupCommitReady)
					return nil
				})
			}
			// The spent SD is closed by RunLoop; a fresh one opens for the next cycle.
			var err error
			if roTx == nil {
				err = commit(tx)
			} else {
				err = writer.commitBatch(commit)
				writer = nil
			}
			releaseRoTx()
			if err != nil {
				return nil, nil, fmt.Errorf("ProcessFrozenBlocks: flush+commit: %w", err)
			}
			restoreNotifications = nil
			pe.observeStateTransition(ctx, StateTransitionStartupCommitComplete)
			// Kick file building so snapshot files advance as PFB processes frozen blocks.
			pe.db.BuildFilesInBackground(collateToTxNum)
			// Only another execution cycle needs a rollback checkpoint and a prune.
			if !hasMore {
				return nil, nil, nil
			}
			restoreNotifications = hook.CheckpointNotifications()
			newRoTx, err := pe.db.BeginTemporalRo(ctx) //nolint:gocritic
			if err != nil {
				return nil, nil, err
			}
			roTx = newRoTx
			newSD, err := execctx.NewSharedDomains(ctx, roTx, pe.logger)
			if err != nil {
				return nil, nil, err
			}
			newSD.SetStateCache(stateCache)
			if err := newSD.InitBlockOverlay(roTx); err != nil {
				newSD.Close()
				return nil, nil, err
			}
			buffered, commitment := make(chan kv.BufferedWrites, 1), make(chan kv.BufferedWrites, 1)
			newSD.SetBufferedOut(buffered, commitment, startupFlushEvery)
			writer = startWriter(ctx, pe.db, prune, handOffs{buffered: buffered, commitment: commitment})
			tx = newSD.BlockOverlay()
			hook.NotifySyncState(roTx)
			return tx, newSD, nil
		},
		ShouldBreak: func(curTx kv.TemporalRwTx) (bool, error) {
			if pe.blockReader.FrozenBlocks() > 0 {
				p, err := stages.GetStageProgress(curTx, stages.Finish)
				if err != nil {
					return false, err
				}
				return p >= pe.blockReader.FrozenBlocks(), nil
			}
			sawZeroBlocksTimes++
			return sawZeroBlocksTimes > 2, nil
		},
	})
	stopWriter() // the rejected-tail cleanup needs the write tx
	if err != nil {
		bad, ok := errors.AsType[*stagedsync.RejectedBlockError](err)
		if !ok {
			return fmt.Errorf("ProcessFrozenBlocks: %w", err)
		}
		// Drop the failed cycle before reading the durable checkpoint. Earlier
		// cycles still have committed notifications to publish below.
		doms.Close()
		tx.Rollback()
		checkpoint, cleanupErr := pe.discardRejectedCanonicalTail(ctx, bad.Number, bad.Hash)
		if cleanupErr != nil {
			return fmt.Errorf("ProcessFrozenBlocks: %w", cleanupErr)
		}
		if checkpoint == nil {
			return fmt.Errorf("ProcessFrozenBlocks: %w", err)
		}
		pe.logger.Warn("Discarded unexecuted catch-up blocks at startup", "rejectedBlock", bad.Number, "hash", bad.Hash)
		if restoreNotifications != nil {
			restoreNotifications()
		}
	}

	if hook != nil {
		if err := pe.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			headersProgress, err := stages.GetStageProgress(tx, stages.Headers)
			if err != nil {
				return err
			}
			// Before UpdateHead, which publishes the sync state computed from it.
			hook.LastNewBlockSeen(headersProgress)
			if err := hook.SendNotifications(tx, finishStageBeforeSync); err != nil {
				return err
			}
			// Restoring after publication would send the same changes again.
			restoreNotifications = nil
			if err := hook.UpdateHead(tx, finishStageBeforeSync, false); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return &initialSyncPublicationError{err: err}
		}
	}
	return nil
}

// A committed batch records the proposed chain beyond Finish. Return the checkpoint
// only after the transaction that discards the rejected suffix commits.
func (pe *PipelineExecutor) discardRejectedCanonicalTail(ctx context.Context, number uint64, rejected common.Hash) (*canonicalEntry, error) {
	var checkpoint *canonicalEntry
	err := pe.db.Update(ctx, func(tx kv.RwTx) error {
		hash, err := rawdb.ReadCanonicalHash(tx, number)
		if err != nil {
			return err
		}
		if hash == (common.Hash{}) || hash != rejected {
			return nil
		}

		finish, aligned, err := stages.GetStageProgressIfAllEqual(tx, stages.Finish, stages.Execution)
		if err != nil {
			return err
		}
		if !aligned || number <= finish || finish < pe.blockReader.FrozenBlocksInView(tx) {
			return nil
		}

		safe, err := pe.preservesAcceptedChain(ctx, tx, finish, number)
		if err != nil {
			return err
		}
		if !safe {
			return nil
		}

		head, err := pe.resetCanonicalToCheckpoint(ctx, tx, finish)
		if err == nil {
			checkpoint = &canonicalEntry{hash: head, number: finish}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return checkpoint, nil
}

// Keep downloaded blocks by hash so a later forkchoice can select their valid prefix.
func (pe *PipelineExecutor) resetCanonicalToCheckpoint(ctx context.Context, tx kv.RwTx, finish uint64) (common.Hash, error) {
	head, ok, err := pe.blockReader.CanonicalHash(ctx, tx, finish)
	if err != nil {
		return common.Hash{}, err
	}
	if !ok {
		return common.Hash{}, fmt.Errorf("missing canonical hash at committed block %d", finish)
	}
	if err := truncateCanonicalAfter(tx, finish); err != nil {
		return common.Hash{}, err
	}
	for _, stage := range []stages.SyncStage{stages.Headers, stages.BlockHashes, stages.Bodies, stages.Senders} {
		if err := stages.SaveStageProgress(tx, stage, finish); err != nil {
			return common.Hash{}, err
		}
	}
	// Startup follows these two heads. The consensus client's forkchoice stays at its last accepted update.
	rawdb.WriteHeadBlockHash(tx, head)
	return head, rawdb.WriteHeadHeaderHash(tx, head)
}

func (pe *PipelineExecutor) preservesAcceptedChain(ctx context.Context, tx kv.Tx, finish, rejectedHeight uint64) (bool, error) {
	accepted := rawdb.ReadForkchoiceHead(tx)
	if accepted == (common.Hash{}) {
		// Catch-up commits the proposed header head and Headers progress together.
		// With no accepted forkchoice markers, these records identify the proposal
		// on disk even if a later request names a different tip.
		markers, err := tx.Count(kv.LastForkchoice)
		if err != nil || markers != 0 {
			return false, err
		}
		headers, err := stages.GetStageProgress(tx, stages.Headers)
		if err != nil || headers < rejectedHeight {
			return false, err
		}
		proposedHead, err := rawdb.ReadCanonicalHash(tx, headers)
		if err != nil {
			return false, err
		}
		return proposedHead != (common.Hash{}) && rawdb.ReadHeadHeaderHash(tx) == proposedHead, nil
	}
	number, err := pe.blockReader.HeaderNumber(ctx, tx, accepted)
	if err != nil || number == nil {
		return false, err
	}
	// Refuse to trim if the accepted chain contains a canonical block higher than Finish.
	for height := *number; height > finish; height-- {
		canonical, err := rawdb.ReadCanonicalHash(tx, height)
		if err != nil || accepted == canonical {
			return false, err
		}
		header, err := pe.blockReader.Header(ctx, tx, accepted, height)
		if err != nil || header == nil {
			return false, err
		}
		accepted = header.ParentHash
	}
	return true, nil
}

// lastValidationExecStageTiming reports the Execution stage duration of the most
// recent ValidateBlock, so on a multi-header fork this is the last block's, not
// the whole validation's.
func (pe *PipelineExecutor) lastValidationExecStageTiming() time.Duration {
	if pe.validationSync == nil {
		return 0
	}
	return pe.validationSync.LastStageTiming(stages.Execution)
}

// ValidateBlock executes a fork validation by running the pipeline block-by-block
// over a side fork. All pipeline execution goes through PipelineExecutor.
func (pe *PipelineExecutor) ValidateBlock(sd *execctx.SharedDomains, tx kv.TemporalRwTx, unwindPoint uint64, headersChain []*types.Header, bodiesChain []*types.Body) error {
	// Use a terse logger to suppress low-level noise during fork validation.
	// Defaults to LvlWarn (matching the original hard-coded level), but can
	// be overridden via dbg.ExecTerseLoggerLevel for debugging — Erigon's
	// logging has no per-subsystem level control, so this env-var-driven
	// override is the only way to selectively expose validation internals.
	terseLogger := log.New()
	terseLogger.SetHandler(log.LvlFilterHandler(log.Lvl(dbg.ExecTerseLoggerLevel), log.StderrHandler))

	chainReader := consensuschain.NewReader(pe.chainConfig, tx, pe.blockReader, terseLogger)

	// Reset the validation pipeline to stage 0 so it re-runs all stages.
	// The Sync object is reused across validations but RunNoInterrupt leaves
	// currentStage at the end after each run.
	if err := pe.validationSync.SetCurrentStage(stages.Headers); err != nil {
		return err
	}

	if err := stageloop.StateStep(chainReader, pe.engine, sd, tx, pe.validationSync, unwindPoint, headersChain, bodiesChain); err != nil {
		if errors.Is(err, stageloop.ErrStateStepHasMoreWork) {
			pe.logger.Debug("Could not validate block", "err", err)
		} else if !commonerrors.IsOnlyCanceled(err) {
			pe.logger.Warn("Could not validate block", "err", err)
		}
		return err
	}

	progress, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return err
	}
	lastNum := headersChain[len(headersChain)-1].Number.Uint64()
	if progress < lastNum {
		return fmt.Errorf("unsuccessful execution, progress %d < expected %d", progress, lastNum)
	}
	return nil
}
