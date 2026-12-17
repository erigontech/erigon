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
	retireToBlock, err := pe.pruneStages(ctx, tx, initialCycle, timeout)
	if err != nil {
		return 0, err
	}
	return execfinality.CollateToTxNum(ctx, tx, pe.blockReader.TxnumReader(), retireToBlock)
}

func (pe *PipelineExecutor) pruneStages(ctx context.Context, tx kv.RwTx, initialCycle bool, timeout time.Duration) (retireToBlock uint64, err error) {
	if retireToBlock, err = execfinality.Resolve(tx, pe.sync.Cfg().MaxReorgDepth, initialCycle); err != nil {
		return 0, err
	}
	return retireToBlock, pe.sync.RunPrune(ctx, tx, initialCycle, retireToBlock, timeout)
}

// CommitCycleFn commits the cycle. If another cycle will run after ShouldBreak,
// hasMore is true. The callback can return a fresh transaction and shared domains
// or leave either nil to keep the current one. With fresh shared domains it takes over the old ones, and must close them.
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
// Returns the final tx and operational SD, owned by the caller (commit if CommitCycle didn't, then close). CommitCycle closes intermediate SDs.
func (pe *PipelineExecutor) RunLoop(ctx context.Context, sd *execctx.SharedDomains, tx kv.TemporalRwTx, cfg RunLoopConfig) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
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
		// The exit SD (newSD == nil) is returned for the caller to finalize, never closed here.
		if newSD != nil {
			sd = newSD
		}
	}
	return tx, sd, nil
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

	doms, err := execctx.NewSharedDomains(ctx, tx, pe.logger)
	if err != nil {
		return err
	}
	defer func() { doms.Close() }() // RunLoop rotates doms; close whichever is current at exit

	var finishStageBeforeSync uint64
	if hook != nil {
		finishStageBeforeSync, err = stages.GetStageProgress(tx, stages.Finish)
		if err != nil {
			return err
		}
		hook.NotifySyncState(tx)
	}

	const initialCycle = true
	pruner := *pe
	pruner.sync = pe.sync.PruneCopy()
	prune := func(ctx context.Context, tx kv.RwTx) error {
		_, err := pruner.pruneStages(ctx, tx, initialCycle, 0)
		return err
	}
	// From the second batch on, a batch executes over roTx while writer prunes, and then commits it. Meanwhile the next
	// batch executes with the batch in commit as its parent.
	var roTx kv.TemporalTx
	var writer *batchWriter
	var parent *execctx.SharedDomains
	var committing bool
	var restoreUncommitted func() // drops the notifications of the batch in commit and of all later ones
	releaseRoTx := func() {
		if roTx != nil {
			roTx.Rollback()
			roTx = nil
		}
	}
	releaseParent := func(sd *execctx.SharedDomains) {
		sd.SetParent(nil)
		if parent != nil {
			parent.Close()
			parent = nil
		}
	}
	stopWriter := func() {
		if writer != nil {
			writer.stop()
			writer = nil
		}
		if parent != nil {
			parent.Close()
			parent = nil
		}
		releaseRoTx()
	}
	defer stopWriter()
	finishCommit := func() error {
		if !committing {
			return nil
		}
		committing = false
		if err := writer.wait(); err != nil {
			restoreNotifications = restoreUncommitted
			return fmt.Errorf("ProcessFrozenBlocks: flush+commit: %w", err)
		}
		restoreUncommitted = nil
		pe.observeStateTransition(ctx, StateTransitionStartupCommitComplete)
		return nil
	}
	// nextBatch opens the batch after sd. An uncommitted sd becomes the parent of the next batch, and must not be handed
	// over to the writer before this call.
	nextBatch := func(sd *execctx.SharedDomains, committed bool) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
		newRoTx, err := pe.db.BeginTemporalRo(ctx) //nolint:gocritic
		if err != nil {
			return nil, nil, err
		}
		var opts []execctx.SharedDomainOption
		if !committed {
			// The next batch reads sd's memory, so the last block's deferred commitment updates must be there.
			if err := sd.FlushPendingUpdates(newRoTx); err != nil {
				newRoTx.Rollback()
				return nil, nil, err
			}
			opts = append(opts, execctx.WithParent(sd))
		}
		newSD, err := execctx.NewSharedDomains(ctx, newRoTx, pe.logger, opts...)
		if err == nil {
			err = newSD.InitBlockOverlay(newRoTx)
		}
		if err == nil && !committed {
			err = sd.BlockOverlay().Flush(ctx, newSD.BlockOverlay())
		}
		if err != nil {
			if newSD != nil {
				newSD.Close()
			}
			newRoTx.Rollback()
			return nil, nil, err
		}
		// MDBX can not reuse pages that the previous snapshot still sees.
		releaseRoTx()
		roTx = newRoTx
		if committed {
			sd.Close()
		}
		tx = newSD.BlockOverlay()
		return tx, newSD, nil
	}
	tx, doms, err = pe.RunLoop(ctx, doms, tx, RunLoopConfig{
		InitialCycle: initialCycle,
		PruneFn: func(ctx context.Context, initialCycle bool, rwtx kv.TemporalRwTx, sd *execctx.SharedDomains) error {
			if writer != nil {
				return nil
			}
			return prune(ctx, rwtx)
		},
		CommitCycle: func(ctx context.Context, hasMore bool, sd *execctx.SharedDomains) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
			commit := func(tx kv.TemporalRwTx) error {
				// The boundary is read after the flush: the batch's own changesets keep their blocks out of the files.
				var collateToTxNum uint64
				if err := sd.Commit(ctx, tx, func(tx kv.RwTx) (err error) {
					collateToTxNum, err = execfinality.ResolveTxNum(ctx, tx, pe.sync.Cfg().MaxReorgDepth, initialCycle, pe.blockReader.TxnumReader())
					return err
				}, func(kv.RwTx) error {
					pe.observeStateTransition(ctx, StateTransitionStartupCommitReady)
					return nil
				}); err != nil {
					return err
				}
				// Kick file building so snapshot files advance as PFB processes frozen blocks.
				pe.db.BuildFilesInBackground(collateToTxNum)
				return nil
			}
			if writer == nil {
				if err := commit(tx); err != nil {
					return nil, nil, fmt.Errorf("ProcessFrozenBlocks: flush+commit: %w", err)
				}
				restoreNotifications = nil
				pe.observeStateTransition(ctx, StateTransitionStartupCommitComplete)
				if !hasMore {
					return nil, nil, nil
				}
				nextTx, nextSD, err := nextBatch(sd, true)
				if err != nil {
					return nil, nil, err
				}
				writer = startBatchWriter(ctx, pe.db, prune)
				restoreNotifications = hook.CheckpointNotifications()
				hook.NotifySyncState(roTx)
				return nextTx, nextSD, nil
			}
			// Batches commit in order: the previous one must succeed before sd is handed over.
			if err := finishCommit(); err != nil {
				return nil, nil, err
			}
			releaseParent(sd)
			var nextTx kv.TemporalRwTx
			var nextSD *execctx.SharedDomains
			if hasMore {
				var err error
				if nextTx, nextSD, err = nextBatch(sd, false); err != nil {
					return nil, nil, err
				}
				parent = sd
			}
			writer.commit(commit, hasMore)
			committing = true
			restoreUncommitted, restoreNotifications = restoreNotifications, nil
			if !hasMore {
				return nil, nil, finishCommit()
			}
			restoreNotifications = hook.CheckpointNotifications()
			hook.NotifySyncState(roTx)
			return nextTx, nextSD, nil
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
	commitErr := finishCommit()
	stopWriter() // the rejected-tail cleanup needs the write tx
	if commitErr != nil {
		return commitErr
	}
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
