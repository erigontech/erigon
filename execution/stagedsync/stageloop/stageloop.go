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

package stageloop

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/notifications"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/sentry_multi_client"
)

// NotificationSender abstracts notification dispatch so Hook can delegate to
// an implementation defined in another package (e.g. execmodule.Dispatcher)
// without creating a circular import.
type NotificationSender interface {
	Dispatch(ctx context.Context, tx kv.Tx, state kv.TemporalGetter, stateVersion uint64, accumulator *shards.Accumulator, recentReceipts *shards.RecentReceipts, finishProgressBefore, finishProgressAfter uint64, prevUnwindPoint *uint64, committedTx kv.TemporalTx) error
}

type FrozenBlocksReader interface {
	FrozenBlocks() uint64
}

type Hook struct {
	ctx                                 context.Context
	notifications                       *shards.Notifications
	sync                                *stagedsync.Sync
	chainConfig                         *chain.Config
	logger                              log.Logger
	dispatcher                          NotificationSender
	updateHead                          func(ctx context.Context)
	statusDataGetter                    sentry_multi_client.StatusGetter
	blockRangePublisher                 *execp2p.Publisher
	frozenBlocksReader                  FrozenBlocksReader
	lastAnnouncedBlockRangeLatestNumber uint64
	lastAnnouncedBlockRangeTime         time.Time
}

func NewHook(
	ctx context.Context,
	notifications *shards.Notifications,
	sync *stagedsync.Sync,
	chainConfig *chain.Config,
	logger log.Logger,
	dispatcher NotificationSender,
	updateHead func(ctx context.Context),
	statusDataGetter sentry_multi_client.StatusGetter,
	blockRangePublisher *execp2p.Publisher,
	frozenBlocksReader FrozenBlocksReader,
) *Hook {
	return &Hook{
		ctx:                 ctx,
		notifications:       notifications,
		sync:                sync,
		chainConfig:         chainConfig,
		logger:              logger,
		dispatcher:          dispatcher,
		updateHead:          updateHead,
		statusDataGetter:    statusDataGetter,
		blockRangePublisher: blockRangePublisher,
		frozenBlocksReader:  frozenBlocksReader,
	}
}

func (h *Hook) beforeRun(tx kv.Tx, inSync bool) error {
	notifications := h.notifications
	if notifications != nil && notifications.Accumulator != nil && inSync {
		notifications.Accumulator.Reset()
	}
	return nil
}

func (h *Hook) BeforeRun(tx kv.Tx, inSync bool) error {
	if h == nil {
		return nil
	}
	// Cycle start is where a node that fell behind first sees it; waiting for a
	// cycle to end while still behind would miss fast catch-ups entirely.
	h.NotifySyncState(tx)
	return h.beforeRun(tx, inSync)
}

func (h *Hook) LastNewBlockSeen(n uint64) {
	if h == nil || h.notifications == nil {
		return
	}
	h.notifications.NewLastBlockSeen(n)
}

func (h *Hook) CheckpointNotifications() func() {
	if h == nil || h.notifications == nil {
		return nil
	}
	restoreChanges, restoreReceipts := notifications.Checkpoint(h.notifications.Accumulator, h.notifications.RecentReceipts)
	if restoreReceipts == nil {
		return restoreChanges
	}
	return func() {
		restoreChanges()
		restoreReceipts()
	}
}

// SendNotifications dispatches all pending notifications (state changes,
// headers, logs, receipts) via the Dispatcher using committed state.
//
// All call sites follow the same pattern:
//
//	hook.SendNotifications(tx, finishProgressBefore)
//	hook.UpdateHead(tx, finishProgressBefore, isSynced)
func (h *Hook) SendNotifications(tx kv.TemporalTx, finishProgressBefore uint64) error {
	if h == nil {
		return nil
	}
	if h.notifications == nil || h.dispatcher == nil {
		return nil
	}
	finishStageAfterSync, err := stages.GetStageProgress(tx, stages.Finish)
	if err != nil {
		return err
	}
	var stateVersion uint64
	if h.notifications.Accumulator != nil {
		stateVersion, err = rawdb.GetStateVersion(tx)
		if err != nil {
			return err
		}
	}
	return h.dispatcher.Dispatch(
		h.ctx, tx, tx, stateVersion,
		h.notifications.Accumulator,
		h.notifications.RecentReceipts,
		finishProgressBefore,
		finishStageAfterSync,
		h.sync.PrevUnwindPoint(),
		tx,
	)
}

// UpdateHead updates the sentry head status and announces the block range
// to P2P peers. Called after SendNotifications.
func (h *Hook) UpdateHead(tx kv.Tx, finishProgressBefore uint64, isSynced bool) error {
	if h == nil {
		return nil
	}
	if h.updateHead != nil {
		h.updateHead(h.ctx)
	}
	finishStageAfterSync, err := stages.GetStageProgress(tx, stages.Finish)
	if err != nil {
		return err
	}
	h.maybeAnnounceBlockRange(finishProgressBefore, finishStageAfterSync, isSynced)
	h.NotifySyncState(tx)
	return nil
}

// ClearSnapshotDownloadPin drops the download-completion pin from the sync
// state; see Notifications.ClearSnapshotDownloadPin.
func (h *Hook) ClearSnapshotDownloadPin() bool {
	if h == nil || h.notifications == nil {
		return false
	}
	return h.notifications.ClearSnapshotDownloadPin()
}

// NotifySyncState publishes the sync status on the event bus if it changed;
// dedup and ordering live in Notifications.PublishSyncState.
// Publishing before execution starts exposes the transition to syncing even
// when catch-up finishes within one cycle.
func (h *Hook) NotifySyncState(tx kv.Tx) {
	if h == nil || h.notifications == nil || h.notifications.Events == nil || h.frozenBlocksReader == nil {
		return
	}
	if err := h.notifications.PublishSyncState(tx, h.frozenBlocksReader.FrozenBlocks()); err != nil {
		h.logger.Warn("[hook] sync state notification skipped", "err", err)
	}
}

func (h *Hook) NotifyStateRetirementStart(started bool) {
	if h == nil || h.notifications == nil || h.notifications.Events == nil {
		return
	}
	h.notifications.Events.OnStateRetirementStart(started)
}

func (h *Hook) NotifyStateRetirementDone() {
	if h == nil || h.notifications == nil || h.notifications.Events == nil {
		return
	}
	h.notifications.Events.OnStateRetirementDone()
}

// blockRangeAnnounceDue reports whether to announce BlockRangeUpdate:
//   - after initialization
//   - during sync: every 1 minute. A time limit is used to prevent excessive announcements in
//     case of fast execution due to empty blocks or small SyncLoopBlockLimit
//   - after sync: every 32 blocks or on unwind of any depth
func (h *Hook) blockRangeAnnounceDue(finishStageBeforeSync, finishStageAfterSync uint64, isSynced bool) bool {
	hadUnwind := h.sync != nil && h.sync.PrevUnwindPoint() != nil && *h.sync.PrevUnwindPoint() < finishStageBeforeSync
	isInitialAnnouncement := h.lastAnnouncedBlockRangeLatestNumber == 0
	progressed := isSynced && finishStageAfterSync >= h.lastAnnouncedBlockRangeLatestNumber+32
	shouldPublishByTime := !isSynced && time.Since(h.lastAnnouncedBlockRangeTime) >= 1*time.Minute
	return hadUnwind || isInitialAnnouncement || progressed || shouldPublishByTime
}

func (h *Hook) maybeAnnounceBlockRange(finishStageBeforeSync, finishStageAfterSync uint64, isSynced bool) {
	if h.blockRangePublisher == nil || h.statusDataGetter == nil {
		return
	}
	if !h.blockRangeAnnounceDue(finishStageBeforeSync, finishStageAfterSync, isSynced) {
		return
	}

	status, err := h.statusDataGetter.GetStatusData(h.ctx)
	if err != nil {
		h.logger.Warn("[hook] block range update skipped; status data unavailable", "err", err)
		return
	}

	packet := eth.BlockRangeUpdatePacket{
		Earliest:   status.MinimumBlockHeight,
		Latest:     status.MaxBlockHeight,
		LatestHash: gointerfaces.ConvertH256ToHash(status.BestHash),
	}

	if err := packet.Validate(); err != nil {
		h.logger.Warn("[hook] block range update skipped", "err", err)
		return
	}

	h.logger.Debug("[hook] publishing block range update", "earliest", packet.Earliest, "latest", packet.Latest, "isSynced", isSynced)
	h.blockRangePublisher.PublishBlockRangeUpdate(packet)
	h.lastAnnouncedBlockRangeLatestNumber = packet.Latest
	h.lastAnnouncedBlockRangeTime = time.Now()
}

func addAndVerifyBlockStep(batch kv.RwTx, engine rules.Engine, chainReader rules.ChainReader, currentHeader *types.Header, currentBody *types.Body) error {
	currentHeight := currentHeader.Number.Uint64()
	currentHash := currentHeader.Hash()
	if chainReader != nil {
		if err := engine.VerifyHeader(chainReader, currentHeader, true); err != nil {
			log.Warn("Header Verification Failed", "number", currentHeight, "hash", currentHash, "reason", err)
			return fmt.Errorf("%w: %w", rules.ErrInvalidBlock, rules.InvalidHeader(err))
		}
		if err := engine.VerifyUncles(chainReader, currentHeader, currentBody.Uncles); err != nil {
			log.Warn("Unlcles Verification Failed", "number", currentHeight, "hash", currentHash, "reason", err)
			return fmt.Errorf("%w: %w", rules.ErrInvalidBlock, rules.InvalidHeader(err))
		}
	}
	// Prepare memory state for block execution
	if err := rawdb.WriteHeader(batch, currentHeader); err != nil {
		return err
	}
	prevHash, err := rawdb.ReadCanonicalHash(batch, currentHeight)
	if err != nil {
		return err
	}
	if err := rawdb.WriteCanonicalHash(batch, currentHash, currentHeight); err != nil {
		return err
	}
	if err := rawdb.WriteHeadHeaderHash(batch, currentHash); err != nil {
		return err
	}
	if prevHash != currentHash {
		if err := rawdbv3.TxNums.Truncate(batch, currentHeight); err != nil {
			return err
		}
		if err := rawdb.AppendCanonicalTxNums(batch, currentHeight, nil); err != nil {
			return err
		}
	}

	if err := stages.SaveStageProgress(batch, stages.Headers, currentHeight); err != nil {
		return err
	}
	if err := stages.SaveStageProgress(batch, stages.Bodies, currentHeight); err != nil {
		return err
	}
	return nil
}

func cleanupProgressIfNeeded(batch kv.RwTx, header *types.Header) error {
	// If we fail state root then we have wrong execution stage progress set (+1), we need to decrease by one!
	progress, err := stages.GetStageProgress(batch, stages.Execution)
	if err != nil {
		return err
	}
	if progress == header.Number.Uint64() && progress > 0 {
		progress--
		if err := stages.SaveStageProgress(batch, stages.Execution, progress); err != nil {
			return err
		}
	}
	return nil
}

var ErrStateStepHasMoreWork = errors.New("state step has more work")

func StateStep(chainReader rules.ChainReader, engine rules.Engine, sd *execctx.SharedDomains, tx kv.TemporalRwTx, stateSync *stagedsync.Sync, unwindPoint uint64, headersChain []*types.Header, bodiesChain []*types.Body) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("%+v, trace: %s", rec, dbg.Stack())
		}
	}() // avoid crash because Erigon's core does many things
	shouldUnwind := unwindPoint > 0
	// Construct side fork if we have one
	if shouldUnwind {
		// Run it through the unwind
		if err := stateSync.UnwindTo(unwindPoint, stagedsync.StagedUnwind, nil); err != nil {
			return err
		}
		if err := stateSync.RunUnwind(sd, tx); err != nil {
			return err
		}
	}
	lastNum := headersChain[len(headersChain)-1].Number.Uint64()
	if err := rawdb.TruncateCanonicalChain(tx, lastNum+1); err != nil {
		return err
	}
	// Once we unwound we can start constructing the chain (assumption: len(headersChain) == len(bodiesChain))
	for i := range headersChain {
		currentHeader := headersChain[i]
		currentBody := bodiesChain[i]
		if err := addAndVerifyBlockStep(tx, engine, chainReader, currentHeader, currentBody); err != nil {
			return err
		}
		// Run state sync
		hasMore, err := stateSync.RunNoInterrupt(sd, tx)
		if err != nil {
			// Don't lose the original error, like cancellation or common.ErrStopped.
			return errors.Join(err, cleanupProgressIfNeeded(tx, currentHeader))
		}
		if hasMore {
			if err := cleanupProgressIfNeeded(tx, currentHeader); err != nil {
				return err
			}
			return ErrStateStepHasMoreWork
		}
	}
	return nil
}

func snapshotsCaplinRetention(cfg *ethconfig.Config) clparams.CaplinRetention {
	if !cfg.InternalCL {
		return clparams.CaplinRetention{}
	}
	retention := cfg.CaplinConfig.Retention
	retention.Sidecars.Slot = cfg.CaplinConfig.SnapshotBlobsFromSlot()
	return retention
}

func NewDefaultStages(ctx context.Context,
	db kv.TemporalRwDB,
	cfg *ethconfig.Config,
	controlServer *sentry_multi_client.MultiClient,
	notifications *shards.Notifications,
	snapDownloader dbservices.DownloaderClient,
	blockReader dbservices.FullBlockReader,
	blockRetire dbservices.BlockRetire,
	tracer *tracers.Tracer,
	afterSnapshotDownload func(ctx context.Context) error,
	readAheader *exec.BlockReadAheader,
	execWorkers *atomic.Pointer[[]*exec.WorkerContext],
) []*stagedsync.Stage {
	var tracingHooks *tracing.Hooks
	if tracer != nil {
		tracingHooks = tracer.Hooks
	}
	dirs := cfg.Dirs
	blockWriter := blockio.NewBlockWriter()
	snapCfg := stagedsync.StageSnapshotsCfg(db, controlServer.ChainConfig, cfg.Sync, dirs, blockRetire, snapDownloader, blockReader, notifications, snapshotsCaplinRetention(cfg), cfg.Prune, afterSnapshotDownload, cfg.Snapshot.ManifestReady)
	snapCfg.SetLifecycleDrivenByStorage(cfg.Snapshot.LifecycleDrivenByStorage)
	snapCfg.SetInitialStateReady(cfg.Snapshot.InitialStateReady)
	snapCfg.SetRetirementPublishers(cfg.Snapshot.PublishRetirementStart, cfg.Snapshot.PublishRetirementDone)
	return stagedsync.DefaultStages(
		ctx,
		snapCfg,
		stagedsync.StageHeadersCfg(blockReader),
		stagedsync.StageBodiesCfg(blockReader, blockWriter),
		stagedsync.StageSendersCfg(controlServer.ChainConfig, dbg.BadBlockHalt, dirs.Tmp, blockReader, readAheader),
		stagedsync.StageExecuteBlocksCfg(db, cfg.Prune, cfg.BatchSize, controlServer.ChainConfig, controlServer.Engine, &vm.Config{Tracer: tracingHooks}, notifications, cfg.StateStream, dbg.BadBlockHalt, dirs, blockReader, cfg.Genesis, cfg.Sync, readAheader).ShareWorkers(execWorkers),
		stagedsync.StageTxLookupCfg(cfg.Prune, dirs.Tmp, blockReader),
		stagedsync.StageFinishCfg(),
	)
}

func NewPipelineStages(ctx context.Context,
	db kv.TemporalRwDB,
	cfg *ethconfig.Config,
	controlServer *sentry_multi_client.MultiClient,
	notifications *shards.Notifications,
	snapDownloader dbservices.DownloaderClient,
	blockReader dbservices.FullBlockReader,
	blockRetire dbservices.BlockRetire,
	tracer *tracers.Tracer,
	afterSnapshotDownload func(ctx context.Context) error,
	readAheader *exec.BlockReadAheader,
	execWorkers *atomic.Pointer[[]*exec.WorkerContext],
) []*stagedsync.Stage {
	var tracingHooks *tracing.Hooks
	if tracer != nil {
		tracingHooks = tracer.Hooks
	}
	dirs := cfg.Dirs

	var depositContract common.Address
	if cfg.Genesis != nil {
		depositContract = cfg.Genesis.Config.DepositContract
	}
	_ = depositContract

	snapCfg := stagedsync.StageSnapshotsCfg(db, controlServer.ChainConfig, cfg.Sync, dirs, blockRetire, snapDownloader, blockReader, notifications, snapshotsCaplinRetention(cfg), cfg.Prune, afterSnapshotDownload, cfg.Snapshot.ManifestReady)
	snapCfg.SetLifecycleDrivenByStorage(cfg.Snapshot.LifecycleDrivenByStorage)
	snapCfg.SetInitialStateReady(cfg.Snapshot.InitialStateReady)
	snapCfg.SetRetirementPublishers(cfg.Snapshot.PublishRetirementStart, cfg.Snapshot.PublishRetirementDone)
	return stagedsync.PipelineStages(
		ctx,
		snapCfg,
		stagedsync.StageSendersCfg(controlServer.ChainConfig, dbg.BadBlockHalt, dirs.Tmp, blockReader, readAheader),
		stagedsync.StageExecuteBlocksCfg(db, cfg.Prune, cfg.BatchSize, controlServer.ChainConfig, controlServer.Engine, &vm.Config{Tracer: tracingHooks}, notifications, cfg.StateStream, dbg.BadBlockHalt, dirs, blockReader, cfg.Genesis, cfg.Sync, readAheader).ShareWorkers(execWorkers),
		stagedsync.StageTxLookupCfg(cfg.Prune, dirs.Tmp, blockReader),
		stagedsync.StageFinishCfg(),
	)
}

func NewInMemoryExecution(
	ctx context.Context,
	db kv.TemporalRwDB,
	cfg *ethconfig.Config,
	controlServer *sentry_multi_client.MultiClient,
	notifications *shards.Notifications,
	blockReader dbservices.FullBlockReader,
	blockWriter *blockio.BlockWriter,
	logger log.Logger,
	readAheader *exec.BlockReadAheader,
	execWorkers *atomic.Pointer[[]*exec.WorkerContext],
) *stagedsync.Sync {
	return stagedsync.New(
		cfg.Sync,
		stagedsync.StateStages(
			ctx,
			stagedsync.StageHeadersCfg(blockReader),
			stagedsync.StageBodiesCfg(blockReader, blockWriter),
			stagedsync.StageSendersCfg(controlServer.ChainConfig, true /* badBlockHalt */, cfg.Dirs.Tmp, blockReader, readAheader),
			stagedsync.StageExecuteBlocksCfg(db, cfg.Prune, cfg.BatchSize, controlServer.ChainConfig, controlServer.Engine, &vm.Config{}, notifications, cfg.StateStream, true, cfg.Dirs, blockReader, cfg.Genesis, cfg.Sync, readAheader).ShareWorkers(execWorkers),
		),
		stagedsync.StateUnwindOrder,
		nil, /* pruneOrder */
		logger,
		stages.ModeForkValidation,
	)
}
