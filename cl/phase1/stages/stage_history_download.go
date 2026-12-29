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

package stages

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/execution_client/block_collector"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

type StageHistoryReconstructionCfg struct {
	beaconCfg                *clparams.BeaconChainConfig
	downloader               historyDownloader
	sn                       *freezeblocks.CaplinSnapshots
	startingRoot             common.Hash
	caplinConfig             clparams.CaplinConfig
	waitForAllRoutines       bool
	startingSlot             uint64
	tmpdir                   string
	indiciesDB               kv.RwDB
	engine                   execution_client.ExecutionEngine
	antiquary                *antiquary.Antiquary
	logger                   log.Logger
	executionBlocksCollector block_collector.BlockCollector
	backfillingThrottling    time.Duration
	blockReader              freezeblocks.BeaconSnapshotReader
	blobStorage              blob_storage.BlobStorage
	forkchoiceStore          forkchoice.ForkChoiceStorage
	blobDownloader           blobHistoryDownloader

	// blockSnapshotTipFn, when non-nil, returns the canonical
	// chain.toml's block-tip (highest block where headers + bodies +
	// transactions are all advertised). Used to initialise
	// destinationSlotForEL so Caplin's backward walk stops at the
	// canonical block-tip rather than the EL's runtime FrozenBlocks(),
	// which collapses to state-tip after OpenFolder calls and
	// undershoots by the state-retire-lag (typically ~70K blocks ≈ 10
	// days). Per
	// docs/plans/20260515-three-layer-snapshot-distribution.md the
	// canonical chain.toml is the authoritative source for what
	// "exists in the chain"; EL FrozenBlocks() reflects local view
	// state. nil means "fall back to FrozenBlocks() and the dynamic
	// per-block update inside the callback" (existing behaviour;
	// preserves tests).
	blockSnapshotTipFn func() uint64
}

// SetBlockSnapshotTipFn installs a function that returns the
// canonical block-tip (typically wired to
// snapshotsync.DeriveManifestTips against snapcfg.KnownCfg).
// Pass nil to clear (default behaviour: rely on EL FrozenBlocks
// dynamic update).
func (c *StageHistoryReconstructionCfg) SetBlockSnapshotTipFn(fn func() uint64) {
	c.blockSnapshotTipFn = fn
}

type historyDownloader interface {
	Finished() bool
	Processed() uint64
	Progress() uint64
	RequestMore(context.Context) error
	SetBlockChecker(network.BlockChecker)
	SetBlockReader(network.BeaconBlockBodyReader)
	SetExpectedRoot(common.Hash)
	SetNeverSkip(bool)
	SetOnNewBlock(network.OnNewBlock)
	SetOnInitialGloasBlock(common.Hash, func(*cltypes.SignedBeaconBlock) error)
	SetSlotToDownload(uint64)
	SetStoredBlockFloor(uint64, common.Hash)
	IsGenesisChild(common.Hash) bool
	SetThrottle(time.Duration)
	GloasEnvelopeSignatureVerifiable(*cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) bool
}

type blobHistoryDownloader interface {
	SetHeadSlot(uint64)
	SetNotifyBlobBackfilled(*network.BlobBackfilledNotifier)
	Start()
}

const logIntervalTime = 30 * time.Second

func StageHistoryReconstruction(downloader *network.BackwardBeaconDownloader, antiquary *antiquary.Antiquary, sn *freezeblocks.CaplinSnapshots, indiciesDB kv.RwDB, engine execution_client.ExecutionEngine, beaconCfg *clparams.BeaconChainConfig, caplinConfig clparams.CaplinConfig, waitForAllRoutines bool, startingRoot common.Hash, startinSlot uint64, tmpdir string, backfillingThrottling time.Duration, executionBlocksCollector block_collector.BlockCollector, blockReader freezeblocks.BeaconSnapshotReader, blobStorage blob_storage.BlobStorage, logger log.Logger, forkchoiceStore forkchoice.ForkChoiceStorage, blobDownloader *network.BlobHistoryDownloader) StageHistoryReconstructionCfg {
	return StageHistoryReconstructionCfg{
		beaconCfg:                beaconCfg,
		downloader:               downloader,
		startingRoot:             startingRoot,
		tmpdir:                   tmpdir,
		startingSlot:             startinSlot,
		waitForAllRoutines:       waitForAllRoutines,
		logger:                   logger,
		caplinConfig:             caplinConfig,
		indiciesDB:               indiciesDB,
		antiquary:                antiquary,
		engine:                   engine,
		sn:                       sn,
		backfillingThrottling:    backfillingThrottling,
		executionBlocksCollector: executionBlocksCollector,
		blockReader:              blockReader,
		blobStorage:              blobStorage,
		forkchoiceStore:          forkchoiceStore,
		blobDownloader:           blobDownloader,
	}
}

// elBackfillFinished reports whether the EL history backfill reached its floor:
// the beacon slot, or for a snapshot gap the EL block number (compared to elBlock).
func elBackfillFinished(slot, elBlock, destinationSlot, destinationBlock uint64) bool {
	if destinationSlot != math.MaxUint64 && slot <= destinationSlot {
		return true
	}
	if destinationBlock != math.MaxUint64 && elBlock != 0 && elBlock <= destinationBlock {
		return true
	}
	return false
}

func writeDownloadedBlock(tx kv.RwTx, block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope, inSnapshots, signatureVerifiable, genesisChild bool) error {
	if genesisChild {
		if err := beacon_indicies.DeleteCanonicalRootsBetween(tx, 0, block.Block.Slot); err != nil {
			return err
		}
	}
	withEnvelope := block.Version() >= clparams.GloasVersion && envelope != nil
	if inSnapshots && !withEnvelope {
		return nil
	}
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return err
	}
	if !inSnapshots {
		header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, blockRoot)
		if err != nil {
			return err
		}
		if header != nil {
			block.Signature = header.Signature
		}
		if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
			return err
		}
		if !genesisChild {
			if err := beacon_indicies.DeleteCanonicalRootsAboveParent(tx, block.Block.ParentRoot, block.Block.Slot); err != nil {
				return err
			}
		}
	}
	if !withEnvelope {
		return nil
	}
	if err := beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, common.Hash(blockRoot), envelope.Message); err != nil {
		return err
	}
	writeSignature := beacon_indicies.WriteExecutionPayloadEnvelopeSignatureIfAbsent
	if signatureVerifiable {
		writeSignature = beacon_indicies.WriteExecutionPayloadEnvelopeSignature
	}
	return writeSignature(tx, block.Block.Slot, common.Hash(blockRoot), envelope.Signature)
}

// clampProgress derives (processed, total) for a backwards download, guarding the
// unsigned subtractions against underflow when the floor and current counters
// drift past the frozen highestBlockSeen. total grows to at least processed so a
// backfill continuing below the floor estimate keeps advancing while the display
// stays within 100%.
func clampProgress(highestBlockSeen, floor, current uint64) (processed, total uint64) {
	current = min(current, highestBlockSeen)
	floor = min(floor, highestBlockSeen)
	processed = highestBlockSeen - current
	total = max(highestBlockSeen-floor, processed)
	return
}

func historyDownloadRate(d historyDownloader, start time.Time, startProcessed uint64, now time.Time) (speed float64, nextStart time.Time, nextStartProcessed uint64) {
	processed := d.Processed()
	speed = float64(processed-startProcessed) / now.Sub(start).Seconds()
	if speed > 1000.0 {
		return 0, now, processed
	}
	return speed, start, startProcessed
}

// SpawnStageBeaconsForward spawn the beacon forward stage
func SpawnStageHistoryDownload(cfg StageHistoryReconstructionCfg, ctx context.Context, logger log.Logger) error {
	// Wait for execution engine to be ready.
	blockRoot := cfg.startingRoot
	currentSlot := cfg.startingSlot

	if !clparams.SupportBackfilling(cfg.beaconCfg.DepositNetworkID) {
		cfg.caplinConfig.Retention.Blocks = false // disable backfilling if not on a supported network
	}

	var hasFinishedDownloadingElBlocks atomic.Bool

	// Start the procedure
	logger.Info("Starting downloading History", "from", currentSlot)
	// Setup slot and block root
	cfg.downloader.SetSlotToDownload(currentSlot)
	sidecarFloor := currentSlot
	if cfg.caplinConfig.Retention.Sidecars.Distance > 0 {
		if currentSlot/cfg.beaconCfg.SlotsPerEpoch >= cfg.beaconCfg.DenebForkEpoch {
			sidecarFloor = max(cfg.beaconCfg.BlobSidecarServeRangeStartSlot(currentSlot), 1)
		}
		if !cfg.caplinConfig.Retention.Blocks {
			genesisRoot, err := cfg.antiquary.GenesisBlockRoot()
			if err != nil {
				return fmt.Errorf("genesis block root: %w", err)
			}
			cfg.downloader.SetStoredBlockFloor(sidecarFloor, genesisRoot)
		}
	}
	cfg.downloader.SetExpectedRoot(blockRoot)
	cfg.downloader.SetBlockChecker(cfg.executionBlocksCollector)
	cfg.downloader.SetBlockReader(cfg.blockReader)
	cfg.downloader.SetOnInitialGloasBlock(blockRoot, func(block *cltypes.SignedBeaconBlock) error {
		return cfg.indiciesDB.Update(ctx, func(tx kv.RwTx) error {
			return writeDownloadedBlock(tx, block, nil, false, false, cfg.downloader.IsGenesisChild(block.Block.ParentRoot))
		})
	})

	var initialBeaconBlock *cltypes.SignedBeaconBlock

	var currEth1Progress atomic.Int64
	// initialEth1Progress holds the EL block number of the first (highest) beacon block seen.
	// Used for logging; kept separate to avoid accessing ExecutionPayload on GLOAS blocks.
	var initialEth1Progress atomic.Int64

	destinationSlotForEL := uint64(math.MaxUint64)
	if cfg.engine != nil && cfg.engine.SupportInsertion() && cfg.beaconCfg.DenebForkEpoch != math.MaxUint64 {
		destinationSlotForEL = cfg.beaconCfg.BellatrixForkEpoch * cfg.beaconCfg.SlotsPerEpoch
	}
	// Capture canonical block-tip (if wired) for the EL-payload
	// comparison inside the callback. destinationSlotForEL stays in
	// slot units (Bellatrix-epoch default); we use the canonical
	// block-tip as a SEPARATE BLOCK-NUMBER bound against
	// payload.BlockNumber. Mixing them — as the prior attempt did —
	// triggered the stop condition on the first block because beacon
	// slots and EL block numbers have different magnitudes (~14M vs
	// ~25M for mainnet today).
	var canonicalBlockTip uint64
	if cfg.blockSnapshotTipFn != nil {
		if tip := cfg.blockSnapshotTipFn(); tip > 0 {
			canonicalBlockTip = tip
			logger.Info("Caplin canonical-block-tip stop bound",
				"block_tip", tip, "source", "canonical-chain.toml")
		}
	}
	// EL block-number floor for snapshot-gap backfill, kept separate from the
	// beacon-slot destinationSlotForEL since the units must not be mixed.
	destinationBlockForEL := uint64(math.MaxUint64)
	// Set up onNewBlock callback
	// [Modified in Gloas:EIP7732] envelope is non-nil for GLOAS FULL blocks, nil for EMPTY or pre-GLOAS.
	cfg.downloader.SetOnNewBlock(func(blk *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) (finished bool, err error) {
		signatureVerifiable := false
		if blk != nil && blk.Version() >= clparams.GloasVersion && envelope != nil {
			if err := network.ValidateDownloadedGloasEnvelope(cfg.beaconCfg, blk, envelope); err != nil {
				return false, fmt.Errorf("invalid downloaded Gloas envelope: %w", err)
			}
			signatureVerifiable = cfg.downloader.GloasEnvelopeSignatureVerifiable(blk, envelope)
		}
		tx, err := cfg.indiciesDB.BeginRw(ctx)
		if err != nil {
			return false, err
		}
		defer tx.Rollback()

		// Track EL block number for progress logging and batch-commit cadence.
		if blk.Version() >= clparams.GloasVersion {
			if envelope != nil {
				currEth1Progress.Store(int64(envelope.Message.Payload.BlockNumber))
			}
		} else if blk.Version() >= clparams.BellatrixVersion {
			currEth1Progress.Store(int64(blk.Block.Body.ExecutionPayload.BlockNumber))
		}

		if initialBeaconBlock == nil {
			initialBeaconBlock = blk
			// Record initial EL block number for the logging goroutine.
			if blk.Version() >= clparams.GloasVersion {
				if envelope != nil {
					initialEth1Progress.Store(int64(envelope.Message.Payload.BlockNumber))
				}
			} else if blk.Version() >= clparams.BellatrixVersion {
				initialEth1Progress.Store(int64(blk.Block.Body.ExecutionPayload.BlockNumber))
			}
		}

		slot := blk.Block.Slot
		view := cfg.sn.View()
		_, isInCLSnapshots := view.BeaconBlocksSegment(slot)
		view.Close()
		if err := writeDownloadedBlock(tx, blk, envelope, isInCLSnapshots, signatureVerifiable, cfg.downloader.IsGenesisChild(blk.Block.ParentRoot)); err != nil {
			return false, err
		}
		if err := beacon_indicies.DeleteCanonicalRootsBetween(tx, slot, cfg.downloader.Progress()+1); err != nil {
			return false, err
		}
		// we need to backfill an equivalent number of blobs to the blocks
		hasDownloadEnoughForImmediateBlobsBackfilling := true
		if cfg.caplinConfig.Retention.Sidecars.Distance > 0 {
			hasDownloadEnoughForImmediateBlobsBackfilling = slot <= sidecarFloor
		} else if cfg.caplinConfig.ImmediateBlobsBackfilling {
			// download twice the number of blocks needed for good measure
			blocksToDownload := cfg.beaconCfg.MinSlotsForBlobsSidecarsRequest() * 2
			hasDownloadEnoughForImmediateBlobsBackfilling = cfg.startingSlot < blocksToDownload || slot > cfg.startingSlot-blocksToDownload
		}

		if cfg.engine != nil && cfg.engine.SupportInsertion() && blk.Version() >= clparams.BellatrixVersion {
			frozenBlocksInEL, err := cfg.engine.FrozenBlocks(ctx)
			if err != nil {
				return false, fmt.Errorf("FrozenBlocks: %w", err)
			}

			// [New in Gloas:EIP7732] EMPTY blocks carry no EL payload; skip EL insertion.
			isGloasEmpty := blk.Version() >= clparams.GloasVersion && envelope == nil
			if !isGloasEmpty {
				var payloadBlockHash common.Hash
				var payloadBlockNumber uint64
				if blk.Version() >= clparams.GloasVersion {
					payloadBlockHash = envelope.Message.Payload.BlockHash
					payloadBlockNumber = envelope.Message.Payload.BlockNumber
				} else {
					payloadBlockHash = blk.Block.Body.ExecutionPayload.BlockHash
					payloadBlockNumber = blk.Block.Body.ExecutionPayload.BlockNumber
				}

				hasELBlock := frozenBlocksInEL > payloadBlockNumber
				// Canonical block-tip bound (when wired): consider the
				// block "in EL snapshots" if its payload number is below
				// the canonical block-tip. FrozenBlocks() collapses to
				// state-tip after alignMin-true OpenFolder calls (typically
				// state_tip + 70K = block_tip), so without this gate Caplin
				// would download those 70K extra blocks unnecessarily — the
				// 2× overhead observed in the 2026-05-15 retest.
				if !hasELBlock && canonicalBlockTip > 0 &&
					canonicalBlockTip >= payloadBlockNumber {
					hasELBlock = true
				}
				if !hasELBlock {
					hasELBlock, err = cfg.engine.HasBlock(ctx, payloadBlockHash)
					if err != nil {
						return false, fmt.Errorf("error retrieving whether execution payload is present: %w", err)
					}
				}

				if !hasELBlock {
					if blk.Version() >= clparams.GloasVersion {
						if err := cfg.executionBlocksCollector.AddGloasBlock(blk.Block, envelope); err != nil {
							return false, fmt.Errorf("error adding gloas block to execution blocks collector: %w", err)
						}
					} else {
						if err := cfg.executionBlocksCollector.AddBlock(blk.Block); err != nil {
							return false, fmt.Errorf("error adding block to execution blocks collector: %w", err)
						}
					}
					if currEth1Progress.Load()%100 == 0 {
						return false, tx.Commit()
					}
				}
				if hasELBlock && !cfg.caplinConfig.Retention.Blocks {
					return hasDownloadEnoughForImmediateBlobsBackfilling, tx.Commit()
				}
				hasFinishedDownloadingElBlocks.Store(hasELBlock)
			}
			// For GLOAS EMPTY blocks, hasFinishedDownloadingElBlocks is left unchanged.
		} else {
			hasFinishedDownloadingElBlocks.Store(true)
		}

		isInElSnapshots := true
		if blk.Version() >= clparams.BellatrixVersion && cfg.engine != nil && cfg.engine.SupportInsertion() {
			frozenBlocksInEL, err := cfg.engine.FrozenBlocks(ctx)
			if err != nil {
				return false, fmt.Errorf("FrozenBlocks: %w", err)
			}
			var payloadBlockNumber uint64
			isGloasEmptyHere := false
			if blk.Version() >= clparams.GloasVersion {
				if envelope != nil {
					payloadBlockNumber = envelope.Message.Payload.BlockNumber
					isInElSnapshots = frozenBlocksInEL > payloadBlockNumber
				} else {
					// GLOAS EMPTY: no EL block for this slot; EL chain did not advance.
					// Keep isInElSnapshots=false so we continue backwards to find the next FULL block.
					isInElSnapshots = false
					isGloasEmptyHere = true
				}
			} else {
				payloadBlockNumber = blk.Block.Body.ExecutionPayload.BlockNumber
				isInElSnapshots = frozenBlocksInEL > payloadBlockNumber
			}
			// Canonical block-tip bound: when wired, treat the payload as
			// "in EL snapshots" once it's below canonical block-tip —
			// gives the outer stop condition a meaningful early-exit
			// aligned with the canonical chain.toml's content rather than
			// the state-tip-collapsed FrozenBlocks view.
			if !isInElSnapshots && !isGloasEmptyHere && canonicalBlockTip > 0 &&
				canonicalBlockTip >= payloadBlockNumber {
				isInElSnapshots = true
			}
			hasGap, err := cfg.engine.HasGapInSnapshots(ctx)
			if err != nil {
				return false, fmt.Errorf("HasGapInSnapshots: %w", err)
			}
			if hasGap && frozenBlocksInEL > 0 {
				destinationBlockForEL = frozenBlocksInEL - 1
			}
		}

		if slot == 0 || (cfg.sn.SegmentsMax() > slot && isInElSnapshots) {
			return true, tx.Commit()
		}
		return hasDownloadEnoughForImmediateBlobsBackfilling &&
				(!cfg.caplinConfig.Retention.Blocks || slot <= cfg.sn.SegmentsMax()) &&
				(elBackfillFinished(slot, uint64(currEth1Progress.Load()), destinationSlotForEL, destinationBlockForEL) || isInElSnapshots),
			tx.Commit()
	})

	finishCh := make(chan struct{})
	historyDone := make(chan error, 1)
	// Start logging thread

	isBackfilling := atomic.Bool{}

	go func() {
		startTimeLoop := time.Now()
		initialProcessed := cfg.downloader.Processed()
		logInterval := time.NewTicker(logIntervalTime)
		defer logInterval.Stop()
		for {
			select {
			case <-logInterval.C:
				if cfg.engine != nil && cfg.engine.SupportInsertion() {
					if ready, err := cfg.engine.Ready(ctx); !ready {
						if err != nil {
							log.Warn("could not log progress", "err", err)
						}
						continue
					}
				}
				logArgs := []any{}
				currProgress := cfg.downloader.Progress()
				var speed float64
				speed, startTimeLoop, initialProcessed = historyDownloadRate(cfg.downloader, startTimeLoop, initialProcessed, time.Now())
				if speed == 0 || initialBeaconBlock == nil {
					continue
				}

				if cfg.sn != nil && cfg.sn.SegmentsMax() == 0 {
					if err := cfg.sn.OpenFolder(); err != nil {
						log.Warn("could not open snapshot folder", "err", err)
					}
				}

				highestBlockSeen := initialBeaconBlock.Block.Slot
				lowestBlockToReach := cfg.sn.SegmentsMax()

				logArgs = append(
					logArgs,
					"slot", currProgress,
					"blockNumber", currEth1Progress.Load(),
					"blk/sec", fmt.Sprintf("%.1f", speed),
					"snapshots", cfg.sn.SegmentsMax(),
				)

				isDownloadingForBeacon := (hasFinishedDownloadingElBlocks.Load() || cfg.caplinConfig.Retention.Blocks) && clparams.SupportBackfilling(cfg.beaconCfg.DepositNetworkID)

				if cfg.engine != nil && cfg.engine.SupportInsertion() {
					if fb, err := cfg.engine.FrozenBlocks(ctx); err == nil {
						logArgs = append(logArgs, "frozenBlocks", fb)
					} else {
						log.Debug("could not read FrozenBlocks for progress log", "err", err)
					}
					if !isDownloadingForBeacon {
						// If we are not backfilling, we are in the EL phase.
						// [Modified in Gloas:EIP7732] Use initialEth1Progress to avoid nil ExecutionPayload access.
						highestBlockSeen = uint64(initialEth1Progress.Load())

						h, err := cfg.engine.CurrentHeader(ctx)
						if err != nil || h == nil {
							log.Debug("could not log progress", "err", err)
							if fb, fbErr := cfg.engine.FrozenBlocks(ctx); fbErr == nil {
								lowestBlockToReach = fb
							}
						} else {
							lowestBlockToReach = h.Number.Uint64()
						}
					}
				}

				logMsg := "Node is still syncing... downloading past blocks"
				if isBackfilling.Load() {
					logMsg = "Node has finished syncing... full history is being downloaded for archiving purposes"
				}
				// Log the progress for debugging
				logger.Debug(logMsg, logArgs...)

				if !isDownloadingForBeacon {
					// Genesis block (0) is never collected, so the lowest reachable EL block is 1.
					processed, toprocess := clampProgress(highestBlockSeen, max(lowestBlockToReach, 1), uint64(currEth1Progress.Load()))
					log.Info("Downloading Execution History", "progress",
						fmt.Sprintf("%d/%d", processed, toprocess),
						"ETA", utils.ETA(toprocess-processed, speed),
						"blk/sec", fmt.Sprintf("%.1f", speed))
				} else {
					processed, toprocess := clampProgress(highestBlockSeen, lowestBlockToReach, currProgress)
					log.Info("Downloading Beacon History", "progress",
						fmt.Sprintf("%d/%d", processed, toprocess),
						"blk/sec", fmt.Sprintf("%.1f", speed))
				}
				// More UX-friendly logging
			case <-finishCh:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		var workerErr error
		defer func() {
			close(finishCh)
			historyDone <- workerErr
		}()

		for !cfg.downloader.Finished() {
			if err := cfg.downloader.RequestMore(ctx); err != nil {
				workerErr = err
				if !errors.Is(err, context.Canceled) {
					log.Warn("closing backfilling routine", "err", err)
				}
				return
			}
		}

		cfg.antiquary.NotifyBackfilled()
		if cfg.caplinConfig.Retention.Blocks {
			cfg.logger.Info("Full backfilling finished")
		}

		currentHeadSlot := uint64(0)
		if cfg.forkchoiceStore != nil {
			currentHeadSlot = cfg.forkchoiceStore.HighestSeen()
		}
		notify := cfg.antiquary.NotifyBlobBackfilled
		if cfg.caplinConfig.Retention.Sidecars.Distance > 0 {
			notify = nil
		}
		startBlobHistoryDownload(
			cfg.downloader.Finished(),
			cfg.blobDownloader,
			blobBackfillStartSlot(cfg.startingSlot, currentHeadSlot),
			notify,
		)
	}()
	if err := waitForHistoryDownload(ctx, cfg, destinationSlotForEL, historyDone); err != nil {
		return err
	}
	cfg.downloader.SetThrottle(cfg.backfillingThrottling) // throttle to 0.6 second for backfilling
	cfg.downloader.SetNeverSkip(false)
	isBackfilling.Store(true)

	cfg.logger.Info("Ready to insert history, waiting for sync cycle to finish")

	return waitForHistoryCompletion(ctx, finishCh, cfg.waitForAllRoutines)
}

func startBlobHistoryDownload(blockHistoryFinished bool, downloader blobHistoryDownloader, headSlot uint64, notify func(bool)) {
	if !blockHistoryFinished || downloader == nil {
		return
	}
	if configured, ok := downloader.(*network.BlobHistoryDownloader); ok && configured == nil {
		return
	}
	downloader.SetHeadSlot(headSlot)
	downloader.SetNotifyBlobBackfilled(network.NewBlobBackfilledNotifier(notify))
	downloader.Start()
}

func blobBackfillStartSlot(checkpointSlot, currentHeadSlot uint64) uint64 {
	return max(checkpointSlot, currentHeadSlot) + 1
}

func waitForHistoryCompletion(ctx context.Context, finishCh <-chan struct{}, waitForAllRoutines bool) error {
	if !waitForAllRoutines {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-finishCh:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func waitForHistoryDownload(ctx context.Context, cfg StageHistoryReconstructionCfg, destinationSlotForEL uint64, historyDone <-chan error) error {
	workerJoined := false
waitLoop:
	for !cfg.downloader.Finished() && (cfg.engine == nil || cfg.downloader.Progress() > destinationSlotForEL) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-historyDone:
			workerJoined = true
			if err != nil {
				return err
			}
			break waitLoop
		case <-time.After(5 * time.Second):
		}
	}
	if cfg.downloader.Finished() && !workerJoined {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-historyDone:
			return err
		}
	}
	return nil
}
