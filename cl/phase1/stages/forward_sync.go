package stages

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// ErrForwardSyncStale is returned when forward sync makes no progress for an extended period.
// The stage transition function should skip ForwardSync and go directly to ChainTipSync.
var ErrForwardSyncStale = errors.New("forward sync stale")

// processDownloadedBlockBatches imports blocks and returns the updated download cursor, and the highest slot of a block
// that fork choice accepted, or zero. The caller supplies blocks in ascending slot order. Overlapping requests can
// include older slots. A retry can return initialProgress even after fork choice has accepted part of the batch.
func processDownloadedBlockBatches(
	fetchCtx, ctx context.Context, logger log.Logger, cfg *Cfg, initialProgress uint64, shouldInsert bool,
	blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
) (uint64, uint64, error) {
	progress := initialProgress
	var imported uint64
	for _, block := range blocks {
		blockRoot, err := block.Block.HashSSZ()
		if err != nil {
			return progress, imported, fmt.Errorf("failed to hash block: %w", err)
		}

		var wasCanonicalBeforeImport bool
		if err = cfg.indiciesDB.View(ctx, func(tx kv.Tx) error {
			_, wasCanonicalBeforeImport, err = beacon_indicies.ReadSignedHeaderByBlockRoot(tx, blockRoot)
			return err
		}); err != nil {
			return progress, imported, fmt.Errorf("failed to read signed header: %w", err)
		}

		// From Bellatrix until Gloas, the collector reads execution payloads from block bodies.
		// From Gloas on, it reads the payload from the envelope that matches the beacon block root.
		collectExecution := shouldInsert && block.Version() >= clparams.BellatrixVersion && block.Version() < clparams.GloasVersion
		previousWrite := cfg.pendingBlockWrite
		if err := processBlock(ctx, cfg, block, false); err != nil {
			if cfg.pendingBlockWrite != nil {
				// Forward sync skips NewPayload, so a new pending write must retain its
				// collector insertion. A failed retry must keep the earlier write unchanged.
				if collectExecution && cfg.pendingBlockWrite != previousWrite {
					cfg.pendingBlockWrite.collectExecution = true
				}
				if _, accepted := cfg.forkChoice.GetHeader(blockRoot); accepted {
					imported = max(imported, block.Block.Slot)
				}
				return progress, imported, fmt.Errorf("%w: persist accepted block: %w", network2.ErrUnattributableProcess, err)
			}
			if errors.Is(err, forkchoice.ErrMissingSegment) {
				// Retry from the original cursor when the parent state is missing, even if earlier
				// blocks were accepted. ChainTipSync takes over if retries make no progress.
				logger.Debug("[Caplin] forward sync missing segment, will retry", "blockSlot", block.Block.Slot)
				return initialProgress, imported, nil
			}
			anchorChild := block.Block.ParentRoot == cfg.forkChoice.AnchorRoot()
			parentPending := errors.Is(err, forkchoice.ErrParentEnvelopePending)
			if parentPending && anchorChild {
				// The sync anchor's envelope is recovered separately from block batches.
				if recoveryErr := ensureAnchorEnvelopeOnce(fetchCtx, ctx, cfg, block); recoveryErr != nil {
					logger.Debug("[Caplin] forward sync: anchor envelope recovery failed", "err", recoveryErr)
				}
			}
			parentPayloadFault := parentPending || errors.Is(err, forkchoice.ErrParentPayloadInvalid) || errors.Is(err, forkchoice.ErrParentEnvelopeRejected)
			if anchorChild && parentPayloadFault && payloadInvalid(cfg.forkChoice, block.Block.ParentRoot) {
				// The trusted anchor is at fault, not the peer that served its child.
				return progress, imported, fmt.Errorf("%w: anchor payload is invalid: %w", network2.ErrUnattributableProcess, err)
			}
			if parentPending {
				// Keep progress from earlier blocks while this child waits for its parent's envelope.
				logger.Debug("[Caplin] forward sync: parent envelope pending, will retry", "blockSlot", block.Block.Slot)
				return progress, imported, nil
			}
			if errors.Is(err, forkchoice.ErrNotFinalizedDescendant) {
				// The parent may be missing or on another fork. Skip this block without advancing
				// the cursor. A later block in the batch may still connect to the finalized chain.
				logger.Debug("[Caplin] forward sync: block not on finalized chain, skipping", "blockSlot", block.Block.Slot)
				continue
			}
			return progress, imported, fmt.Errorf("bad blocks segment received: %w", err)
		}

		// Fork choice can ignore a block at or below the finalized checkpoint or sync anchor
		// without returning an error. Count the slot only if fork choice has the header for this root.
		_, accepted := cfg.forkChoice.GetHeader(blockRoot)
		if accepted {
			progress = max(progress, block.Block.Slot)
			imported = max(imported, block.Block.Slot)
		}

		if block.Version() >= clparams.GloasVersion {
			env, ok := envelopes[blockRoot]
			if ok && blockRoot == cfg.forkChoice.AnchorRoot() && !envelopeResolved(cfg.forkChoice, blockRoot) {
				var storeErr error
				if !anchorEnvelopeMatches(cfg.gloasHeldAnchor.envelope, blockRoot) {
					if storeErr = acceptBatchAnchorEnvelope(ctx, cfg, blockRoot, env); storeErr != nil {
						logger.Debug("[Caplin] forward sync: anchor envelope of the batch not accepted", "err", storeErr)
					}
				}
				if ok = cfg.forkChoice.HasEnvelope(blockRoot); !ok && shouldInsert {
					if storeErr == nil {
						storeErr = errors.New("anchor envelope not stored")
					}
					if errors.Is(storeErr, eth2.ErrInvalidEnvelopeSignature) {
						storeErr = &network2.InvalidEnvelopeError{Root: blockRoot, Err: storeErr}
					}
					return initialProgress, imported, fmt.Errorf("%w: %w", network2.ErrUnattributableProcess, storeErr)
				}
			}
			if ok {
				if err = processDownloadedGloasEnvelope(ctx, logger, cfg.forkChoice, cfg.blockCollector, block.Block, blockRoot, env, shouldInsert, shouldValidateForwardSyncPayload(cfg, shouldInsert), false); err != nil {
					if errors.Is(err, eth2.ErrInvalidEnvelopeSignature) {
						err = &network2.InvalidEnvelopeError{Root: blockRoot, Err: err}
					}
					return initialProgress, imported, fmt.Errorf("%w: %w", network2.ErrUnattributableProcess, err)
				}
			}
		}

		// Overlapping batches can revisit a checkpoint slot with a different root.
		if !wasCanonicalBeforeImport && block.Block.Slot%(cfg.beaconCfg.SlotsPerEpoch*2) == 0 {
			st, err := cfg.forkChoice.GetStateAtBlockRoot(blockRoot)
			if err != nil {
				logger.Warn("[Caplin] Skipping restart checkpoint after state read error", "slot", block.Block.Slot, "root", common.Hash(blockRoot), "err", err)
			} else if st != nil {
				if err := cfg.forkChoice.DumpBeaconStateOnDisk(st); err != nil {
					return progress, imported, fmt.Errorf("%w: failed to dump state: %w", network2.ErrUnattributableProcess, err)
				}
				saveFinalizedStateOnDiskIfNeeded(cfg.forkChoice, cfg.beaconCfg, cfg.dirs, st.Slot(), &cfg.savedFinalizedRoot)
			}
		}

		if !collectExecution || !accepted {
			continue
		}
		if err = cfg.blockCollector.AddBlock(block.Block); err != nil {
			return progress, imported, fmt.Errorf("failed to add block to collector: %w", err)
		}
	}
	return progress, imported, nil
}

type gloasBlockCollector interface {
	AddGloasBlock(*cltypes.BeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) error
}

func processDownloadedGloasEnvelope(ctx context.Context, logger log.Logger, store forkchoice.ForkChoiceStorage, collector gloasBlockCollector, block *cltypes.BeaconBlock, blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, shouldInsert, validate, checkBlobData bool) error {
	err := store.OnExecutionPayload(ctx, envelope, checkBlobData, validate)
	persisted := errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending) ||
		(errors.Is(err, forkchoice.ErrIgnore) && persistedEnvelopeMatches(store, blockRoot, envelope))
	if err != nil && !persisted {
		if !errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable) {
			logger.Warn("[Caplin] forward sync: failed to process GLOAS envelope", "slot", block.Slot, "err", err)
		}
		return err
	}
	if shouldInsert {
		if err := collector.AddGloasBlock(block, envelope); err != nil {
			return fmt.Errorf("failed to add gloas block to collector: %w", err)
		}
	}
	return nil
}

func persistedEnvelopeMatches(store forkchoice.ForkChoiceStorage, root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) bool {
	persisted, err := store.ReadEnvelopeFromDisk(root)
	if err != nil || persisted == nil || envelope == nil {
		return false
	}
	persistedRoot, err := persisted.HashSSZ()
	if err != nil {
		return false
	}
	envelopeRoot, err := envelope.HashSSZ()
	return err == nil && persistedRoot == envelopeRoot
}

func shouldValidateForwardSyncPayload(cfg *Cfg, shouldInsert bool) bool {
	return !shouldInsert && canValidateGloasPayloads(cfg)
}

// forwardSyncProgress returns the slots still to sync and the observed sync rate
// in slots/sec. currentSlot can overshoot chainTipSlot and dip below prevProgress
// on reorgs, so both differences are clamped to keep the unsigned math from
// underflowing.
func forwardSyncProgress(chainTipSlot, currentSlot, prevProgress uint64, secsPerLog int) (slotsRemaining uint64, ratePerSec float64) {
	if chainTipSlot > currentSlot {
		slotsRemaining = chainTipSlot - currentSlot
	}
	if currentSlot > prevProgress && secsPerLog > 0 {
		ratePerSec = float64(currentSlot-prevProgress) / float64(secsPerLog)
	}
	return
}

// maxReorgRange is how far below the highest seen slot ForwardSync starts, to cover reorgs.
const maxReorgRange = 300

// chainTipGapPartSlots limits requests and waits during gap recovery.
// Envelope and block imports and the final flush use the stage context.
const chainTipGapPartSlots = 4

// forwardSyncStartSlot starts maxReorgRange slots below the highest seen slot, but not below the finalized slot or the
// anchor. A part for a chain-tip gap starts where the gap's download continues.
func forwardSyncStartSlot(highestSeen, finalizedSlot, anchorSlot uint64, gap *chainTipGap) uint64 {
	if gap != nil {
		return max(gap.next, finalizedSlot, anchorSlot)
	}
	var start uint64
	if highestSeen > maxReorgRange {
		start = highestSeen - maxReorgRange
	}
	return max(start, finalizedSlot, anchorSlot)
}

// chainTipGapPart reports whether the gap is ready to download. A failed envelope
// fetch leaves the fork point in place for the next part.
func chainTipGapPart(partCtx, ctx context.Context, logger log.Logger, cfg *Cfg) bool {
	gap := cfg.chainTipGap
	gap.retriedHead = false
	if gap.fork != nil {
		switch err := recoverForkParentEnvelope(partCtx, ctx, cfg, gap.fork); {
		case err == nil:
			return true
		case errors.Is(err, errForkParentEnvelopePending):
			gap.pendingParts++
			if gap.pendingParts >= chainTipGapPendingParts {
				logger.Info("[Caplin] Forward sync: fork parent envelope still pending", "orphanSlot", gap.slot)
				endChainTipGap(cfg, forkParentColumnsMissing(cfg, gap.fork.Block.ParentRoot))
			}
		case errors.Is(err, errUnexpectedProposerSignature):
			logger.Info("[Caplin] Forward sync: the fork block of a chain-tip gap has an invalid proposer signature", "orphanSlot", gap.slot)
			endChainTipGap(cfg, true)
		default:
			gap.envelopeFails++
			if gap.envelopeFails < chainTipGapEnvelopeFails {
				logger.Debug("[Caplin] Forward sync: a chain-tip gap waits for the envelope of the fork block's parent", "orphanSlot", gap.slot, "err", err)
				break
			}
			logger.Info("[Caplin] Forward sync: the envelope of the fork block's parent of a chain-tip gap stays missing", "orphanSlot", gap.slot, "err", err)
			// An engine without an answer does not show that the peer served an unlinked branch.
			endChainTipGap(cfg, !errors.Is(err, forkchoice.ErrNewPayloadNoStatus))
		}
		return false
	}
	gap.searchParts++
	low, rest := gap.low, gap.rest
	err := findChainTipGapForkPoint(partCtx, cfg, gap)
	switch {
	case !chainTipGapOpen(cfg):
	case errors.Is(err, errChainTipGapNotLinked):
		logger.Info("[Caplin] Forward sync: the chain-tip gap does not link", "orphanSlot", gap.slot, "err", err)
		endChainTipGap(cfg, true)
	case gap.fork != nil:
		logger.Info("[Caplin] Forward sync: found the fork point of a chain-tip gap", "forkSlot", gap.fork.Block.Slot, "orphanSlot", gap.slot)
	case gap.searchParts >= chainTipGapSearchParts:
		logger.Info("[Caplin] Forward sync: fork point search limit reached", "orphanSlot", gap.slot)
		endChainTipGap(cfg, true)
	case gap.low == low && gap.rest == rest:
		logger.Info("[Caplin] Forward sync: the fork point search of a chain-tip gap made no progress", "orphanSlot", gap.slot, "err", err)
		endChainTipGap(cfg, false)
	default:
		logger.Debug("[Caplin] Forward sync: the fork point search of a chain-tip gap continues in the next part", "orphanSlot", gap.slot, "err", err)
	}
	return false
}

// forwardSync (MAIN ROUTINE FOR ForwardSync) performs the forward synchronization of beacon blocks.
func forwardSync(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
	// Epoch lag can also select ForwardSync while a gap is open.
	pending := cfg.chainTipGapPartPending
	cfg.chainTipGapPartPending = false
	partCtx := ctx
	var gap *chainTipGap
	var hadParentEnvelope bool
	if chainTipGapOpen(cfg) {
		gap = cfg.chainTipGap
		if gap.fork != nil {
			hadParentEnvelope = cfg.forkChoice.HasEnvelope(gap.fork.Block.ParentRoot)
		}
		var cancel context.CancelFunc
		partCtx, cancel = context.WithTimeout(ctx, chainTipGapPartSlots*time.Duration(cfg.beaconCfg.SecondsPerSlot)*time.Second)
		defer cancel()
		if !chainTipGapPart(partCtx, ctx, logger, cfg) {
			return nil
		}
	} else if pending {
		// The selected gap closed before this action started.
		return nil
	}
	var (
		shouldInsert  = cfg.executionClient != nil && cfg.executionClient.SupportInsertion() // Check if the execution client supports insertion
		secsPerLog    = 30                                                                   // Interval in seconds for logging progress
		logTicker     = time.NewTicker(time.Duration(secsPerLog) * time.Second)              // Ticker for logging progress
		downloader    = network2.NewForwardBeaconDownloader(ctx, cfg.rpc, cfg.beaconCfg)     // Initialize a new forward beacon downloader
		currentSlot   atomic.Uint64                                                          // Atomic variable to track the current slot
		finalizedSlot = cfg.forkChoice.FinalizedCheckpoint().Epoch * cfg.beaconCfg.SlotsPerEpoch
	)
	startSlot := forwardSyncStartSlot(cfg.forkChoice.HighestSeen(), finalizedSlot, cfg.forkChoice.AnchorSlot(), gap)
	var flushErr error
	minSlot := startSlot
	if gap != nil {
		// Keep the cursor below the first block, but exclude its known parent
		// from overlapping requests that would require its envelope again.
		minSlot = max(minSlot, gap.fork.Block.Slot)
		defer func() {
			finishChainTipGapPart(cfg, gap, startSlot, downloader.GetHighestProcessedSlot(), flushErr == nil, hadParentEnvelope)
		}()
	} else if err := ensureAnchorEnvelopeOnce(ctx, ctx, cfg, nil); err != nil {
		if payloadInvalid(cfg.forkChoice, cfg.forkChoice.AnchorRoot()) {
			logger.Warn("[Caplin] Anchor payload is invalid", "err", err)
		} else {
			logger.Warn("[Caplin] Anchor envelope is not available yet (will retry)", "err", err)
		}
	}

	// Set HTTP fallback URL for when P2P blocks_by_range fails.
	if urls := clparams.ConfigurableCheckpointsURLs; len(urls) > 0 {
		downloader.SetHTTPFallbackURL(urls[0])
	}

	currentSlot.Store(startSlot)
	downloader.SetHighestProcessedSlot(currentSlot.Load())
	downloader.SetMinSlot(minSlot)
	downloader.SetCurrentSlotSampler(cfg.ethClock.GetCurrentSlot)
	downloader.SetLocalEnvelopeSource(func(root common.Hash) *cltypes.SignedExecutionPayloadEnvelope {
		return localAnchorEnvelope(cfg, root)
	})

	downloader.SetProcessFunction(func(initialProgress uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		progress, imported, err := processDownloadedBlockBatches(partCtx, ctx, logger, cfg, initialProgress, shouldInsert, blocks, envelopes)
		// A failing or retried batch can have imported blocks before the downloader's cursor.
		currentSlot.Store(max(currentSlot.Load(), progress, imported))
		if err != nil {
			logger.Warn("[Caplin] Failed to process block batch", "err", err)
			return progress, err
		}
		// Keep peers up to date as we catch up. During a replay, the highest seen block can be later than this batch.
		if progress > initialProgress {
			fc := cfg.forkChoice.FinalizedCheckpoint()
			headRoot, headSlot := highestSeenStatusHead(cfg, fc)
			if err := cfg.rpc.SetStatus(fc.Root, fc.Epoch, headRoot, headSlot); err != nil {
				logger.Debug("Could not update status during forward sync", "err", err)
			}
		}
		return progress, nil
	})

	// Get the current slot of the chain tip
	chainTipSlot := cfg.ethClock.GetCurrentSlot()
	logger.Info("[Caplin] Forward Sync", "from", currentSlot.Load(), "to", chainTipSlot)
	prevProgress := currentSlot.Load()

	// Stale progress detection: if no progress for this duration, exit and let ChainTipSync take over.
	// Use a longer timeout for pre-GLOAS chains where range-request stalls are less common.
	staleTimeout := 2 * time.Minute
	if cfg.beaconCfg.GetCurrentStateVersion(cfg.ethClock.GetCurrentEpoch()) < clparams.GloasVersion {
		staleTimeout = 5 * time.Minute
	}
	lastProgressTime := time.Now()
	lastProgressSlot := currentSlot.Load()
	endedAtTip := false
	importTip := func(tip *cltypes.SignedBeaconBlock, root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) (bool, error) {
		if _, known := cfg.forkChoice.GetHeader(root); !known {
			return false, nil
		}
		if envelope == nil {
			return true, nil
		}
		// The apply checks data availability before the signature, and may not check the signature at all.
		err := cfg.forkChoice.ValidateExecutionPayloadEnvelopeForGossip(envelope)
		if err == nil {
			err = cltypes.ValidateExecutionPayloadEnvelopeBidCommitments(cfg.beaconCfg, tip, envelope)
		}
		if err != nil {
			logger.Debug("[Caplin] forward sync: tip envelope failed validation", "slot", tip.Block.Slot, "root", root, "err", err)
			return false, err
		}
		cfg.forkChoice.RecordExecutionPayloadArrival(root, tip.Block.Slot, receivedAt)
		err = processDownloadedGloasEnvelope(ctx, logger, cfg.forkChoice, cfg.blockCollector, tip.Block, root, envelope, shouldInsert, shouldValidateForwardSyncPayload(cfg, shouldInsert), true)
		if errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable) {
			logger.Debug("[Caplin] forward sync: tip envelope waits for its column data", "slot", tip.Block.Slot, "root", root)
			// Fork choice does not schedule the download while the head is unpublished.
			if cfg.peerDas != nil {
				if err := cfg.peerDas.SyncColumnDataLater(tip); err != nil {
					logger.Warn("[Caplin] forward sync: failed to schedule the tip's column download", "slot", tip.Block.Slot, "root", root, "err", err)
				}
			}
			return true, nil
		}
		return err == nil, err
	}

	// Run the log loop until the highest processed slot reaches the chain tip slot
	for downloader.GetHighestProcessedSlot() < chainTipSlot {
		atGloasTip := downloader.RequestMore(partCtx)
		if ctx.Err() == nil && partCtx.Err() != nil {
			break
		}
		if atGloasTip && downloader.ImportHeldGloasTip(partCtx, gloasPayloadRetryBudget, importTip) {
			endedAtTip = true
			logger.Info("[Caplin] Forward sync ended at a Gloas tip without a successor", "slot", downloader.GetHighestProcessedSlot())
			break
		}

		// Detect stale progress: if no new slots processed for staleTimeout, exit, so gossip can deliver the blocks.
		if cur := currentSlot.Load(); cur > lastProgressSlot {
			lastProgressSlot = cur
			lastProgressTime = time.Now()
		} else if time.Since(lastProgressTime) > staleTimeout {
			logger.Info("[Caplin] Forward sync: no progress, ending the run",
				"progress", currentSlot.Load(), "targetSlot", chainTipSlot,
				"stale", time.Since(lastProgressTime).Round(time.Second))
			// Set the head state, so that gossip beacon_block messages are not ignored (Syncing() becomes false).
			setHeadStateFromForkChoice(cfg, logger)
			// Fork choice can hold blocks above the run's progress, for example from gossip.
			requestCustodyBackfill(cfg, startSlot, max(currentSlot.Load(), cfg.forkChoice.HighestSeen()))
			return ErrForwardSyncStale
		}

		select {
		case <-ctx.Done():
			// Return if the context is done
			return ctx.Err()
		case <-logTicker.C:
			// Log progress at regular intervals. Read the tip live rather than reusing
			// the loop's captured chainTipSlot: near the head the loop can run for
			// minutes, so a frozen tip would pin the reported distance to a stale gap.
			cur := currentSlot.Load()
			slotsRemaining, ratePerSec := forwardSyncProgress(cfg.ethClock.GetCurrentSlot(), cur, prevProgress, secsPerLog)
			prevProgress = cur
			// distance-from-chain-tip is the ETA at the chain's own production rate
			// (one slot per SecondsPerSlot), which also saturates instead of overflowing.
			chainRatePerSec := 1.0 / float64(cfg.beaconCfg.SecondsPerSlot)
			logger.Info("[Caplin] Forward Sync", "progress", cur,
				"distance-from-chain-tip", utils.ETA(slotsRemaining, chainRatePerSec),
				"estimated-time-remaining", utils.ETA(slotsRemaining, ratePerSec))
		default:
		}
	}

	if shouldInsert && ctx.Err() == nil {
		if flushErr = cfg.blockCollector.Flush(ctx); flushErr != nil {
			logger.Warn("[Caplin] Forward sync: failed to flush the block collector", "err", flushErr)
		}
	}
	if endedAtTip {
		cfg.forwardSyncTipRoot = cfg.forkChoice.HighestSeenRoot()
		cfg.forwardSyncTipSlot = cfg.ethClock.GetCurrentSlot()
	}
	requestCustodyBackfill(cfg, startSlot, currentSlot.Load())
	return nil
}

// requestCustodyBackfill asks for the missing custody columns of the stored blocks between fromSlot and toSlot.
func requestCustodyBackfill(cfg *Cfg, fromSlot, toSlot uint64) {
	if cfg.peerDas != nil && toSlot > fromSlot {
		cfg.peerDas.BackfillCustodyColumns(fromSlot, toSlot)
	}
}

// setHeadStateFromForkChoice retrieves the current head state from the fork choice store
// and sets it on syncedData. This clears the Syncing() flag so gossip beacon_block messages
// are accepted by ChainTipSync instead of being ignored.
func setHeadStateFromForkChoice(cfg *Cfg, logger log.Logger) {
	headRoot, headSlot, err := cfg.forkChoice.GetHead(nil)
	if err != nil {
		return
	}
	headState, err := cfg.forkChoice.GetStateAtBlockRoot(headRoot)
	if err != nil || headState == nil {
		return
	}
	if err := cfg.syncedData.OnHeadStateWithBlockRoot(headState, headRoot); err != nil {
		logger.Debug("Could not set head state from fork choice", "err", err)
		return
	}
	logger.Info("[Caplin] Head state set from forward sync", "slot", headSlot, "root", headRoot)
}

// anchorEnvelopeMatches reports whether env is the execution payload envelope for anchorRoot.
// The checkpoint endpoint serves the server's current finalized envelope, which may be for a
// newer block than a local resume anchor; a non-matching envelope must not be accepted.
func anchorEnvelopeMatches(env *cltypes.SignedExecutionPayloadEnvelope, anchorRoot common.Hash) bool {
	return env != nil && env.Message != nil && env.Message.BeaconBlockRoot == anchorRoot
}

// heldAnchorEnvelope is an envelope of an external EL that was checked against the anchor and
// is kept in memory until the EL answers.
type heldAnchorEnvelope struct {
	envelope *cltypes.SignedExecutionPayloadEnvelope
	// checkedBid is the anchor bid that the envelope was checked against.
	checkedBid *cltypes.ExecutionPayloadBid
}

// localAnchorEnvelope returns the held or stored envelope if root is the anchor.
func localAnchorEnvelope(cfg *Cfg, root common.Hash) *cltypes.SignedExecutionPayloadEnvelope {
	if root != cfg.forkChoice.AnchorRoot() {
		return nil
	}
	if cfg.forkChoice.HasEnvelope(root) {
		env, err := cfg.forkChoice.ReadEnvelopeFromDisk(root)
		if err != nil {
			log.Debug("[Caplin] Stored anchor envelope unavailable", "anchorRoot", root, "err", err)
			return nil
		}
		return env
	}
	if anchorEnvelopeMatches(cfg.gloasHeldAnchor.envelope, root) {
		return cfg.gloasHeldAnchor.envelope
	}
	return nil
}

// acceptBatchAnchorEnvelope checks the anchor envelope of a batch and keeps it. An external EL is asked
// later, by ensureAnchorEnvelopeOnce.
func acceptBatchAnchorEnvelope(ctx context.Context, cfg *Cfg, anchorRoot common.Hash, env *cltypes.SignedExecutionPayloadEnvelope) error {
	anchorState, err := cfg.forkChoice.GetStateAtBlockRoot(anchorRoot)
	if err != nil {
		return fmt.Errorf("anchor state: %w", err)
	}
	if anchorState == nil {
		return errors.New("anchor state not found")
	}
	bid := anchorState.GetLatestExecutionPayloadBid()
	if bid == nil {
		return errors.New("anchor bid not found")
	}
	if _, err := validateAndRecordAnchorEnvelope(cfg, anchorState, anchorRoot, bid, env); err != nil {
		return err
	}
	if hasExternalEngine(cfg) {
		holdCheckedAnchorEnvelope(cfg, bid, env)
		return nil
	}
	return storeAnchorEnvelopeThenAskEngine(ctx, cfg, anchorRoot, bid, env)
}

// checkAnchorChild rejects a child of the anchor whose proposer signature is known to be wrong.
func checkAnchorChild(cfg *Cfg, anchorRoot common.Hash, child *cltypes.SignedBeaconBlock) error {
	if child == nil {
		return nil
	}
	var check func() (bool, error)
	if err := cfg.forkChoice.ViewStateAtBlockRoot(anchorRoot, func(s *state.CachingBeaconState) error {
		check = childProposerSignature(cfg.beaconCfg, s, child)
		return nil
	}); err != nil {
		return err
	}
	_, err := check()
	return err
}

// ensureAnchorEnvelopeOnce recovers and validates the checkpoint anchor's envelope.
// It uses a stored or held envelope, or fetches one through HTTP with P2P fallback.
// With an external EL, a new envelope is stored only after the EL answers; until then it is held.
// Calls may be repeated; verified, rejected, or invalidated payloads return early.
func ensureAnchorEnvelopeOnce(fetchCtx, ctx context.Context, cfg *Cfg, child *cltypes.SignedBeaconBlock) error {
	anchorSlot := cfg.forkChoice.AnchorSlot()
	epoch := anchorSlot / cfg.beaconCfg.SlotsPerEpoch
	if cfg.beaconCfg.GetCurrentStateVersion(epoch) < clparams.GloasVersion {
		return nil // Pre-GLOAS anchor, nothing to do
	}

	anchorRoot := cfg.forkChoice.AnchorRoot()
	if cfg.forkChoice.IsEnvelopeRejected(anchorRoot) {
		return fmt.Errorf("%w: anchor envelope previously rejected", forkchoice.ErrInvalidExecutionPayloadEnvelope)
	}
	status, _ := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	if status == execution_client.PayloadStatusInvalidated || cfg.forkChoice.IsBlockInvalid(anchorRoot) {
		return fmt.Errorf("%w: anchor execution payload previously invalidated", forkchoice.ErrInvalidExecutionPayloadEnvelope)
	}
	if _, ok := cfg.forkChoice.GetHeader(anchorRoot); !ok {
		log.Debug("[ensureAnchorEnvelopeOnce] anchor header not found, skipping")
		return nil
	}

	if cfg.forkChoice.IsPayloadVerified(anchorRoot) {
		return nil
	}

	if held := cfg.gloasHeldAnchor; anchorEnvelopeMatches(held.envelope, anchorRoot) && !cfg.forkChoice.HasEnvelope(anchorRoot) {
		if err := checkAnchorChild(cfg, anchorRoot, child); err != nil {
			return err
		}
		return storeAnchorEnvelopeAfterEngineVerdict(ctx, cfg, anchorRoot, held.checkedBid, held.envelope)
	}

	// Optimistically fetch the anchor envelope. If the anchor was EMPTY, the envelope
	// won't exist on the network and the timeout will expire harmlessly.
	// We use the state's LatestExecutionPayloadBid (not the block) since the anchor
	// block is not stored in the fork graph under the single-state model.
	anchorState, err := cfg.forkChoice.GetStateAtBlockRoot(anchorRoot)
	if err != nil || anchorState == nil {
		log.Debug("[ensureAnchorEnvelopeOnce] anchor state not available, skipping", "err", err)
		return nil
	}
	if anchorBlockPredatesGloas(anchorState) {
		return nil
	}
	bid := anchorState.GetLatestExecutionPayloadBid()
	if bid == nil {
		return nil
	}
	fetchCtx, cancelValidation := context.WithCancelCause(fetchCtx)
	defer cancelValidation(nil)
	validate := func(env *cltypes.SignedExecutionPayloadEnvelope) error {
		terminal, err := validateAndRecordAnchorEnvelope(cfg, anchorState, anchorRoot, bid, env)
		if terminal {
			cancelValidation(err)
		}
		return err
	}

	env, err := cfg.forkChoice.ReadEnvelopeFromDisk(anchorRoot)
	if err != nil {
		log.Debug("[Caplin] Stored anchor envelope unavailable, fetching from network", "anchorRoot", anchorRoot, "err", err)
		env = nil
	}
	fromDisk := env != nil
	if fromDisk {
		cfg.gloasHeldAnchor = heldAnchorEnvelope{}
	} else {
		if child != nil {
			checked, err := childProposerSignature(cfg.beaconCfg, anchorState, child)()
			if err != nil {
				return err
			}
			if !checked {
				var cancel context.CancelFunc
				fetchCtx, cancel = context.WithTimeout(fetchCtx, uncheckedEnvelopeFetchBudget(cfg))
				defer cancel()
			}
		}
		httpCtx := fetchCtx
		if deadline, ok := fetchCtx.Deadline(); ok && child != nil {
			// Reserve half of the remaining fetch time for the root-specific P2P request.
			var cancel context.CancelFunc
			httpCtx, cancel = context.WithTimeout(fetchCtx, time.Until(deadline)/2)
			defer cancel()
		}
		httpEnv := checkpoint_sync.FetchFinalizedEnvelope(httpCtx, cfg.beaconCfg, cfg.caplinConfig)
		if anchorEnvelopeMatches(httpEnv, anchorRoot) {
			log.Info("[Caplin] Anchor envelope fetched via HTTP checkpoint sync", "anchorSlot", anchorSlot)
			env = httpEnv
		} else {
			// Fall back to P2P (root-specific request)
			log.Info("[Caplin] HTTP anchor envelope unavailable or ahead of local anchor, trying P2P...", "anchorSlot", anchorSlot)
			envMap, _, err := network2.RequestEnvelopesFrantically(fetchCtx, cfg.rpc, [][32]byte{anchorRoot}, validate, cfg.rpc.BanPeerForInvalidData)
			if err != nil {
				if cause := context.Cause(fetchCtx); cause != nil {
					err = cause
				}
				return fmt.Errorf("failed to request anchor envelope: %w", err)
			}
			env = envMap[common.Hash(anchorRoot)]
		}
	}
	if env == nil {
		log.Info("[Caplin] Anchor envelope not received (block may be EMPTY)", "anchorSlot", anchorSlot)
		return nil // Not fatal — if EMPTY, envelope doesn't exist
	}
	if err := validate(env); err != nil {
		return fmt.Errorf("invalid anchor envelope: %w", err)
	}

	// Ordinary envelope import needs the block body. Checking the envelope against the
	// checkpoint state's bid lets us store it for children that build on the anchor
	// payload. With an external EL, a held or fetched envelope is stored only after it answers.
	if !fromDisk && hasExternalEngine(cfg) {
		return storeAnchorEnvelopeAfterEngineVerdict(ctx, cfg, anchorRoot, bid, env)
	}
	return storeAnchorEnvelopeThenAskEngine(ctx, cfg, anchorRoot, bid, env)
}

func hasExternalEngine(cfg *Cfg) bool {
	return canValidateGloasPayloads(cfg) && !cfg.executionClient.SupportInsertion()
}

func storeAnchorEnvelopeThenAskEngine(ctx context.Context, cfg *Cfg, anchorRoot common.Hash, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) error {
	if err := storeAnchorEnvelope(cfg, anchorRoot, env); err != nil {
		return err
	}
	cfg.gloasHeldAnchor = heldAnchorEnvelope{}
	return validateAnchorPayloadWithExecutionClient(ctx, cfg, anchorRoot, bid, env)
}

func storeAnchorEnvelope(cfg *Cfg, anchorRoot common.Hash, env *cltypes.SignedExecutionPayloadEnvelope) error {
	if err := cfg.forkChoice.StoreAnchorEnvelope(anchorRoot, env); err != nil {
		return fmt.Errorf("failed to store anchor envelope: %w", err)
	}
	log.Info("[Caplin] Anchor envelope stored successfully (checkpoint sync)",
		"anchorSlot", cfg.forkChoice.AnchorSlot(), "anchorRoot", anchorRoot)
	return nil
}

func validateAnchorPayloadWithExecutionClient(ctx context.Context, cfg *Cfg, anchorRoot common.Hash, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) error {
	if !canValidateGloasPayloads(cfg) {
		return nil
	}
	status, err := validateAnchorPayloadWithEL(ctx, cfg, bid, env)
	if errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
		return nil // not an EL verdict
	}
	return recordAnchorPayloadResult(cfg, anchorRoot, env, status, err)
}

func holdCheckedAnchorEnvelope(cfg *Cfg, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
	if cfg.gloasHeldAnchor.envelope != env {
		cfg.gloasHeldAnchor = heldAnchorEnvelope{envelope: env, checkedBid: bid.Copy()}
	}
}

// storeAnchorEnvelopeAfterEngineVerdict persists a new anchor envelope only once the EL gave a
// usable answer. Without one, the envelope stays in memory and a later call asks again.
func storeAnchorEnvelopeAfterEngineVerdict(ctx context.Context, cfg *Cfg, anchorRoot common.Hash, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) error {
	holdCheckedAnchorEnvelope(cfg, bid, env)
	status, err := validateAnchorPayloadWithEL(ctx, cfg, bid, env)
	if status == execution_client.PayloadStatusNone || (err != nil && status != execution_client.PayloadStatusInvalidated) {
		return fmt.Errorf("anchor envelope: %w", errors.Join(forkchoice.ErrNewPayloadNoStatus, err))
	}
	var storeErr error
	if status != execution_client.PayloadStatusInvalidated {
		storeErr = storeAnchorEnvelope(cfg, anchorRoot, env)
		// With only the indices pending, the envelope is stored and needs the verdict.
		if storeErr != nil && !errors.Is(storeErr, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending) {
			return storeErr
		}
	}
	cfg.gloasHeldAnchor = heldAnchorEnvelope{}
	return errors.Join(storeErr, recordAnchorPayloadResult(cfg, anchorRoot, env, status, err))
}

func recordAnchorPayloadResult(cfg *Cfg, anchorRoot common.Hash, env *cltypes.SignedExecutionPayloadEnvelope, status execution_client.PayloadStatus, err error) error {
	if err != nil {
		log.Warn("[Caplin] Anchor envelope EL validation failed", "anchorRoot", anchorRoot, "status", status, "err", err)
	}
	status, recorded := cfg.forkChoice.RecordGloasPayloadResult(anchorRoot, env.Message.Payload, status, err)
	if !recorded {
		if cfg.forkChoice.IsEnvelopeRejected(anchorRoot) {
			return fmt.Errorf("anchor envelope rejected: %w", errors.Join(forkchoice.ErrInvalidExecutionPayloadEnvelope, err))
		}
		return nil
	}
	if status == execution_client.PayloadStatusInvalidated {
		return fmt.Errorf("anchor execution payload invalidated by EL")
	}
	return nil
}

func validateAndRecordAnchorEnvelope(cfg *Cfg, anchorState *state.CachingBeaconState, anchorRoot common.Hash, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
	if err := cltypes.ValidateGloasEnvelopeBidCommitment(cfg.beaconCfg, anchorRoot, bid, env); err != nil {
		return false, err
	}
	if err := verifyAnchorEnvelopeSignature(cfg.beaconCfg, anchorState, env, bid.Slot); err != nil {
		return false, err
	}
	if err := cltypes.ValidateGloasEnvelopePayloadHash(cfg.beaconCfg, env); err != nil {
		return false, err
	}
	if err := forkchoice.ValidatePayloadBlobHashes(env.Message.Payload, bid.VersionedHashes()); err != nil {
		execution_client.ScheduleBlockPurgeIfBlobsInvalid(cfg.executionClient, env.Message.Payload)
		cfg.forkChoice.RecordGloasPayloadResult(anchorRoot, env.Message.Payload, execution_client.PayloadStatusInvalidated, err)
		return true, fmt.Errorf("%w: anchor payload validation failed: %w", forkchoice.ErrInvalidExecutionPayloadEnvelope, err)
	}
	return false, nil
}

func verifyAnchorEnvelopeSignature(beaconCfg *clparams.BeaconChainConfig, anchorState *state.CachingBeaconState, env *cltypes.SignedExecutionPayloadEnvelope, slot uint64) error {
	var pk [48]byte
	if env.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
		proposerIndex := anchorState.LatestBlockHeader().ProposerIndex
		validator, err := anchorState.ValidatorForValidatorIndex(int(proposerIndex))
		if err != nil {
			return fmt.Errorf("proposer validator: %w", err)
		}
		pk = validator.PublicKey()
	} else {
		builders := anchorState.GetBuilders()
		if builders == nil {
			return errors.New("builders not found")
		}
		if env.Message.BuilderIndex >= uint64(builders.Len()) {
			return fmt.Errorf("builder index %d out of range", env.Message.BuilderIndex)
		}
		builder := builders.Get(int(env.Message.BuilderIndex))
		if builder == nil {
			return errors.New("builder not found")
		}
		pk = builder.Pubkey
	}
	epoch := state.GetEpochAtSlot(beaconCfg, slot)
	domain, err := anchorState.GetDomain(beaconCfg.DomainBeaconBuilder, epoch)
	if err != nil {
		return fmt.Errorf("builder domain: %w", err)
	}
	if err := forkchoice.VerifyEnvelopeSignature(env, domain, pk); err != nil {
		if errors.Is(err, eth2.ErrInvalidEnvelopeSignature) {
			return fmt.Errorf("invalid builder signature: %w", err)
		}
		return fmt.Errorf("builder signature check: %w", err)
	}
	return nil
}

func validateAnchorPayloadWithEL(ctx context.Context, cfg *Cfg, bid *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) (execution_client.PayloadStatus, error) {
	versionedHashes := bid.VersionedHashes()
	executionRequestsList := cltypes.GetExecutionRequestsList(cfg.beaconCfg, env.Message.ExecutionRequests)
	return cfg.gloasPayloadValidator.NewPayloadWithAdmission(ctx, env.Message.Payload, &bid.ParentBlockRoot, versionedHashes, executionRequestsList)
}
