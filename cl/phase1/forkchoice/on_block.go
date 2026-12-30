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

package forkchoice

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

var (
	ErrEIP4844DataNotAvailable       = errors.New("EIP-4844 blob data is not available")
	ErrEIP7594ColumnDataNotAvailable = errors.New("EIP-7594 column data is not available")
	ErrNewPayloadNoStatus            = errors.New("newPayload returned no status")
	ErrMissingSegment                = errors.New("missing segment: parent state not available")
	ErrParentEnvelopePending         = errors.New("parent execution payload envelope not yet available")
	ErrBlockTooEarly                 = errors.New("block is too early compared to current_slot")
	ErrNotFinalizedDescendant        = errors.New("block is not a descendant of the finalized checkpoint")
	ErrForkSchemaSlotMismatch        = errors.New("block schema fork disagrees with the fork implied by its slot")
)

func verifyKzgCommitmentsAgainstTransactions(cfg *clparams.BeaconChainConfig, block *cltypes.BeaconBlock, expectedBlobHashes []common.Hash) error {
	actualBlobHashes, err := types.BlobHashesFromTransactionsBinary(block.Body.ExecutionPayload.Transactions.UnderlyngReference())
	if err != nil {
		return fmt.Errorf("unable to decode transactions: %w", err)
	}

	maxBlobsPerBlock := cfg.MaxBlobsPerBlockByVersion(block.Version())
	if block.Version() >= clparams.FuluVersion {
		maxBlobsPerBlock = cfg.GetBlobParameters(block.Slot / cfg.SlotsPerEpoch).MaxBlobsPerBlock
	}
	return misc.ValidateBlobHashes(maxBlobsPerBlock, expectedBlobHashes, actualBlobHashes)
}

func collectOnBlockLatencyToUnixTime(ethClock eth_clock.EthereumClock, slot, currentSlotOnEntry uint64) {
	if slot != currentSlotOnEntry {
		return
	}
	initialSlotTime := ethClock.GetSlotTime(slot)
	monitor.ObserveBlockImportingLatency(initialSlotTime)
}

var ErrBlockInvalid = errors.New("beacon block is permanently invalid")

var errBlockAtFinalizedHorizon = errors.New("beacon block is at or below the finalized horizon")

func invalidBlockError(err error) error {
	return fmt.Errorf("%w: %w", ErrBlockInvalid, err)
}

func invalidKzgCommitmentsError(err error) error {
	return invalidBlockError(fmt.Errorf("OnBlock: failed to process kzg commitments: %w", err))
}

func (f *ForkChoiceStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	return f.onBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability, false)
}

func (f *ForkChoiceStore) OnBlockWithEquivocationCheck(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	return f.onBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability, true)
}

func (f *ForkChoiceStore) ValidateBlockForPublishing(block *cltypes.SignedBeaconBlock, rejectEquivocation bool) error {
	if block == nil || block.Block == nil || block.Block.Body == nil {
		return invalidBlockError(errors.New("missing beacon block"))
	}
	f.mu.RLock()
	knownRoot, err := block.Block.HashSSZ()
	if err != nil {
		f.mu.RUnlock()
		return invalidBlockError(err)
	}
	if _, known := f.forkGraph.GetHeader(knownRoot); known {
		stored, ok := f.forkGraph.GetBlock(knownRoot)
		if !ok || stored == nil || stored.Block == nil || stored.Version() != block.Version() || stored.Signature != block.Signature {
			f.mu.RUnlock()
			return invalidBlockError(errors.New("published block does not match the validated block for its root"))
		}
		if rejectEquivocation && f.forkGraph.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, knownRoot) {
			f.mu.RUnlock()
			return invalidBlockError(errors.New("block conflicts with a previously validated proposal"))
		}
		if block.Version() >= clparams.GloasVersion {
			if err := f.validateParentPayloadPath(block.Block, true); err != nil {
				f.mu.RUnlock()
				if errors.Is(err, ErrParentEnvelopePending) {
					return err
				}
				return invalidBlockError(err)
			}
		}
		f.mu.RUnlock()
		return nil
	}
	blockRoot, _, err := f.validateBlockAdmissionLocked(block, rejectEquivocation, true)
	if err != nil {
		f.mu.RUnlock()
		if errors.Is(err, errBlockAtFinalizedHorizon) || errors.Is(err, ErrBlockTooEarly) {
			return invalidBlockError(err)
		}
		return err
	}
	if _, known := f.forkGraph.GetHeader(blockRoot); known {
		f.mu.RUnlock()
		return nil
	}
	parentState, err := f.copyStateAtBlockRootLocked(block.Block.ParentRoot)
	f.mu.RUnlock()
	if err != nil {
		return err
	}
	if parentState == nil {
		return ErrMissingSegment
	}
	if err := transition.TransitionState(parentState, block, nil, true); err != nil {
		return invalidBlockError(err)
	}
	return nil
}

// invalidateCachedHead forces the next GetHead to recompute. Heads cached while validation
// releases f.mu can be stale after block or payload updates. The caller must hold f.mu.
func (f *ForkChoiceStore) invalidateCachedHead() {
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
}

func (f *ForkChoiceStore) validateBlockAdmissionLocked(block *cltypes.SignedBeaconBlock, rejectEquivocation, requireEngineAcceptance bool) (common.Hash, clparams.StateVersion, error) {
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return common.Hash{}, 0, invalidBlockError(err)
	}
	root := common.Hash(blockRoot)
	if rejectEquivocation && f.forkGraph.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, root) {
		return common.Hash{}, 0, invalidBlockError(errors.New("block conflicts with a previously validated proposal"))
	}
	if f.Slot() < block.Block.Slot {
		return common.Hash{}, 0, ErrBlockTooEarly
	}
	finalizedCheckpoint := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	finalizedSlot := f.computeStartSlotAtEpoch(finalizedCheckpoint.Epoch)
	// A checkpoint-sync anchor can be newer than the store's finalized checkpoint and defines the earliest admissible block.
	if anchorSlot := f.forkGraph.AnchorSlot(); finalizedSlot < anchorSlot {
		finalizedSlot = anchorSlot
	}
	if block.Block.Slot <= finalizedSlot {
		return common.Hash{}, 0, errBlockAtFinalizedHorizon
	}
	if ancestorNode := f.getAncestor(ForkChoiceNode{Root: block.Block.ParentRoot, PayloadStatus: cltypes.PayloadStatusPending}, finalizedSlot); ancestorNode.Root != finalizedCheckpoint.Root {
		return common.Hash{}, 0, invalidBlockError(ErrNotFinalizedDescendant)
	}
	if HasAttesterSlashings(block.Block) && f.RejectsAttesterSlashings(block.Block.Slot) {
		return common.Hash{}, 0, invalidBlockError(ErrAttesterSlashingsDisabled)
	}
	if !f.beaconCfg.ForkSchemaMatchesSlot(block.Block.Slot, block.Version()) {
		return common.Hash{}, 0, invalidBlockError(ErrForkSchemaSlotMismatch)
	}
	blockVersion := f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(block.Block.Slot))
	if blockVersion >= clparams.GloasVersion {
		if err := f.validateParentPayloadPath(block.Block, requireEngineAcceptance); err != nil {
			if errors.Is(err, ErrParentEnvelopePending) {
				return common.Hash{}, 0, err
			}
			return common.Hash{}, 0, invalidBlockError(err)
		}
	}
	return root, blockVersion, nil
}

// admitBlockLocked runs the admission checks of a block under the write lock. on_tick runs before on_block, but a
// tick stores the time before it runs or defers its slot starts, so they run here first: their checkpoint promotion
// can move the finalized checkpoint the block has to descend from, and the votes they release count in the head
// before the block. A tick can also advance the time during the checks, so the checks run again until the store slot
// stays the same.
func (f *ForkChoiceStore) admitBlockLocked(block *cltypes.SignedBeaconBlock, rejectEquivocation, requireEngineAcceptance bool) (common.Hash, clparams.StateVersion, error) {
	for {
		slot := f.runSlotStartsToStoreSlotLocked()
		root, version, err := f.validateBlockAdmissionLocked(block, rejectEquivocation, requireEngineAcceptance)
		if f.Slot() == slot {
			return root, version, err
		}
	}
}

func (f *ForkChoiceStore) onBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability, rejectEquivocation bool) error {
	// on_block runs atomically at the store time it is called with, so the time spent importing
	// the block must not make it late.
	storeTimeMs := f.timeMs.Load()
	if block != nil && block.Block != nil {
		finishImport := f.BeginPayloadImport(block.Block.Slot)
		defer finishImport()
	}
	// Count before taking the store mutex so queued imports are visible as in progress.
	f.blocksProcessing.Add(1)
	defer f.blocksProcessing.Add(-1)
	var columns custodyColumnRead
	if checkDataAvaiability {
		columns = f.readCustodyColumns(block)
	}
	f.mu.Lock()
	unlocked := false
	defer f.drainQueuedWork()
	defer func() {
		if !unlocked {
			f.mu.Unlock()
		}
	}()
	start := time.Now()
	if block == nil || block.Block == nil || block.Block.Body == nil {
		return invalidBlockError(errors.New("missing beacon block"))
	}
	knownRoot, err := block.Block.HashSSZ()
	if err != nil {
		return invalidBlockError(err)
	}
	if block.Version() >= clparams.GloasVersion {
		if _, known := f.forkGraph.GetHeader(knownRoot); known {
			if rejectEquivocation && f.forkGraph.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, knownRoot) {
				return invalidBlockError(errors.New("block conflicts with a previously validated proposal"))
			}
			if newPayload {
				if err := f.validateParentPayloadPath(block.Block, true); err != nil {
					if errors.Is(err, ErrParentEnvelopePending) {
						return err
					}
					return invalidBlockError(err)
				}
			}
			return nil
		}
	}
	blockRoot, blockVersion, err := f.admitBlockLocked(block, rejectEquivocation, newPayload)
	if errors.Is(err, errBlockAtFinalizedHorizon) {
		return nil
	}
	if err != nil {
		return err
	}
	// A block called before its slot is admitted only once the store reaches the slot.
	if f.slotAtTimeMs(storeTimeMs) < block.Block.Slot {
		storeTimeMs = f.timeMs.Load()
	}
	f.invalidateCachedHead()
	currentSlotOnEntry := f.ethClock.GetCurrentSlot()

	// Validate parent payload status path early (before expensive operations)
	isGloas := blockVersion >= clparams.GloasVersion
	gloasHeadBeforeBlock := common.Hash{}
	if isGloas && f.Slot() == block.Block.Slot {
		justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		cs, err := f.gloasHeadCheckpointState(justifiedCheckpoint, f.getCheckpointStateLocked)
		if err != nil {
			return err
		}
		head, _, err := f.computeHeadGloasWithAnchorFallback(justifiedCheckpoint, cs, block.Block.Slot)
		if err != nil {
			return err
		}
		gloasHeadBeforeBlock = head.Root
	}

	// Pre-GLOAS execution payload processing.
	// In GLOAS, ExecutionPayload and BlobKzgCommitments are nil in BeaconBlock.
	// These fields are handled separately in OnExecutionPayload when the envelope arrives.
	startEngine := time.Now()
	recordGossipPayload := false
	isVerifiedExecutionPayload := f.IsPayloadVerified(blockRoot)
	var overlap *blockImportOverlap
	var elPayloadStatus execution_client.PayloadStatus
	overlapResult := ""
	overlapSettled := false
	if blockVersion < clparams.GloasVersion {
		var versionedHashes []common.Hash
		if newPayload && f.engine != nil && block.Version() >= clparams.DenebVersion {
			versionedHashes = cltypes.VersionedHashesFromCommitments(block.Block.Body.BlobKzgCommitments)
		}

		if checkDataAvaiability {
			if err := f.checkPreGloasBlockDataAvailability(ctx, block, common.Hash(blockRoot), versionedHashes, columns); err != nil {
				return err
			}
		}

		// Get execution requests list for Electra+
		var executionRequestsList []hexutil.Bytes
		if block.Version() >= clparams.ElectraVersion {
			executionRequestsList = block.Block.Body.GetExecutionRequestsList()
			if executionRequestsList == nil {
				executionRequestsList = []hexutil.Bytes{}
			}
		}

		// Call NewPayload to validate execution payload
		if newPayload && f.engine != nil && !isVerifiedExecutionPayload {
			executionBlockHash := block.Block.Body.ExecutionPayload.BlockHash
			if err := f.rejectInvalidatedPayloadLocked(blockRoot, block.Block); err != nil {
				return err
			}
			if block.Version() >= clparams.DenebVersion {
				if err := verifyKzgCommitmentsAgainstTransactions(f.beaconCfg, block.Block, versionedHashes); err != nil {
					unlocked = true
					f.mu.Unlock()
					payload := block.Block.Body.ExecutionPayload
					requestsHash := cltypes.ComputeExecutionRequestHash(executionRequestsList)
					if _, hashErr := payload.RlpHeader(&block.Block.ParentRoot, requestsHash, nil); hashErr == nil {
						execution_client.ScheduleBlockPurgeIfBlobsInvalid(f.engine, payload)
					}
					return invalidKzgCommitmentsError(err)
				}
			}
			overlap = f.startBlockImportOverlapLocked(block, blockRoot, fullValidation)
			if overlap != nil {
				overlapResult = "abandoned"
				defer func() {
					if !overlapSettled {
						f.settleBlockImportOverlapLocked(blockRoot, overlap)
					}
					blockImportOverlapCounter.WithLabelValues(overlapResult).Inc()
				}()
			}
			var admissionErr error
			var join func()
			if overlap != nil {
				join = overlap.join
			}
			if justifiedCheckpoint, warm := f.headCheckpointToWarmLocked(block.Block.Slot, storeTimeMs); warm {
				// Build the justified state for the head before the block while f.mu is released.
				joinOverlap := join
				join = func() {
					_, _ = f.getCheckpointState(justifiedCheckpoint)
					if joinOverlap != nil {
						joinOverlap()
					}
				}
			}
			payloadStatus, publishedInvalidHash, err := f.newPayloadForBlockWhileYieldingForkChoiceLock(ctx, blockRoot, func() error {
				_, _, admissionErr = f.validateBlockAdmissionLocked(block, rejectEquivocation, newPayload)
				return admissionErr
			}, func() (common.Hash, bool) {
				var requestsHash common.Hash
				if block.Version() >= clparams.ElectraVersion {
					requestsHash = cltypes.ComputeExecutionRequestHash(executionRequestsList)
				}
				executionHash, hashErr := block.Block.Body.ExecutionPayload.ComputeBlockHash(&block.Block.ParentRoot, requestsHash, nil)
				return executionHash, hashErr == nil
			}, block.Block.Body.ExecutionPayload, &block.Block.ParentRoot, versionedHashes, executionRequestsList, join)
			if publishedInvalidHash != (common.Hash{}) {
				// Only the caller that published the verdict may retract it, and only once
				// its own durable write below has happened.
				defer f.inFlightInvalidPayloads.Delete(publishedInvalidHash)
			}
			log.Trace("[OnBlock] NewPayload", "status", payloadStatus, "blockSlot", block.Block.Slot)
			f.invalidateCachedHead()
			// Report a stale block exactly as the post-EL recheck below does, so the same
			// admission verdict does not answer gossip differently depending on timing.
			if admissionErr != nil {
				if errors.Is(admissionErr, errBlockAtFinalizedHorizon) {
					return nil
				}
				return admissionErr
			}
			if validationErr := validatePayloadValidationResult(payloadStatus, err); validationErr != nil {
				return validationErr
			}
			if payloadStatus == execution_client.PayloadStatusInvalidated {
				var requestsHash common.Hash
				if block.Version() >= clparams.ElectraVersion {
					requestsHash = cltypes.ComputeExecutionRequestHash(executionRequestsList)
				}
				if _, hashErr := block.Block.Body.ExecutionPayload.RlpHeader(&block.Block.ParentRoot, requestsHash, nil); hashErr != nil {
					return invalidBlockError(fmt.Errorf("OnBlock: invalid execution payload hash: %w", hashErr))
				}
			}

			// Track payload status and gas limit by execution block hash for GLOAS parent payload validation
			if err := f.rejectKnownInvalidPayloadStatusLocked(payloadStatus, blockRoot, executionBlockHash, payloadInBeaconBlock); err != nil {
				if cleanupErr := f.optimisticStore.InvalidateBlock(blockRoot, block.Block); cleanupErr != nil {
					return fmt.Errorf("failed to remove block from optimistic store: %w", cleanupErr)
				}
				return invalidBlockError(err)
			}
			payloadStatus = f.markPayloadStatusLocked(blockRoot, executionBlockHash, payloadStatus)
			elPayloadStatus = payloadStatus
			f.executionPayloadGasLimit.Add(executionBlockHash, block.Block.Body.ExecutionPayload.GasLimit)

			switch payloadStatus {
			case execution_client.PayloadStatusNone:
				log.Debug("OnBlock: EL failed to process block", "block", common.Hash(blockRoot), "err", err)
				return fmt.Errorf("%w: %w", ErrNewPayloadNoStatus, err)
			case execution_client.PayloadStatusNotValidated:
				f.trackOptimisticPayloadLocked(blockRoot, block.Block.Body.ExecutionPayload, payloadInBeaconBlock)
				log.Trace("OnBlock: block is not validated yet", "block", common.Hash(blockRoot))
			case execution_client.PayloadStatusInvalidated:
				log.Warn("OnBlock: block is invalid", "block", common.Hash(blockRoot), "err", err)
				if ancestorsErr := f.invalidatePreGloasPayloadLocked(err, block.Block); ancestorsErr != nil {
					return ancestorsErr
				}
				// remove from optimistic candidate
				if err := f.optimisticStore.InvalidateBlock(blockRoot, block.Block); err != nil {
					return fmt.Errorf("failed to remove block from optimistic store: %w", err)
				}
				return invalidBlockError(errors.New("execution payload is invalid"))
			case execution_client.PayloadStatusValidated:
				f.validateOptimisticPayloadChainLocked(block.Block.Body.ExecutionPayload)
				log.Trace("OnBlock: block is validated", "block", common.Hash(blockRoot))
			}
			if err != nil {
				return fmt.Errorf("newPayload failed: %w", err)
			}
			// f.mu was released for the EL call, so every admission condition checked on
			// entry can have gone stale: another caller may have inserted an equivocating
			// header, and finality may have moved past this block.
			if _, _, recheckErr := f.admitBlockLocked(block, rejectEquivocation, newPayload); recheckErr != nil {
				if errors.Is(recheckErr, errBlockAtFinalizedHorizon) {
					return nil
				}
				return recheckErr
			}
			recordGossipPayload = true
		}
	}
	log.Trace("OnBlock: engine", "elapsed", time.Since(startEngine))

	if block.Block.Slot > f.highestSeen.Load() {
		collectOnBlockLatencyToUnixTime(f.ethClock, block.Block.Slot, currentSlotOnEntry)
	}
	startStateProcess := time.Now()

	// [Modified in Gloas:EIP7732 defer-payload] With deferred payload processing,
	// there is only one state per block root. The execution effects from the parent's
	// payload are applied during ProcessParentExecutionPayload (called by TransitionState),
	// not via a separate execution_payload_state. We still validate that the parent's
	// payload was received (store.payloads check) via validateParentPayloadPath above.

	importedBlock := block.Block
	var lastProcessedState *state.CachingBeaconState
	var status fork_graph.ChainSegmentInsertionResult
	if overlap != nil {
		if overlap.err != nil {
			overlapResult = "prepare_failed"
			return overlap.err
		}
		lastProcessedState, status, err = f.insertAndQueueLightClientEvents(func() (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
			postState, result, commitErr := f.forkGraph.CommitChainSegment(overlap.segment)
			f.settleBlockImportOverlapLocked(blockRoot, overlap)
			overlapSettled = true
			return postState, result, commitErr
		})
		if err == nil && status == fork_graph.Success {
			overlapResult = "committed"
		} else {
			overlapResult = "commit_failed"
		}
		importedBlock = overlap.block.Block
	} else {
		waited := false
		for {
			settled, ok := f.blockImportsInFlight[blockRoot]
			if !ok {
				break
			}
			waited = true
			// A same-root import must not overtake an open segment.
			f.mu.Unlock()
			select {
			case <-settled:
			case <-ctx.Done():
				f.mu.Lock()
				return fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, ctx.Err())
			}
			f.mu.Lock()
		}
		if waited {
			f.invalidateCachedHead()
			if _, _, recheckErr := f.admitBlockLocked(block, rejectEquivocation, newPayload); recheckErr != nil {
				if errors.Is(recheckErr, errBlockAtFinalizedHorizon) {
					return nil
				}
				return recheckErr
			}
			// The payload can have been ruled invalid during the wait, under another root
			// or before this one was in the fork graph, so the verdict may not have reached it.
			if blockVersion < clparams.GloasVersion {
				if err := f.rejectInvalidatedPayloadLocked(blockRoot, block.Block); err != nil {
					return err
				}
			}
			startStateProcess = time.Now()
		}
		lastProcessedState, status, err = f.addChainSegmentAndQueueLightClientEvents(block, fullValidation)
	}
	if err != nil {
		if status == fork_graph.InvalidBlock {
			return invalidBlockError(err)
		}
		return err
	}
	if recordGossipPayload && (status == fork_graph.Success || status == fork_graph.PreValidated) {
		f.gossipExecutionPayloadGasLimit.Add(block.Block.Body.ExecutionPayload.BlockHash, block.Block.Body.ExecutionPayload.GasLimit)
	}
	if overlap != nil {
		startStateProcess = time.Now().Add(-overlap.transitionDuration)
	}
	monitor.ObserveFullBlockProcessingTime(startStateProcess)
	if status != fork_graph.Success {
		log.Debug("[OnBlock] AddChainSegment non-success", "status", status.String(), "slot", block.Block.Slot)
	}
	// Update the optimistic store only for an imported block.
	if blockVersion < clparams.GloasVersion && (status == fork_graph.Success || status == fork_graph.PreValidated) {
		verdict := elPayloadStatus
		// A same-root wait above releases f.mu, so the payload can have been validated by now.
		// A payload invalidated before the wait ended was rejected above.
		if verdict == execution_client.PayloadStatusNotValidated && f.payloadValidatedLocked(blockRoot, block.Block.Body.ExecutionPayload.BlockHash) {
			verdict = execution_client.PayloadStatusValidated
		}
		switch verdict {
		case execution_client.PayloadStatusNotValidated:
			if err := f.optimisticStore.AddOptimisticCandidate(blockRoot, block.Block); err != nil {
				return fmt.Errorf("failed to add block to optimistic store: %w", err)
			}
			f.linkImportedDescendantsLocked(blockRoot)
		case execution_client.PayloadStatusValidated:
			f.optimisticStore.AddImportedBlock(blockRoot, block.Block.ParentRoot)
			f.optimisticStore.ValidateChain(blockRoot)
			f.validateAncestorsLocked(blockRoot)
		case execution_client.PayloadStatusNone:
			f.optimisticStore.AddImportedBlock(blockRoot, block.Block.ParentRoot)
		}
	}
	// Both newly accepted blocks and blocks the graph validated earlier can advance highestSeen.
	// A waiter can release f.mu after the arrival-latency check, so compare the slots again
	// in case another import has already published a higher slot.
	if (status == fork_graph.Success || status == fork_graph.PreValidated) && block.Block.Slot > f.highestSeen.Load() {
		f.highestSeen.Store(block.Block.Slot)
		f.highestSeenRoot.Store(blockRoot)
	}
	switch status {
	case fork_graph.PreValidated:
		unlocked = true
		f.mu.Unlock()
		f.ProcessPendingExecutionPayloadEnvelope(ctx, common.Hash(blockRoot), checkDataAvaiability)
		return nil
	case fork_graph.Success:
	case fork_graph.BelowAnchor:
		log.Debug("replay block", "status", status.String())
		return nil
	case fork_graph.MissingSegment:
		return ErrMissingSegment
	default:
		return fmt.Errorf("replay block, status %+v", status)
	}
	var prepared *preparedPostState
	if overlap != nil {
		prepared = overlap.prepared
	} else {
		prepared = preparePostState(lastProcessedState, importedBlock)
	}
	pendingEnvelopeFound, err := f.applyBlockImportLocked(
		importedBlock,
		blockRoot,
		gloasHeadBeforeBlock,
		storeTimeMs,
		lastProcessedState,
		prepared,
	)
	if err != nil {
		return err
	}
	if !isVerifiedExecutionPayload {
		log.Debug("OnBlock", "elapsed", time.Since(start), "slot", block.Block.Slot)
	}

	var custodyRequirement uint64
	updateValidatorsCustody := false
	if f.peerDas != nil {
		if connectedValidators := f.localValidators.GetValidators(); len(connectedValidators) > 0 {
			// update the custody requirement whenever we see a new block
			custodyRequirement = state.GetValidatorsCustodyRequirement(lastProcessedState, connectedValidators)
			updateValidatorsCustody = true
		}
	}

	// Release lock (via defer) before writing DB indices for the applied envelope.
	unlocked = true
	f.mu.Unlock()
	if updateValidatorsCustody {
		f.peerDas.UpdateValidatorsCustody(custodyRequirement)
	}
	if isGloas && f.peerDas != nil && !f.syncedDataManager.Syncing() {
		f.peerDas.SyncColumnDataBeforeEnvelope(block, blockRoot)
	}

	var appliedEnvelope *cltypes.SignedExecutionPayloadEnvelope
	var appliedEnvelopeLocal, envelopeApplied bool
	if pendingEnvelopeFound {
		appliedEnvelope, appliedEnvelopeLocal, envelopeApplied = f.applyPendingEnvelope(ctx, common.Hash(blockRoot), checkDataAvaiability)
	}
	f.mu.Lock()
	blockData := &beaconevents.BlockData{
		Slot:                block.Block.Slot,
		Block:               blockRoot,
		ExecutionOptimistic: f.IsRootOptimistic(blockRoot),
	}
	if block.Version() >= clparams.GloasVersion {
		bid := block.Block.Body.SignedExecutionPayloadBid.Message
		builderIndex, blockHash := bid.BuilderIndex, bid.BlockHash
		blockData.BuilderIndex, blockData.BlockHash = &builderIndex, &blockHash
	}
	f.queueEmit(func() { f.emitters.State().SendBlock(blockData) })
	f.mu.Unlock()
	f.drainQueuedWork()

	// Write execution payload envelope indices outside f.mu to avoid deadlock
	// with postForkchoiceOperations (which holds MDBX tx then needs f.mu.RLock).
	if appliedEnvelope != nil {
		f.writePendingEnvelopeIndices(ctx, common.Hash(blockRoot), appliedEnvelope, appliedEnvelopeLocal, envelopeApplied)
	}

	return nil
}

// linkImportedDescendantsLocked links the imported pre-Gloas descendants of a block that entered the
// optimistic store after them. Descendants of a child that is in the store already are there too.
func (f *ForkChoiceStore) linkImportedDescendantsLocked(root common.Hash) {
	for _, child := range f.children(root) {
		header, ok := f.forkGraph.GetHeader(child)
		if ok && f.computeEpochAtSlot(header.Slot) < f.beaconCfg.GloasForkEpoch && f.optimisticStore.AddImportedBlock(child, root) {
			f.linkImportedDescendantsLocked(child)
		}
	}
}

// custodyColumnRead is a Fulu custody column availability read taken before f.mu, with the advertised custody group
// count that defined the custody set at the time of the read.
type custodyColumnRead struct {
	available bool
	cgc       uint64
	err       error
}

// readCustodyColumns reads Fulu custody column availability. Callers must not hold f.mu: the read stats column files on
// disk. Its skip conditions must match the Fulu branch of checkPreGloasBlockDataAvailability, which treats a skipped
// read as unavailable.
func (f *ForkChoiceStore) readCustodyColumns(block *cltypes.SignedBeaconBlock) custodyColumnRead {
	if f.peerDas == nil || block == nil || block.Block == nil || block.Block.Body == nil || block.Version() < clparams.FuluVersion ||
		block.Version() >= clparams.GloasVersion || block.Block.Body.BlobKzgCommitments == nil || block.Block.Body.BlobKzgCommitments.Len() == 0 {
		return custodyColumnRead{}
	}
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return custodyColumnRead{err: invalidBlockError(err)}
	}
	cgc := f.peerDas.StateReader().GetAdvertisedCgc()
	available, err := f.peerDas.IsDataAvailable(block.Block.Slot, blockRoot)
	return custodyColumnRead{available: available, cgc: cgc, err: err}
}

// checkPreGloasBlockDataAvailability checks that a pre-Gloas block's blob data is available before the block enters
// fork choice.
func (f *ForkChoiceStore) checkPreGloasBlockDataAvailability(ctx context.Context, block *cltypes.SignedBeaconBlock, blockRoot common.Hash, versionedHashes []common.Hash, columns custodyColumnRead) error {
	// Before Fulu, blobs in the EL's pool are enough. From Fulu the node must hold its custody columns: peers that see
	// it treat the block as known ask it for them, and score it down for a partial answer.
	elHasBlobs := false
	if block.Version() < clparams.FuluVersion && f.engine != nil && f.peerDas != nil && block.Block.Body.BlobKzgCommitments.Len() > 0 && !f.peerDas.IsArchivedMode() {
		blobsWithProof, proofs, err := f.engine.GetBlobs(ctx, versionedHashes, block.Version())
		if err != nil {
			log.Warn("OnBlock: GetBlobs failed", "blockRoot", common.Hash(blockRoot), "err", err)
		}
		elHasBlobs = err == nil && len(blobsWithProof) == len(versionedHashes) && len(proofs) == len(versionedHashes)
		log.Trace("OnBlock: EL blob data availability", "blockRoot", common.Hash(blockRoot), "elHasBlobs", elHasBlobs)
	}

	// Check if blob data is available (skip if blobs are in txpool)
	if block.Block.Body.BlobKzgCommitments.Len() > 0 && !elHasBlobs {
		if block.Version() >= clparams.FuluVersion && f.peerDas != nil {
			if columns.err != nil {
				return columns.err
			}
			// A custody raise while waiting for f.mu adds columns that the read did not check.
			if !columns.available || f.peerDas.StateReader().GetAdvertisedCgc() != columns.cgc {
				if !f.syncedDataManager.Syncing() {
					if err := f.peerDas.SyncColumnDataLater(block); err != nil {
						log.Warn("failed to schedule deferred column data sync", "slot", block.Block.Slot, "blockRoot", blockRoot, "err", err)
					}
				}
				return ErrEIP7594ColumnDataNotAvailable
			}
		} else if block.Version() >= clparams.DenebVersion {
			if err := f.isDataAvailable(ctx, block.Block.Slot, blockRoot, block.Block.Body.BlobKzgCommitments); err != nil {
				if errors.Is(err, ErrEIP4844DataNotAvailable) {
					return err
				}
				return fmt.Errorf("OnBlock: data is not available for block %x: %w", common.Hash(blockRoot), err)
			}
		}
	}
	return nil
}

func (f *ForkChoiceStore) ProcessPendingExecutionPayloadEnvelope(ctx context.Context, blockRoot common.Hash, checkDataAvailability bool) {
	if !f.HasPendingExecutionPayloadEnvelope(blockRoot) {
		return
	}
	appliedEnvelope, local, envelopeApplied := f.applyPendingEnvelope(ctx, blockRoot, checkDataAvailability)
	if appliedEnvelope != nil {
		f.writePendingEnvelopeIndices(ctx, blockRoot, appliedEnvelope, local, envelopeApplied)
	}
}

func (f *ForkChoiceStore) writePendingEnvelopeIndices(ctx context.Context, blockRoot common.Hash, pending *cltypes.SignedExecutionPayloadEnvelope, local, envelopeApplied bool) {
	token, tracked, err := f.claimEnvelopeIndexRepair(blockRoot, pending, envelopeApplied)
	if err != nil {
		log.Warn("OnBlock: failed to prepare execution payload index repair", "blockRoot", blockRoot, "local", local, "err", err)
		return
	}
	indexEnvelope, notify, err := f.ensureClaimedEnvelopeIndexRepair(ctx, blockRoot, token, tracked, pending, envelopeApplied)
	if err == nil {
		if tracked {
			f.envelopeIndexRepairs.complete(token)
		}
		if notify {
			f.emitExecutionPayloadIntegrationEvents(blockRoot, indexEnvelope)
		}
		return
	}
	if !tracked {
		if local {
			f.pendingLocalSelfBuildEnvelopes.Add(blockRoot, indexEnvelope)
		} else {
			f.pendingEnvelopes.Add(blockRoot, indexEnvelope)
		}
	}
	log.Warn("OnBlock: failed to write execution payload indices for pending envelope", "blockRoot", blockRoot, "local", local, "err", err)
}

func (f *ForkChoiceStore) RetryPendingExecutionPayloadEnvelopes(ctx context.Context, limit int) {
	if limit <= 0 || f.pendingLocalSelfBuildEnvelopes == nil || f.pendingEnvelopes == nil {
		return
	}
	localRoots := f.pendingLocalSelfBuildEnvelopes.Keys()
	gossipRoots := f.pendingEnvelopes.Keys()
	seen := make(map[common.Hash]struct{}, len(localRoots)+len(gossipRoots))
	for i := 0; limit > 0 && (i < len(localRoots) || i < len(gossipRoots)); i++ {
		for _, roots := range [][]common.Hash{localRoots, gossipRoots} {
			if i >= len(roots) {
				continue
			}
			root := roots[i]
			if _, ok := seen[root]; ok {
				continue
			}
			seen[root] = struct{}{}
			f.ProcessPendingExecutionPayloadEnvelope(ctx, root, true)
			if f.pendingLocalSelfBuildEnvelopes.Contains(root) {
				f.pendingLocalSelfBuildEnvelopes.Get(root)
			}
			if f.pendingEnvelopes.Contains(root) {
				f.pendingEnvelopes.Get(root)
			}
			limit--
			if limit == 0 || ctx.Err() != nil {
				return
			}
		}
	}
}

const (
	// Bounds how often a polling caller re-reads column storage for one envelope still missing data.
	missingEnvelopeDataProbeInterval = 250 * time.Millisecond
	// Bounds how often a polling caller repeats a failed attempt (BLS, EL call, warning) for one envelope.
	dataAvailableEnvelopeRetryInterval = time.Second
)

// RetryDataAvailablePendingExecutionPayloadEnvelopes applies queued gossip envelopes for blocks at or after minSlot
// whose column data is available or that commit to no blobs. Otherwise an envelope that arrived before its columns
// waits for the next chain tip sync, and the next proposer builds on the empty parent. Column storage probes and
// application attempts are rate-limited per envelope, so this is cheap to poll.
func (f *ForkChoiceStore) RetryDataAvailablePendingExecutionPayloadEnvelopes(ctx context.Context, minSlot uint64) {
	// The next chain-tip sync can be after the vote. Use the existing in-slot poll.
	f.initPendingEnvelopeArrival()
	f.retryPendingEnvelopeReads(ctx, f.pendingEnvelopeReads.Keys(), 4)
	f.retryPendingEnvelopesFrom(ctx, minSlot, false)
}

// RetryPendingExecutionPayloadEnvelopesOnColumnsStored retries the queued envelopes at or after minSlot after a
// column store, without waiting out the probe interval.
func (f *ForkChoiceStore) RetryPendingExecutionPayloadEnvelopesOnColumnsStored(ctx context.Context, minSlot uint64) {
	f.retryPendingEnvelopesFrom(ctx, minSlot, true)
}

func (f *ForkChoiceStore) retryPendingEnvelopesFrom(ctx context.Context, minSlot uint64, ignoreProbe bool) {
	for _, root := range f.pendingEnvelopes.Keys() {
		if ctx.Err() != nil {
			return
		}
		if block, ok := f.blockFrom(root, minSlot); ok {
			f.retryPendingEnvelopeWhenDue(ctx, root, block, ignoreProbe)
		}
	}
}

func (f *ForkChoiceStore) blockFrom(root common.Hash, minSlot uint64) (*cltypes.SignedBeaconBlock, bool) {
	block, ok := f.forkGraph.GetBlock(root)
	if !ok || block == nil || block.Block == nil || block.Block.Slot < minSlot {
		return nil, false
	}
	return block, true
}

func (f *ForkChoiceStore) PendingEnvelopeRetryWake() <-chan struct{} {
	return f.emitters.PendingEnvelopeRetryWake()
}

func (f *ForkChoiceStore) WakePendingEnvelopeRetry() {
	f.emitters.WakePendingEnvelopeRetry()
}

// HasAttemptablePendingEnvelope reports whether a retry from minSlot could attempt a queued envelope now. It books
// and applies nothing.
func (f *ForkChoiceStore) HasAttemptablePendingEnvelope(minSlot uint64) bool {
	for _, root := range f.pendingEnvelopes.Keys() {
		if block, ok := f.blockFrom(root, minSlot); ok && !f.pendingEnvelopeAttemptBooked(root) && f.envelopeColumnsAvailable(root, block) {
			return true
		}
	}
	return false
}

func (f *ForkChoiceStore) pendingEnvelopeAttemptBooked(root common.Hash) bool {
	f.dataAvailableEnvelopeRetryMu.Lock()
	defer f.dataAvailableEnvelopeRetryMu.Unlock()
	booking, ok := f.dataAvailableEnvelopeRetryAt.Peek(root)
	return ok && booking.attempt && time.Now().Before(booking.at)
}

func (f *ForkChoiceStore) envelopeColumnsAvailable(root common.Hash, block *cltypes.SignedBeaconBlock) bool {
	if commitments := block.GetBlobKzgCommitments(); commitments == nil || commitments.Len() == 0 {
		return true
	}
	if f.peerDas == nil {
		return false
	}
	available, err := f.peerDas.IsDataAvailable(block.Block.Slot, root)
	return err == nil && available
}

// retryPendingEnvelopeWhenDue applies the envelope queued for root when its pacing allows and its
// columns are available, and returns when the next attempt is due.
func (f *ForkChoiceStore) retryPendingEnvelopeWhenDue(ctx context.Context, root common.Hash, block *cltypes.SignedBeaconBlock, ignoreProbe bool) time.Time {
	now := time.Now()
	booked, due := f.bookPendingEnvelopeRetry(root, now, now.Add(missingEnvelopeDataProbeInterval), ignoreProbe)
	if !due {
		return booked.at
	}
	if !f.envelopeColumnsAvailable(root, block) {
		return booked.at
	}
	attempt := &pendingEnvelopeRetryBooking{at: now.Add(dataAvailableEnvelopeRetryInterval), attempt: true}
	if !f.rebookPendingEnvelopeRetry(root, booked, attempt) {
		return booked.at
	}
	f.ProcessPendingExecutionPayloadEnvelope(ctx, root, true)
	if ctx.Err() != nil {
		// The caller's context ended the attempt before a verdict, so it does not hold the interval.
		f.rebookPendingEnvelopeRetry(root, attempt, nil)
		return time.Now()
	}
	return attempt.at
}

// bookPendingEnvelopeRetry books the next retry of root at next unless one is booked for later than now,
// and reports whether this caller booked it.
func (f *ForkChoiceStore) bookPendingEnvelopeRetry(root common.Hash, now, next time.Time, ignoreProbe bool) (*pendingEnvelopeRetryBooking, bool) {
	f.dataAvailableEnvelopeRetryMu.Lock()
	defer f.dataAvailableEnvelopeRetryMu.Unlock()
	if booking, ok := f.dataAvailableEnvelopeRetryAt.Get(root); ok && now.Before(booking.at) && (booking.attempt || !ignoreProbe) {
		return booking, false
	}
	booking := &pendingEnvelopeRetryBooking{at: next}
	f.dataAvailableEnvelopeRetryAt.Add(root, booking)
	return booking, true
}

// rebookPendingEnvelopeRetry moves the booking of root from booked to next, or drops it when next is nil, and
// reports whether the caller may go on. A booking that another caller made since stops the caller when it is an
// attempt or when the caller drops; otherwise the caller takes it over.
func (f *ForkChoiceStore) rebookPendingEnvelopeRetry(root common.Hash, booked, next *pendingEnvelopeRetryBooking) bool {
	f.dataAvailableEnvelopeRetryMu.Lock()
	defer f.dataAvailableEnvelopeRetryMu.Unlock()
	if current, ok := f.dataAvailableEnvelopeRetryAt.Peek(root); ok && current != booked && (current.attempt || next == nil) {
		return false
	}
	if next == nil {
		f.dataAvailableEnvelopeRetryAt.Remove(root)
	} else {
		f.dataAvailableEnvelopeRetryAt.Add(root, next)
	}
	return true
}

func (f *ForkChoiceStore) HasPendingExecutionPayloadEnvelope(blockRoot common.Hash) bool {
	if f.IsEnvelopeRejected(blockRoot) {
		return false
	}
	return f.pendingEnvelopes != nil && f.pendingEnvelopes.Contains(blockRoot) ||
		f.pendingLocalSelfBuildEnvelopes != nil && f.pendingLocalSelfBuildEnvelopes.Contains(blockRoot)
}

// RetryPendingExecutionPayloadEnvelope applies the envelope queued for blockRoot when its data
// columns are available, paced per root together with the background retry, and returns when the
// next attempt is due, or zero when nothing is queued for blockRoot. The availability check runs
// here, outside the store lock.
func (f *ForkChoiceStore) RetryPendingExecutionPayloadEnvelope(ctx context.Context, blockRoot common.Hash) time.Time {
	if !f.HasPendingExecutionPayloadEnvelope(blockRoot) {
		return time.Time{}
	}
	block, ok := f.blockFrom(blockRoot, 0)
	if !ok {
		return time.Time{}
	}
	return f.retryPendingEnvelopeWhenDue(ctx, blockRoot, block, false)
}

func (f *ForkChoiceStore) recordPendingEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope) {
	if receivedAt := f.pendingEnvelopeReceivedAt(signed, time.Time{}); !receivedAt.IsZero() {
		f.RecordKnownEnvelopeArrival(signed, receivedAt)
	}
}

func (f *ForkChoiceStore) RetryPendingExecutionPayloadEnvelopeIndices(ctx context.Context, limit int) {
	f.initPendingEnvelopeArrival()
	reads := f.pendingEnvelopeReads.Keys()
	readForRepair := func(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		// The index path already reconciles this copy. Try each root at most once per cycle.
		if i := slices.Index(reads, root); i >= 0 {
			reads = slices.Delete(reads, i, i+1)
		}
		return f.forkGraph.ReadEnvelopeFromDisk(root)
	}

	// Reserve room for an independent receipt even if every index repair fails.
	reserve := 0
	if len(reads) > 0 && limit > 1 {
		reserve = 1
	}
	repairs := f.envelopeIndexRepairs.repairs()
	for i := range repairs {
		repair := repairs[i]
		if limit <= reserve || ctx.Err() != nil {
			break
		}
		var persisted *cltypes.SignedExecutionPayloadEnvelope
		var readErr error
		if !repair.valuesKnown {
			persisted, readErr = readForRepair(repair.root)
			if readErr != nil || persisted == nil || persisted.Message == nil || persisted.Message.Payload == nil {
				if readErr == nil {
					readErr = errors.New("persisted execution payload envelope is incomplete")
				}
				if f.forkGraph.HasEnvelope(repair.root) {
					f.envelopeIndexRepairs.retryFailed(repair)
				} else {
					f.envelopeIndexRepairs.complete(repair)
				}
				log.Warn("Failed to load execution payload envelope index repair values", "blockRoot", repair.root, "err", readErr)
				limit--
				continue
			}
			repair = f.captureEnvelopeIndexRepairValues(repair, persisted)
			if repair.generation == 0 {
				limit--
				continue
			}
			f.pendingEnvelopeReads.Remove(repair.root)
			f.recordPendingEnvelopeArrival(persisted)
		}
		_, indexed, err := f.ensureKnownExecutionPayloadEnvelopeIndices(ctx, repair.root, envelopeForIndexRepair(repair), true)
		if indexed {
			repair = f.envelopeIndexRepairs.markNotify(repair)
		}
		if err != nil {
			f.envelopeIndexRepairs.retryFailed(repair)
			log.Warn("Failed to repair execution payload envelope indices", "blockRoot", repair.root, "err", err)
		} else {
			if repair.notify && persisted == nil {
				persisted, readErr = readForRepair(repair.root)
				if readErr != nil || persisted == nil || persisted.Message == nil || persisted.Message.Payload == nil {
					if f.forkGraph.HasEnvelope(repair.root) {
						f.envelopeIndexRepairs.retryFailed(repair)
					} else {
						f.envelopeIndexRepairs.complete(repair)
					}
					limit--
					continue
				}
				f.pendingEnvelopeReads.Remove(repair.root)
				f.recordPendingEnvelopeArrival(persisted)
			}
			f.envelopeIndexRepairs.complete(repair)
			if repair.notify {
				f.emitExecutionPayloadIntegrationEvents(repair.root, persisted)
			}
		}
		limit--
	}

	f.retryPendingEnvelopeReads(ctx, reads, limit)
}

func (f *ForkChoiceStore) retryPendingEnvelopeReads(ctx context.Context, reads []common.Hash, limit int) {
	for _, root := range reads {
		if limit <= 0 || ctx.Err() != nil {
			return
		}
		if !f.pendingEnvelopeReads.Remove(root) {
			continue
		}
		limit--
		if stored := f.readEnvelopeForReceipt(root); stored != nil {
			f.recordPendingEnvelopeArrival(stored)
		}
	}
}

// settlePendingEnvelopeError keeps a parked envelope for a later retry, or drops it when the
// error says the copy is stale.
func (f *ForkChoiceStore) settlePendingEnvelopeError(blockRoot common.Hash, pending *cltypes.SignedExecutionPayloadEnvelope, local bool, err error) {
	if f.retryPendingEnvelopeError(err, pending) {
		return
	}
	if local {
		if current, ok := f.pendingLocalSelfBuildEnvelopes.Peek(blockRoot); ok && current == pending {
			f.pendingLocalSelfBuildEnvelopes.Remove(blockRoot)
		}
		return
	}
	f.dropInvalidGossipEnvelope(blockRoot, pending, err)
	f.forgetPendingEnvelopeArrival(pending)
	f.mu.Lock()
	defer f.mu.Unlock()
	if current, ok := f.pendingEnvelopes.Peek(blockRoot); ok && current == pending {
		f.pendingEnvelopes.Remove(blockRoot)
	}
}

// enterPendingEnvelopeApply admits one apply of a parked envelope per root at a time, so no two of
// them reach NewPayload for one parked copy. A later caller waits for the holder and then runs
// itself, because the holder may have stopped without a verdict.
func (f *ForkChoiceStore) enterPendingEnvelopeApply(ctx context.Context, blockRoot common.Hash) bool {
	done := make(chan struct{})
	for {
		if ctx.Err() != nil {
			return false
		}
		inFlight, busy := f.pendingEnvelopeApplyGate.LoadOrStore(blockRoot, done)
		if !busy {
			return true
		}
		select {
		case <-inFlight.(chan struct{}):
		case <-ctx.Done():
			return false
		}
	}
}

func (f *ForkChoiceStore) leavePendingEnvelopeApply(blockRoot common.Hash) {
	if done, ok := f.pendingEnvelopeApplyGate.LoadAndDelete(blockRoot); ok {
		close(done.(chan struct{}))
	}
}

// parkedEnvelope returns the copy parked for blockRoot and its origin, the self-built queue first,
// so the apply keeps the BLS policy of that origin.
func (f *ForkChoiceStore) parkedEnvelope(blockRoot common.Hash) (pending *cltypes.SignedExecutionPayloadEnvelope, local, ok bool) {
	if f.pendingLocalSelfBuildEnvelopes != nil {
		if pending, ok := f.pendingLocalSelfBuildEnvelopes.Peek(blockRoot); ok {
			return pending, true, true
		}
	}
	if f.pendingEnvelopes != nil {
		if pending, ok := f.pendingEnvelopes.Peek(blockRoot); ok {
			return pending, false, true
		}
	}
	return nil, false, false
}

// applyPendingEnvelope applies the copy parked for blockRoot once admitted by the per-root gate,
// and returns that copy, with its origin, once it or another copy of the same message is stored.
func (f *ForkChoiceStore) applyPendingEnvelope(ctx context.Context, blockRoot common.Hash, checkDataAvailability bool) (*cltypes.SignedExecutionPayloadEnvelope, bool, bool) {
	if !f.enterPendingEnvelopeApply(ctx, blockRoot) {
		if pending, local, ok := f.parkedEnvelope(blockRoot); ctx.Err() != nil && ok && pending != nil {
			log.Debug("OnBlock: pending envelope apply not admitted before the context ended", "blockRoot", blockRoot, "local", local, "err", ctx.Err())
			f.settlePendingEnvelopeError(blockRoot, pending, local, fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, ctx.Err()))
		}
		return nil, false, false
	}
	defer f.leavePendingEnvelopeApply(blockRoot)
	// Pick the copy only now: an earlier holder of the gate may have settled one or parked another.
	pending, local, ok := f.parkedEnvelope(blockRoot)
	if !ok {
		return nil, false, false
	}
	if pending == nil {
		if !f.forkGraph.HasEnvelope(blockRoot) {
			if local {
				if current, ok := f.pendingLocalSelfBuildEnvelopes.Peek(blockRoot); ok && current == nil {
					f.pendingLocalSelfBuildEnvelopes.Remove(blockRoot)
				}
			} else if current, ok := f.pendingEnvelopes.Peek(blockRoot); ok && current == nil {
				f.pendingEnvelopes.Remove(blockRoot)
			}
			return nil, false, false
		}
		persisted, err := f.forkGraph.ReadEnvelopeFromDisk(blockRoot)
		if err != nil || persisted == nil || persisted.Message == nil {
			return nil, false, false
		}
		if local {
			if current, ok := f.pendingLocalSelfBuildEnvelopes.Peek(blockRoot); ok && current == nil {
				f.pendingLocalSelfBuildEnvelopes.Remove(blockRoot)
			}
		} else if current, ok := f.pendingEnvelopes.Peek(blockRoot); ok && current == nil {
			f.pendingEnvelopes.Remove(blockRoot)
		}
		return persisted, local, false
	}
	var applied bool
	var err error
	if local {
		applied, err = f.applyLocalSelfBuildEnvelope(ctx, pending, retryQueuedEnvelope)
	} else {
		commitmentsValidated := false
		if pending.Message != nil && !f.forkGraph.HasEnvelope(blockRoot) {
			commitmentsValidated, err = f.validatePendingEnvelopeCommitments(pending, true)
			if err != nil {
				err = fmt.Errorf("%w: OnBlock: invalid execution payload envelope commitments: %w", ErrInvalidExecutionPayloadEnvelope, err)
			}
		}
		if err == nil {
			receivedAt := f.pendingEnvelopeReceivedAt(pending, time.Now())
			applied, err = f.applyEnvelope(ctx, pending, checkDataAvailability, true, commitmentsValidated, retryQueuedEnvelope, receivedAt)
		}
	}
	if err != nil {
		logFn := log.Warn
		if errors.Is(err, ErrPayloadValidationInterrupted) {
			logFn = log.Debug // a retry budget ran out, not an apply failure
		}
		logFn("OnBlock: failed to process pending envelope", "blockRoot", blockRoot, "local", local, "err", err)
		f.settlePendingEnvelopeError(blockRoot, pending, local, err)
		return nil, false, false
	}
	completedByAnother := !applied && f.forkGraph.HasEnvelope(blockRoot)
	if !applied && !completedByAnother {
		return nil, false, false
	}
	completedSameEnvelope, sameSignature := applied, applied
	if completedByAnother {
		persisted, err := f.forkGraph.ReadEnvelopeFromDisk(blockRoot)
		if err != nil {
			return nil, false, false
		}
		// Matching the message completes the retry. Only the exact signed copy earns arrival credit.
		completedSameEnvelope = persisted != nil && persisted.Message.Equal(pending.Message)
		sameSignature = completedSameEnvelope && persisted.Signature == pending.Signature
	}
	if local {
		if current, ok := f.pendingLocalSelfBuildEnvelopes.Peek(blockRoot); ok && current == pending {
			f.pendingLocalSelfBuildEnvelopes.Remove(blockRoot)
		}
	} else if current, ok := f.pendingEnvelopes.Peek(blockRoot); ok && current == pending {
		f.pendingEnvelopes.Remove(blockRoot)
	}
	if !completedSameEnvelope {
		return nil, false, false
	}
	if !local {
		// An identical copy may have lowered the receipt time while NewPayload ran.
		if !sameSignature {
			f.forgetPendingEnvelopeArrival(pending)
		} else {
			f.recordPendingEnvelopeArrival(pending)
		}
	}
	return pending, local, applied
}

func (f *ForkChoiceStore) retryPendingEnvelopeError(err error, pending *cltypes.SignedExecutionPayloadEnvelope) bool {
	if errors.Is(err, ErrInvalidExecutionPayloadEnvelope) {
		return false
	}
	if pending == nil {
		return true
	}
	if pending.Message == nil || pending.Message.Payload == nil {
		return false
	}
	ageBounded := errors.Is(err, errPendingEnvelopeAgeBounded) || errors.Is(err, ErrPayloadValidationInterrupted) || errors.Is(err, ErrIgnore) || errors.Is(err, ErrEIP7594ColumnDataNotAvailable)
	if !ageBounded {
		return true
	}
	checkpoint := f.finalizedCheckpoint.Load()
	if checkpoint == nil || f.beaconCfg == nil {
		return true
	}
	payloadSlot := pending.Message.Payload.SlotNumber
	if f.ethClock != nil {
		currentSlot := f.ethClock.GetCurrentSlot()
		if payloadSlot > currentSlot {
			if payloadSlot-currentSlot > 1 || !f.ethClock.IsSlotCurrentSlotWithMaximumClockDisparity(payloadSlot) {
				return false
			}
		}
	}
	finalizedSlot := f.computeStartSlotAtEpoch(checkpoint.(solid.Checkpoint).Epoch)
	return payloadSlot >= finalizedSlot
}

func (f *ForkChoiceStore) addChainSegmentAndQueueLightClientEvents(block *cltypes.SignedBeaconBlock, fullValidation bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	return f.insertAndQueueLightClientEvents(func() (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
		return f.forkGraph.AddChainSegment(block, fullValidation)
	})
}

func (f *ForkChoiceStore) insertAndQueueLightClientEvents(insert func() (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error)) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	lcUpdateBefore := f.forkGraph.NewestLightClientUpdate()
	lastProcessedState, status, err := insert()
	if err != nil {
		return nil, status, err
	}
	f.queueLightClientEvents(lcUpdateBefore)
	return lastProcessedState, status, nil
}

// queueLightClientEvents emits the light client events for an update stored by
// a chain segment insertion. The fork graph runs under f.mu and must not send events
// itself, so OnBlock detects a freshly stored update and queues the sends.
func (f *ForkChoiceStore) queueLightClientEvents(before *cltypes.LightClientUpdate) {
	lcUpdate := f.forkGraph.NewestLightClientUpdate()
	if lcUpdate == nil || lcUpdate == before {
		return
	}
	version := lcUpdate.AttestedHeader.Version().String()
	sendFinality := f.forkGraph.NewestLightClientFinalityUpdate() == lcUpdate
	f.queueEmit(func() {
		if sendFinality {
			f.emitters.State().SendLightClientFinalityUpdate(&beaconevents.LightClientFinalityUpdateData{
				Version: version,
				Data: cltypes.LightClientFinalityUpdate{
					AttestedHeader:  lcUpdate.AttestedHeader,
					FinalizedHeader: lcUpdate.FinalizedHeader,
					FinalityBranch:  lcUpdate.FinalityBranch,
					SyncAggregate:   lcUpdate.SyncAggregate,
					SignatureSlot:   lcUpdate.SignatureSlot,
				},
			})
		}
		f.emitters.State().SendLightClientOptimisticUpdate(&beaconevents.LightClientOptimisticUpdateData{
			Version: version,
			Data: cltypes.LightClientOptimisticUpdate{
				AttestedHeader: lcUpdate.AttestedHeader,
				SyncAggregate:  lcUpdate.SyncAggregate,
				SignatureSlot:  lcUpdate.SignatureSlot,
			},
		})
	})
}

func (f *ForkChoiceStore) isDataAvailable(ctx context.Context, slot uint64, blockRoot common.Hash, blobKzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) error {
	if f.blobStorage == nil {
		return nil
	}

	commitmentsLeftToCheck := map[common.Bytes48]struct{}{}
	blobKzgCommitments.Range(func(index int, value *cltypes.KZGCommitment, length int) bool {
		commitmentsLeftToCheck[common.Bytes48(*value)] = struct{}{}
		return true
	})
	// Blobs are preverified so we skip verification, we just need to check if commitments checks out.
	sidecars, foundOnDisk, err := f.blobStorage.ReadBlobSidecars(ctx, slot, blockRoot)
	if err != nil {
		return fmt.Errorf("cannot check data availability. failed to read blob sidecars: %w", err)
	}
	if !foundOnDisk {
		sidecars = f.hotSidecars[blockRoot] // take it from memory
	}

	if blobKzgCommitments.Len() != len(sidecars) {
		return ErrEIP4844DataNotAvailable // This should then schedule the block for reprocessing
	}
	for _, sidecar := range sidecars {
		delete(commitmentsLeftToCheck, sidecar.KzgCommitment)
	}
	if len(commitmentsLeftToCheck) > 0 {
		return ErrEIP4844DataNotAvailable // This should then schedule the block for reprocessing
	}
	if !foundOnDisk {
		// If we didn't find the sidecars on disk, we should write them to disk now
		slices.SortFunc(sidecars, func(a, b *cltypes.BlobSidecar) int {
			return cmp.Compare(a.Index, b.Index)
		})
		if err := f.blobStorage.WriteBlobSidecars(ctx, blockRoot, sidecars); err != nil {
			return fmt.Errorf("failed to write blob sidecars: %w", err)
		}
	}
	return nil
}
