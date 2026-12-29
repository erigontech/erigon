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
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/blockmetrics"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/metrics"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

type forkchoiceOutcome struct {
	result ForkChoiceResult
	err    error
}

type headerRejection struct {
	failedHash      common.Hash
	parentHash      common.Hash
	latestValidHash common.Hash
	reason          string
}

func (e *ExecModule) replyForMissingHeader(tx kv.Tx, blockHash common.Hash, outcomeCh chan forkchoiceOutcome) error {
	if rejection, ok := e.rejectedHeaders.Get(blockHash); ok {
		result := ForkChoiceResult{
			Status:          ExecutionStatusBadBlock,
			ValidationError: rejection.reason,
			LatestValidHash: rejection.latestValidHash,
			RejectedHeaders: &RejectedHeaders{Hashes: []common.Hash{rejection.failedHash}, ParentHash: rejection.parentHash},
		}
		sendForkchoiceResultWithoutWaiting(outcomeCh, result, false)
		return nil
	}
	// A head we never rejected and do not hold still needs the engine-API
	// shape: a raw error reaches the caller without a LatestValidHash, so it
	// has nothing to walk back to and no reorg follows.
	currentHead := rawdb.ReadHeadHeaderHash(tx)
	e.logger.Info("[execmodule] forkchoice head not in our chain", "requested", blockHash, "latestValidHash", currentHead)
	sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
		Status:          ExecutionStatusBadBlock,
		LatestValidHash: currentHead,
		ValidationError: fmt.Sprintf("forkchoice: block %x not found or was marked invalid", blockHash),
	}, false)
	return nil
}

func (e *ExecModule) rememberRejectedBranch(result *ForkChoiceResult) {
	// A caller may time out before seeing the rejection. For retries after cleanup,
	// each cache entry on this branch records the hashes of the failed header and its parent.
	hashes := result.RejectedHeaders.Hashes
	cached := headerRejection{
		failedHash:      hashes[len(hashes)-1],
		parentHash:      result.RejectedHeaders.ParentHash,
		latestValidHash: result.LatestValidHash,
		reason:          result.ValidationError,
	}
	// Keep the hashes closest to the requested head and insert the head last so it is the most recent entry.
	recent := hashes[:min(len(hashes), BadHeaderCacheSize)]
	for _, hash := range slices.Backward(recent) {
		e.rejectedHeaders.Add(hash, cached)
	}
}

func sendForkchoiceResultWithoutWaiting(ch chan forkchoiceOutcome, result ForkChoiceResult, alreadySent bool) {
	if alreadySent {
		return
	}
	select {
	case ch <- forkchoiceOutcome{result: result}:
	default:
	}
}

func sendForkchoiceErrorWithoutWaiting(logger log.Logger, ch chan forkchoiceOutcome, err error, alreadySent bool) error {
	if alreadySent {
		logger.Warn("forkchoice: error received after result was sent", "error", err)
		return fmt.Errorf("duplicate fcu error: %w", err)
	}
	select {
	case ch <- forkchoiceOutcome{err: err}:
	default:
	}
	return err
}

// forkchoiceRefusal says why a forkchoice state cannot be adopted. The engine
// API requires refusing a state whose finalized or safe block is not on the
// head's chain, and the caller retries the same state every slot — so when a
// refusal repeats, this is the only thing separating a reorg that will settle
// from a node that can no longer move.
type forkchoiceRefusal struct {
	ref       string
	canonical bool
	headNum   *uint64
	refNum    *uint64
}

func (r *forkchoiceRefusal) String() string {
	head := "unknown"
	if r.headNum != nil {
		head = fmt.Sprint(*r.headNum)
	}
	switch {
	case r.refNum == nil:
		return fmt.Sprintf("%s block is not in our chain (head %s)", r.ref, head)
	case !r.canonical:
		return fmt.Sprintf("%s block %d is not on the head's chain (head %s)", r.ref, *r.refNum, head)
	default:
		return fmt.Sprintf("head %s is not above %s block %d", head, r.ref, *r.refNum)
	}
}

// checkForkchoiceRef reports why head cannot be adopted against this reference
// block, or nil when it can.
func checkForkchoiceRef(ref string, headNumber, refNumber *uint64, canonical bool) *forkchoiceRefusal {
	if canonical && headNumber != nil && refNumber != nil && *headNumber > *refNumber {
		return nil
	}
	return &forkchoiceRefusal{ref: ref, canonical: canonical, headNum: headNumber, refNum: refNumber}
}

// refuseForkchoice builds an InvalidForkchoice result that carries its reason,
// and records it. Every caller of this path retries the same state every slot,
// so a refusal that says nothing cannot be told apart from a node that will
// never move again.
func (e *ExecModule) refuseForkchoice(why string, kvs ...any) *ForkChoiceResult {
	if e.logger != nil {
		e.logger.Warn("[forkchoice] refusing state", append([]any{"why", why}, kvs...)...)
	}
	return &ForkChoiceResult{
		LatestValidHash: common.Hash{},
		Status:          ExecutionStatusInvalidForkchoice,
		ValidationError: why,
	}
}

// verifyForkchoiceHashes reports why the finalized and safe hash of the
// forkchoice state cannot be adopted, or nil when they can.
func (e *ExecModule) verifyForkchoiceHashes(ctx context.Context, tx kv.Tx, blockHash, finalizedHash, safeHash common.Hash) (*forkchoiceRefusal, error) {
	// Client software MUST return -38002: Invalid forkchoice state error if the payload referenced by
	// forkchoiceState.headBlockHash is VALID and a payload referenced by either forkchoiceState.finalizedBlockHash or
	// forkchoiceState.safeBlockHash does not belong to the chain defined by forkchoiceState.headBlockHash
	headNumber, err := e.blockReader.HeaderNumber(ctx, tx, blockHash)
	if err != nil {
		return nil, err
	}
	finalizedNumber, err := e.blockReader.HeaderNumber(ctx, tx, finalizedHash)
	if err != nil {
		return nil, err
	}
	safeNumber, err := e.blockReader.HeaderNumber(ctx, tx, safeHash)
	if err != nil {
		return nil, err
	}

	if finalizedHash != (common.Hash{}) && finalizedHash != blockHash {
		canonical, err := e.isCanonicalHash(ctx, tx, finalizedHash)
		if err != nil {
			return nil, err
		}
		if why := checkForkchoiceRef("finalized", headNumber, finalizedNumber, canonical); why != nil {
			return why, nil
		}
	}
	if safeHash != (common.Hash{}) && safeHash != blockHash {
		canonical, err := e.isCanonicalHash(ctx, tx, safeHash)
		if err != nil {
			return nil, err
		}
		if why := checkForkchoiceRef("safe", headNumber, safeNumber, canonical); why != nil {
			return why, nil
		}
	}
	return nil, nil
}

// onHeadChain reports whether each non-zero hash may be on the fork choice head's chain. newCanonicals holds that
// chain from the head down to the lowest block walked, so a block at or above that height must be one of them.
// Below it, the chain is canonical when the walk reached the canonical chain (forkPointKnown). When it stopped at a
// missing side block, the chain below is unknown and any block there, or an unknown one, may be an ancestor.
// Canonical is checked by number, like the walk, since old canonical blocks may have no total difficulty.
func (e *ExecModule) onHeadChain(ctx context.Context, tx kv.Tx, newCanonicals []*canonicalEntry, forkPointKnown bool, hashes ...common.Hash) (bool, error) {
	lowest := newCanonicals[len(newCanonicals)-1].number
	for _, hash := range hashes {
		if hash == (common.Hash{}) || slices.ContainsFunc(newCanonicals, func(c *canonicalEntry) bool { return c.hash == hash }) {
			continue
		}
		number, err := e.blockReader.HeaderNumber(ctx, tx, hash)
		if err != nil {
			return false, err
		}
		if number != nil && *number >= lowest {
			return false, nil
		}
		if !forkPointKnown {
			continue
		}
		if number == nil {
			return false, nil
		}
		canonical, err := e.blockReader.IsCanonical(ctx, tx, hash, *number)
		if err != nil {
			return false, err
		}
		if !canonical {
			return false, nil
		}
	}
	return true, nil
}

// refuseReorg answers a reorg this node cannot apply: a too deep reorg when the requested safe and finalized
// blocks are on the new head's chain (see onHeadChain), and an invalid fork choice otherwise.
func (e *ExecModule) refuseReorg(ctx context.Context, tx kv.Tx, newCanonicals []*canonicalEntry, forkPointKnown bool, safeHash, finalizedHash common.Hash, reason string, logCtx ...any) (*ForkChoiceResult, *uint64, error) {
	onChain, err := e.onHeadChain(ctx, tx, newCanonicals, forkPointKnown, safeHash, finalizedHash)
	if err != nil {
		return nil, nil, err
	}
	if !onChain {
		return &ForkChoiceResult{
			LatestValidHash: common.Hash{},
			Status:          ExecutionStatusInvalidForkchoice,
		}, nil, nil
	}
	e.logger.Warn(reason, logCtx...)
	return &ForkChoiceResult{
		LatestValidHash: common.Hash{},
		Status:          ExecutionStatusReorgTooDeep,
	}, nil, nil
}

func (e *ExecModule) UpdateForkChoice(ctx context.Context, headHash, safeHash, finalizedHash common.Hash, reportRejected ...func(ForkChoiceResult)) (ForkChoiceResult, error) {
	if !e.semaphore.TryAcquire(1) {
		e.logger.Trace("ethereumExecutionModule.updateForkChoice: ExecutionStatus_Busy")
		return ForkChoiceResult{Status: ExecutionStatusBusy}, nil
	}
	outcomeCh := make(chan forkchoiceOutcome, 1)

	// Spawn the actual forkchoice work using the module's background context so
	// it is not cancelled when the caller's context times out. We return as soon
	// as the result lands on outcomeCh — for a merge-extending fork at tip the
	// result is sent before flush/commit, so the consensus client is not blocked
	// on the EL commit. The semaphore is released — by the forkchoice goroutine, or
	// by the background prune goroutine it hands off to — only after the FCU
	// cleanup has run, so any follow-up op (AssembleBlock, next FCU) that acquires
	// the semaphore observes fully-settled state.
	go func() {
		if err := e.updateForkChoice(e.backgroundCtx, headHash, safeHash, finalizedHash, outcomeCh, reportRejected...); err != nil {
			e.logger.Debug("updateforkchoice failed", "err", err)
		}
	}()

	select {
	case outcome := <-outcomeCh:
		return outcome.result, outcome.err
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			e.logger.Debug("treating forkChoiceUpdated as asynchronous as it is taking too long")
			return ForkChoiceResult{Status: ExecutionStatusBusy, UpdateInProgress: true}, nil
		}
		e.logger.Debug("forkChoiceUpdate cancelled")
		return ForkChoiceResult{}, ctx.Err()
	}
}

func writeForkChoiceHashes(tx kv.RwTx, blockHash, safeHash, finalizedHash common.Hash) error {
	if finalizedHash != (common.Hash{}) {
		rawdb.WriteForkchoiceFinalized(tx, finalizedHash)
	}
	if safeHash != (common.Hash{}) {
		rawdb.WriteForkchoiceSafe(tx, safeHash)
	}
	rawdb.WriteHeadBlockHash(tx, blockHash)
	rawdb.WriteForkchoiceHead(tx, blockHash)
	return rawdb.WriteHeadHeaderHash(tx, blockHash)
}

func forkChoiceHashesMatch(tx kv.Getter, blockHash, safeHash, finalizedHash common.Hash) bool {
	// Match writeForkChoiceHashes: zero safe/finalized hashes are not written.
	return rawdb.ReadHeadBlockHash(tx) == blockHash &&
		rawdb.ReadHeadHeaderHash(tx) == blockHash &&
		rawdb.ReadForkchoiceHead(tx) == blockHash &&
		(safeHash == (common.Hash{}) || rawdb.ReadForkchoiceSafe(tx) == safeHash) &&
		(finalizedHash == (common.Hash{}) || rawdb.ReadForkchoiceFinalized(tx) == finalizedHash)
}

func truncateCanonicalAfter(tx kv.RwTx, head uint64) error {
	from := head + 1
	if err := rawdb.TruncateCanonicalChain(tx, from); err != nil {
		return err
	}
	return rawdbv3.TxNums.Truncate(tx, from)
}

// currentFinalisedBlockNum returns zero when finality is unset,
// or nil when the stored finalized hash has no known block number.
func (e *ExecModule) currentFinalisedBlockNum(ctx context.Context, tx kv.Getter) (*uint64, error) {
	finalisedHash := rawdb.ReadForkchoiceFinalized(tx)
	if finalisedHash == (common.Hash{}) {
		return new(uint64), nil
	}
	return e.blockReader.HeaderNumber(ctx, tx, finalisedHash)
}

// shortCircuitForkchoice may close the overlay and roTx; the caller must return afterward.
func (e *ExecModule) shortCircuitForkchoice(
	ctx context.Context,
	tx, roTx kv.Tx,
	blockHash, safeHash, finalizedHash common.Hash,
	belowFinality bool,
	teardownOverlay func(),
) (ForkChoiceResult, error) {
	why, err := e.verifyForkchoiceHashes(ctx, tx, blockHash, finalizedHash, safeHash)
	if err != nil {
		return ForkChoiceResult{}, err
	}
	if why != nil {
		return *e.refuseForkchoice(why.String(),
			"head", blockHash, "safe", safeHash, "finalized", finalizedHash), nil
	}
	// Compare committed data so unchanged requests do not take the MDBX writer lock.
	if !belowFinality && !forkChoiceHashesMatch(roTx, blockHash, safeHash, finalizedHash) {
		// Close the overlay before its backing read view, then release the view
		// before committing so it cannot pin pages freed by the write.
		teardownOverlay()
		roTx.Rollback()
		// This path skips the execution commit; overlay-only writes would be lost.
		if err := e.db.Update(ctx, func(rwTx kv.RwTx) error {
			return writeForkChoiceHashes(rwTx, blockHash, safeHash, finalizedHash)
		}); err != nil {
			return ForkChoiceResult{}, err
		}
	}
	return ForkChoiceResult{
		LatestValidHash: blockHash,
		Status:          ExecutionStatusSuccess,
	}, nil
}

type canonicalEntry struct {
	hash   common.Hash
	number uint64
}

// The head marker can point past execution during catch-up. Finish records the
// last completed batch and follows the current fork when a reorg unwinds it.
func (e *ExecModule) finishedBlockHash(ctx context.Context, tx kv.Tx) (common.Hash, error) {
	finish, err := stages.GetStageProgress(tx, stages.Finish)
	if err != nil {
		return common.Hash{}, err
	}
	return e.canonicalHash(ctx, tx, finish)
}

// unwindIfNeeded updates the canonical chain, unwinding state if needed.
// finalisedBlockNum is the stored finalized height, not the one proposed by this request.
// A non-nil result ends forkchoice processing; otherwise the unwind point is non-nil when state was unwound.
// If reading execution progress fails after a header is rejected, unwindIfNeeded returns
// both the rejection and the read error so forkchoice can still report the rejected headers.
func (e *ExecModule) unwindIfNeeded(
	ctx context.Context,
	tx kv.TemporalRwTx,
	currentContext *execctx.SharedDomains,
	fcuHeader *types.Header,
	blockHash common.Hash,
	canonicalHash common.Hash,
	safeHash common.Hash,
	finalizedHash common.Hash,
	finalisedBlockNum uint64,
	isDomainAheadOfBlocks bool,
) (*ForkChoiceResult, *uint64, error) {
	if fcuHeader.Number.Sign() == 0 && canonicalHash != blockHash {
		checkpoint, err := e.finishedBlockHash(ctx, tx)
		if err != nil {
			return nil, nil, err
		}
		return &ForkChoiceResult{
			LatestValidHash: checkpoint,
			Status:          ExecutionStatusBadBlock,
			ValidationError: "forkchoice head is a non-genesis block at height 0",
		}, nil, nil
	}
	// Find the canonical reconnection point, and collect all hashes on the way.
	// Canonical is checked by number, see onHeadChain.
	newCanonicals := make([]*canonicalEntry, 0, 64)
	newCanonicals = append(newCanonicals, &canonicalEntry{
		hash:   fcuHeader.Hash(),
		number: fcuHeader.Number.Uint64(),
	})
	var currentParentNumber uint64
	if fcuHeader.Number.Sign() > 0 {
		currentParentHash := fcuHeader.ParentHash
		currentParentNumber = fcuHeader.Number.Uint64() - 1
		isCanonicalHash, err := e.blockReader.IsCanonical(ctx, tx, currentParentHash, currentParentNumber)
		if err != nil {
			return nil, nil, err
		}
		// Canonicality is judged through the block reader, which falls through
		// to the header segments, so a block retired while execution lagged
		// reads as canonical with no txNums entry behind it. Stopping there
		// leaves a hole the append cannot cross — it reads canonical hashes
		// from the db alone — so collect down to the txNums tip.
		txNumsTip, _, err := rawdbv3.TxNums.Last(tx)
		if err != nil {
			return nil, nil, err
		}
		for !isCanonicalHash || (txNumsTip > 0 && currentParentNumber > txNumsTip) {
			if currentParentNumber == 0 {
				// A non-canonical block at height 0 is another genesis, so the head is not on this chain.
				return &ForkChoiceResult{
					LatestValidHash: common.Hash{},
					Status:          ExecutionStatusInvalidForkchoice,
				}, nil, nil
			}
			newCanonicals = append(newCanonicals, &canonicalEntry{
				hash:   currentParentHash,
				number: currentParentNumber,
			})
			currentHeader, err := e.blockReader.Header(ctx, tx, currentParentHash, currentParentNumber)
			if err != nil {
				return nil, nil, err
			}
			if currentHeader == nil && currentParentNumber <= finalisedBlockNum {
				// A side block at or below the finalized height means this reorg unwinds the finalized block, so it
				// is refused whatever the missing blocks are: nothing to download (old side blocks may be retired).
				return e.refuseReorg(ctx, tx, newCanonicals, false, safeHash, finalizedHash,
					"reorg below finalized block through a missing side block", "missingBlock", currentParentNumber, "finalisedBlock", finalisedBlockNum)
			}
			if currentHeader == nil {
				return &ForkChoiceResult{
					LatestValidHash: common.Hash{},
					Status:          ExecutionStatusMissingSegment,
					MissingHash:     currentParentHash,
				}, nil, nil
			}
			currentParentHash = currentHeader.ParentHash
			currentParentNumber = currentHeader.Number.Uint64() - 1
			isCanonicalHash, err = e.blockReader.IsCanonical(ctx, tx, currentParentHash, currentParentNumber)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	unwindTarget := currentParentNumber
	if canonicalHash != blockHash && unwindTarget < finalisedBlockNum {
		// Changesets and state below the stored finalized block may already be pruned, so this reorg is not supported.
		return e.refuseReorg(ctx, tx, newCanonicals, true, safeHash, finalizedHash,
			"reorg target below finalized block", "unwindTarget", unwindTarget, "finalisedBlock", finalisedBlockNum)
	}
	// Determine current canonical tip from TxNums. If unwindTarget is at or
	// above the canonical tip, there's nothing above to roll back — skip the
	// unwind path entirely and proceed straight to forward-filling new
	// canonicals. This is the recovery path when chaindata canonical lags
	// state's commitBlock (e.g. after a snapshot/state misalignment), where
	// the conservative minUnwindable check would otherwise reject the FCU
	// as ReorgTooDeep even though no state actually needs unwinding.
	lastCanonicalBlock, _, errLast := rawdbv3.TxNums.Last(tx)
	if errLast != nil {
		return nil, nil, errLast
	}
	needsUnwind := unwindTarget < lastCanonicalBlock
	if needsUnwind {
		minUnwindableBlock, err := rawtemporaldb.CanUnwindToBlockNum(tx)
		if err != nil {
			return nil, nil, err
		}
		resentTipAheadOfState := isDomainAheadOfBlocks && canonicalHash == blockHash && fcuHeader.Number.Uint64() == lastCanonicalBlock
		if unwindTarget < minUnwindableBlock && !resentTipAheadOfState {
			e.logger.Warn("reorg target below minimum unwindable block", "unwindTarget", unwindTarget, "minUnwindableBlock", minUnwindableBlock)
			return &ForkChoiceResult{
				LatestValidHash: common.Hash{},
				Status:          ExecutionStatusReorgTooDeep,
			}, nil, nil
		}
		needsUnwind = unwindTarget >= minUnwindableBlock
	}
	var unwindPoint *uint64
	if needsUnwind {
		if err := e.pipelineExecutor.UnwindTo(unwindTarget, stagedsync.ForkChoice, tx); err != nil {
			return nil, nil, err
		}
		e.hook.NotifySyncState(tx)
		// Run the unwind
		if err := e.pipelineExecutor.RunUnwind(currentContext, tx); err != nil {
			err = fmt.Errorf("updateForkChoice: %w", err)
			return nil, nil, err
		}
		unwindPoint = &unwindTarget
		e.observeStateTransition(ctx, StateTransitionUnwindComplete)
	} else {
		execProgress, progressErr := stages.GetStageProgress(tx, stages.Execution)
		if progressErr != nil {
			e.logger.Warn("updateForkChoice: execution progress unavailable for skipped unwind", "unwindTarget", unwindTarget, "lastCanonicalBlock", lastCanonicalBlock, "err", progressErr)
		} else if execProgress > unwindTarget {
			e.logger.Info("updateForkChoice: unwind skipped with executed state above reorg point", "unwindTarget", unwindTarget, "lastCanonicalBlock", lastCanonicalBlock, "execProgress", execProgress)
		}
	}
	// SD.Unwind (inside RunUnwind) tx-aware-invalidates the BranchCache by
	// the unwound txNum, so no whole-cache clear is needed here.
	if fcuHeader.Number.Sign() > 0 {
		UpdateForkChoiceDepth(fcuHeader.Number.Uint64() - 1 - unwindTarget)
	}
	if err := rawdbv3.TxNums.Truncate(tx, currentParentNumber+1); err != nil {
		return nil, nil, err
	}
	// Mark all new canonicals as canonicals
	chainReader := consensuschain.NewReader(e.config, tx, e.blockReader, e.logger)
	for i, canonicalSegment := range newCanonicals {
		// blockReader falls through DB↔files if the tx's file view is stale
		// (retire published after tx-open) — raw rawdb.ReadBody/ReadHeader
		// only checks MDBX and returns nil in that race, false-triggering
		// "unexpected chain cap" for a block that IS on disk in .seg.
		h, herr := e.blockReader.Header(ctx, tx, canonicalSegment.hash, canonicalSegment.number)
		if herr != nil {
			return nil, nil, herr
		}
		b, _, berr := e.blockReader.Body(ctx, tx, canonicalSegment.hash, canonicalSegment.number)
		if berr != nil {
			return nil, nil, berr
		}
		if b == nil || h == nil {
			return nil, nil, fmt.Errorf("unexpected chain cap: %d", canonicalSegment.number)
		}
		if canonicalSegment.number > 0 {
			if err := e.engine.VerifyHeader(chainReader, h, true); err != nil {
				if !errors.Is(err, rules.ErrInvalidBlock) {
					return nil, nil, err
				}
				hashes := common.SliceMap(newCanonicals[:i+1], func(entry *canonicalEntry) common.Hash { return entry.hash })
				rejected := &RejectedHeaders{Hashes: hashes, ParentHash: h.ParentHash}
				result := &ForkChoiceResult{Status: ExecutionStatusBadBlock, ValidationError: err.Error(), RejectedHeaders: rejected}
				parentValid := e.IsValidated(h.ParentHash)
				// The parent at the fork point is canonical. Execution may still be behind it.
				if !parentValid && canonicalSegment.number-1 == unwindTarget {
					executedTo, readErr := stages.GetStageProgress(tx, stages.Execution)
					if readErr != nil {
						return result, nil, readErr
					}
					parentValid = unwindTarget <= executedTo
				}
				if parentValid {
					result.LatestValidHash = h.ParentHash
				}
				return result, nil, nil
			}
			if err := e.engine.VerifyUncles(chainReader, h, b.Uncles); err != nil {
				return nil, nil, err
			}
		}
		if err := rawdb.WriteCanonicalHash(tx, canonicalSegment.hash, canonicalSegment.number); err != nil {
			return nil, nil, err
		}
	}
	if len(newCanonicals) > 0 {
		if err := rawdbv3.TxNums.Truncate(tx, newCanonicals[0].number); err != nil {
			return nil, nil, err
		}
		// make sure we truncate any previous canonical hashes that go beyond the current head height
		// so that AppendCanonicalTxNums does not mess up the txNums index
		if err := rawdb.TruncateCanonicalHash(tx, newCanonicals[0].number+1, false); err != nil {
			return nil, nil, err
		}
		// newCanonicals[len-1] is the reconnection point, taken from the
		// canonical chain, which runs ahead of the txNums index — hence
		// FromTip rather than a plain append.
		retiredBody := func(blockNum uint64, _ common.Hash) (*types.BodyForStorage, error) {
			return e.blockReader.CanonicalBodyForStorage(ctx, tx, blockNum)
		}
		if err := rawdb.AppendCanonicalTxNumsFromTip(tx, newCanonicals[len(newCanonicals)-1].number, retiredBody); err != nil {
			return nil, nil, err
		}
	}
	return nil, unwindPoint, nil
}

// Keep rejection handling in helpers so calls for valid heads use a smaller stack frame.
func (e *ExecModule) updateForkChoice(ctx context.Context, originalBlockHash, safeHash, finalizedHash common.Hash, outcomeCh chan forkchoiceOutcome, reportRejected ...func(ForkChoiceResult)) (err error) {
	shouldReleaseSema := true
	defer func() {
		if shouldReleaseSema {
			e.semaphore.Release(1)
		}
	}()

	defer UpdateForkChoiceDuration(time.Now())
	warmup := e.prepareMempoolWarmup()
	var restoreStateChanges func()
	// Roll back only uncommitted changes; earlier catch-up commits still need delivery.
	checkpointStateChanges := func() {
		if e.accum != nil {
			restoreStateChanges = e.accum.Accumulator.Checkpoint()
		}
	}
	checkpointStateChanges()
	// The next semaphore acquirer must observe settled state, so the bg-prune
	// path runs this eagerly before handing the semaphore to its goroutine.
	cleanupBeforeSemaRelease := sync.OnceFunc(func() {
		if restoreStateChanges != nil {
			restoreStateChanges()
		}
		e.currentContext.ResetPendingUpdates()
		e.forkValidator.ClearWithUnwind()
	})
	defer cleanupBeforeSemaRelease()

	resumeReadAhead, err := e.suspendReadAhead(ctx)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, fmt.Errorf("suspend read-ahead: %w", err), false)
	}
	defer resumeReadAhead()

	var validationError string

	// Open a RO tx as the base for all reads. Writes accumulate in the block
	// overlay (MemoryMutation) which implements kv.TemporalRwTx. No MDBX write
	// lock is held during pipeline execution — a brief RwTx is opened only at
	// commit time to flush everything atomically.
	roTx, err := e.db.BeginTemporalRo(ctx) //nolint:gocritic // deferred via closure below
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	defer func() {
		if roTx != nil {
			roTx.Rollback()
		}
	}() // closure: CommitCycle may reassign roTx, and leaves it nil if the reopen fails

	// InsertBlocks may have staged block data, but it does not change
	// canonical hashes, forkchoice markers, or stage progress.
	var hasOverlay bool
	if e.currentContext != nil && e.currentContext.BlockOverlay() != nil {
		hasOverlay = true
	}

	// Create SharedDomains on the raw RO tx. Domain state (accounts,
	// storage, code, commitment) is read from the committed DB state.
	var isDomainAheadOfBlocks bool
	currentContext, err := execctx.NewSharedDomains(ctx, roTx, e.logger)
	if err != nil {
		// we handle isDomainAheadOfBlocks=true after AppendCanonicalTxNums to allow the node to catch up
		isDomainAheadOfBlocks = errors.Is(err, commitmentdb.ErrBehindCommitment)
		if !isDomainAheadOfBlocks {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
		}
	}
	if currentContext != nil {
		// Wire the state cache so canonical execution reads benefit from
		// the per-execution Account/Storage/Code cache. Previously only
		// ValidateChain (fork validation, exec_module.go) set this, leaving
		// the canonical execution path running uncached against the aggTx.
		currentContext.SetStateCache(e.stateCache)
	}

	// Clear the published overlay before closing the SD, so concurrent
	// readers (e.g. a second FCU calling GetHeaderByHash) don't access
	// a closed SharedDomains via Events.LatestSD().
	overlayPublished := false
	teardownOverlay := func() {
		if currentContext == nil {
			return
		}
		if dispatcher := e.pipelineExecutor.Dispatcher(); dispatcher != nil {
			dispatcher.PublishOverlay(nil)
			if overlayPublished {
				overlayPublished = false
				e.observeStateTransition(ctx, StateTransitionOverlayCleared)
			}
		}
		currentContext.Close()
		currentContext = nil
	}
	defer teardownOverlay()

	// Initialize the SD's block overlay for table-level writes (canonical
	// hashes, stage progress, forkchoice markers, TxNums, etc.). All
	// pipeline reads cascade through the overlay to the RO tx; writes
	// stay in memory until commit.
	if err := currentContext.InitBlockOverlay(roTx); err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, fmt.Errorf("updateForkChoice: init block overlay: %w", err), false)
	}
	var tx kv.TemporalRwTx = currentContext.BlockOverlay()

	// If InsertBlocks wrote block data, flush it into the block overlay
	// so the pipeline can see it. The InsertBlocks overlay retains its data.
	if hasOverlay {
		e.currentContext.BlockOverlay().UpdateTxn(roTx)
		if err := e.currentContext.BlockOverlay().Flush(ctx, tx); err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, fmt.Errorf("updateForkChoice: flush block overlay: %w", err), false)
		}
	}

	blockHash := originalBlockHash

	// Step one, find reconnection point, and mark all of those headers as canonical.
	fcuHeader, err := e.blockReader.HeaderByHash(ctx, tx, originalBlockHash)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	if fcuHeader == nil {
		return e.replyForMissingHeader(tx, blockHash, outcomeCh)
	}

	e.hook.LastNewBlockSeen(fcuHeader.Number.Uint64()) // used by eth_syncing
	e.hook.NotifySyncState(tx)

	finishProgressBefore, err := stages.GetStageProgress(tx, stages.Finish)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	headersProgressBefore, err := stages.GetStageProgress(tx, stages.Headers)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}

	e.logger.Debug("[execmodule] updating fork choice", "number", fcuHeader.Number.Uint64(), "hash", fcuHeader.Hash())

	var limitedBigJump bool
	limitedBigJumpPadding := uint64(2)
	if e.syncCfg.LoopBlockLimit > 0 && fcuHeader.Number.Uint64() > finishProgressBefore {
		// note fcuHeader.Number.Uint64() may be < finishProgressBefore - protect from underflow by checking it is >
		limitedBigJump = (fcuHeader.Number.Uint64()-finishProgressBefore)+limitedBigJumpPadding > uint64(e.syncCfg.LoopBlockLimit)
	}

	isSynced := finishProgressBefore > 0 && finishProgressBefore > e.blockReader.FrozenBlocks() && finishProgressBefore == headersProgressBefore
	if limitedBigJump {
		isSynced = false
		e.logger.Info("[sync] limited big jump", "from", finishProgressBefore, "to", fcuHeader.Number.Uint64(), "amount", uint64(e.syncCfg.LoopBlockLimit), "padding", limitedBigJumpPadding)
	}

	canonicalHash, err := e.canonicalHash(ctx, tx, fcuHeader.Number.Uint64())
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}

	finalisedBlockNum, err := e.currentFinalisedBlockNum(ctx, tx)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	if finalisedBlockNum == nil {
		sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
			LatestValidHash: common.Hash{},
			Status:          ExecutionStatusInvalidForkchoice,
		}, false)
		return nil
	}
	// as per https://github.com/ethereum/execution-apis/pull/786
	// we short circuit reorgs if:
	//   1. the head is an ancestor of the last finalised block
	//   2. the head matches the executed canonical tip (safe/finalized hashes may still change)
	belowFinality := fcuHeader.Number.Uint64() < *finalisedBlockNum
	sameExecutedBlockNum := fcuHeader.Number.Uint64() == finishProgressBefore
	if fcuHeader.Number.Sign() > 0 && canonicalHash == blockHash && (belowFinality || sameExecutedBlockNum) {
		result, err := e.shortCircuitForkchoice(ctx, tx, roTx, blockHash, safeHash, finalizedHash, belowFinality, teardownOverlay)
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
		}
		dispatcher := e.pipelineExecutor.Dispatcher()
		// Below-finality requests leave head markers untouched, so they cannot publish retained state.
		if !belowFinality && result.Status == ExecutionStatusSuccess && dispatcher != nil && e.accum != nil && e.accum.Accumulator.HasPendingChanges() {
			// The short circuit may close roTx while committing forkchoice markers.
			if err := e.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
				stateVersion, err := rawdb.GetStateVersion(tx)
				if err != nil {
					return err
				}
				return dispatcher.Dispatch(ctx, tx, tx, stateVersion, e.accum.Accumulator, e.accum.RecentReceipts,
					finishProgressBefore, finishProgressBefore, nil, tx)
			}); err != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
			}
			restoreStateChanges = nil
		}
		if !belowFinality && result.Status == ExecutionStatusSuccess {
			warmup(fcuHeader)
		}
		sendForkchoiceResultWithoutWaiting(outcomeCh, result, false)
		return nil
	}

	e.resetMempoolWarmup()
	UpdateForkChoiceArrivalDelay(fcuHeader.Time)
	metrics.UpdateBlockConsumerPreExecutionDelay(fcuHeader.Time, fcuHeader.Number.Uint64(), e.logger)
	defer metrics.UpdateBlockConsumerPostExecutionDelay(fcuHeader.Time, fcuHeader.Number.Uint64(), e.logger)

	var restoreRecentReceipts func()
	defer func() {
		if restoreRecentReceipts != nil {
			restoreRecentReceipts()
		}
	}()
	result, fcuUnwindPoint, err := e.unwindIfNeeded(ctx, tx, currentContext, fcuHeader, blockHash, canonicalHash, safeHash, finalizedHash, *finalisedBlockNum, isDomainAheadOfBlocks)
	if result != nil && result.RejectedHeaders != nil {
		e.rememberRejectedBranch(result)
		// The caller can use the returned hash slice while cleanup is still running.
		hashesToPurge := slices.Clone(result.RejectedHeaders.Hashes)
		for _, report := range reportRejected {
			if report != nil {
				report(*result)
			}
		}
		// Send the outcome before cleanup can block on a database writer.
		defer func() {
			teardownOverlay()
			roTx.Rollback()
			roTx = nil
			if err := e.purgeRejectedBranch(ctx, fcuHeader.Number.Uint64(), hashesToPurge, canonicalHash == blockHash); err != nil {
				e.logger.Warn("Failed to clean up rejected forkchoice headers", "head", blockHash, "err", err)
			}
		}()
	}
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	if result != nil {
		sendForkchoiceResultWithoutWaiting(outcomeCh, *result, false)
		return nil
	}
	if e.accum != nil && e.accum.RecentReceipts != nil {
		restoreRecentReceipts = e.accum.RecentReceipts.Snapshot()
		if fcuUnwindPoint != nil {
			e.accum.RecentReceipts.Unwind(*fcuUnwindPoint)
		}
	}
	if isDomainAheadOfBlocks {
		// Open a brief RwTx to flush accumulated overlay + SD state atomically.
		commitRwTx, err := e.db.BeginTemporalRw(ctx)
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, fmt.Errorf("isDomainAhead: begin rw: %w", err), false)
		}
		defer commitRwTx.Rollback()
		if err := currentContext.Commit(ctx, commitRwTx); err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
		}
		checkpointStateChanges()
		restoreRecentReceipts = nil
		sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
			LatestValidHash: common.Hash{},
			Status:          ExecutionStatusTooFarAway,
			ValidationError: "domain ahead of blocks",
		}, false)
		return nil
	}

	// Set Progress for headers and bodies accordingly.
	if err := stages.SaveStageProgress(tx, stages.Headers, fcuHeader.Number.Uint64()); err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	if err := stages.SaveStageProgress(tx, stages.BlockHashes, fcuHeader.Number.Uint64()); err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	if err := stages.SaveStageProgress(tx, stages.Bodies, fcuHeader.Number.Uint64()); err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}
	// The pipeline needs the target header head before the final marker update.
	if err = rawdb.WriteHeadHeaderHash(tx, blockHash); err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
	}

	// TODO: rename initialCycle → atTip (inverted polarity) across stage/prune APIs.
	const smallBlockJumpThreshold = 16
	headNum := fcuHeader.Number.Uint64()
	// initialCycle is the historical-catchup mode — full staged-sync pipeline
	// including OtterSync. Above the frozen tip is chain-tip territory, where
	// initialCycle's OtterSync would hold the semaphore for its P2P manifest
	// wait while chain-tip inserts contend for the same lock. With no frozen
	// blocks the comparison says nothing, so the jump distance decides alone.
	frozenBlocks := e.blockReader.FrozenBlocks()
	initialCycle := (frozenBlocks == 0 || finishProgressBefore < frozenBlocks) &&
		headNum > finishProgressBefore &&
		headNum-finishProgressBefore > smallBlockJumpThreshold

	mergeExtendingFork := blockHash == e.forkValidator.ExtendingForkHeadHash()
	stateFlushingInParallel := mergeExtendingFork && e.syncCfg.ParallelStateFlushing
	// unwindIfNeeded has installed the candidate chain. Reject inconsistent hashes
	// before catch-up can execute or commit any batch, regardless of batch size.
	checkBeforeRun := initialCycle || stateFlushingInParallel
	if checkBeforeRun {
		why, err := e.verifyForkchoiceHashes(ctx, tx, blockHash, finalizedHash, safeHash)
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, false)
		}
		if why != nil {
			sendForkchoiceResultWithoutWaiting(outcomeCh, *e.refuseForkchoice(why.String(),
				"head", blockHash, "safe", safeHash, "finalized", finalizedHash), false)
			return nil
		}
	}
	if mergeExtendingFork {
		e.logger.Debug("[updateForkchoice] Fork choice update: flushing in-memory state (built by previous newPayload)")
		if stateFlushingInParallel {
			sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
				LatestValidHash: blockHash,
				Status:          ExecutionStatusSuccess,
				ValidationError: validationError,
			}, false)
			e.logHeadUpdated(blockHash, fcuHeader, 0, "head validated", false)
		}
		if err := e.forkValidator.MergeExtendingFork(ctx, tx, currentContext, e.accum); err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}
		rawdb.WriteHeadBlockHash(tx, blockHash)
	}
	// A prior mode-B unwind that trimmed snapshot files signals this cycle as
	// the FirstCycle, so OtterSync reconciles preverified against disk and
	// re-fetches what the trim removed. The signal is consumed exactly once.
	firstCycle := e.pipelineExecutor.takeSnapshotReconcileSignal()
	tx, currentContext, err = e.pipelineExecutor.RunLoop(ctx, currentContext, tx, RunLoopConfig{
		InitialCycle: initialCycle,
		FirstCycle:   firstCycle,
		PruneFn: func(ctx context.Context, initialCycle bool, rwtx kv.TemporalRwTx, sd *execctx.SharedDomains) error {
			// Chain tip (!initialCycle): no in-loop work — post-RunLoop path
			// handles flush+commit+prune.
			if !initialCycle {
				return nil
			}
			// Catchup: drain the agg-level collation+prune on its own RW tx.
			roTx.Rollback()
			if _, _, pruneErr := e.runForkchoicePrune(true); pruneErr != nil && !errors.Is(pruneErr, context.Canceled) {
				e.logger.Warn("[commit-cycle] prune failed", "err", pruneErr)
			}
			return nil
		},
		CommitCycle: func(ctx context.Context, hasMore bool, sd *execctx.SharedDomains) (kv.TemporalRwTx, *execctx.SharedDomains, error) {
			// Chain tip: post-RunLoop path commits.
			if !initialCycle {
				return nil, nil, nil
			}
			commitRwTx, err := e.db.BeginTemporalRw(ctx)
			if err != nil {
				return nil, nil, fmt.Errorf("updateForkChoice: begin rw after hasMore: %w", err)
			}
			defer commitRwTx.Rollback() // idempotent after a successful Commit
			// The committed sd is spent; RunLoop closes it and continues on the
			// fresh SD built below (no reuse).
			if err := sd.Commit(ctx, commitRwTx, func(kv.RwTx) error {
				e.observeStateTransition(ctx, StateTransitionFCUCatchupCommitReady)
				return nil
			}); err != nil {
				return nil, nil, fmt.Errorf("updateForkChoice: flush+commit sd after hasMore: %w", err)
			}
			// Keep the committed receipts if another cycle can fail. After the last
			// cycle, restoring them could resend removed logs already delivered.
			if hasMore && e.accum != nil {
				restoreStateChanges, restoreRecentReceipts = notifications.Checkpoint(e.accum.Accumulator, e.accum.RecentReceipts)
			} else {
				checkpointStateChanges()
				restoreRecentReceipts = nil
			}
			e.observeStateTransition(ctx, StateTransitionFCUCatchupCommitComplete)
			// Fresh RO snapshot + SharedDomains + block overlay on the committed state.
			roTx, err = e.db.BeginTemporalRo(ctx) //nolint:gocritic
			if err != nil {
				return nil, nil, fmt.Errorf("updateForkChoice: begin ro after hasMore: %w", err)
			}
			freshSD, err := execctx.NewSharedDomains(ctx, roTx, e.logger)
			if err != nil {
				roTx.Rollback()
				return nil, nil, fmt.Errorf("updateForkChoice: new sd after hasMore: %w", err)
			}
			freshSD.SetStateCache(e.stateCache)
			if err := freshSD.InitBlockOverlay(roTx); err != nil {
				roTx.Rollback()
				freshSD.Close()
				return nil, nil, fmt.Errorf("updateForkChoice: init overlay after hasMore: %w", err)
			}
			newTx := freshSD.BlockOverlay()
			// Re-flush InsertBlocks data into the fresh overlay.
			if hasOverlay {
				e.currentContext.BlockOverlay().UpdateTxn(roTx)
				if err := e.currentContext.BlockOverlay().Flush(ctx, newTx); err != nil {
					freshSD.Close()
					return nil, nil, fmt.Errorf("updateForkChoice: re-flush overlay after hasMore: %w", err)
				}
			}
			return newTx, freshSD, nil
		},
	})
	if err != nil {
		err = fmt.Errorf("updateForkChoice: %w", err)
		e.logger.Warn("Cannot update chain head", "hash", blockHash, "err", err)
		var latestValidHash common.Hash
		bad, rejected := errors.AsType[*stagedsync.RejectedBlockError](err)
		switch {
		case rejected && bad.Hash != (common.Hash{}):
			// A catch-up batch from this forkchoice or an earlier one may have
			// marked the rejected block canonical on disk.
			// Check the committed view before taking the writer lock for cleanup.
			canonical, cleanupErr := rawdb.ReadCanonicalHash(roTx, bad.Number)
			if cleanupErr != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, cleanupErr, stateFlushingInParallel)
			}
			if canonical == bad.Hash {
				teardownOverlay()
				roTx.Rollback()
				var checkpoint *canonicalEntry
				checkpoint, cleanupErr = e.pipelineExecutor.discardRejectedCanonicalTail(ctx, bad.Number, bad.Hash)
				if checkpoint != nil {
					latestValidHash = checkpoint.hash
					e.forkValidator.NotifyCurrentHeight(checkpoint.number)
				}
			} else {
				latestValidHash, cleanupErr = e.finishedBlockHash(ctx, tx)
			}
			if cleanupErr != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, cleanupErr, stateFlushingInParallel)
			}
		case errors.Is(err, rules.ErrInvalidBlock):
			// A rejection without a block hash gives us no canonical range to trim.
			var readErr error
			latestValidHash, readErr = e.finishedBlockHash(ctx, tx)
			if readErr != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, readErr, stateFlushingInParallel)
			}
		default:
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}
		sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
			Status:          ExecutionStatusBadBlock,
			ValidationError: err.Error(),
			LatestValidHash: latestValidHash,
		}, stateFlushingInParallel)
		return nil
	}

	// if head hash was set then success otherwise no
	headHash := rawdb.ReadHeadBlockHash(tx)
	headNumber, err := e.blockReader.HeaderNumber(ctx, tx, headHash)
	if err != nil {
		return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
	}
	if headNumber != nil {
		e.forkValidator.NotifyCurrentHeight(*headNumber)
	}

	latestValidHash := headHash
	var status ExecutionStatus

	if headHash != blockHash {
		latestValidHash, err = e.finishedBlockHash(ctx, tx)
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}
		status = ExecutionStatusBadBlock
		blockHashBlockNum, _ := e.blockReader.HeaderNumber(ctx, tx, blockHash)

		validationError = "headHash and blockHash mismatch"
		if headNumber != nil && e.logger != nil {
			headNum := strconv.FormatUint(*headNumber, 10)
			hashBlockNum := "unknown"
			if blockHashBlockNum != nil {
				hashBlockNum = strconv.FormatUint(*blockHashBlockNum, 10)
			}
			e.logger.Warn("bad forkchoice", "head", headHash, "headBlock", headNum, "hash", blockHash, "hashBlockNum", hashBlockNum)
		}
		teardownOverlay()
		// The cycle is dead, so the module's cached context goes with the
		// local one. Gating this on fcuBackgroundCommit — false by default —
		// left the field holding the rejected block's data in production,
		// which the next successful FCU then flushed wholesale into its own
		// overlay and committed.
		e.closeModuleContext()
	} else {
		status = ExecutionStatusSuccess
		// Update forks...
		if err := writeForkChoiceHashes(tx, blockHash, safeHash, finalizedHash); err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}

		if !checkBeforeRun {
			why, err := e.verifyForkchoiceHashes(ctx, tx, blockHash, finalizedHash, safeHash)
			if err != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
			}
			if why != nil {
				sendForkchoiceResultWithoutWaiting(outcomeCh, *e.refuseForkchoice(why.String(),
					"head", blockHash, "safe", safeHash, "finalized", finalizedHash), stateFlushingInParallel)
				return nil
			}
		}
		if err := truncateCanonicalAfter(tx, *headNumber); err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}

		txnum, err := rawdbv3.TxNums.Max(ctx, tx, fcuHeader.Number.Uint64())
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}

		e.logHeadUpdated(blockHash, fcuHeader, txnum, "head updated", stateFlushingInParallel)

		// Close the persistent SD (overlay was already flushed into rwTx at
		// the start of updateForkChoice). Clear e.currentContext so InsertBlocks
		// creates a fresh overlay for the next block cycle.
		//
		// Must run unconditionally on success — not gated on hasOverlay.
		// InsertBlocks with >16 blocks flushes + closes the BlockOverlay
		// before returning, so hasOverlay can legitimately be false at FCU
		// entry even though e.currentContext is still set. If the clear was
		// skipped, currentContext would survive across the FCU and break
		// the next path that polls for quiescence (mode-B SetHead's
		// waitForQuiescence times out after 2 minutes).
		e.closeModuleContext()

		// Dispatch notifications from the overlay before flush/commit; the semaphore
		// stays held through commit and prune.
		e.logger.Debug("[updateForkChoice] dispatching notifications", "head", blockHash)
		prevUnwindPoint := fcuUnwindPoint
		if prevUnwindPoint == nil {
			prevUnwindPoint = e.pipelineExecutor.Sync().PrevUnwindPoint()
		}
		published, dispatchErr := e.dispatchNotificationsFromOverlay(ctx, currentContext, finishProgressBefore, prevUnwindPoint)
		overlayPublished = published
		if dispatchErr != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, fmt.Errorf("fcu: dispatch notifications: %w", dispatchErr), stateFlushingInParallel)
		}
		if published {
			// Already delivered changes must not be restored after a commit error.
			restoreStateChanges = nil
		}

		// Hand the semaphore to a background goroutine: FCU cleanup runs first,
		// so the next acquirer observes settled state whenever it gets in.
		handOffSemaphore := func(work func() error) {
			shouldReleaseSema = false
			cleanupBeforeSemaRelease()
			go func() {
				defer e.semaphore.Release(1)
				if err := work(); err != nil && !errors.Is(err, context.Canceled) {
					e.logger.Error("Error running background post forkchoice", "err", err)
				}
			}()
		}

		// Flush + commit: pass the outer roTx so it gets released between
		// Flush and Commit, so the commit sees openTxs=1 in MDBX.
		persistStart := time.Now()
		commitTimings, err := e.runForkchoiceFlushCommit(currentContext, roTx)
		if err != nil {
			return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
		}
		checkpointStateChanges()
		restoreRecentReceipts = nil
		// Update head and announce block range (notifications already dispatched).
		if e.hook != nil {
			if err := e.db.View(e.backgroundCtx, func(tx kv.Tx) error {
				return e.hook.UpdateHead(tx, finishProgressBefore, isSynced)
			}); err != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
			}
		}
		persist := time.Since(persistStart)
		e.observeStateTransition(ctx, StateTransitionCommitComplete)

		// Prune: background by default (fcuBackgroundPrune=true). RunPrune
		// shares the pipeline Sync with the next FCU's RunLoop, so the
		// goroutine keeps the semaphore until done.
		if e.fcuBackgroundPrune {
			// Prune doesn't use the overlay/SD — tear down eagerly to free
			// the RAM now and keep the outer defer out of the next FCU's way.
			teardownOverlay()
			handOffSemaphore(func() error {
				if err := e.runPostForkchoice(initialCycle); err != nil {
					return err
				}
				warmup(fcuHeader)
				return nil
			})
		} else {
			pruneTimings, _, err := e.runForkchoicePrune(initialCycle)
			if err != nil {
				return sendForkchoiceErrorWithoutWaiting(e.logger, outcomeCh, err, stateFlushingInParallel)
			}
			commitTimings = append(commitTimings, pruneTimings...)
			warmup(fcuHeader)
		}

		e.logTimings("Timings: Forkchoice", commitTimings)
		e.emitBlockMetrics(blockHash, e.forkValidator.GetTimings(blockHash), persist, headNum, finishProgressBefore, mergeExtendingFork)
	}

	sendForkchoiceResultWithoutWaiting(outcomeCh, ForkChoiceResult{
		LatestValidHash: latestValidHash,
		Status:          status,
		ValidationError: validationError,
	}, stateFlushingInParallel)
	return nil
}

// runPostForkchoice runs the background FCU prune. Flush+commit and the
// notification dispatch have already run inline.
func (e *ExecModule) runPostForkchoice(initialCycle bool) error {
	timings, _, err := e.runForkchoicePrune(initialCycle)
	if err != nil {
		return err
	}
	e.logTimings("Timings: Post-Forkchoice", timings)
	return nil
}

// logTimings logs the collected timings with memory stats appended; no-op when empty.
func (e *ExecModule) logTimings(msg string, timings []any) {
	if len(timings) == 0 {
		return
	}
	alloc, sys := dbg.MemUsage()
	timings = append(timings, "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
	e.logger.Info(msg, timings...)
}

// dispatchNotificationsFromOverlay sends pre-commit notifications from the
// SD's block overlay. The state version is supplied separately because the
// domain flush, not the metadata overlay, owns its durable sequence advance.
// Dispatch must finish before the execution semaphore is released so the next
// FCU cannot overtake these notifications. The result reports whether
// publication happened, including when the later notification dispatch fails.
func (e *ExecModule) dispatchNotificationsFromOverlay(ctx context.Context, sd *execctx.SharedDomains, finishProgressBefore uint64, prevUnwindPoint *uint64) (bool, error) {
	dispatcher := e.pipelineExecutor.Dispatcher()
	if dispatcher == nil || e.accum == nil {
		e.logger.Debug("[dispatchNotifications] skipped: dispatcher or accum nil", "dispatcherNil", dispatcher == nil, "accumNil", e.accum == nil)
		return false, nil
	}
	overlay := sd.BlockOverlay()
	if overlay == nil {
		e.logger.Debug("[dispatchNotifications] skipped: overlay nil")
		return false, nil
	}
	finishProgressAfter, err := stages.GetStageProgress(overlay, stages.Finish)
	if err != nil {
		return false, err
	}
	stateVersion, err := sd.ProjectedStateVersion()
	if err != nil {
		return false, fmt.Errorf("project notification state version: %w", err)
	}
	// Publish the overlay BEFORE dispatching notifications. This ensures
	// the BlockListener (overlay-aware shutter) sees the overlay as active
	// before any StateChangeBatch arrives, so it can buffer events properly.
	e.logger.Debug("[dispatchNotifications] publishing SD")
	dispatcher.PublishOverlay(sd)
	// Overlay publication is drop-tolerant; the observer supplies the blocking
	// boundary required by deterministic integration tests.
	e.observeStateTransition(ctx, StateTransitionOverlayPublished)

	e.logger.Debug("[dispatchNotifications] dispatching", "finishBefore", finishProgressBefore, "finishAfter", finishProgressAfter)
	if err := dispatcher.Dispatch(
		e.backgroundCtx,
		overlay,
		sd.AsSnapshotGetter(overlay),
		stateVersion,
		e.accum.Accumulator,
		e.accum.RecentReceipts,
		finishProgressBefore,
		finishProgressAfter,
		prevUnwindPoint,
		nil, // the overlay's blocks are not committed yet
	); err != nil {
		return true, err
	}

	return true, nil
}

// runForkchoiceFlushCommit opens a brief RwTx, flushes the SharedDomains
// (block overlay + domain mem) and commits.
//
// roTxToCloseBeforeCommit (may be nil) is released between Flush and Commit so
// the commit transaction observes openTxs=1 in MDBX rather than 2. This lets
// MDBX GC reclaim pages freed during the commit window immediately, instead of
// pinning them behind the still-open RO reader until the next commit. SD.Flush
// only writes in-memory state to rwTx and does not read from the RO tx, so
// closing it after Flush is safe. Rollback is idempotent, so callers keep their
// outer `defer roTx.Rollback()` unchanged.
func (e *ExecModule) runForkchoiceFlushCommit(sd *execctx.SharedDomains, roTxToCloseBeforeCommit kv.TemporalTx) ([]any, error) {
	timings := make([]any, 0, 2)

	rwTx, err := e.db.BeginTemporalRw(e.backgroundCtx)
	if err != nil {
		return nil, fmt.Errorf("fcu flush+commit: begin rw: %w", err)
	}
	defer rwTx.Rollback()
	// Release the read snapshot before committing — Commit doesn't read it.
	if roTxToCloseBeforeCommit != nil {
		roTxToCloseBeforeCommit.Rollback()
	}
	flushStart := time.Now()
	if err := sd.Commit(e.backgroundCtx, rwTx, func(kv.RwTx) error {
		e.observeStateTransition(e.backgroundCtx, StateTransitionCommitReady)
		return nil
	}); err != nil {
		return nil, err
	}
	timings = append(timings, "flush+commit", common.Round(time.Since(flushStart), 0))
	return timings, nil
}

// Prune runs one tip-mode prune pass, serialized with execution, and returns
// the completion signal for its snapshot job. ctx limits waiting for execution;
// once started, the pass uses the module lifetime, like forkchoice pruning.
func (e *ExecModule) Prune(ctx context.Context) (<-chan struct{}, error) {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer e.semaphore.Release(1)
	_, finished, err := e.runForkchoicePrune(false)
	return finished, err
}

func (e *ExecModule) runForkchoicePrune(initialCycle bool) ([]any, <-chan struct{}, error) {
	var timings []any
	pruneStart := time.Now()
	defer UpdateForkChoicePruneDuration(pruneStart)

	// Kick collation (build files) + prune via the same path that
	// stageloop.StageLoopIteration uses. Without this call from the FCU
	// path, files would never advance once the node is at tip — execution
	// keeps writing to MDBX above the file boundary, but no new file is
	// built so the data above never becomes prunable. Result: MDBX grows
	// unbounded (commitment domain especially) until the next initial-cycle
	// trip through StageLoopIteration. CollateAndPrune internally
	// opens its own RW tx and calls the pruneFn callback inside it.
	// Same adaptive prune budget as PruneExecutionStage (stage_execute.go):
	// base = SecondsPerSlot/3, +200ms per 100 prunable steps, capped at 2/3 slot.
	baseTimeout := time.Duration(e.config.SecondsPerSlot()*1000/3) * time.Millisecond
	maxTimeout := time.Duration(e.config.SecondsPerSlot()*2000/3) * time.Millisecond
	pruneTimeout := min(baseTimeout+time.Duration(e.db.MaxPrunableStepsBacklog()/100)*200*time.Millisecond, maxTimeout)
	started, finished, err := e.db.CollateAndPrune(e.backgroundCtx, func(tx kv.TemporalRwTx) (uint64, error) {
		return e.pipelineExecutor.RunPrune(e.backgroundCtx, tx, initialCycle, pruneTimeout)
	})
	if err != nil {
		return nil, nil, err
	}
	e.hook.NotifyStateRetirementStart(started)
	if started {
		go func() {
			<-finished
			e.hook.NotifyStateRetirementDone()
		}()
	}

	timings = append(timings, "prune", common.Round(time.Since(pruneStart), 0))
	if len(timings) > 0 {
		timings = append(timings, "initialCycle", initialCycle)
	}
	return timings, finished, nil
}

func (e *ExecModule) logHeadUpdated(blockHash common.Hash, fcuHeader *types.Header, txnum uint64, msg string, debug bool) {
	if e.logger == nil {
		return
	}

	alloc, sys := dbg.MemUsage()
	blockTimings := e.forkValidator.GetTimings(blockHash)

	logArgs := []any{"hash", blockHash, "number", fcuHeader.Number.Uint64(), "gas", fcuHeader.GasUsed}
	if txnum != 0 {
		logArgs = append(logArgs, "txnum", txnum)
	}
	logArgs = append(logArgs, "age", common.PrettyAge(time.Unix(int64(fcuHeader.Time), 0)),
		"execution", common.Round(blockTimings[BlockTimingsValidationIndex], 0))

	if !debug {
		totalTime := blockTimings[BlockTimingsValidationIndex]
		if !e.syncCfg.ParallelStateFlushing {
			totalTime += blockTimings[BlockTimingsFlushExtendingFork]
		}
		gasUsedMgas := float64(fcuHeader.GasUsed) / 1e6
		mgasPerSec := gasUsedMgas / totalTime.Seconds()
		metrics.ChainTipMgasPerSec.Add(mgasPerSec)

		const blockRange = 30 // ~1 hour
		const alpha = 2.0 / (blockRange + 1)

		// Gas-weighted EWMA: accumulate gas and time separately.
		// Near-empty blocks contribute tiny values to both, so they barely move the ratio.
		e.accumGasMgas = alpha*gasUsedMgas + (1-alpha)*e.accumGasMgas
		e.accumTimeSec = alpha*totalTime.Seconds() + (1-alpha)*e.accumTimeSec
		avgMgasSec := e.accumGasMgas / e.accumTimeSec
		// if mgasPerSec or avgMgasSec are 0, Inf or -Inf, do not log it but dont return either
		if mgasPerSec > 0 && mgasPerSec != math.Inf(1) && avgMgasSec > 0 && avgMgasSec != math.Inf(1) {
			logArgs = append(logArgs, "mgas/s", fmt.Sprintf("%.2f", mgasPerSec), "avg mgas/s", fmt.Sprintf("%.2f", avgMgasSec))
		}
	}

	logArgs = append(logArgs, "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))

	dbgLevel := log.LvlInfo
	if debug {
		dbgLevel = log.LvlDebug
	}
	e.logger.Log(dbgLevel, msg, logArgs...)
}

func (e *ExecModule) emitBlockMetrics(blockHash common.Hash, blockTimings BlockTimings, persist time.Duration, headNum, finishProgressBefore uint64, mergedExtendingFork bool) {
	if e.forkValidator == nil {
		return
	}
	rec := e.forkValidator.TakeBlockMetrics(blockHash)
	// Without the merge the block is re-executed by RunLoop, so the cached
	// record describes a run whose state was discarded.
	if rec == nil || !mergedExtendingFork || headNum != finishProgressBefore+1 {
		return
	}
	rec.Commit = blockTimings[BlockTimingsFlushExtendingFork] + persist
	blockmetrics.Emit(e.logger, common.Deref(e.syncCfg.SlowBlockThreshold), rec)
}
