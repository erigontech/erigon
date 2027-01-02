// Copyright 2026 The Erigon Authors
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
	"fmt"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func getLatestBlockNumber(tx kv.Tx) (uint64, error) {
	forkchoiceHeadHash := rawdb.ReadForkchoiceHead(tx)
	if forkchoiceHeadHash != (common.Hash{}) {
		forkchoiceHeadNum := rawdb.ReadHeaderNumber(tx, forkchoiceHeadHash)
		if forkchoiceHeadNum != nil {
			return *forkchoiceHeadNum, nil
		}
	}

	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, fmt.Errorf("getting latest block number: %w", err)
	}

	return blockNum, nil
}

// SetHead rewinds the local chain to the specified block number by unwinding
// all staged sync stages. This is the core implementation used by debug_setHead.
func (e *ExecModule) SetHead(ctx context.Context, targetBlock uint64) error {
	if err := e.refuseFrozenTarget(targetBlock); err != nil {
		return err
	}
	if e.blockRetire != nil {
		resumeRetire, err := e.blockRetire.SuspendRetire(ctx)
		if err != nil {
			return fmt.Errorf("suspend block retire: %w", err)
		}
		defer resumeRetire()
	}

	acquireCtx, acquireCancel := context.WithTimeout(ctx, 5*time.Second)
	defer acquireCancel()
	if err := e.semaphore.Acquire(acquireCtx, 1); err != nil {
		return fmt.Errorf("execution module is busy: %w", err)
	}
	defer e.semaphore.Release(1)

	e.resetMempoolWarmup()
	resumeReadAhead, err := e.suspendReadAhead(ctx)
	if err != nil {
		return fmt.Errorf("suspend read-ahead: %w", err)
	}
	defer resumeReadAhead()

	tx, err := e.db.BeginTemporalRw(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin rw transaction: %w", err)
	}
	defer tx.Rollback()

	// Get the current head block number
	currentHead, err := getLatestBlockNumber(tx)
	if err != nil {
		return fmt.Errorf("failed to get current head: %w", err)
	}

	if targetBlock > currentHead {
		return fmt.Errorf("cannot set head to a future block: target %d, current head %d", targetBlock, currentHead)
	}

	if targetBlock == currentHead {
		if !clearFinalityAbove(tx, targetBlock) {
			return nil
		}
		return tx.Commit()
	}

	// Check if we can unwind that far back
	minUnwindableBlock, err := rawtemporaldb.CanUnwindToBlockNum(tx)
	if err != nil {
		return fmt.Errorf("failed to check minimum unwindable block: %w", err)
	}
	if targetBlock < minUnwindableBlock {
		return fmt.Errorf("cannot unwind to block %d: minimum unwindable block is %d", targetBlock, minUnwindableBlock)
	}
	// The retire that SuspendRetire waited for may have frozen the target.
	if err := e.refuseFrozenTarget(targetBlock); err != nil {
		return err
	}

	// Verify the target block exists in the canonical chain
	targetHash, ok, err := e.blockReader.CanonicalHash(ctx, tx, targetBlock)
	if err != nil {
		return fmt.Errorf("failed to get canonical hash for block %d: %w", targetBlock, err)
	}
	if !ok {
		return fmt.Errorf("block %d not found in canonical chain", targetBlock)
	}

	// Create SharedDomains context for the unwind
	sd, err := execctx.NewSharedDomains(ctx, tx, e.logger)
	if err != nil {
		return fmt.Errorf("failed to create shared domains: %w", err)
	}
	defer sd.Close()

	// Wire the shared state cache so unwindExec3 invalidates it (epoch bump +
	// floor lower). Without this, the SD has no cache attached during the unwind,
	// so sd.Unwind's invalidation is a no-op, the cache keeps pre-unwind values,
	// and the next FCU re-execution reads them and computes a stale state root
	// (BadBlock). Mirrors ValidateChain/forkchoice.
	sd.SetStateCache(e.stateCache)

	// Pending notifications must follow the unwind's database commit outcome.
	var restoreStateChanges func()
	if e.accum != nil {
		restoreStateChanges = e.accum.Accumulator.Checkpoint()
	}
	defer func() {
		if restoreStateChanges != nil {
			restoreStateChanges()
		}
	}()

	// Set the unwind point and run the unwind
	if err := e.pipelineExecutor.UnwindTo(targetBlock, stagedsync.StagedUnwind, tx); err != nil {
		return fmt.Errorf("failed to set unwind point: %w", err)
	}

	e.hook.NotifySyncState(tx)

	if err := e.pipelineExecutor.RunUnwind(sd, tx); err != nil {
		return fmt.Errorf("failed to run unwind: %w", err)
	}

	// Truncate TxNums above the target block
	if err := rawdbv3.TxNums.Truncate(tx, targetBlock+1); err != nil {
		return fmt.Errorf("failed to truncate tx nums: %w", err)
	}

	// Remove stale canonical hashes above the target block
	if err := rawdb.TruncateCanonicalHash(tx, targetBlock+1, false); err != nil {
		return fmt.Errorf("failed to truncate canonical hashes: %w", err)
	}

	// Update the head block hash, head header hash, and forkchoice head
	rawdb.WriteHeadBlockHash(tx, targetHash)
	if err := rawdb.WriteHeadHeaderHash(tx, targetHash); err != nil {
		return fmt.Errorf("failed to write head header hash: %w", err)
	}
	rawdb.WriteForkchoiceHead(tx, targetHash)
	clearFinalityAbove(tx, targetBlock)

	// Update stage progress for headers and bodies
	if err := stages.SaveStageProgress(tx, stages.Headers, targetBlock); err != nil {
		return fmt.Errorf("failed to save headers stage progress: %w", err)
	}
	if err := stages.SaveStageProgress(tx, stages.Bodies, targetBlock); err != nil {
		return fmt.Errorf("failed to save bodies stage progress: %w", err)
	}
	if err := stages.SaveStageProgress(tx, stages.BlockHashes, targetBlock); err != nil {
		return fmt.Errorf("failed to save block hashes stage progress: %w", err)
	}

	// sd.Commit flushes + commits as one unit and applies the BranchCache only
	// after the commit succeeds, so a failed commit can't leave it poisoned.
	if err := sd.Commit(ctx, tx); err != nil {
		return fmt.Errorf("failed to commit shared domains: %w", err)
	}
	restoreStateChanges = nil
	if e.accum != nil && e.accum.RecentReceipts != nil {
		e.accum.RecentReceipts.Clear()
	}

	e.logger.Info("SetHead: successfully rewound chain", "targetBlock", targetBlock, "previousHead", currentHead)
	return nil
}

func (e *ExecModule) refuseFrozenTarget(targetBlock uint64) error {
	if frozen := e.blockReader.FrozenBlocks(); targetBlock < frozen {
		return fmt.Errorf("cannot unwind to block %d: blocks up to %d are in files", targetBlock, frozen)
	}
	return nil
}

// clearFinalityAbove clears the safe and finalized markers above head and reports whether it changed one.
func clearFinalityAbove(tx kv.RwTx, head uint64) bool {
	changed := false
	if safeNum := rawdb.ReadHeaderNumber(tx, rawdb.ReadForkchoiceSafe(tx)); safeNum != nil && *safeNum > head {
		rawdb.WriteForkchoiceSafe(tx, common.Hash{})
		changed = true
	}
	if rawdb.ReadForkchoiceFinalizedNum(tx) > head {
		rawdb.WriteForkchoiceFinalized(tx, common.Hash{})
		changed = true
	}
	return changed
}
