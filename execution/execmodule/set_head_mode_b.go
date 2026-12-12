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
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
)

// modeBQuiescenceTimeout bounds how long SetHead's mode B path will
// wait for the ExecModule to become quiescent (no SharedDomains in
// flight). Long enough that any in-flight forward-execution stage
// finishes flushing; short enough that a wedged pipeline surfaces
// rather than hanging forever. See
// docs/plans/20260525-admin-sethead-unwind-design.md.
//
// Sized to match modeBBuildQuiescenceTimeout: mode-B's two
// quiescence waits run back-to-back on the same operation, so
// mismatched budgets give the operator two different failure modes to
// diagnose. Configurable via ERIGON_MODE_B_QUIESCENCE_TIMEOUT for
// tuning under heavier ingest loads.
var modeBQuiescenceTimeout = dbg.EnvDuration("ERIGON_MODE_B_QUIESCENCE_TIMEOUT", 5*time.Minute)

// modeBQuiescencePoll is the polling interval for the quiescence
// wait. Small enough that the wait usually terminates almost as soon
// as the in-flight SharedDomains is released.
const modeBQuiescencePoll = 50 * time.Millisecond

// modeBRetireCancelTimeout bounds how long SetHead waits for a
// cancelled retire goroutine to drain. Retire's per-file work checks
// ctx.Done on a coarse cadence (between segment rebuilds), so the
// timeout is comfortably above one segment's typical build window.
const modeBRetireCancelTimeout = 60 * time.Second

// modeBBuildQuiescenceTimeout caps the wait for in-flight Aggregator
// build+merge to drain before mode-B starts. Sized to cover the
// step-crossing build case: a mode_a2 that lands within seconds of a
// step boundary kicks off a full step-file build in the background,
// which for a heavy step (hundreds of thousands of branches) can
// exceed several minutes. Mode-B setHead arriving in that window then
// waits for the build to finish. Configurable via
// ERIGON_MODE_B_BUILD_QUIESCENCE_TIMEOUT for tuning under heavier
// ingest loads (see modeBQuiescenceTimeout above for the sibling knob).
var modeBBuildQuiescenceTimeout = dbg.EnvDuration("ERIGON_MODE_B_BUILD_QUIESCENCE_TIMEOUT", 15*time.Minute)

// setHeadModeB runs the past-diffset admin unwind path. Entered when
// targetBlock < minUnwindableBlock AND the chain is aligned-mode AND
// an Unwinder is wired. Delegates the storage-layer + DB-reset
// sub-ops to the Unwinder, which in production is the
// *storage.Provider adapter.
//
// Caller has already begun the temporal RW tx; this method does not
// commit it (the Unwinder owns the commit for now). The caller
// (SetHead) returns the Unwinder's error verbatim.
func (e *ExecModule) setHeadModeB(ctx context.Context, tx kv.TemporalRwTx, targetBlock, currentHead uint64) error {
	// Tell engine-API consumers (Caplin / external CL) we're SYNCING
	// for the duration of the unwind so they hold off pushing fresh
	// FCU events. The flag is cleared on every exit path — success
	// (after tx.Commit) and every error before it.
	e.adminUnwindInProgress.Store(true)
	defer e.adminUnwindInProgress.Store(false)

	// Cancel any in-flight BlockRetire whose range crosses
	// targetBlock — that work is, by definition, producing
	// snapshot/.idx files for blocks the unwind is about to
	// remove. Skipping this leaves the indexer racing the unwind's
	// EthTx wipe (the recsplit-collision retry loop seen in iter 3
	// of the 5-iter soak 2026-06-14).
	if err := e.quiesceRetireIfPastTarget(targetBlock); err != nil {
		e.unwinder.AbortUnwind()
		return fmt.Errorf("SetHead mode B: %w", err)
	}

	if err := e.waitForQuiescence(ctx); err != nil {
		// Quiescence failure: Unwind never ran, nothing was staged,
		// AbortUnwind is a no-op but called for symmetry.
		e.unwinder.AbortUnwind()
		return fmt.Errorf("SetHead mode B: %w", err)
	}

	// Engine is threaded in so Provider.Unwind can run the partial-block
	// re-exec path internally when a mid-block step cut is detected.
	args := UnwindArgs{Tx: tx, Engine: e.engine}

	unwindToTxNum, unwindToTxNumErr := e.blockReader.TxnumReader().Max(ctx, tx, targetBlock)
	if unwindToTxNumErr != nil {
		e.unwinder.AbortUnwind()
		return fmt.Errorf("SetHead mode B: resolve target txNum: %w", unwindToTxNumErr)
	}

	// The frontier drops in phases - the trim stages it, FinalizeUnwind below
	// makes it visible after the commit - so the cache is invalidated and the
	// assert lifted across all of them, every early return included.
	defer execctx.UnwindStateCache(e.db, e.stateCache, unwindToTxNum)()

	if err := e.unwinder.Unwind(ctx, targetBlock, args); err != nil {
		// Unwind staged FS / inventory / network ops up to the point
		// of failure (snapshot-trim runs first, so a failure in
		// ensureCommitmentAtBlock / WipeWritableShadowPast leaves
		// trim staged). Abort drops them — no FS or network mutations.
		e.unwinder.AbortUnwind()
		return fmt.Errorf("SetHead mode B (unwind %d → %d): %w", currentHead, targetBlock, err)
	}

	// Resolve the target canonical hash before commit — the RwTx
	// becomes invalid post-commit and the txpool dispatch below needs
	// it to look up the target header.
	targetHash, _, targetHashErr := e.blockReader.CanonicalHash(ctx, tx, targetBlock)

	// Commit the unwind. Without this the outer SetHead's deferred
	// tx.Rollback reverts every DB change Provider.Unwind made —
	// head pointers, TxNums truncation, canonical-hash cleanup,
	// writable-shadow wipe. Mode A's analog commit lives at the end
	// of SetHead (set_head.go:164) but mode B returns from a branch
	// above that, so the commit has to land here.
	if err := tx.Commit(); err != nil {
		// Commit failed: tx fully rolled back. Drop the staged
		// trim ops so the datadir is unchanged and retriable.
		e.unwinder.AbortUnwind()
		return fmt.Errorf("SetHead mode B (unwind %d → %d): commit: %w", currentHead, targetBlock, err)
	}

	// Tx is durable, so the pool's view of the chain is now wrong.
	// Signal it through the same StateChangeBatch{UNWIND} path mode-A
	// uses (see set_head.go), before the deferred ops below: those take
	// minutes on a deep unwind, and for all of them the pool would be
	// serving and gossiping txns the target state cannot validate.
	switch {
	case targetHashErr != nil:
		e.logger.Warn("SetHead mode B: cannot resolve target hash for dispatch (chain state was still committed)", "err", targetHashErr, "targetBlock", targetBlock)
	case targetHash == (common.Hash{}):
		e.logger.Warn("SetHead mode B: no canonical hash for target (chain state was still committed)", "targetBlock", targetBlock)
	default:
		if err := e.dispatchUnwindNotifications(ctx, currentHead, targetBlock, targetHash); err != nil {
			e.logger.Warn("SetHead mode B: dispatchUnwindNotifications failed (chain state was still committed)", "err", err, "targetBlock", targetBlock)
		}
	}

	// Execute the deferred FS / inventory / network ops. Errors here are
	// best-effort (chain head has already moved; a stale torrent or
	// undeleted .seg leftover is recoverable, not corrupting). The
	// Unwinder logs internally on partial failure.
	if err := e.unwinder.FinalizeUnwind(); err != nil {
		e.logger.Warn("SetHead mode B: FinalizeUnwind returned an error (tx already committed)", "err", err, "targetBlock", targetBlock)
	}
	// Shallow mode-B (target > frozen tip) doesn't trim any snapshot
	// files — everything above target is in MDBX only. Signalling
	// snapshot reconciliation in that case fires OtterSync's 2-min
	// P2P manifest wait for nothing, holding the semaphore while
	// Caplin's BlockCollector inserts time out. Only signal when the
	// unwind actually crossed the frozen tip.
	if targetBlock <= e.blockReader.FrozenBlocks() {
		e.pipelineExecutor.SignalSnapshotReconcileNeeded()
	}
	e.publishUnwindCompleted(targetBlock, currentHead)
	return nil
}

// quiesceRetireIfPastTarget cancels an in-flight BlockRetire whose
// scheduled range crosses targetBlock. The unwind is about to remove
// every block above targetBlock, so retire's outputs above the cap
// are wasted work — letting them finish also lets the indexer race
// the unwind's EthTx wipe (recsplit-collision retry loop, inv_extras
// orphans). If retire is idle, its range is entirely below the
// target, or no handle is wired, this is a clean no-op.
func (e *ExecModule) quiesceRetireIfPastTarget(targetBlock uint64) error {
	if e.blockRetire == nil {
		return nil
	}
	if !e.blockRetire.Working() {
		return nil
	}
	if e.blockRetire.MaxScheduledBlock() <= targetBlock {
		return nil
	}
	if e.logger != nil {
		e.logger.Info("[setHead] cancelling in-flight BlockRetire (range past unwind target)",
			"targetBlock", targetBlock,
			"retireMaxScheduledBlock", e.blockRetire.MaxScheduledBlock(),
			"timeout", modeBRetireCancelTimeout)
	}
	if err := e.blockRetire.CancelInFlight(modeBRetireCancelTimeout); err != nil {
		return fmt.Errorf("cancel in-flight BlockRetire: %w", err)
	}
	// CancelInFlight succeeded — retire goroutine drained. Any .seg
	// files retire wrote before its .torrent build step was
	// interrupted now sit orphaned on disk (no .torrent, never
	// reached Inventory). Clean them up before Provider.Unwind's
	// preflight check sees them; otherwise findInventoryOrphansPastBlock
	// refuses on the residue we just produced.
	removed, err := e.blockRetire.CleanOrphanSegsPastTarget(targetBlock)
	if err != nil {
		return fmt.Errorf("clean orphan retire output past target: %w", err)
	}
	if len(removed) > 0 && e.logger != nil {
		e.logger.Info("[setHead] cleaned post-cancel retire orphans past target",
			"targetBlock", targetBlock, "removed", len(removed), "files", removed)
	}
	return nil
}

// waitForQuiescence blocks until no SharedDomains is in flight or the
// bounded timeout expires. Mode B's precondition: no execution stage
// holds a live SharedDomains pointer that would clash with the DB
// reset.
//
// The caller already holds e.semaphore (acquired at SetHead entry),
// which serializes new SharedDomains creation by InsertBlocks /
// UpdateForkChoice. Any currentContext that survives the semaphore
// acquire is a stage that hasn't yet released; this method polls
// e.currentContext until it clears.
func (e *ExecModule) waitForQuiescence(ctx context.Context) error {
	waitCtx, cancel := context.WithTimeout(ctx, modeBQuiescenceTimeout)
	defer cancel()

	for {
		e.lock.RLock()
		quiescent := e.currentContext == nil
		e.lock.RUnlock()
		if quiescent {
			return nil
		}

		select {
		case <-time.After(modeBQuiescencePoll):
			// poll again
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("execution did not become quiescent within %s (currentContext is still set)", modeBQuiescenceTimeout)
		}
	}
}
