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
	"reflect"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/engineapi/engine_helpers"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// BlockAssembler is the DAG-driven L2 block-production hook. On such an L2, AssembleBlock defers to
// this instead of building from-scratch from the txpool: the implementation (the cocoon rollup driver)
// inserts a block-end MARKER carrying the CL's proposer attributes into the ordering layer and WAITS
// (bounded, inside the CL assembly delay) for it to appear in the committed stream — the consensus point
// at which every node agrees the block ends — then seals the already-pre-executed body (zero re-execution)
// and returns it. The interface lives in erigon and is implemented in cocoon (dependency inversion:
// erigon cannot import cocoon). See [[dag_start_end_system_tx]].
type BlockAssembler interface {
	// NewPayloadAttrs delivers the NEXT block's payload attributes (the CL builds them per slot from the head
	// beacon state, on EVERY client, not just the proposer) BEFORE AssembleBlock. It is what TRIGGERS the next
	// block's start of execution: the assembler opens that block on params.ParentHash and begins executing it
	// (header + block-start system tx + coinbase) under these attrs, instead of waiting for the build trigger to
	// hand them over. Non-blocking. params carries the parent (head) and the attrs.
	NewPayloadAttrs(ctx context.Context, params *builder.Parameters) error
	// AssembleBlock inserts the block-end marker carrying params' attrs into the ordering layer and returns
	// IMMEDIATELY (non-blocking). Called from AssembleBlock, which must return a PayloadID promptly — the CL's
	// ForkChoiceUpdate blocks on it, so it cannot wait here for the DAG round trip.
	AssembleBlock(ctx context.Context, params *builder.Parameters) error
	// GetAssembledBlock blocks (bounded, the CL assembly delay) until the marker has committed and the block's
	// body is fully pre-executed + recorded as the extending-fork flashblock (so a follow-up assemblePreconfirmed
	// seals it with zero re-execution). Called from GetAssembledBlock, the GetPayload path — and CRUCIALLY the
	// caller must NOT hold the exec semaphore while awaiting, or the commits-handler PreExecute (which needs the
	// semaphore to record the body) deadlocks against it. Returns an error (non-fatal) if the marker does not
	// commit in time; the CL skips the slot and retries, and the retry adopts the block if it sealed meanwhile.
	GetAssembledBlock(ctx context.Context, params *builder.Parameters) error
}

// ProposalLookaheadObserver is a BlockAssembler told which upcoming slots this node's consensus layer proposes; each
// call replaces the previous set.
type ProposalLookaheadObserver interface {
	ProposalLookaheadUpdated(ctx context.Context, proposals []builder.Proposal) error
}

// CommitOrderAssembler is a BlockAssembler whose ordering layer fixes the order of every round's transactions;
// when it reports true, a round is judged in the order offered and a gapped nonce is decided against.
type CommitOrderAssembler interface {
	CommitOrderExecution() bool
}

// SetBlockAssembler installs the DAG-L2 boundary assembler (see BlockAssembler). Called at wiring
// time by the cocoon node for a chain whose builder is the incremental/DAG model.
func (e *ExecModule) SetBlockAssembler(ba BlockAssembler) {
	e.blockAssembler = ba
	co, ok := ba.(CommitOrderAssembler)
	e.flash.mu.Lock()
	e.flash.commitOrder = ok && co.CommitOrderExecution()
	e.flash.mu.Unlock()
}

// NewPayloadAttrs forwards the CL-delivered next-block payload attributes to the DAG boundary assembler so it
// can open the block and start executing it ahead of AssembleBlock. Thin passthrough — the assembler (cocoon
// driver) records the attrs and drives its own pre-execution; the exec semaphore is NOT held here (the record
// is non-blocking and the drain that follows acquires the semaphore itself). No-op when no assembler is set.
func (e *ExecModule) NewPayloadAttrs(ctx context.Context, params *builder.Parameters) error {
	if e.blockAssembler == nil {
		return nil
	}
	return e.blockAssembler.NewPayloadAttrs(ctx, params)
}

// ProposalLookaheadUpdated validates an EIP-8449 lookahead and hands it to an assembler that observes it.
func (e *ExecModule) ProposalLookaheadUpdated(ctx context.Context, proposals []builder.Proposal) error {
	if err := builder.ValidateLookahead(proposals); err != nil {
		return err
	}
	if obs, ok := e.blockAssembler.(ProposalLookaheadObserver); ok {
		return obs.ProposalLookaheadUpdated(ctx, proposals)
	}
	return nil
}

func (e *ExecModule) InclusionList(ctx context.Context) (types.Transactions, error) {
	if e.inclusionListFunc == nil {
		return nil, errors.New("inclusion list building is not available")
	}
	return e.inclusionListFunc(ctx)
}

func (e *ExecModule) checkWithdrawalsPresence(time uint64, withdrawals []*types.Withdrawal) error {
	if !e.config.IsShanghai(time) && withdrawals != nil {
		return &rpc.InvalidParamsError{Message: "withdrawals before shanghai"}
	}
	if e.config.IsShanghai(time) && withdrawals == nil {
		return &rpc.InvalidParamsError{Message: "missing withdrawals list"}
	}
	return nil
}

// buildDuration returns how long a payload builder may run before it stops itself.
//
// A consensus layer may send payload attributes well ahead of the slot the payload is for and then
// call getPayload against the cached payload id, without sending fresh attributes. A builder that
// stops before that slot hands back a payload missing every transaction that arrived in between, so
// build until shortly into the target slot, derived from the payload's own timestamp. The floor
// leaves a late request no worse off than a fixed budget; the cap stops an implausible timestamp
// from pinning a builder and its resources.
func buildDuration(payloadTimestamp uint64, now time.Time, secondsPerSlot uint64) time.Duration {
	slot := time.Duration(secondsPerSlot) * time.Second
	// Reject beyond the cap horizon before converting: a large enough timestamp overflows
	// time.Unix and lands in the past, which would take the floor instead of the cap.
	horizon := now.Add(2 * slot)
	if payloadTimestamp > uint64(max(horizon.Unix(), 0)) {
		return 2 * slot
	}
	d := time.Unix(int64(payloadTimestamp), 0).Add(slot / 3).Sub(now)
	return min(max(d, slot/4), 2*slot)
}

// stopGraceDuration returns how long a builder that reached its budget may take to finish up - the
// transaction in flight, the packing tail, payload finalization - before it is taken as stuck and
// discarded.
func stopGraceDuration(secondsPerSlot uint64) time.Duration {
	return time.Duration(secondsPerSlot) * time.Second / 2
}

// sameBuildRequest reports whether a request is asking for the payload another one is already
// building. A custom transaction provider is never treated as the same request: it is stateful and
// hands its transactions over once, so a second request carrying one is not asking for what the
// first is building, and comparing the provider itself would read fields the running build writes.
func sameBuildRequest(previous, current *builder.Parameters) bool {
	if previous == nil || current == nil {
		return false
	}
	if previous.CustomTxnProvider != nil || current.CustomTxnProvider != nil {
		return false
	}
	// The payload id is this module's to assign, so it is not part of the question, and comparing
	// copies keeps the caller's parameters out of it.
	withoutID := func(p *builder.Parameters) builder.Parameters {
		stripped := *p
		stripped.PayloadId = 0
		return stripped
	}
	previousWithoutID, currentWithoutID := withoutID(previous), withoutID(current)
	return reflect.DeepEqual(&previousWithoutID, &currentWithoutID)
}

// builderEntry keeps a builder with the immutable parameters it was created for, so the two cannot
// drift apart and eviction can drop the timestamp index without scanning it.
type builderEntry struct {
	builder *builder.BlockBuilder
	params  *builder.Parameters
}

// isIndexedFor reports whether the timestamp index still resolves to this entry, which is what has
// to be cleaned up when the entry goes.
func (e *ExecModule) isIndexedFor(id uint64, entry *builderEntry) bool {
	return entry != nil && entry.params != nil && e.buildersByTimestamp[entry.params.Timestamp] == id
}

// isLiveProposalTarget reports whether an entry is what a proposal is still waiting on: the builder
// its timestamp resolves to, for a slot that has not passed. Being indexed is not enough on its own,
// because every slot has its own timestamp and successful entries stay indexed: protecting all of
// them would mean never evicting anything.
func (e *ExecModule) isLiveProposalTarget(id uint64, entry *builderEntry, now time.Time) bool {
	if !e.isIndexedFor(id, entry) {
		return false
	}
	// A builder that can no longer produce is not worth protecting, however live its slot.
	if entry.builder == nil || entry.builder.Failed() || entry.builder.Discarded() {
		return false
	}
	// Compared as seconds rather than times, so an implausible timestamp wraps into "not live"
	// instead of overflowing into the past.
	nowSeconds := uint64(max(now.Unix(), 0))
	slotSeconds := e.config.SecondsPerSlot()
	timestamp := entry.params.Timestamp
	return timestamp+slotSeconds > nowSeconds && timestamp <= nowSeconds+2*slotSeconds
}

// dropBuilder removes and discards a builder.
func (e *ExecModule) dropBuilder(id uint64, entry *builderEntry) {
	if entry != nil {
		if e.isIndexedFor(id, entry) {
			delete(e.buildersByTimestamp, entry.params.Timestamp)
		}
		if entry.builder != nil {
			entry.builder.Discard()
		}
	}
	delete(e.builders, id)
}

// evictOldBuilders makes room for one builder by dropping the oldest entries, except those a live
// proposal is still waiting on.
func (e *ExecModule) evictOldBuilders() {
	remaining := len(e.builders) - engine_helpers.MaxBuilders + 1
	if remaining <= 0 {
		return
	}
	now := time.Now()
	for _, id := range common.SortedKeys(e.builders) {
		if remaining <= 0 {
			return
		}
		entry := e.builders[id]
		if e.isLiveProposalTarget(id, entry, now) {
			continue
		}
		e.dropBuilder(id, entry)
		remaining--
	}
}

// AssembleBlock begins building the block for these attributes and returns its payload id.
//
// ASSEMBLY HAS ITS OWN DOMAIN. It generates a NEW block: it rewrites no state and needs nothing but its
// parent, so it must not queue behind validation. One assembly at a time is the only exclusion it needs,
// and that is what assembleMu gives it. The module semaphore — the pipeline Sync and FCU state — is taken
// only by the two paths that genuinely reach into that state: the re-anchor, and the from-scratch builder.
//
// ⚠ IT USED TO TAKE THE MODULE SEMAPHORE FOR THE WHOLE CALL, AND EVERY WAY OF DOING SO WAS WRONG.
// As TryAcquire it REFUSED: the Busy return becomes "execution data is still syncing" in
// ChainReaderWriterEth1, which fails the proposal and loses the slot. Measured on live363-365, a THIRD of
// all assembles were refused on an IDLE chain (36 of 57 blocks), every one of them to updateForkChoice —
// the plain head/safe/finalized FCU the CL issues immediately before this one, so they contend by
// construction. Switched to Acquire it BLOCKED instead: live367 measured the FCU-with-attributes at p50
// 733ms and max 7,225ms, waiting behind SealBlock holds of 2.2-3.7s.
//
// On a 12-second slot a 3-second hold is a quarter of the slot and invisible, which is why this survives
// upstream. On a 2-second slot it is the whole slot, and a lost slot leaves the execution layer building
// under attributes nothing re-issues — the multi-second case-3 re-executions.
//
// The same mistake was fixed once before in the other direction: a pre-exec round held this semaphore, so
// AssembleBlock refused whenever one ran (live328: 115 "failed to produce execution payload" in two
// minutes). It was fixed by giving rounds their own domain (roundMu), not by making the refusal cheaper.
func (e *ExecModule) AssembleBlock(ctx context.Context, params *builder.Parameters) (AssembleBlockResult, error) {
	if err := ctx.Err(); err != nil {
		return AssembleBlockResult{}, err
	}
	if err := e.backgroundCtx.Err(); err != nil {
		return AssembleBlockResult{}, err
	}
	// ONE BLOCK AT A TIME. nextPayloadId is touched by this method alone, so this is the whole of the
	// exclusion assembly needs.
	e.assembleMu.Lock()
	defer e.assembleMu.Unlock()

	if err := e.checkWithdrawalsPresence(params.Timestamp, params.Withdrawals); err != nil {
		return AssembleBlockResult{}, err
	}

	// DAG-L2 BOUNDARY ASSEMBLE: on a DAG-driven L2 the CL's FCU-with-attributes does NOT build from-scratch
	// from the txpool. It inserts a block-end MARKER carrying these attrs into the ordering layer, then seals
	// the already-pre-executed body (zero re-execution). The marker carrying params gives attribute agreement
	// for free (pre-exec ran under these same attrs, sourced from this FCU). See [[dag_start_end_system_tx]].
	if e.blockAssembler != nil {
		e.pendingBlockMu.Lock()
		for previousID, previous := range e.pendingBlock {
			if sameBuildRequest(previous, params) {
				e.pendingBlockMu.Unlock()
				e.logger.Info("[ForkChoiceUpdated] duplicate build request")
				return AssembleBlockResult{PayloadID: previousID}, nil
			}
		}
		e.pendingBlockMu.Unlock()
		// RE-ANCHOR: if the CL is now building on a DIFFERENT parent than the in-progress flashblock was
		// opened on, Caplin accepted a new head — drop the stale fork and re-anchor the frontier to it. This
		// is the ONLY part of an assemble that reaches into fork-validator and module-context state, so it is
		// the only part that takes the semaphore, and only when it has work to do. In steady state the CL is
		// building on the parent we already hold and this does not run at all.
		if e.assembleNeedsReanchor(params) {
			if err := e.semaphore.Acquire(ctx, 1); err != nil {
				return AssembleBlockResult{}, err
			}
			e.semTake("AssembleBlock:reanchor")
			e.reanchorFrontierForBlockLocked(ctx, params)
			e.semDrop()
			e.semaphore.Release(1)
		}
		// Insert the block-end marker NOW (non-blocking) so it starts committing during the CL assembly
		// delay, and record the params so GetAssembledBlock can seal. MUST NOT wait here — the CL's
		// ForkChoiceUpdate blocks on AssembleBlock returning a PayloadID.
		if err := e.blockAssembler.AssembleBlock(ctx, params); err != nil {
			return AssembleBlockResult{}, err
		}
		e.nextPayloadId++
		ownedParams := params.Copy()
		ownedParams.PayloadId = e.nextPayloadId
		e.pendingBlockMu.Lock()
		e.pendingBlock[e.nextPayloadId] = ownedParams
		e.pendingBlockMu.Unlock()
		e.logger.Debug("[ForkChoiceUpdated] DAG boundary begun", "payload", e.nextPayloadId, "parent", params.ParentHash, "ts", params.Timestamp, "randao", params.PrevRandao)
		return AssembleBlockResult{PayloadID: e.nextPayloadId}, nil
	}

	// FROM-SCRATCH PATHS. These write e.builders and e.preconfirmedBlocks, which GetAssembledBlock also
	// reads under the semaphore, and assemblePreconfirmed seals from the fork validator — so from here down
	// the module semaphore is genuinely required.
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return AssembleBlockResult{}, err
	}
	defer e.semaphore.Release(1)
	e.semTake("AssembleBlock:builder")
	defer e.semDrop()

	// A stopped builder is still worth reusing: it holds the payload it was stopped for, which is
	// exactly what a repeated request is asking for. Only one that cannot produce - failed, or
	// discarded with its work still winding down - has to be passed over.
	for previousID, previous := range e.builders {
		if previous != nil && previous.params != nil && previous.params.Timestamp == params.Timestamp && previous.builder != nil &&
			!previous.builder.Failed() && !previous.builder.Discarded() {
			if sameBuildRequest(previous.params, params) {
				e.buildersByTimestamp[params.Timestamp] = previousID
				e.logger.Info("[ForkChoiceUpdated] duplicate build request")
				return AssembleBlockResult{PayloadID: previousID}, nil
			}
		}
	}
	e.evictOldBuilders()

	e.nextPayloadId++
	ownedParams := params.Copy()
	ownedParams.PayloadId = e.nextPayloadId

	// PRECONFIRM VARIANT: if a preconfirm producer (op-stack sequencer) has accumulated a matching in-progress
	// flashblock in the fork validator, SEAL it synchronously and hand it back directly — no from-scratch build,
	// no body re-execution. Falls through to the builder when none.
	if br, ok, err := e.assemblePreconfirmed(ctx, ownedParams); err != nil {
		return AssembleBlockResult{}, err
	} else if ok {
		e.preconfirmedBlocks[e.nextPayloadId] = br
		e.logger.Info("[ForkChoiceUpdated] preconfirm assemble", "payload", e.nextPayloadId, "num", br.Block.NumberU64(), "hash", br.Block.Hash(), "txs", len(br.Block.Transactions()))
		return AssembleBlockResult{PayloadID: e.nextPayloadId}, nil
	}

	secondsPerSlot := e.config.SecondsPerSlot()
	maxBuildTime := buildDuration(params.Timestamp, time.Now(), secondsPerSlot)
	// Explicit lists use the request budget, independent of the payload timestamp.
	if ownedParams.RequireAllTransactions {
		if deadline, ok := ctx.Deadline(); ok {
			maxBuildTime = time.Until(deadline)
		}
	}
	e.builders[e.nextPayloadId] = &builderEntry{
		builder: builder.NewBlockBuilder(e.backgroundCtx, e.builderFunc, ownedParams,
			maxBuildTime, stopGraceDuration(secondsPerSlot)),
		params: ownedParams,
	}
	if ownedParams.RequireAllTransactions {
		context.AfterFunc(ctx, e.builders[e.nextPayloadId].builder.Discard)
	}
	e.buildersByTimestamp[params.Timestamp] = e.nextPayloadId
	e.logger.Debug("[ForkChoiceUpdated] BlockBuilder added", "payload", e.nextPayloadId)

	return AssembleBlockResult{PayloadID: e.nextPayloadId}, nil
}

// assembleNeedsReanchor reports whether the re-anchor has anything to do, so the common case can skip the
// module semaphore entirely. Conservative: any doubt returns true.
func (e *ExecModule) assembleNeedsReanchor(params *builder.Parameters) bool {
	fr := e.frontierHeader.Load()
	if fr == nil || fr.Hash() != params.ParentHash {
		return true
	}
	e.flash.mu.Lock()
	valid := e.flash.valid
	inProgressParent := e.flash.built.Parent
	e.flash.mu.Unlock()
	return valid && inProgressParent != params.ParentHash
}

// assemblePreconfirmed is the base-erigon PRECONFIRM assemble variant. When the fork validator holds a
// preconfirmed in-progress flashblock (the extending fork a preconfirm producer — op-stack sequencer or
// the DAG driver — accumulated via PreExecute) whose parent + attributes match the requested build, it
// SEALS that flashblock (the close runs block-end over the maintained SharedDomains → real
// Root/GasUsed/ReceiptHash/Bloom, ZERO body re-execution) and returns the finished block, then re-keys
// the extending fork to the sealed header so the follow-up FCU canonicalises it. Returns (block, true)
// on the preconfirm path; (nil, false) to fall back to the normal from-scratch builder (no matching
// preconfirmed block, or its attributes disagree with the FCU params). Caller MUST hold e.semaphore.
func (e *ExecModule) assemblePreconfirmed(ctx context.Context, params *builder.Parameters) (*types.BlockWithReceipts, bool, error) {
	oldHash, number, sd := e.preExec.Active()
	if sd == nil || oldHash == (common.Hash{}) {
		e.logger.Debug("assemblePreconfirmed: no block open — from-scratch builder", "reqParent", params.ParentHash)
		return nil, false, nil // no preconfirmed flashblock → from-scratch builder
	}
	// Read the in-progress header+body the rounds accumulated — from the generation's own overlay, not the module
	// context. That one is the canonical path's: a fork choice between the last round and the seal tears it down, and
	// a seal reading from it then found nothing to close (live43, block 1).
	ov := e.generationOverlay(oldHash, number)
	if ov == nil {
		e.logger.Debug("assemblePreconfirmed: in-progress block has no overlay — from-scratch builder", "reqParent", params.ParentHash)
		return nil, false, nil
	}
	roTx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, false, err
	}
	ov.UpdateTxn(roTx)
	inHdr, herr := e.blockReader.Header(ctx, ov, oldHash, number)
	var body *types.Body
	if herr == nil && inHdr != nil {
		body, herr = e.blockReader.BodyWithTransactions(ctx, ov, oldHash, number)
	}
	roTx.Rollback()
	if herr != nil {
		return nil, false, herr
	}
	if inHdr == nil || body == nil {
		e.logger.Debug("assemblePreconfirmed: in-progress header/body missing", "num", number, "oldHash", oldHash,
			"hdrNil", inHdr == nil, "bodyNil", body == nil)
		return nil, false, nil
	}
	// The preconfirmed block must be for THIS build (same parent) and must have accumulated under the same
	// proposer attributes the FCU supplies — otherwise the sealed header (in-progress header + output)
	// would be inconsistent with the requested block. Disagreement ⇒ fall back to the from-scratch builder.
	if inHdr.ParentHash != params.ParentHash || !preconfirmAttrsMatch(inHdr, params) {
		// Reaching here means the reconcile did not re-open the block under these attributes, so seal it
		// is not: the header would claim attributes the body was not executed under.
		e.logger.Warn("[execmodule] in-progress block does not match the requested attributes — from-scratch builder",
			"num", number, "parentOK", inHdr.ParentHash == params.ParentHash,
			"tsOK", inHdr.Time == params.Timestamp, "hdrTs", inHdr.Time, "reqTs", params.Timestamp,
			"randaoOK", inHdr.MixDigest == params.PrevRandao,
			"coinbaseOK", inHdr.Coinbase == params.SuggestedFeeRecipient,
			"hdrWdHash", inHdr.WithdrawalsHash, "reqWdHash", types.DeriveSha(types.Withdrawals(params.Withdrawals)))
		return nil, false, nil
	}

	// CLOSE (seal): block-end over the maintained SD → the output side, zero body re-execution.
	sealStart := time.Now()
	res, err := e.closePreExecutedLocked(ctx, oldHash, number)
	if err != nil {
		return nil, false, err
	}
	if res.ValidationStatus != ExecutionStatusSuccess {
		return nil, false, fmt.Errorf("assemblePreconfirmed: close status=%v err=%q", res.ValidationStatus, res.ValidationError)
	}
	if nTx := len(body.Transactions); nTx > 0 {
		el := time.Since(sealStart)
		// The SEAL contributes the block's authoritative per-tx GAS. It deliberately contributes NO time
		// sample: this measures the close, not the execution. The per-tx time the driver sizes its rounds
		// with comes from the pre-exec rounds themselves — see execCostWindow.
		e.execCost.recordSealGas(res.GasUsed, nTx)
		uqTime, uqGas := e.execCost.upperQuartile()
		e.logger.Debug("[TPS-seal] close", "block", number, "txs", nTx, "ms", el.Milliseconds(),
			"txPerSec", int(float64(nTx)/el.Seconds()),
			"usPerTx", el.Microseconds()/int64(nTx), "gasPerTx", res.GasUsed/uint64(nTx),
			"uqUsPerTx", uqTime.Microseconds(), "uqGasPerTx", uqGas, "gasUsed", res.GasUsed)
	}

	// Sealed header = the accumulated in-progress header + the computed output side.
	sealed := types.CopyHeader(inHdr)
	sealed.Root = res.ComputedRoot
	sealed.GasUsed = res.GasUsed
	sealed.ReceiptHash = res.ReceiptHash
	sealed.Bloom = res.Bloom
	var sidecar *types.BlockAccessListSidecar
	if sealed.BlockAccessListHash != nil {
		var h common.Hash
		if sidecar, h, err = accessListSidecar(res.BlockAccessList, sealed.GasLimit, len(body.Transactions)); err != nil {
			return nil, false, fmt.Errorf("assemblePreconfirmed: %w", err)
		}
		sealed.BlockAccessListHash = &h
	}

	// Receipts the close accumulated + restamped on the sealed SD (zero re-exec).
	var receipts types.Receipts
	if _, _, sealedSD := e.preExec.Active(); sealedSD != nil {
		receipts = sealedSD.FlashblockReceipts()
	}

	e.auditSealedBody(ctx, number, body.Transactions)

	block := types.NewBlockForAsembling(sealed, body.Transactions, nil, receipts, params.Withdrawals, sidecar)
	if got := block.Header(); got.Hash() != sealed.Hash() {
		e.logger.Warn("[execmodule] sealed block differs from the header it is recorded under", "number", number,
			"recorded", sealed.Hash(), "returned", got.Hash(),
			"txHashOK", got.TxHash == sealed.TxHash, "receiptHashOK", got.ReceiptHash == sealed.ReceiptHash,
			"bloomOK", got.Bloom == sealed.Bloom, "uncleOK", got.UncleHash == sealed.UncleHash,
			"withdrawalsOK", (got.WithdrawalsHash == nil) == (sealed.WithdrawalsHash == nil) &&
				(got.WithdrawalsHash == nil || *got.WithdrawalsHash == *sealed.WithdrawalsHash),
			"receipts", len(receipts), "closeReceipts", res.FlashblockReceiptCount, "txs", len(body.Transactions))
	}

	// newPayload ingest: re-key the extending fork to the sealed header so a subsequent FCU canonicalises it.
	if err := e.ingestSealedFlashblockLocked(ctx, sealed); err != nil {
		return nil, false, err
	}
	e.logger.Debug("[execmodule] preconfirm assemble: sealed preconfirmed flashblock",
		"number", number, "hash", sealed.Hash(), "root", sealed.Root, "gasUsed", sealed.GasUsed, "txs", len(body.Transactions))
	return &types.BlockWithReceipts{Block: block, Receipts: receipts, BlockAccessList: res.BlockAccessList}, true, nil
}

// ReconcileAttrs brings the open block into line with attributes that arrived AFTER it opened, while there
// is still a build window to pay for it in. It is the same reconcile the close runs, hoisted to the event
// that makes it necessary.
//
// MEASURED, live348: the close re-executed the accumulated body on 4 blocks and took 1506/2032/685/792ms
// doing it — each one exactly the interval between its "attrs changed" line and its [close-split] line.
// The work itself is unavoidable (every proposer attribute is execution-affecting, so a body accumulated
// under superseded attributes really is wrong), but the close is the one step that has to be constant
// time, and paying it there pushed the seal past the next slot, whose attributes then superseded ITS
// block: 4 in an unbroken chain. Run here, the close finds nothing to do.
func (e *ExecModule) ReconcileAttrs(ctx context.Context, params *builder.Parameters) error {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return err
	}
	defer e.semaphore.Release(1)
	e.semTake("ReconcileAttrs")
	defer e.semDrop()
	e.flash.mu.Lock()
	open := e.flash.valid
	built := e.flash.built
	e.flash.mu.Unlock()
	// Nothing open, or open under exactly these attributes: there is nothing to correct, and opening one
	// here would pre-empt the driver's own open.
	if !open || builtAttrsMatchParams(built, params) {
		return nil
	}
	start := time.Now()
	err := e.reconcileForAssembleLocked(ctx, params, false)
	e.logger.Warn("[attrs-early-reconcile] open block brought onto the new attrs", "block", built.Number,
		"tookMs", time.Since(start).Milliseconds(), "builtTs", built.Timestamp, "reqTs", params.Timestamp, "err", err)
	return err
}

// SealBlock turns the pre-executed in-progress flashblock into its final form and returns it.
//
// IT TAKES NO MODULE SEMAPHORE, BECAUSE A SEAL NEVER LEAVES PRE-EXEC SPACE. Every piece of it was read
// and checked:
//
//   - the header computation (assemblePreconfirmed -> closePreExecutedLocked) runs over the pre-executed
//     block's OWN in-memory SharedDomains and its generation overlay;
//   - the ingest (ingestSealedFlashblockLocked) re-keys that block from its provisional hash to its sealed
//     hash with targets = []kv.RwTx{ov}, the generation overlay alone — "Pre-exec space only. The canonical
//     path gets the sealed block when newPayload hands it over." It opens its OWN BeginTemporalRo precisely
//     so a torn-down module context cannot affect it;
//   - the abandon (abandonExtendingForkLocked) touches e.flash, e.preExec and the state cache, despite its
//     name: no fork validator, no module context.
//
// preexecute.go states the invariant the whole path relies on: "nothing is read from or written to the
// module context, which is the canonical flow's." So the only exclusion a seal needs is the block's own
// lifecycle, which is assembleMu — the same domain the assembly takes.
//
// ⚠ IT USED TO HOLD THE MODULE SEMAPHORE, AND SO QUEUED BEHIND A DATABASE COMMIT. The forkchoice path
// hands that semaphore to a BACKGROUND goroutine — "the background FCU commit/prune goroutines inherit the
// semaphore, releasing it only when their work is done" — so the lock outlives the FCU that took it.
// Measured on live369-371: the seal's own work is p50 32-40ms, while it waited max 7,540ms for the lock
// with ZERO other acquisitions during the wait. Narrowing the hold to the ingest alone was not enough —
// live371 moved the same cost into the work timer (workMs max 3,994ms) because the ingest still queued.
// An ephemeral block's header has no business waiting on the flush of a different, already-canonical one.
func (e *ExecModule) SealBlock(ctx context.Context, params *builder.Parameters, forceEmpty bool) (*types.BlockWithReceipts, error) {
	semStart := time.Now()
	e.assembleMu.Lock()
	defer e.assembleMu.Unlock()
	semWait := time.Since(semStart)
	if semWait > 200*time.Millisecond {
		e.logger.Warn("[seal-starved] seal waited for the assembly lock", "waitMs", semWait.Milliseconds())
	}
	workStart := time.Now()
	defer func() {
		if w := time.Since(workStart); semWait+w > 20*time.Millisecond {
			e.logger.Warn("[close-split] seal cost", "semWaitMs", semWait.Milliseconds(),
				"workMs", w.Milliseconds(), "forceEmpty", forceEmpty)
		}
	}()

	// RECONCILE (was sprawled driver-side, reading FlashblockState): ensure a pre-executed in-progress block for
	// params.ParentHash exists whose stamped proposer attrs match params, so assemblePreconfirmed can seal it.
	// forceEmpty (getPayload cut-off) drops the in-flight body and seals an EMPTY block instead.
	if err := e.reconcileForAssembleLocked(ctx, params, forceEmpty); err != nil {
		return nil, err
	}

	// ASSEMBLE (seal N): block-end over the maintained SD → the output side, ZERO body re-execution.
	br, ok, err := e.assemblePreconfirmed(ctx, params)
	if err != nil || !ok || br == nil {
		return nil, err
	}
	e.pendingBlockMu.Lock()
	e.preconfirmedByParent[params.ParentHash] = br
	e.pendingBlockMu.Unlock()
	sealedHdr := br.Block.Header()
	// Exec OWNS the frontier: the block just sealed is the head the successor flashblock chains onto.
	e.frontierHeader.Store(sealedHdr)

	// CLOSE the in-progress block: its body is now IN the sealed block, so there is nothing open any more.
	// The successor opens when its own attributes arrive. Leaving this set would make the next reconcile
	// believe the sealed block is still in progress and carry ITS body into the successor.
	e.flash.mu.Lock()
	e.flash.resetLocked(0)
	e.flash.mu.Unlock()

	// N+1 is NOT opened here. Every attribute a block opens under — timestamp, prevRandao, coinbase,
	// parentBeaconBlockRoot, withdrawals — is EXECUTION-affecting: the timestamp gates fork activation and
	// keys the EIP-4788 ring buffer, block-start writes the beacon root into state, PREVRANDAO and COINBASE
	// are opcodes, and withdrawals credit accounts. Opening under guesses (N's attrs, N's time + 1) therefore
	// produces a block whose STATE is wrong, not merely mislabelled — and it cannot be patched afterwards,
	// only re-executed. So the successor opens when its real attributes arrive, in NewPayloadAttrs.
	//
	// This used to be done here, under the same semaphore hold, so that no FCU could tear down N's
	// SharedDomains in the gap between the close and the open. That race is gone: pre-exec state lives in
	// its own space now and the FCU cannot reach it ([[preexec_validation_space_separation]]).
	e.logger.Debug("[execmodule] block sealed", "number", sealedHdr.Number.Uint64(), "hash", sealedHdr.Hash(),
		"parent", params.ParentHash)
	return br, nil
}

// reconcileForAssembleLocked ensures there is a pre-executed in-progress block for params whose stamped proposer
// attrs match params, so assemblePreconfirmed can seal it. It subsumes the driver's former FlashblockState-driven
// empty/stale-attrs handling: nothing pre-executed yet ⇒ open empty under params; an empty block eager-opened
// under provisional attrs at the previous seal whose attrs diverge from THESE CL attrs ⇒ abandon + reopen fresh
// (so block-start re-runs under the CL attrs and the sealed root matches a follower's re-execution). Caller MUST
// hold e.semaphore.
func (e *ExecModule) reconcileForAssembleLocked(ctx context.Context, params *builder.Parameters, forceEmpty bool) error {
	// The fork validator — not e.flash — is the authority on whether a block is actually open: it holds the
	// in-progress SharedDomains that assemblePreconfirmed seals from. The two can disagree, because a clear on
	// the fork validator (FCU cleanup, InsertBlocks) does NOT touch e.flash. Trusting e.flash alone then leaves
	// this reconcile believing a block is still open while its SD is gone, so nothing re-opens, the seal bails
	// "no extending fork", and — since that bail returns before SealBlock's open-N+1 step — every later assemble
	// bails the same way. Treat "no SD" as "not open" and re-open fresh (resetting the stale body, which
	// preExecuteFlashblockLocked would otherwise keep: it only auto-resets on a NEW block number).
	_, _, extSD := e.preExec.Active()

	e.flash.mu.Lock()
	if extSD == nil {
		e.flash.resetLocked(0)
	}
	recorded := e.flash.valid
	built := e.flash.built
	e.flash.mu.Unlock()

	// openUnderParams opens the block under params, re-executing body if given. Passing the accumulated body
	// back in is what makes a re-open under corrected attributes non-destructive: the txs are re-executed
	// under the right values instead of being dropped.
	// restore=true when a body is passed back in: those transactions were already accepted into this block,
	// so the re-open replays them verbatim rather than re-adjudicating them (see reopenFlashblockLocked).
	openUnderParams := func(body [][]byte) error {
		parent := e.frontierOrHead(ctx)
		if parent == nil {
			return fmt.Errorf("reconcileForAssembleLocked: no parent header to open on")
		}
		in := e.flashInputsForChild(parent, params, params.Timestamp)
		// The round domain is taken last: an outer operation may hold the semaphore here, and a round never waits for it.
		e.roundMu.Lock()
		_, _, vr, err := e.accumulateFlashblockLocked(ctx, in, body, len(body) > 0)
		e.roundMu.Unlock()
		if err != nil {
			return err
		}
		if vr.ValidationStatus != ExecutionStatusSuccess {
			return fmt.Errorf("reconcileForAssembleLocked: open status=%v txs=%d", vr.ValidationStatus, len(body))
		}
		return nil
	}

	// forceEmpty (getPayload cut-off path): the in-progress block could not be produced in time, so DROP whatever
	// is accumulated and seal an EMPTY block for params instead — abandon the in-flight fork (if any) and re-open
	// it empty. The dropped txs stay in the pool and re-feed later.
	if forceEmpty {
		if recorded {
			e.roundMu.Lock()
			e.abandonExtendingForkLocked()
			e.roundMu.Unlock()
		}
		return openUnderParams(nil)
	}

	switch {
	case !recorded:
		e.roundMu.Lock()
		e.frontierOntoParentLocked(ctx, params.ParentHash)
		e.roundMu.Unlock()
		return openUnderParams(nil)
	case built.Parent != params.ParentHash:
		e.roundMu.Lock()
		e.orphanOntoParentLocked(ctx, params.ParentHash)
		e.roundMu.Unlock()
		return openUnderParams(nil)
	case executionAttrsMatchParams(built, params):
		// Only the WITHDRAWALS differ. Alone among the payload attributes they do not affect transaction
		// execution: they credit accounts at block-end, after every transaction has run, and the flashblock
		// rounds skip block-end entirely (SetFlashblockAccumulating) so the close is the first and only place
		// they are applied. So the correct answer is to RE-STAMP the open block with the new list — not to
		// abandon its generation and re-execute a body whose execution is unaffected. Re-opening here cost a
		// full re-execution at every epoch boundary (measured: 146 transactions re-executed on one block),
		// which is exactly what the DAG-L2 seal exists to avoid.
		return e.restampWithdrawalsLocked(ctx, params)
	case !builtAttrsMatchParams(built, params):
		// The block is open under attributes that are no longer the ones being asked for — the CL missed a
		// slot, so the next slot's attributes describe this same block. They cannot be patched onto the
		// header: every one of them is execution-affecting, so the accumulated execution itself is wrong.
		// Re-open under the CL's attributes and re-execute the body, which costs one block-start plus the
		// txs so far. (This used to run only for an EMPTY block; a non-empty one was left alone, and then
		// the seal rejected it every slot thereafter — the block could never be produced.)
		e.roundMu.Lock()
		body := e.flashBodyCopy()
		var reqPbbr common.Hash
		if params.ParentBeaconBlockRoot != nil {
			reqPbbr = *params.ParentBeaconBlockRoot
		}
		e.logger.Info("[execmodule] attrs changed for the open block — re-opening", "block", e.flash.num, "txs", len(body),
			"builtTs", built.Timestamp, "reqTs", params.Timestamp,
			"builtRandao", built.PrevRandao, "reqRandao", params.PrevRandao,
			"builtCoinbase", built.FeeRecipient, "reqCoinbase", params.SuggestedFeeRecipient,
			"builtPbbr", built.ParentBeaconBlockRoot, "reqPbbr", reqPbbr)
		e.abandonExtendingForkLocked()
		e.frontierOntoParentLocked(ctx, params.ParentHash)
		e.roundMu.Unlock()
		return openUnderParams(body)
	default:
		return nil
	}
}

// flashBodyCopy returns a copy of the in-progress block's accumulated tx RLPs.
func (e *ExecModule) flashBodyCopy() [][]byte {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	return append([][]byte(nil), e.flash.body...)
}

// flashInputsForChild builds the FlashblockInputs for the child of parent, taking proposer attrs from params and
// the supplied timestamp; Number/GasLimit/BaseFee derive from the parent header (base fee via the consensus
// EIP-1559 rule so a follower's re-execution computes the identical header).
func (e *ExecModule) flashInputsForChild(parent *types.Header, params *builder.Parameters, timestamp uint64) FlashblockInputs {
	var pbbr common.Hash
	if params.ParentBeaconBlockRoot != nil {
		pbbr = *params.ParentBeaconBlockRoot
	}
	return FlashblockInputs{
		Parent:                parent.Hash(),
		Number:                parent.Number.Uint64() + 1,
		GasLimit:              parent.GasLimit,
		BaseFee:               *misc.CalcBaseFee(e.config, parent),
		Timestamp:             timestamp,
		PrevRandao:            params.PrevRandao,
		FeeRecipient:          params.SuggestedFeeRecipient,
		ParentBeaconBlockRoot: pbbr,
		Withdrawals:           params.Withdrawals,
		SlotNumber:            params.SlotNumber,
	}
}

// frontierOrHead returns the exec-owned run-ahead frontier, or the canonical current header when nothing has been
// sealed yet (bootstrap). Caller MUST hold e.semaphore (CurrentHeader itself does not take it).
func (e *ExecModule) frontierOrHead(ctx context.Context) *types.Header {
	if fr := e.frontierHeader.Load(); fr != nil {
		return fr
	}
	head, err := e.CurrentHeader(ctx)
	if err != nil {
		return nil
	}
	return head
}

// ExecCostUpperQuartile returns the running window's 75th-percentile per-tx execution TIME and per-tx GAS. The
// driver reads it to size the next batch it feeds into exec — time bound ≈ assembleTimeout/uqTime, with per-tx gas
// as the execution-measured cross-check for the txpool gas estimate. Returns (0,0) until the window has samples.
func (e *ExecModule) ExecCostUpperQuartile() (time.Duration, uint64) {
	if e.execCost == nil {
		return 0, 0
	}
	uqTime, uqGas := e.execCost.upperQuartile()
	// ⚠ PREFER THE PER-TRANSACTION SAMPLES. execCost's gas window takes ONE sample per sealed block — that
	// block's mean — so 64 samples is 64 BLOCKS, and a burst lasting ten or twenty of them never displaces
	// the idle blocks already in the window. Measured on live298 and live299 it reported the same value to
	// the last digit for an entire run, 1,001,635 and 1,512,066, while the loaded blocks it was describing
	// ran at 451,870 gas per transaction. The time window does not have this problem because it samples per
	// ROUND, many per block. gasOut samples per TRANSACTION, so it tracks a burst from inside it.
	if perTx := e.gasOut.perTxUpperQuartile(); perTx > 0 {
		uqGas = perTx
	}
	return uqTime, uqGas
}

// EffectiveGas reports what a transaction declaring askedGas should be SIZED at, given the gas the block has
// left. See gasOutturn.effective: the outturn while there is room, the declared maximum as the block fills.
func (e *ExecModule) EffectiveGas(askedGas, gasRoom, gasLimit uint64) uint64 {
	return e.gasOut.effective(askedGas, gasRoom, gasLimit)
}

// builtAttrsMatchParams reports whether an in-progress block's stamped inputs carry the same proposer attrs as
// params (Withdrawals are checked authoritatively by assemblePreconfirmed's WithdrawalsHash comparison).
func builtAttrsMatchParams(built FlashblockInputs, params *builder.Parameters) bool {
	if built.Timestamp != params.Timestamp || built.PrevRandao != params.PrevRandao || built.FeeRecipient != params.SuggestedFeeRecipient {
		return false
	}
	if (built.SlotNumber == nil) != (params.SlotNumber == nil) || (built.SlotNumber != nil && *built.SlotNumber != *params.SlotNumber) {
		return false
	}
	var pbbr common.Hash
	if params.ParentBeaconBlockRoot != nil {
		pbbr = *params.ParentBeaconBlockRoot
	}
	if built.ParentBeaconBlockRoot != pbbr {
		return false
	}
	// Withdrawals too, because the SEAL requires them to match (preconfirmAttrsMatch). Omitting them here
	// meant the reconcile saw nothing to correct and left the block open under the old list, and then the
	// seal rejected it and fell through to the from-scratch builder — which on a DAG-L2 has no body to build.
	// The payload was never produced and the slot was MISSED, on a single node with one proposer: one slot
	// every epoch, plus the next one, burnt by the retries. Two predicates deciding "do the attributes
	// match?" must decide it the same way.
	return types.DeriveSha(types.Withdrawals(built.Withdrawals)) == types.DeriveSha(types.Withdrawals(params.Withdrawals))
}

// FrontierHeader returns the exec-owned run-ahead frontier head — the last sealed block a newly-opening
// flashblock chains onto — or nil before the first seal. LOCK-FREE (atomic): safe to call while holding the
// exec semaphore, which AssembleBlock's anchor path does. This is the ownership move that removes the driver's
// ibMu-guarded d.frontier cache and the ibMu↔exec-semaphore deadlock.
func (e *ExecModule) FrontierHeader() *types.Header { return e.frontierHeader.Load() }

// PinPreconfirmed leases the pre-confirmed frontier for a query: the state as PRE-EXECUTED, which on
// this rollup runs AHEAD of the canonical head. It is what answers the `pending` block tag — the same
// convention OP Stack flashblocks use for a sub-block being built — so a client can see the effect of a
// transaction that has executed but whose block is not yet canonical. Reading the forkchoice head
// instead (RPC `latest`) returns state that LAGS execution, which for anything deciding on what just
// happened is not a stale answer but a wrong one.
//
// The returned release MUST be called when the query finishes. Until it is, the generation will not be
// closed even if retirement passes it.
func (e *ExecModule) PinPreconfirmed() (*execctx.SharedDomains, common.Hash, uint64, func(), bool) {
	if e == nil || e.preExec == nil {
		return nil, common.Hash{}, 0, nil, false
	}
	return e.preExec.PinActive()
}

// PreconfirmedSealed returns the blocks this node has sealed from pre-exec above `above` that are not yet canonical.
func (e *ExecModule) PreconfirmedSealed(above uint64) []rpchelper.PreconfirmedBlock {
	if e == nil || e.preExec == nil {
		return nil
	}
	return e.preExec.SealedAbove(above)
}

// PreconfirmedBody returns the in-progress block's transactions and the receipts they produced, in body
// order — the pre-confirmed block's OUTPUT, which exists only here: it has executed, so its receipts are
// real, but it has not committed, so nothing has written them anywhere a normal receipts lookup would
// find. The two are read under one lock and returned only if they agree in length and belong to `number`;
// a body and a receipt set caught mid-round would otherwise pair a transaction with another's receipt.
func (e *ExecModule) PreconfirmedBody(sd *execctx.SharedDomains, number uint64) (types.Transactions, types.Receipts, bool) {
	if e == nil || sd == nil {
		return nil, nil, false
	}
	e.flash.mu.Lock()
	num, valid := e.flash.num, e.flash.valid
	body := append([][]byte(nil), e.flash.body...)
	e.flash.mu.Unlock()
	if !valid || num != number {
		return nil, nil, false
	}
	receipts := sd.FlashblockReceipts()
	if len(receipts) != len(body) {
		return nil, nil, false
	}
	txs := make(types.Transactions, 0, len(body))
	for _, raw := range body {
		txn, err := types.DecodeTransaction(raw)
		if err != nil {
			return nil, nil, false
		}
		txs = append(txs, txn)
	}
	return txs, receipts, true
}

// reanchorFrontierForBlockLocked re-anchors the run-ahead frontier when the CL's FCU (AssembleBlock's params)
// builds on a DIFFERENT parent than the in-progress flashblock was opened on — Caplin accepted a new head
// (catch-up/reorg). It drops the stale in-progress fork and re-anchors the frontier to that accepted head, so the
// boundary opens FRESH on it. Abandoning is what makes a SAME-HEIGHT reorg safe (PreExecuteFlashblock only auto-
// resets its body on a NUMBER change). A parent BELOW the frontier orphans every block this node sealed above it.
// No in-progress block, or the CL still on the same parent ⇒ no-op. Caller (AssembleBlock)
// holds e.semaphore; this is the exec-internal replacement for the driver's former AnchorFrontier callback.
func (e *ExecModule) reanchorFrontierForBlockLocked(ctx context.Context, params *builder.Parameters) {
	e.roundMu.Lock()
	defer e.roundMu.Unlock()
	// The CL building on a block BELOW the frontier passed over the blocks this node sealed above it.
	if fr := e.frontierHeader.Load(); fr != nil && fr.Hash() != params.ParentHash {
		if parent := e.headerByHashLocked(ctx, params.ParentHash); parent != nil && parent.Number.Uint64() < fr.Number.Uint64() {
			e.orphanFromLocked(parent)
			return
		}
	}
	e.flash.mu.Lock()
	valid := e.flash.valid
	inProgressParent := e.flash.built.Parent
	e.flash.mu.Unlock()
	if !valid || inProgressParent == params.ParentHash {
		return
	}
	if fr := e.frontierHeader.Load(); fr == nil || fr.Hash() != params.ParentHash {
		if hdr := e.headerByHashLocked(ctx, params.ParentHash); hdr != nil {
			e.frontierHeader.Store(hdr)
		}
	}
	e.abandonExtendingForkLocked()
}

// orphanFromLocked discards every pre-executed block above parent, sealed or in progress: the consensus layer
// is building that height on parent instead, so they will never be part of the chain. What goes with them is
// their state, their maintained body and any sealed copy waiting for GetPayload — left behind, the height
// re-opens into the orphan's state and can never be produced again. Caller holds e.semaphore.
// orphanOntoParentLocked continues the frontier from parent, dropping what was built above it and this node's own sealed
// block at parent's height when that is not parent.
func (e *ExecModule) orphanOntoParentLocked(ctx context.Context, parentHash common.Hash) {
	parent := e.headerByHashLocked(ctx, parentHash)
	if parent == nil {
		return
	}
	from := parent.Number.Uint64() + 1
	if sibling := e.sealedAtLocked(ctx, parent.Number.Uint64()); sibling != nil && sibling.Hash() != parentHash {
		from = parent.Number.Uint64()
	}
	e.orphanAboveLocked(parent, from)
}

// frontierOntoParentLocked orphans onto parentHash when the frontier is another block.
func (e *ExecModule) frontierOntoParentLocked(ctx context.Context, parentHash common.Hash) {
	if frontier := e.frontierHeader.Load(); frontier != nil && frontier.Hash() != parentHash {
		e.orphanOntoParentLocked(ctx, parentHash)
	}
}

func (e *ExecModule) orphanFromLocked(parent *types.Header) {
	e.orphanAboveLocked(parent, parent.Number.Uint64()+1)
}

// orphanAboveLocked drops every pre-executed block from height `from` and continues the frontier from parent.
func (e *ExecModule) orphanAboveLocked(parent *types.Header, from uint64) {
	e.forkValidator.ReleaseOrphanedPreExec(from)
	dropped := e.preExec.DropFrom(from)
	e.flash.mu.Lock()
	e.flash.resetLocked(0)
	e.flash.mu.Unlock()
	e.pendingBlockMu.Lock()
	for k, br := range e.preconfirmedByParent {
		if br.Block.NumberU64() >= from {
			delete(e.preconfirmedByParent, k)
		}
	}
	e.pendingBlockMu.Unlock()
	e.frontierHeader.Store(parent)
	e.logger.Warn("[execmodule] pre-executed blocks orphaned — the consensus layer built on their parent",
		"parent", parent.Hash(), "from", from, "dropped", dropped)
}

// sealedAtLocked returns the block this node sealed at number on the frontier's chain, or nil when the frontier
// does not reach that height. Caller holds e.semaphore.
func (e *ExecModule) sealedAtLocked(ctx context.Context, number uint64) *types.Header {
	h := e.frontierHeader.Load()
	for h != nil && h.Number.Uint64() > number {
		h = e.headerByHashLocked(ctx, h.ParentHash)
	}
	if h == nil || h.Number.Uint64() != number {
		return nil
	}
	return h
}

// headerByHashLocked resolves a header by hash from the DB (canonical/sealed blocks). Returns nil when it can't
// be resolved (not yet persisted). Caller holds e.semaphore.
func (e *ExecModule) headerByHashLocked(ctx context.Context, hash common.Hash) *types.Header {
	tx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil
	}
	defer tx.Rollback()
	h, err := e.blockReader.HeaderByHash(ctx, tx, hash)
	if err != nil {
		return nil
	}
	return h
}

// abandonExtendingForkLocked discards the active pre-executed in-progress block so the next PreExecute re-opens
// it from a fresh SD (re-running block-start under corrected attrs). Caller MUST hold e.semaphore. It is exec-
// INTERNAL — the reconcile (SealBlock) and the boundary re-anchor (AssembleBlock) are its only callers, both
// already under the semaphore.
func (e *ExecModule) abandonExtendingForkLocked() {
	e.preExec.Abandon()
	// The driver re-opens the SAME block number FRESH after an abandon, so drop the maintained flashblock body
	// too — otherwise PreExecuteFlashblock (which only auto-resets on a NEW number) would keep the stale body.
	e.flash.mu.Lock()
	e.flash.resetLocked(0)
	e.flash.mu.Unlock()
}

// preconfirmAttrsMatch reports whether the accumulated in-progress header's proposer attributes equal the
// FCU params, so the sealed header (in-progress header + computed output) is consistent with the block
// the CL asked to assemble.
func preconfirmAttrsMatch(h *types.Header, params *builder.Parameters) bool {
	if h.Time != params.Timestamp || h.MixDigest != params.PrevRandao || h.Coinbase != params.SuggestedFeeRecipient {
		return false
	}
	if (h.ParentBeaconBlockRoot == nil) != (params.ParentBeaconBlockRoot == nil) {
		return false
	}
	if h.ParentBeaconBlockRoot != nil && params.ParentBeaconBlockRoot != nil && *h.ParentBeaconBlockRoot != *params.ParentBeaconBlockRoot {
		return false
	}
	wh := types.DeriveSha(types.Withdrawals(params.Withdrawals))
	if h.WithdrawalsHash == nil || *h.WithdrawalsHash != wh {
		return false
	}
	return true
}

// blockValue computes the expected value received by the fee recipient in wei.
func blockValue(br *types.BlockWithReceipts, baseFee *uint256.Int) *uint256.Int {
	blockValue := uint256.NewInt(0)
	txs := br.Block.Transactions()
	var gas, txValue uint256.Int
	for i := range txs {
		// Receipts can lag the tx list on some assembled-block paths (e.g. an L2 block surfaced
		// before its receipts are attached); indexing past them panicked and crashed block
		// production. blockValue is a reported fee-recipient value, not consensus state, so a
		// partial/zero value is safe — stop rather than fault the chain.
		if i >= len(br.Receipts) {
			break
		}
		gas.SetUint64(br.Receipts[i].GasUsed)

		effectiveTip := txs[i].GetEffectiveGasTip(baseFee)

		txValue.Mul(&gas, &effectiveTip)
		blockValue.Add(blockValue, &txValue)
	}
	return blockValue
}

func (e *ExecModule) GetAssembledBlock(ctx context.Context, payloadID uint64) (AssembledBlockResult, error) {
	if err := ctx.Err(); err != nil {
		return AssembledBlockResult{}, err
	}
	// DAG BOUNDARY: complete a boundary assemble whose marker was inserted (non-blocking) by AssembleBlock.
	// GetAssembledBlock FIRST, WITHOUT the semaphore — the commits-handler PreExecute needs the semaphore to
	// record the body, so holding it here would deadlock the wait. Then acquire the semaphore and seal via
	// assemblePreconfirmed (zero re-execution; the marker carried these attrs so its checks match).
	e.pendingBlockMu.Lock()
	params, isBlock := e.pendingBlock[payloadID]
	held := false
	if isBlock {
		// Sealed already, when a fork choice waited for it: the driver may have moved on from the block since.
		br, ok := e.preconfirmedByParent[params.ParentHash]
		held = ok && preconfirmAttrsMatch(br.Block.Header(), params)
	}
	e.pendingBlockMu.Unlock()
	if isBlock {
		// GetPayload just RETURNS the block the marker handler already sealed (SealBlock) — it does NOT
		// seal. GetAssembledBlock drives the DAG so the marker commits (and the commits handler seals+stores);
		// then the block is retrieved by its parent hash. The CL is riding behind the marker-driven close.
		var err error
		if !held {
			err = e.blockAssembler.GetAssembledBlock(ctx, params)
		}
		if err != nil {
			// Marker not committed in time (e.g. a quiet DAG at boot). Drop it and return no block — the CL
			// skips this slot and retries on the NEXT slot with a fresh boundary; if the marker committed
			// meanwhile, that retry's GetAssembledBlock adopts the already-sealed block. Not fatal.
			e.pendingBlockMu.Lock()
			delete(e.pendingBlock, payloadID)
			e.pendingBlockMu.Unlock()
			e.logger.Info("[GetPayload] DAG boundary not ready, skipping slot", "payload", payloadID, "err", err)
			return AssembledBlockResult{}, nil
		}
		e.pendingBlockMu.Lock()
		br, ready := e.preconfirmedByParent[params.ParentHash]
		stale := ready && !preconfirmAttrsMatch(br.Block.Header(), params)
		if stale {
			// Sealed on this parent for a slot that has passed. Serving it gets it rejected and loses it; drop
			// it here, and the height's next round orphans its state and re-opens under these attributes.
			delete(e.preconfirmedByParent, params.ParentHash)
			ready = false
		}
		if ready {
			delete(e.preconfirmedByParent, params.ParentHash)
			delete(e.pendingBlock, payloadID)
		}
		e.pendingBlockMu.Unlock()
		if stale {
			e.logger.Warn("[GetPayload] sealed block was built for an earlier slot — not served", "payload", payloadID,
				"num", br.Block.NumberU64(), "sealedTs", br.Block.Time(), "slotTs", params.Timestamp)
			return AssembledBlockResult{}, nil
		}
		if !ready {
			// GetAssembledBlock returned but the commits handler has not stored the sealed block yet (a race at
			// the marker) — report not-ready so the CL retries GetPayload rather than skipping the slot.
			e.logger.Warn("[GetPayload] DAG boundary awaited but sealed block not yet stored", "payload", payloadID)
			return AssembledBlockResult{}, nil
		}
		e.logger.Debug("[GetPayload] DAG boundary retrieved (marker-sealed)", "payload", payloadID, "num", br.Block.NumberU64(), "hash", br.Block.Hash(), "txs", len(br.Block.Transactions()))
		return AssembledBlockResult{Block: br, BlockValue: blockValue(br, br.Block.Header().BaseFee)}, nil
	}

	if !e.semaphore.TryAcquire(1) {
		e.logger.Warn("[assemble-busy] GetAssembledBlock refused — module semaphore held", "heldBy", e.semHolderName(), "payload", payloadID)
		return AssembledBlockResult{Busy: true}, nil
	}
	defer e.semaphore.Release(1)
	e.semTake("GetAssembledBlock")
	defer e.semDrop()

	// PRECONFIRM VARIANT: a synchronously-sealed preconfirmed block is returned directly (no async builder).
	if br, ok := e.preconfirmedBlocks[payloadID]; ok {
		delete(e.preconfirmedBlocks, payloadID)
		return AssembledBlockResult{Block: br, BlockValue: blockValue(br, br.Block.Header().BaseFee)}, nil
	}

	entry, ok := e.builders[payloadID]
	if !ok || entry == nil || entry.builder == nil {
		return AssembledBlockResult{Unknown: true}, nil
	}
	blockWithReceipts, err := entry.builder.Stop(ctx)
	if errors.Is(err, builder.ErrDiscarded) {
		e.dropBuilder(payloadID, entry)
		return AssembledBlockResult{Unknown: true}, nil
	}
	if err != nil {
		// Stop reports the caller's wait expiring and the build's own failure through the same
		// error, and a build can fail with a context error of its own - a transaction provider
		// giving up, say. Only the builder knows which happened, so ask it rather than guess from
		// the error: a caller that gave up leaves a builder still worth collecting.
		if !entry.builder.Failed() {
			return AssembledBlockResult{}, err
		}
		// Keeping a failed entry would hand its latched error to every retry.
		e.dropBuilder(payloadID, entry)
		e.logger.Error("Failed to build PoS block", "err", err)
		return AssembledBlockResult{}, err
	}
	if blockWithReceipts == nil {
		return AssembledBlockResult{}, nil
	}

	header := blockWithReceipts.Block.Header()
	baseFee := header.BaseFee
	value := blockValue(blockWithReceipts, baseFee)

	return AssembledBlockResult{
		Block:      blockWithReceipts,
		BlockValue: value,
	}, nil
}

// executionAttrsMatchParams reports whether every EXECUTION-AFFECTING attribute of the open block already
// matches params, so the only possible difference is the withdrawals list. Timestamp gates fork activation
// and keys the EIP-4788 ring buffer, PrevRandao and Coinbase are opcodes, and the parent beacon root is
// written to state at block-start — all of them invalidate accumulated execution. Withdrawals do not.
func executionAttrsMatchParams(built FlashblockInputs, params *builder.Parameters) bool {
	if built.Timestamp != params.Timestamp || built.PrevRandao != params.PrevRandao || built.FeeRecipient != params.SuggestedFeeRecipient {
		return false
	}
	var pbbr common.Hash
	if params.ParentBeaconBlockRoot != nil {
		pbbr = *params.ParentBeaconBlockRoot
	}
	if built.ParentBeaconBlockRoot != pbbr {
		return false
	}
	// Execution-affecting attributes agree; report a difference only when the withdrawals actually differ,
	// so an unchanged block is left alone.
	return types.DeriveSha(types.Withdrawals(built.Withdrawals)) != types.DeriveSha(types.Withdrawals(params.Withdrawals))
}

// restampWithdrawalsLocked replaces the open block's withdrawals list and re-inserts it under the header that
// implies, WITHOUT touching its accumulated state. Nothing is re-executed: the SharedDomains, its txNum and
// its receipts are all untouched, and the close credits the new list at block-end. The generation is re-keyed
// to the new header hash so the seal reads the block it just wrote. Caller MUST hold e.semaphore.
func (e *ExecModule) restampWithdrawalsLocked(ctx context.Context, params *builder.Parameters) error {
	e.flash.mu.Lock()
	in := e.flash.built
	in.Withdrawals = params.Withdrawals
	body := append([][]byte(nil), e.flash.body...)
	num := e.flash.num
	e.flash.mu.Unlock()

	header := BuildFlashHeader(in, body, FlashblockOutputs{})
	hash := header.Hash()
	rawBlock := &types.RawBlock{Header: header, Body: &types.RawBody{Transactions: body, Withdrawals: in.Withdrawals}}
	// Into the generation's own overlay — the block is in pre-exec space.
	oldHash, _, sd := e.preExec.Active()
	if sd == nil || sd.BlockOverlay() == nil {
		return fmt.Errorf("restampWithdrawals: no block in progress for num=%d", num)
	}
	roTx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return fmt.Errorf("restampWithdrawals: begin ro: %w", err)
	}
	defer roTx.Rollback()
	sd.BlockOverlay().UpdateTxn(roTx)
	if err := e.writePreExecBlock(sd.BlockOverlay(), roTx, rawBlock); err != nil {
		return fmt.Errorf("restampWithdrawals: num=%d: %w", num, err)
	}
	// The generation's canonical bookkeeping has to move with the hash. isCanonicalHash reads canonical[number]
	// from this overlay, and the CLOSE's unwindToCommonCanonical uses it to decide whether the block is already
	// where the stages are. Left pointing at the PRE-re-stamp hash, the walk does not recognise this block,
	// settles on its parent, finds unwindPoint(0) != stage progress(N) and UNWINDS the block's accumulated state
	// away. The block-end then runs on the reverted state, so the block seals a body and receipts describing
	// transactions its own state transition never applied — and those transactions, still unapplied and still
	// pending, are included AGAIN in a later block. SealActive re-keys both rows for this same reason at the
	// seal; the re-stamp, which also re-hashes a block whose body has already executed, never did.
	// Read the row THIS overlay holds, not through the block reader: it is the row itself that went stale,
	// and a reader that can fall through to snapshots would hide that.
	canonBefore, _ := rawdb.ReadCanonicalHash(sd.BlockOverlay(), num)
	if err := pointCanonicalAt(sd.BlockOverlay(), hash, num); err != nil {
		return fmt.Errorf("restampWithdrawals: canonical num=%d: %w", num, err)
	}
	canonAfter, _ := rawdb.ReadCanonicalHash(sd.BlockOverlay(), num)
	// Two things are still unexplained live and this is where they would show: 221 re-stamps produced no
	// unwind at the close (so the row may already have named the new hash), and 4 unwinds had no re-stamp at
	// all. Record what the row said on each side of the move rather than inferring it afterwards.
	e.logger.Debug("[CANON-TRACE] re-stamp", "block", num, "oldHash", oldHash, "newHash", hash,
		"canonicalBefore", canonBefore, "canonicalAfter", canonAfter,
		"wasStale", canonBefore != hash, "movedToNew", canonAfter == hash, "bodyTxs", len(body))
	e.preExec.SetActiveHead(hash, num)

	e.flash.mu.Lock()
	if e.flash.num == num {
		e.flash.built = in
		e.flash.hash = hash
	}
	e.flash.mu.Unlock()
	e.logger.Info("[execmodule] withdrawals re-stamped on the open block (no re-execution)",
		"block", num, "txs", len(body), "withdrawals", len(in.Withdrawals))
	return nil
}

// sameProposerAttrs reports whether two sets of flashblock inputs carry the same EXECUTION-AFFECTING
// proposer attributes. Withdrawals are excluded deliberately: they credit accounts at block-end, after
// every transaction has run, so a changed list does not invalidate accumulated execution (it is re-stamped,
// see restampWithdrawalsLocked).
func sameProposerAttrs(a, b FlashblockInputs) bool {
	return a.Timestamp == b.Timestamp && a.PrevRandao == b.PrevRandao &&
		a.FeeRecipient == b.FeeRecipient && a.ParentBeaconBlockRoot == b.ParentBeaconBlockRoot
}
