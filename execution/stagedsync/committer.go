package stagedsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// commitmentResult is the outcome of a single commitment computation.
type commitmentResult struct {
	blockNum   uint64
	blockHash  common.Hash
	txNum      uint64
	rootHash   []byte
	shadowRoot []byte
	stopped    map[kv.Domain]bool
	err        error
}

// commitComputeRequest tells the calculator to compute commitment now. It flows
// through the same channel as txResult/blockResult, so by the time it arrives
// all prior touches have been accumulated.
type commitComputeRequest struct{}

// pendingBlock is a blockRequest the calculator has received but not yet
// computed, together with the mode selected for it.
type pendingBlock struct {
	req    *blockRequest
	mode   calcMode
	failed bool
	// txSeen: the exec loop saves this execution's changeset before the block's
	// first txResult, replacing one an earlier execution left under the same hash.
	txSeen bool
}

// Tests use these counters to check which commitment path actually ran.
var (
	computedAheadCount atomic.Int64
	batchedBlockCount  atomic.Int64
)

var mxCommitmentShadowFolds = metrics.GetOrCreateCounter("commitment_shadow_folds_total")

// logNpPhases emits the per-block additive newPayload phase breakdown
// (stage/exec/commit/overlap/gap/residual) for perf attribution.
var logNpPhases = dbg.EnvBool("NEWPAYLOAD_PHASES", false)

// commitmentIntraBlockTxs > 0 enables mid-block commitment checkpoints every N
// txs for non-BAL blocks, overlapping the fold with execution (0 = off). It
// reuses the step-edge mid-block checkpoint path: fold the touches accumulated
// so far, leaving the block open so its block-end fold covers only the residual.
var commitmentIntraBlockTxs = dbg.EnvInt("COMMITMENT_INTRABLOCK_TXS", 0)

// ComputedAheadCountForTest reports the number of BAL compute-ahead computations
// performed so far; ResetComputedAheadForTest zeroes it. Test-only observability.
func ComputedAheadCountForTest() int64 { return computedAheadCount.Load() }
func ResetComputedAheadForTest()       { computedAheadCount.Store(0) }

// BatchedBlockCountForTest counts blocks whose commitment was still pending
// when the calculator reached the end of the next block.
func BatchedBlockCountForTest() int64 { return batchedBlockCount.Load() }

// commitmentCalculator receives the same txResult/blockResult stream as the
// apply loop (via a fan-out channel), accumulates key touches, and decides when
// to compute: in BatchCommitments mode it accumulates across blocks and computes
// only on a commitComputeRequest at batch boundaries; otherwise it computes at
// every blockResult. It owns its own commitment.Updates buffer and reads
// block-boundary state from sd.mem (the execLoop flushes before each blockResult).
type commitmentCalculator struct {
	doms        *execctx.SharedDomains
	db          kv.TemporalRoDB
	chainConfig *chain.Config
	logPrefix   string
	logger      log.Logger

	isForkValidation bool

	// logCommit emits the periodic commit log/gauges for the executor; nil disables
	// it. Called on this calculator's goroutine, serialized against the exec
	// goroutine's LogExecution by Progress.logMu.
	logCommit func(commitment.CommitProgress, kv.Domain)

	// lastCommitProgress is the trie's most recent per-round counters, captured by
	// recordProgress during compute; touched only on this calculator's goroutine.
	lastCommitProgress commitment.CommitProgress

	// updates is the calculator's OWN buffer — only this goroutine touches it.
	updates *commitment.Updates

	// spare is the other half of the compute buffer ring. handOffUpdates gives
	// updates to the compute for it to drain, and rotates this one in; the compute
	// drains synchronously, so by the next rotation the handed-off buffer is idle.
	spare *commitment.Updates

	feed               feedBuffer
	binFeed            *commitment.PBinFeed
	binOnly            bool
	shadowStopped      map[kv.Domain]bool
	onDualArmComplete  func(kv.Domain)
	bufferShadowParts  bool
	hexStopWindow      uint64
	finalizedBlockNum  uint64
	activationBlock    uint64
	hasActivationBlock bool
	blockReader        dbservices.FullBlockReader
	previousBlockTime  uint64

	branchPrefetch *branchPrefetcher

	prefetch   *commitment.Warmuper
	balBlock   bool
	hashAtFold bool

	// txsSinceCheckpoint counts txResults folded since the last mid-block
	// commitment checkpoint; drives commitmentIntraBlockTxs. Reset per block.
	txsSinceCheckpoint int

	// balUpdates is the per-block BAL fold buffer, Reset and reused across blocks
	// to avoid reallocating a fresh prefix-trie arena each block.
	balUpdates *commitment.Updates

	// prefetchFn warms the commitment trie readers for a touched plain key; nil
	// disables warmup. Called from accumulateTouched on this calculator's goroutine.
	prefetchFn func(plainKey []byte)

	// touched* are the key-only union the commitment path folds over: no
	// values are retained — emitTouched reads each value from the version map.
	// storageReset holds the accounts whose storage subtree a self-destruct or a contract
	// creation resets.
	touchedAccounts map[accounts.Address][]byte
	touchedStorage  map[accounts.Address]map[accounts.StorageKey][]byte
	storageReset    map[accounts.Address]struct{}
	// wipedAt holds, per account, the tx index of the destruct whose subtree reset an
	// earlier fold of this block emitted; a later fold must not wipe the slots written since.
	wipedAt      map[accounts.Address]int
	blockBase    state.StateReader
	blockBaseVM  *state.VersionMap
	baseAccounts map[accounts.Address]*accounts.Account
	baseErr      error
	// curVersionMap is the block currently being folded; compute reads it.
	curVersionMap *state.VersionMap

	// asOfReader serves emitTouched's committed-base reads and the compute methods'
	// fold/unfold sibling reads; its txNum advances at each block boundary.
	asOfReader *asOfStateReader

	// roTx is a persistent read-only transaction living for the calculator's lifetime.
	roTx kv.TemporalTx

	readAtNum    uint64
	readAtHash   common.Hash
	handoff      *commitTarget
	handoffMulti bool

	// lastBlockResult is the most recent block boundary, so compute
	// knows which block to compute for.
	lastBlockResult *blockResult

	// lastComputedBlock is the last computed block, avoiding duplicate
	// computation when a commitComputeRequest arrives after a per-block compute
	// already covered it.
	lastComputedBlock uint64

	// hasComputed disambiguates lastComputedBlock=0 (see forcePerBlockCompute).
	hasComputed bool

	computeErr error

	// in receives the same applyResult stream as the apply loop, plus
	// commitComputeRequest messages.
	in chan applyResult
	// blockRequests is the per-block heads-up channel — separate from `in`
	// so a blockRequest is never trapped behind a block's txResults.
	blockRequests chan *blockRequest
	// out publishes commitment roots.
	out chan commitmentResult

	// pending records the per-block mode from each blockRequest, keyed by block
	// number; cleared on the matching blockResult.
	pending map[uint64]*pendingBlock

	// firstBlockNum is the batch's first block, whose baseline the prior cycle
	// already committed, so its compute-ahead gate is open at once.
	firstBlockNum  uint64
	firstBlockTime uint64
	hasFirstBlock  bool

	// lastBlockResultSeen is the highest block whose blockResult has arrived. The
	// compute-ahead gate for block N is lastBlockResultSeen >= N-1: N-1's state
	// must be flushed to sd.mem before N's baseline reads.
	lastBlockResultSeen uint64
	hasSeenBlockResult  bool

	// computedAhead marks blocks already computed by computeBlockFromBAL so a
	// later blockResult(N) does not recompute them. balRoots holds each
	// BAL-driven root for the shadow-mode cross-check.
	computedAhead map[uint64]bool
	balRoots      map[uint64][]byte

	// signalCtx carries the stopCause; the calculator reads it (never its own
	// compute ctx) to cap compute-ahead at the batch's coalesce block, so a
	// clean-stop cancel never aborts an in-flight commitment.
	signalCtx context.Context

	// forcePerBlockCompute forces a ComputeCommitment at every block boundary,
	// mirroring serial. Per-block computation is required when changesets must be
	// generated (reorg support) or execution proofs kept, so each block's
	// changeset records only its own branch deltas; batch mode folds blocks
	// together and flushes merged updates into the last block's changeset, which
	// is wrong for per-block unwind. The genesis case (block 0) relies on the
	// separate hasComputed flag to distinguish "never computed" from "computed
	// genesis", else the first batch's genesis commitment is never written to sd.
	forcePerBlockCompute bool

	// perBlockFrom is the changeset window start: blocks >= it compute per-block
	// (their changesets must record per-block branch deltas), blocks below it
	// accumulate in batch mode. The last pre-window block triggers a transition
	// compute so no pre-window deltas leak into a window block's changeset.
	perBlockFrom uint64

	wg   sync.WaitGroup
	done chan struct{}
}

func newCommitmentCalculator(
	workCtx context.Context,
	signalCtx context.Context,
	doms *execctx.SharedDomains,
	db kv.TemporalRoDB,
	chainConfig *chain.Config,
	logPrefix string,
	logger log.Logger,
	forcePerBlockCompute bool,
	perBlockFrom uint64,
	in chan applyResult,
	blockRequests chan *blockRequest,
	out chan commitmentResult,
	drTemplate *state.LayeredDomainReader,
	logCommit func(commitment.CommitProgress, kv.Domain),
	spareQueue chan chan prefetchItem,
) (*commitmentCalculator, error) {
	// ModeUpdate carries values in its btree for the trie to read; the parallel
	// trie reads leaf values from the as-of reader and v3 owns its own collected
	// feed, so only ModeDirect needs the upgrade.
	collector := doms.GetCommitmentContext()
	dual := doms.GetCommitmentCtxForDomain(kv.CommitmentBinDomain) != nil
	if dual {
		collector = doms.GetCommitmentCtxForDomain(kv.CommitmentDomain)
	}
	binOnly := collector.Trie().Variant() == commitment.VariantBinPatriciaTrie
	sdCtxUpdates := collector.GetUpdates()
	calcUpdates := sdCtxUpdates.NewEmpty()
	spareUpdates := sdCtxUpdates.NewEmpty()
	if sdCtxUpdates.Mode() == commitment.ModeDirect {
		calcUpdates.SetMode(commitment.ModeUpdate)
		spareUpdates.SetMode(commitment.ModeUpdate)
	}

	// Persistent read-only tx for lazy-loading state, living for the calculator's
	// lifetime. Rolled back in Stop() (not deferred here).
	roTx, err := db.BeginTemporalRo(workCtx) //nolint:gocritic
	if err != nil {
		// A cancellation here often carries a richer cause (why the batch aborted);
		// surface it instead of the bare context.Canceled so setup failures stay
		// attributable.
		if errors.Is(err, context.Canceled) {
			if cause := context.Cause(workCtx); cause != nil && !errors.Is(cause, context.Canceled) {
				return nil, fmt.Errorf("commitmentCalculator: open roTx: %w", cause)
			}
		}
		return nil, fmt.Errorf("commitmentCalculator: open roTx: %w", err)
	}

	// Single asOfStateReader shared by emitTouched's base reads and compute methods.
	asOfReader := &asOfStateReader{sd: doms, roTx: roTx, txNum: 0, dr: drTemplate.CloneWithTx(roTx)}

	cc := &commitmentCalculator{
		doms:                 doms,
		db:                   db,
		chainConfig:          chainConfig,
		logPrefix:            logPrefix,
		logger:               logger,
		logCommit:            logCommit,
		updates:              calcUpdates,
		spare:                spareUpdates,
		asOfReader:           asOfReader,
		roTx:                 roTx,
		signalCtx:            signalCtx,
		in:                   in,
		blockRequests:        blockRequests,
		out:                  out,
		pending:              map[uint64]*pendingBlock{},
		computedAhead:        map[uint64]bool{},
		balRoots:             map[uint64][]byte{},
		forcePerBlockCompute: forcePerBlockCompute || dual || binOnly,
		binOnly:              binOnly,
		perBlockFrom:         perBlockFrom,
		done:                 make(chan struct{}),
	}
	if dual || binOnly {
		cc.binFeed = new(commitment.PBinFeed)
		if dual {
			cc.finalizedBlockNum = rawdb.ReadForkchoiceFinalizedNum(roTx)
		}
	}
	if collector.AcceptsFeed() {
		if n, err := stages.GetStageProgress(roTx, stages.Execution); err == nil {
			if h, err := rawdb.ReadCanonicalHash(roTx, n); err == nil {
				cc.readAtNum, cc.readAtHash = n, h
			}
		}
		cc.branchPrefetch = newBranchPrefetcher(workCtx, db, spareQueue)
		if cc.binFeed != nil {
			cc.branchPrefetch.bin = newPrefetchRecords()
			cc.branchPrefetch.bin.bytes = cc.branchPrefetch.bytes
			if dual {
				cc.branchPrefetch.binDomain = kv.CommitmentBinDomain
			} else {
				cc.branchPrefetch.binDomain = kv.CommitmentDomain
			}
		}
		asOfReader.prefetched = cc.branchPrefetch
	}
	if dbg.BALCommitmentWarmupReaders() > 0 {
		cc.prefetchFn = func(plainKey []byte) {
			if !cc.balBlock {
				cc.prefetchKey(workCtx, plainKey)
			}
		}
	}
	return cc, nil
}

func (cc *commitmentCalculator) Start(ctx context.Context) {
	cc.wg.Go(func() {
		cc.loop(ctx)
	})
}

func (cc *commitmentCalculator) Stop() {
	close(cc.done)
	cc.wg.Wait()
	if p := cc.branchPrefetch; p != nil {
		p.close()
		cc.logger.Log(execLogLvl(cc.isForkValidation, log.LvlDebug), "["+cc.logPrefix+"] commitment branch prefetch", "bytes", p.bytes.Load(), "dropped", p.dropped.Load())
		if !cc.binOnly && commitmentdb.ParentReadsWanted() {
			if r := cc.parentRecords(); r != nil {
				commitmentdb.PublishParentRecords(r)
			}
		}
	}
	if cc.prefetch != nil {
		cc.prefetch.CloseAndWait()
	}
	// balUpdates isn't closed here: the shared commitment context may still reference it post-exec.
	if cc.roTx != nil {
		cc.roTx.Rollback()
	}
}

func (cc *commitmentCalculator) loop(ctx context.Context) {
	pprof.SetGoroutineLabels(pprof.WithLabels(ctx, pprof.Labels("sub", "calculator")))
	defer close(cc.out) // Signal apply loop that no more results will come.

	// Exit ONLY when cc.in is closed (by the exec loop, which owns shutdown
	// sequencing). Do NOT add ctx.Done/cc.done checks — exiting early leaves
	// commitment behind sd.mem, causing nonce mismatches on batch restart; all
	// buffered items must be processed. blockRequests is only a compute-ahead
	// heads-up, not a gate, so it is set to nil once closed rather than drained.
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
	in, reqs := cc.in, cc.blockRequests
	for in != nil {
		select {
		case result, ok := <-in:
			if !ok {
				in = nil
				continue
			}
			// Drain buffered requests before handling the result: a block's request
			// is always sent before the exec that produces its result, but a fair
			// select can pick the result first and let handleBlockRequest drop the
			// request as stale (blockNum <= lastBlockResultSeen). That drops the
			// block's compute-ahead, and the contiguity gate then keeps compute-ahead
			// off for the remaining pre-window blocks.
			reqs = cc.drainBlockRequests(ctx, reqs)
			cc.handleMessage(ctx, result)
		case req, ok := <-reqs:
			reqs = cc.acceptBlockRequest(ctx, reqs, req, ok)
		case <-logEvery.C:
			if cc.logCommit != nil {
				cc.logCommit(cc.lastCommitProgress, canonicalCommitmentDomain(cc.roTx))
			}
		}
	}
}

// acceptBlockRequest handles a request from reqs, returning the channel to keep
// selecting on — nil once it is closed.
func (cc *commitmentCalculator) acceptBlockRequest(ctx context.Context, reqs chan *blockRequest, req *blockRequest, ok bool) chan *blockRequest {
	if !ok {
		return nil
	}
	cc.handleBlockRequest(ctx, req)
	return reqs
}

// drainBlockRequests handles every buffered request, returning nil once the
// channel is closed. Draining before a result keeps the send-before-exec order
// past select, which would otherwise let the result drop the request as stale.
func (cc *commitmentCalculator) drainBlockRequests(ctx context.Context, reqs chan *blockRequest) chan *blockRequest {
	for reqs != nil {
		select {
		case req, ok := <-reqs:
			reqs = cc.acceptBlockRequest(ctx, reqs, req, ok)
		default:
			return reqs
		}
	}
	return nil
}

// perBlockCompute reports whether the given block computes commitment at its
// own boundary (vs accumulating into a batch).

func (cc *commitmentCalculator) perBlockCompute(blockNum uint64) bool {
	return !dbg.BatchCommitments || cc.forcePerBlockCompute || blockNum >= cc.perBlockFrom
}

// ownsChangeset reports whether block n gets its own changeset: genesis excluded,
// window starts at perBlockFrom. A block owning none must compute isolated.

func (cc *commitmentCalculator) ownsChangeset(n uint64) bool {
	return n != 0 && n >= cc.perBlockFrom
}

// handleMessage contains the break logic — decides what to do with each
// message in the stream.

func (cc *commitmentCalculator) handleMessage(ctx context.Context, msg applyResult) {
	switch r := msg.(type) {
	case *txResult:
		var base state.StateReader
		perBlock := cc.perBlockCompute(r.blockNum)
		if r.versionMap != nil {
			cc.curVersionMap = r.versionMap
			if r.versionMap != cc.blockBaseVM {
				cc.setBlockBase(r.versionMap, cc.asOfReader.dr.StateReaderAt(r.txNum))
			}
			if perBlock {
				base = cc.blockBase
			}
		}
		pb := cc.pending[r.blockNum]
		if pb != nil {
			pb.txSeen = true
		}
		cc.maybeComputeAhead(ctx, r.blockNum)
		if pb != nil && pb.failed {
			return
		}
		if r.writes != nil && !r.writes.IsEmpty() {
			cc.balBlock = r.rules != nil && r.rules.IsAmsterdam
			cc.hashAtFold = !perBlock
			if !cc.computedAhead[r.blockNum] || dbg.BALShadowCompute {
				cc.accumulateTouched(r.writes, base)
			}
			cc.txsSinceCheckpoint++
		}

		// A computed-ahead block already emitted its interior step checkpoints from
		// the BAL while the domain sat at each edge; re-checkpointing here on an
		// already-advanced domain would let the last writer win and leave the step's
		// commitment .kv inconsistent. If a late-consumed blockRequest leaves
		// computedAhead[n] unset and both paths checkpoint the same edge, that is
		// benign — both emit identical values at the same txNum.
		stepEdge := cc.isUnfrozenStepEdge(r.txNum)
		// Intra-block checkpoint: for a non-BAL per-block block, fold every
		// commitmentIntraBlockTxs txs so the commitment hash overlaps execution
		// rather than running wholly at block end. The block-end fold then covers
		// only the residual, exactly as the step-edge checkpoint does.
		intraBlock := commitmentIntraBlockTxs > 0 && perBlock && !cc.balBlock &&
			cc.txsSinceCheckpoint >= commitmentIntraBlockTxs
		if !cc.computedAhead[r.blockNum] && (stepEdge || intraBlock) {
			// Checkpoint commitment at a mid-block edge without advancing
			// lastComputedBlock or resetting block flags; the block-end fold then
			// covers only the keys touched after the edge.
			label := "step-boundary "
			if intraBlock && !stepEdge {
				label = "intra-block "
			}
			cc.compute(ctx, targetOf(&blockResult{BlockNum: r.blockNum, BlockHash: r.blockHash, BlockTime: r.blockTime, lastTxNum: r.txNum}), computeMode{label: label, midBlock: true})
			cc.txsSinceCheckpoint = 0
		}

	case *blockResult:
		if r.Err != nil {
			cc.shadowStopped = nil
		}
		if pb, ok := cc.pending[r.BlockNum]; (ok && pb.failed) || (r.Err != nil && cc.computedAhead[r.BlockNum]) {
			cc.dropPendingUpdate(r.BlockNum)
			cc.forgetBlock(r.BlockNum)
			cc.clearTouched()
			return
		}
		// A rejected block: skip commitment. sd.mem may hold partial-tx writes
		// from txs that succeeded before the failing one (root would be
		// non-canonical), and emitting an ErrWrongTrieRoot here would race the
		// apply loop's Err return and mask the original validation diagnostic.
		if r.Err != nil {
			return
		}

		if cc.shouldComputeOnRequest() {
			batchedBlockCount.Add(1)
		}

		// lastBlockResultSeen opens the compute-ahead gate for the next block
		// (its baseline is now in sd.mem).
		cc.lastBlockResult = r
		cc.lastBlockResultSeen = r.BlockNum
		cc.recordBlockTarget(targetOf(r))
		cc.txsSinceCheckpoint = 0

		commitStart := time.Now()
		switch {
		case cc.computedAhead[r.BlockNum]:
			// Already computed ahead from its BAL. In shadow mode, recompute
			// incrementally and cross-check; otherwise the root is verified, and was
			// published unless the block owns a changeset. Either way clear the
			// per-block dirty flags so a later transition compute doesn't re-flush them.
			if dbg.BALShadowCompute {
				cc.shadowCrossCheck(ctx, r)
			} else {
				cc.clearTouched()
			}
		case cc.perBlockCompute(r.BlockNum):
			if cc.lastComputedBlock == 0 && r.isPartial {
				// First block resumed mid-block: compute (as serial does) to save
				// trie state without checking the root.
				cc.compute(ctx, targetOf(r), computeMode{label: "partial-block ", publishRoot: cc.binFeed != nil && !cc.binOnly})
			} else {
				// Per-block compute that validates the root, publishing only on
				// mismatch (silent success keeps the bounded output channel from
				// deadlocking).
				cc.compute(ctx, targetOf(r), computeMode{checkRoot: true})
			}
			if r.BlockNum+1 == cc.perBlockFrom {
				// Flush the boundary block's pending update outside any changeset
				// before the first window block's compute routes into its saved CS.
				cc.flushPendingUpdatesWithoutChangeset(ctx, r)
			}
		case r.BlockNum+1 == cc.perBlockFrom:
			// Last pre-window block: fold everything accumulated in batch mode now,
			// so the first window block's compute covers only its own deltas.
			cc.compute(ctx, targetOf(r), computeMode{checkRoot: true})
		}
		if logNpPhases && !r.execStartedAt.IsZero() {
			commitEnd := time.Now()
			execActive := r.execEndedAt.Sub(r.execStartedAt)
			commitActive := commitEnd.Sub(commitStart)
			stageWall := commitEnd.Sub(r.execStartedAt)
			// Overlap and gap between the exec and commit windows; exactly one is
			// non-zero, and residual proves full accounting.
			var overlap, gap time.Duration
			if d := r.execEndedAt.Sub(commitStart); d > 0 {
				overlap = d
			} else {
				gap = -d
			}
			residual := stageWall - execActive - commitActive + overlap - gap
			cc.logger.Info("[np-phase] stage", "blk", r.BlockNum,
				"stage", stageWall, "exec", execActive, "commit", commitActive,
				"overlap", overlap, "gap", gap, "residual", residual)
		}
		cc.forgetBlock(r.BlockNum)
		cc.maybeComputeAhead(ctx, r.BlockNum+1)

	case *commitComputeRequest:
		if cc.shouldComputeOnRequest() {
			cc.compute(ctx, targetOf(cc.lastBlockResult), computeMode{checkRoot: true, publishRoot: true})
		} else {
			// Publish empty result so drainBeforeExit doesn't block forever.
			cc.publish(ctx, commitmentResult{blockNum: cc.lastComputedBlock})
		}
	}
}

func (cc *commitmentCalculator) recordBlockTarget(t commitTarget) {
	if cc.chainConfig != nil && cc.hasSeenBlockResult && !cc.chainConfig.IsBinaryTrie(cc.previousBlockTime) && cc.chainConfig.IsBinaryTrie(t.blockTime) {
		cc.activationBlock, cc.hasActivationBlock = t.blockNum, true
	}
	cc.previousBlockTime = t.blockTime
	cc.hasSeenBlockResult = true
}

// handleBlockRequest records the per-block mode from a blockRequest —
// BAL-driven when the block carries a BAL, BAL I/O is enabled and
// BALDrivenCommitment is set, else incremental — then tries to compute the
// block ahead of its result stream (maybeComputeAhead).
func (cc *commitmentCalculator) handleBlockRequest(ctx context.Context, req *blockRequest) {
	// Record the batch's first block before the drop-guard: if blockResult(n)
	// arrives before blockRequest(n), a dropped first request must still set
	// firstBlockNum to n, else n+1 claims it and computes ahead on a baseline
	// missing n.
	if !cc.hasFirstBlock {
		cc.firstBlockNum = req.blockNum
		cc.firstBlockTime = req.blockTime
		cc.hasFirstBlock = true
	}
	// Drop a request whose block result was already processed: re-inserting
	// pending[n] would let a late compute-ahead read a since-advanced trie and
	// leak pending/computedAhead/balRoots.
	if cc.hasSeenBlockResult && req.blockNum <= cc.lastBlockResultSeen {
		return
	}
	if len(req.bal) > 0 && !dbg.IgnoreBAL && cc.branchPrefetch != nil {
		if !cc.binOnly {
			cc.prefetchBAL(req.bal)
		}
		if cc.binFeed != nil {
			cc.branchPrefetch.addBinaryBAL(req.bal)
		}
	}
	mode := calcModeIncremental
	if len(req.bal) > 0 && !dbg.IgnoreBAL && dbg.BALDrivenCommitment {
		mode = calcModeBALDriven
	}
	cc.pending[req.blockNum] = &pendingBlock{req: req, mode: mode}
	cc.maybeComputeAhead(ctx, req.blockNum)
}

// computeAheadGateOpen reports whether block n's BAL compute-ahead can run:
// block n-1's committed state must be in sd.mem. blockResult(n-1) signals
// that; the batch's first block has it already from the prior cycle.
func (cc *commitmentCalculator) computeAheadGateOpen(n uint64) bool {
	if cc.hasFirstBlock && n == cc.firstBlockNum {
		return true
	}
	return cc.hasSeenBlockResult && cc.lastBlockResultSeen+1 >= n
}

func (cc *commitmentCalculator) dropPendingUpdate(n uint64) {
	if upd := cc.doms.GetCommitmentContext().PeekPendingUpdate(); upd != nil && upd.BlockNum == n {
		cc.doms.GetCommitmentContext().ResetPendingUpdates()
	}
}

func (cc *commitmentCalculator) forgetBlock(n uint64) {
	delete(cc.pending, n)
	delete(cc.computedAhead, n)
	delete(cc.balRoots, n)
}

// maybeComputeAhead computes block n from its BAL when it is BAL-driven, the
// compute-ahead gate is open, and doing so is safe — overlapping with block n's
// execution. Idempotent (computedAhead guard).
func (cc *commitmentCalculator) maybeComputeAhead(ctx context.Context, n uint64) {
	pb, ok := cc.pending[n]
	if !ok || pb.failed || pb.mode != calcModeBALDriven || cc.computedAhead[n] || cc.computeErr != nil {
		return
	}
	// Cap compute-ahead at the batch's coalesce block so commitment cannot outrun
	// the state exec will stop at. Read the signal context, not the compute ctx.
	if sc, stopping := stopCauseOf(cc.signalCtx); stopping && n > sc.block {
		return
	}
	if !cc.computeAheadGateOpen(n) {
		return
	}
	if cc.ownsChangeset(n) {
		if cc.binFeed != nil || cc.branchPrefetch == nil || !pb.txSeen || cc.doms.GetChangesetByHash(n, pb.req.blockHash) == nil || dbg.BALShadowCompute || commitmentdb.ParentReadsWanted() {
			return
		}
	}
	if n != cc.firstBlockNum && !(cc.hasComputed && cc.lastComputedBlock == n-1) {
		return
	}
	cc.computeBlockFromBAL(ctx, pb)
}

// computeBlockFromBAL computes block pb's commitment from its BAL, ahead of the
// per-tx result stream. The root is verified against the block header's stateRoot —
// a mismatch fails the block. The touched-key set comes wholly from the BAL, never
// from the cross-block incremental accumulator.
func (cc *commitmentCalculator) computeBlockFromBAL(ctx context.Context, pb *pendingBlock) {
	req := pb.req
	br := &blockResult{
		BlockNum:  req.blockNum,
		BlockTime: req.blockTime,
		BlockHash: req.blockHash,
		StateRoot: req.stateRoot,
		lastTxNum: req.lastTxNum,
	}
	fail := func(err error) {
		pb.failed = true
		cc.dropPendingUpdate(req.blockNum)
		cc.fail(ctx, br, err)
	}
	vm := state.NewVersionMap(req.bal)
	vm.SetBaseTxNum(req.firstTxNum)
	eip161Enabled := req.blockNum != 0 && cc.chainConfig.IsEIP161Enabled(req.blockNum)
	isAura := cc.chainConfig.Aura != nil
	base := newMemoAccountReader(cc.asOfReader.dr.StateReaderAt(req.firstTxNum))
	if ambiguous, err := vm.HasAmbiguousBaseAccount(eip161Enabled, isAura, base); err != nil {
		fail(fmt.Errorf("BAL-driven compute-ahead block %d: base read: %w", req.blockNum, err))
		return
	} else if ambiguous {
		pb.mode = calcModeIncremental
		return
	}
	if err := vm.SeedEmptyRemovals(eip161Enabled, isAura, base); err != nil {
		fail(fmt.Errorf("BAL-driven compute-ahead block %d: %w", req.blockNum, err))
		return
	}
	// A block straddling an unfrozen step edge must checkpoint at that edge, else
	// the step's commitment .kv lags its account/storage .kv. The per-tx BAL lets
	// compute-ahead do this mid-block.
	after, err := cc.checkpointStepsFromBAL(ctx, req, vm, base)
	if err != nil {
		fail(err)
		return
	}
	roots, flushOwn, err := cc.computeRootFromBAL(ctx, req, vm, base, after, math.MaxUint32, targetOf(br))
	if err != nil {
		fail(fmt.Errorf("BAL-driven compute-ahead block %d: %w", req.blockNum, err))
		return
	}
	rh := roots.canonicalRoot
	if headerRootMismatch(rh, req.stateRoot[:]) {
		fail(fmt.Errorf("%w: BAL-driven block %d root %x expected %x",
			ErrWrongTrieRoot, req.blockNum, rh, req.stateRoot))
		return
	}
	if flushOwn != nil {
		if err := flushOwn(); err != nil {
			fail(fmt.Errorf("BAL-driven compute-ahead block %d flush: %w", req.blockNum, err))
			return
		}
	}
	cc.doms.HandOffCommitment()
	cc.computedAhead[req.blockNum] = true
	cc.balRoots[req.blockNum] = rh
	computedAheadCount.Add(1)
	cc.lastComputedBlock = req.blockNum
	cc.hasComputed = true
	if logNpPhases {
		cc.logger.Info("[np-phase] ahead", "blk", req.blockNum, "window", cc.ownsChangeset(req.blockNum))
	}
	if !dbg.BALShadowCompute && !cc.ownsChangeset(req.blockNum) {
		cc.publish(ctx, commitmentResult{blockNum: req.blockNum, blockHash: req.blockHash, txNum: req.lastTxNum, rootHash: rh, shadowRoot: roots.shadowRoot})
	}
}

// checkpointStepsFromBAL emits a commitment checkpoint at each unfrozen step
// edge interior to the block, applying the per-tx BAL up to that edge. A txNum's
// BAL index is txNum-firstTxNum, so applying changes at index <= edge-firstTxNum
// gives the state as of the edge. The returned root is discarded (no header to
// verify mid-block). Runs before the block-end compute so that builds on it.
// checkpointStepsFromBAL returns the tx index of its last checkpoint, -1 when it made none.
func (cc *commitmentCalculator) checkpointStepsFromBAL(ctx context.Context, req *blockRequest, vm *state.VersionMap, base state.StateReader) (int64, error) {
	after := int64(-1)
	ss := cc.doms.StepSize()
	if ss == 0 {
		return after, nil
	}
	for edge := ((req.firstTxNum/ss)+1)*ss - 1; edge < req.lastTxNum; edge += ss {
		if !cc.isUnfrozenStepEdge(edge) {
			continue
		}
		stepBr := &blockResult{BlockNum: req.blockNum, BlockHash: req.blockHash, BlockTime: req.blockTime, lastTxNum: edge}
		idx := uint32(edge - req.firstTxNum)
		_, flushOwn, err := cc.computeRootFromBAL(ctx, req, vm, base, after, idx, targetOf(stepBr))
		if err != nil {
			return after, fmt.Errorf("BAL-driven step-checkpoint at txNum %d: %w", edge, err)
		}
		if flushOwn != nil {
			if err := flushOwn(); err != nil {
				return after, fmt.Errorf("BAL-driven step-checkpoint flush at txNum %d: %w", edge, err)
			}
		}
		after = int64(idx)
	}
	return after, nil
}

func (cc *commitmentCalculator) accumulateBAL(list types.BlockAccessList, after int64, end uint32) {
	cc.initTouched()
	for a, k := range bal.ChangedKeysAfter(list, after, end) {
		if k == nil {
			cc.addTouchedAccount(a, nil)
		} else {
			cc.addTouchedSlot(a, *k, cc.touchedSlots(a))
		}
	}
}

// computeRootFromBAL folds the BAL block's touched keys (up to maxTxIndex) straight
// from its BAL-seeded version map via emitTouched, into a fresh updates buffer, and
// computes the root at t. Shared by the block-end compute-ahead and the mid-block step
// checkpoints so the two can't drift. The BAL supplies the touched-key set; every value
// (and the seeded EIP-161 removal) is read from the version map view over base, the
// state before the block: the map holds every in-block write, so a later base adds nothing.
func (cc *commitmentCalculator) computeRootFromBAL(ctx context.Context, req *blockRequest, vm *state.VersionMap, base state.StateReader, afterTxIndex int64, maxTxIndex uint32, t commitTarget) (dualCommitmentResult, func() error, error) {
	reader := &asOfStateReader{sd: cc.doms, roTx: cc.roTx, txNum: t.lastTxNum + 1, dr: cc.asOfReader.dr, prefetched: cc.branchPrefetch, cur: vm, curTxNum: t.lastTxNum}
	if cc.balUpdates == nil {
		cc.balUpdates = cc.updates.NewEmpty()
		// ModeDirect must upgrade to ModeUpdate to carry the BAL values.
		if cc.balUpdates.Mode() == commitment.ModeDirect {
			cc.balUpdates.SetMode(commitment.ModeUpdate)
		}
	} else {
		cc.balUpdates.Reset()
	}
	balUpdates := cc.balUpdates
	// A block's later folds keep the touched set and storage wipes of its earlier ones, as the per-tx mid-block path does.
	if afterTxIndex < 0 {
		cc.clearTouched()
	} else {
		cc.clearFoldedKeys()
	}
	cc.balBlock = true
	cc.accumulateBAL(req.bal, afterTxIndex, maxTxIndex)
	err := cc.emit(cc.foldView(vm, t.lastTxNum, base), balUpdates)
	cc.clearFoldedKeys()
	if err != nil {
		return dualCommitmentResult{}, nil, fmt.Errorf("base read: %w", err)
	}
	return cc.computeRootFromUpdates(ctx, t, balUpdates, reader)
}

// computeRootFromUpdates installs an explicit updates buffer + reader on the
// commitment context and computes the root, routed by ownsChangeset like
// compute(). Used by BAL compute-ahead, which supplies its own BAL-folded updates
// buffer rather than compute()'s shared one.
func (cc *commitmentCalculator) computeRootFromUpdates(ctx context.Context, t commitTarget, updates *commitment.Updates, reader *asOfStateReader) (dualCommitmentResult, func() error, error) {
	reader.txNum = t.lastTxNum + 1
	if cc.binFeed != nil {
		if cc.binOnly {
			reader.prefetched = cc.branchPrefetch.bin
		} else {
			cc.setCanonicalCommitmentDomain(t.blockTime)
			result, err := cc.computeDual(ctx, t, reader)
			return result, nil, err
		}
	}
	sdCtx := cc.doms.GetCommitmentContext()
	switch {
	case cc.binOnly:
		sdCtx.SetPBinFeed(cc.binFeed)
	case cc.branchPrefetch != nil:
		sdCtx.SetFeed(&cc.feed.Feed)
	default:
		sdCtx.SetUpdates(updates)
	}
	sdCtx.SetStateReader(reader)
	var root []byte
	var flush func() error
	var err error
	if !cc.ownsChangeset(t.blockNum) {
		root, flush, err = cc.computeIsolated(ctx, t, sdCtx, cc.roTx, nil, nil)
	} else {
		root, err = cc.computeWithBlockAccumulator(ctx, t, sdCtx, cc.roTx, nil, nil)
	}
	return dualCommitmentResult{canonicalRoot: root}, flush, err
}

// shadowCrossCheck recomputes block N incrementally and asserts the root matches
// the BAL-driven root computed ahead; divergence fails the block. Publishes the
// incremental root. BALShadowCompute only.
func (cc *commitmentCalculator) shadowCrossCheck(ctx context.Context, r *blockResult) {
	balRoot := cc.balRoots[r.BlockNum]
	// Recompute block r the raw-view way (emitTouched over the version map) to
	// cross-check against the BAL-driven root.
	cc.asOfReader.txNum = r.lastTxNum + 1
	err := cc.emit(cc.foldView(cc.curVersionMap, r.lastTxNum, cc.asOfReader.dr.StateReaderAt(cc.asOfReader.txNum)), cc.updates)
	cc.clearTouched()
	incUpdates := cc.handOffUpdates()
	if err != nil {
		cc.fail(ctx, r, fmt.Errorf("shadow incremental base read: %w", err))
		return
	}
	roots, flushOwn, err := cc.computeRootFromUpdates(ctx, targetOf(r), incUpdates, cc.asOfReader)
	if err != nil {
		cc.fail(ctx, r, fmt.Errorf("shadow incremental compute: %w", err))
		return
	}
	rh := roots.canonicalRoot
	if !bytes.Equal(rh, balRoot) {
		cc.doms.GetCommitmentContext().ResetPendingUpdates()
		cc.fail(ctx, r, fmt.Errorf("%w: shadow mismatch block %d incremental %x BAL-driven %x",
			ErrWrongTrieRoot, r.BlockNum, rh, balRoot))
		return
	}
	if flushOwn != nil {
		if err := flushOwn(); err != nil {
			cc.fail(ctx, r, fmt.Errorf("shadow incremental flush: %w", err))
			return
		}
	}
	cc.publish(ctx, commitmentResult{blockNum: r.BlockNum, blockHash: r.BlockHash, txNum: r.lastTxNum, rootHash: rh, shadowRoot: roots.shadowRoot})
}

// fail publishes a calculator error. It does NOT cancel execution: the apply
// loop is the sole cancellation authority.
func (cc *commitmentCalculator) fail(ctx context.Context, br *blockResult, err error) {
	if cc.computeErr == nil && !errors.Is(err, ErrWrongTrieRoot) {
		cc.computeErr = err
	}
	if cc.logger != nil {
		cc.logger.Error("["+cc.logPrefix+"] commitmentCalculator: reporting failure", "block", br.BlockNum, "err", err)
	}
	cc.publish(ctx, commitmentResult{blockNum: br.BlockNum, blockHash: br.BlockHash, txNum: br.lastTxNum, err: err})
}

// shouldComputeOnRequest returns true when there's a blockResult and either
// nothing has been computed yet (covers a genesis-only first batch) or a new
// boundary advanced past the last computed one.
func (cc *commitmentCalculator) shouldComputeOnRequest() bool {
	if cc.lastBlockResult == nil {
		return false
	}
	if !cc.hasComputed {
		return true
	}
	return cc.lastBlockResult.BlockNum > cc.lastComputedBlock
}

// commitTarget is the block identity a compute needs; a mid-block checkpoint has
// no StateRoot, so it carries a zero one and never sets checkRoot.
type commitTarget struct {
	blockNum   uint64
	blockHash  common.Hash
	parentHash common.Hash
	lastTxNum  uint64
	blockTime  uint64
	stateRoot  common.Hash
	parent     commitmentdb.ParentState
}

func targetOf(br *blockResult) commitTarget {
	t := commitTarget{blockNum: br.BlockNum, blockHash: br.BlockHash, lastTxNum: br.lastTxNum, stateRoot: br.StateRoot, blockTime: br.BlockTime, parent: br.parentState}
	if br.Header != nil {
		t.parentHash = br.Header.ParentHash
	}
	return t
}

func (cc *commitmentCalculator) noteVerified(t commitTarget) {
	if cc.handoff != nil && cc.handoff.blockHash != t.blockHash {
		cc.handoffMulti = true
	}
	cc.handoff = &t
}

func (cc *commitmentCalculator) parentRecords() *commitmentdb.ParentRecords {
	h, p := cc.handoff, cc.branchPrefetch
	if h == nil || p == nil || cc.handoffMulti || h.blockNum != cc.readAtNum+1 || h.parentHash != cc.readAtHash {
		return nil
	}
	return &commitmentdb.ParentRecords{
		BlockNum: h.blockNum, BlockHash: h.blockHash, ParentHash: h.parentHash, Get: p.get, State: h.parent,
	}
}

// computeMode selects compute's per-call behaviour; isolation is otherwise
// decided by ownsChangeset.
type computeMode struct {
	label       string // error-message context, e.g. "step-boundary "
	midBlock    bool   // mid-block checkpoint: keep block flags dirty and don't advance lastComputedBlock (block-end otherwise)
	checkRoot   bool   // compare the computed root against target.stateRoot
	publishRoot bool
}

// handOffUpdates returns the filled buffer for the caller to compute against and
// rotates the spare into cc.updates. The compute drains the returned buffer
// synchronously, so it is idle again by the next rotation.
func (cc *commitmentCalculator) handOffUpdates() *commitment.Updates {
	filled := cc.updates
	cc.updates, cc.spare = cc.spare, filled
	cc.updates.Reset()
	return filled
}

func (cc *commitmentCalculator) prefetchKey(ctx context.Context, plainKey []byte) {
	if cc.prefetch == nil {
		cc.prefetch = exec.StartBranchPrefetch(ctx, cc.db, dbg.TrieBALWarmupers)
	}
	cc.prefetch.WarmKey(commitment.KeyToHexNibbleHash(plainKey), 0, 0)
}

// compute is the shared prologue/compute/footer for every calculator commitment
// path; the per-call differences live in m.

func (cc *commitmentCalculator) compute(ctx context.Context, t commitTarget, m computeMode) {
	if cc.computeErr != nil {
		if m.midBlock {
			cc.clearFoldedKeys()
		} else {
			cc.clearTouched()
		}
		cc.publish(ctx, commitmentResult{
			blockNum: t.blockNum, txNum: t.lastTxNum,
			err: fmt.Errorf("commitmentCalculator: %scompute skipped after a failed compute: %w", m.label, cc.computeErr),
		})
		return
	}
	// The version map is the ledger: exec's writes already encode every EIP-161 /
	// self-destruct removal, so emitTouched folds the block's touched keys straight
	// from the view with no EIP knowledge. In a cross-block batch the touched union
	// spans earlier blocks whose writes are not in curVersionMap; the view's base
	// resolves those (and their seeded removals) through the prevBlocks chain.
	cc.asOfReader.txNum = t.lastTxNum + 1
	cc.asOfReader.cur, cc.asOfReader.curTxNum = cc.curVersionMap, t.lastTxNum
	defer func() { cc.asOfReader.cur = nil }()
	emitErr := cc.emit(cc.foldView(cc.curVersionMap, t.lastTxNum, cc.asOfReader.dr.StateReaderAt(cc.asOfReader.txNum)), cc.updates)
	if m.midBlock {
		cc.clearFoldedKeys()
	} else {
		cc.clearTouched()
	}
	if emitErr != nil {
		cc.computeErr = fmt.Errorf("commitmentCalculator: %sbase read failed: %w", m.label, emitErr)
		cc.publish(ctx, commitmentResult{blockNum: t.blockNum, txNum: t.lastTxNum, err: cc.computeErr})
		return
	}

	roots, flushOwn, err := cc.computeRootFromUpdates(ctx, t, cc.handOffUpdates(), cc.asOfReader)
	if err != nil {
		cc.computeErr = fmt.Errorf("commitmentCalculator: %scompute failed: %w", m.label, err)
		cc.publish(ctx, commitmentResult{blockNum: t.blockNum, txNum: t.lastTxNum, err: cc.computeErr})
		return
	}

	rh := roots.canonicalRoot
	mismatch := m.checkRoot && headerRootMismatch(rh, t.stateRoot[:])
	if flushOwn != nil {
		if mismatch {
			cc.doms.GetCommitmentContext().ResetPendingUpdates()
		} else if ferr := flushOwn(); ferr != nil {
			cc.computeErr = fmt.Errorf("commitmentCalculator: %sflush failed: %w", m.label, ferr)
			cc.publish(ctx, commitmentResult{blockNum: t.blockNum, txNum: t.lastTxNum, err: cc.computeErr})
			return
		}
	}

	if !mismatch {
		cc.doms.HandOffCommitment()
	}

	if !m.midBlock {
		cc.lastComputedBlock = t.blockNum
		cc.hasComputed = true
		if m.checkRoot && !mismatch && commitmentdb.ParentReadsWanted() {
			cc.noteVerified(t)
		}
	}

	if !m.checkRoot && !m.publishRoot {
		return
	}
	if !m.publishRoot && !mismatch && roots.shadowRoot == nil && len(cc.shadowStopped) == 0 {
		return
	}
	r := commitmentResult{blockNum: t.blockNum, blockHash: t.blockHash, txNum: t.lastTxNum, rootHash: rh, shadowRoot: roots.shadowRoot}
	if mismatch {
		r.err = canonicalRootError(t, rh)
	}
	cc.publish(ctx, r)
}

// recordProgress captures the trie's latest per-round counters during a compute,
// for the periodic commit log. Called synchronously from ComputeCommitmentWithDiff
// on this calculator's goroutine.
func (cc *commitmentCalculator) recordProgress(p *commitment.CommitProgress) {
	if p != nil {
		cc.lastCommitProgress = *p
	}
}

func canonicalRootError(t commitTarget, root []byte) error {
	if !headerRootMismatch(root, t.stateRoot[:]) {
		return nil
	}
	return fmt.Errorf("%w: block %d root %x expected %x", ErrWrongTrieRoot, t.blockNum, root, t.stateRoot)
}

type commitmentFoldArm struct {
	ctx      *commitmentdb.SharedDomainsCommitmentContext
	reader   *asOfStateReader
	buffered *commitmentdb.BufferedPatriciaContext
	deferred deferredDeltaTrie
}

type deferredDeltaTrie interface {
	SetDeferCommitmentUpdates(bool)
	TakeDeferredDeltas() [][]commitment.BranchDelta
}

func (cc *commitmentCalculator) beginCommitmentWorkerTxs(ctx context.Context) (kv.TemporalTx, kv.TemporalTx, kv.TemporalFilesPin, error) {
	var pin kv.TemporalFilesPin
	if pinner, ok := cc.roTx.(interface{ Pin() kv.TemporalFilesPin }); ok {
		pin = pinner.Pin()
	}
	hexTx, err := commitmentdb.BeginWorkerRo(ctx, cc.db, pin)
	if err != nil {
		if pin != nil {
			pin.Close()
		}
		return nil, nil, nil, err
	}
	binTx, err := commitmentdb.BeginWorkerRo(ctx, cc.db, pin)
	if err != nil {
		hexTx.Rollback()
		if pin != nil {
			pin.Close()
		}
		return nil, nil, nil, err
	}
	return hexTx, binTx, pin, nil
}

type dualCommitmentResult struct {
	canonicalRoot []byte
	shadowRoot    []byte
}

type dualFoldResult struct {
	domain kv.Domain
	root   []byte
	err    error
}

func (cc *commitmentCalculator) computeDual(ctx context.Context, t commitTarget, reader *asOfStateReader) (dualCommitmentResult, error) {
	hexTx, binTx, pin, err := cc.beginCommitmentWorkerTxs(ctx)
	if err != nil {
		return dualCommitmentResult{}, err
	}
	defer hexTx.Rollback()
	defer binTx.Rollback()
	if pin != nil {
		defer pin.Close()
	}

	hexCtx := cc.doms.GetCommitmentCtxForDomain(kv.CommitmentDomain)
	binCtx := cc.doms.GetCommitmentCtxForDomain(kv.CommitmentBinDomain)
	hexArm := commitmentFoldArm{ctx: hexCtx, reader: cloneCommitmentReader(reader, hexTx, kv.CommitmentDomain, t.lastTxNum+1)}
	binArm := commitmentFoldArm{ctx: binCtx, reader: cloneCommitmentReader(reader, binTx, kv.CommitmentBinDomain, t.lastTxNum+1)}

	canonicalDomain := cc.canonicalCommitmentDomain(t.blockTime)
	shadowDomain := otherCommitmentDomain(canonicalDomain)
	var shadowArm *commitmentFoldArm
	if canonicalDomain == kv.CommitmentBinDomain {
		cc.stopHexShadowAtWindow(ctx, t)
		shadowArm = &hexArm
	} else {
		shadowArm = &binArm
	}
	if cc.ShadowDomainStopped(canonicalDomain) {
		return dualCommitmentResult{}, fmt.Errorf("commitment domain %s is stopped", canonicalDomain)
	}
	if cc.domainFrozenAfter(canonicalDomain, t.lastTxNum) {
		return dualCommitmentResult{}, fmt.Errorf("commitment domain %s is frozen", canonicalDomain)
	}
	if canonicalDomain == kv.CommitmentDomain && cc.ShadowDomainStopped(kv.CommitmentBinDomain) && cc.logger != nil {
		cc.logger.Error("["+cc.logPrefix+"] binary commitment domain is stopped; blocks from binaryTrieTime on will fail", "block", t.blockNum, "remedy", binaryShadowStoppedRemedy)
	}
	shadowDefers := shadowArm.ctx.DeferCommitmentUpdates()
	hexCtx.SetDeferCommitmentUpdates(false)
	shadowArm.ctx.SetDeferCommitmentUpdates(false)
	defer shadowArm.ctx.SetDeferCommitmentUpdates(shadowDefers)
	if trie, ok := shadowArm.ctx.Trie().(deferredDeltaTrie); ok && !cc.bufferShadowParts {
		shadowArm.deferred = trie
	}
	arms := []*commitmentFoldArm{&hexArm, &binArm}
	folds := make([]dualFoldResult, len(arms))
	var wg sync.WaitGroup
	for i, arm := range arms {
		if cc.domainFrozenAfter(arm.ctx.CommitmentDomain(), t.lastTxNum) ||
			(arm.ctx.CommitmentDomain() == shadowDomain && cc.ShadowDomainStopped(shadowDomain)) {
			continue
		}
		wg.Go(func() {
			if arm.deferred != nil {
				arm.deferred.SetDeferCommitmentUpdates(true)
				defer arm.deferred.SetDeferCommitmentUpdates(false)
			}
			decorate := func(inner commitment.PatriciaContext) commitment.PatriciaContext {
				if arm.ctx.CommitmentDomain() == shadowDomain {
					arm.buffered = commitmentdb.NewBufferedPatriciaContext(inner)
					return arm.buffered
				}
				return inner
			}
			root, armErr := cc.computeCommitmentArm(ctx, t, arm, decorate)
			if cc.onDualArmComplete != nil {
				cc.onDualArmComplete(arm.ctx.CommitmentDomain())
			}
			folds[i] = dualFoldResult{domain: arm.ctx.CommitmentDomain(), root: root, err: armErr}
		})
	}
	wg.Wait()

	return cc.finishDualFolds(canonicalDomain, shadowDomain, folds, shadowArm)
}

func (cc *commitmentCalculator) finishDualFolds(canonicalDomain, shadowDomain kv.Domain, folds []dualFoldResult, shadowArm *commitmentFoldArm) (dualCommitmentResult, error) {
	var parts [][]commitment.BranchDelta
	if shadowArm.deferred != nil {
		parts = shadowArm.deferred.TakeDeferredDeltas()
	}
	var result dualCommitmentResult
	for _, fold := range folds {
		if fold.domain == canonicalDomain {
			if fold.err != nil {
				return result, fold.err
			}
			result.canonicalRoot = fold.root
			continue
		}
		if fold.domain != shadowDomain {
			continue
		}
		if fold.err != nil {
			if errors.Is(fold.err, context.Canceled) || errors.Is(fold.err, context.DeadlineExceeded) {
				return result, fold.err
			}
			cc.logShadowStop(shadowDomain, fold.err)
			cc.stopShadowDomain(shadowDomain)
			continue
		}
		result.shadowRoot = fold.root
	}
	if result.canonicalRoot == nil {
		return result, fmt.Errorf("commitment: canonical domain %s did not produce a root", canonicalDomain)
	}
	if shadowArm.buffered != nil && result.shadowRoot != nil {
		if err := replayShadowArm(shadowArm.buffered, parts); err != nil {
			cc.logShadowStop(shadowDomain, err)
			cc.stopShadowDomain(shadowDomain)
			result.shadowRoot = nil
		}
	}
	if result.shadowRoot != nil {
		mxCommitmentShadowFolds.Inc()
	}
	return result, nil
}

func replayShadowArm(buffered *commitmentdb.BufferedPatriciaContext, parts [][]commitment.BranchDelta) error {
	for _, part := range parts {
		for i := range part {
			if err := buffered.PatriciaContext.PutBranch(part[i].Key, part[i].Data, part[i].Prev); err != nil {
				return err
			}
		}
	}
	return buffered.Replay()
}

func otherCommitmentDomain(domain kv.Domain) kv.Domain {
	if domain == kv.CommitmentBinDomain {
		return kv.CommitmentDomain
	}
	return kv.CommitmentBinDomain
}

const hexShadowStopMargin = 32

func shouldStopHexShadow(activationBlock, window, finalizedBlock, blockNum uint64) bool {
	return finalizedBlock >= activationBlock && blockNum > activationBlock && blockNum-activationBlock > window
}

func (cc *commitmentCalculator) stopHexShadowAtWindow(ctx context.Context, t commitTarget) {
	if cc.ShadowDomainStopped(kv.CommitmentDomain) {
		return
	}
	if !cc.hasActivationBlock && (cc.blockReader != nil || t.blockNum == 0) {
		binaryBlock := t.blockNum
		if cc.hasFirstBlock && cc.chainConfig.IsBinaryTrie(cc.firstBlockTime) {
			binaryBlock = cc.firstBlockNum
		}
		if activation, found, err := binaryTrieActivationBlock(ctx, cc.roTx, cc.blockReader, cc.chainConfig, binaryBlock); err == nil && found {
			cc.activationBlock, cc.hasActivationBlock = activation, true
		}
	}
	if cc.hasActivationBlock && shouldStopHexShadow(cc.activationBlock, cc.hexStopWindow, cc.finalizedBlockNum, t.blockNum) {
		cc.stopShadowDomain(kv.CommitmentDomain)
		if cc.logger != nil {
			cc.logger.Info("["+cc.logPrefix+"] hex shadow commitment stopped: binary-trie activation block is finalized", "activation", cc.activationBlock, "finalized", cc.finalizedBlockNum, "block", t.blockNum)
		}
	}
}

func (cc *commitmentCalculator) canonicalCommitmentDomain(blockTime uint64) kv.Domain {
	if cc.chainConfig != nil && cc.chainConfig.IsBinaryTrie(blockTime) {
		return kv.CommitmentBinDomain
	}
	return kv.CommitmentDomain
}

func (cc *commitmentCalculator) setCanonicalCommitmentDomain(blockTime uint64) {
	domain := cc.canonicalCommitmentDomain(blockTime)
	if cc.roTx == nil {
		return
	}
	if p, ok := cc.roTx.AggTx().(interface{ SetCanonicalCommitmentDomain(kv.Domain) }); ok {
		p.SetCanonicalCommitmentDomain(domain)
	}
}

func (cc *commitmentCalculator) domainFrozenAfter(domain kv.Domain, txNum uint64) bool {
	if cc.roTx == nil {
		return false
	}
	p, ok := cc.roTx.AggTx().(interface {
		IsDomainFrozen(kv.Domain) (uint64, bool)
	})
	if !ok {
		return false
	}
	frozenAt, frozen := p.IsDomainFrozen(domain)
	return frozen && txNum > frozenAt
}

func (cc *commitmentCalculator) stopShadowDomain(domain kv.Domain) {
	if cc.shadowStopped == nil {
		cc.shadowStopped = make(map[kv.Domain]bool)
	}
	cc.shadowStopped[domain] = true
	if cc.doms != nil {
		if ctx := cc.doms.GetCommitmentCtxForDomain(domain); ctx != nil {
			ctx.ResetPendingUpdates()
		}
	}
}

func (cc *commitmentCalculator) logShadowStop(domain kv.Domain, err error) {
	if cc.logger != nil {
		cc.logger.Error("["+cc.logPrefix+"] shadow commitment domain stopped", "domain", domain, "err", err)
	}
}

func (cc *commitmentCalculator) ShadowDomainStopped(domain kv.Domain) bool {
	if cc.shadowStopped[domain] {
		return true
	}
	if cc.roTx == nil {
		return false
	}
	p, ok := cc.roTx.AggTx().(interface{ CommitmentDomainStopped(kv.Domain) bool })
	return ok && p.CommitmentDomainStopped(domain)
}

func recordStoppedCommitmentDomains(tx kv.TemporalRwTx, local map[kv.Domain]bool) error {
	stopped, ok := tx.AggTx().(interface{ CommitmentDomainStopped(kv.Domain) bool })
	for _, domain := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		if !local[domain] && (!ok || !stopped.CommitmentDomainStopped(domain)) {
			continue
		}
		if err := rawdb.WriteCommitmentDomainStopped(tx, domain); err != nil {
			return err
		}
	}
	return nil
}

func cloneCommitmentReader(reader *asOfStateReader, roTx kv.TemporalTx, domain kv.Domain, txNum uint64) *asOfStateReader {
	clone := *reader
	clone.roTx = roTx
	clone.dr = reader.dr.CloneWithTx(roTx)
	if domain == kv.CommitmentBinDomain && reader.prefetched != nil {
		clone.prefetched = reader.prefetched.bin
	}
	clone.txNum = txNum
	return &clone
}

func (cc *commitmentCalculator) computeCommitmentArm(ctx context.Context, t commitTarget, arm *commitmentFoldArm, decorate func(commitment.PatriciaContext) commitment.PatriciaContext) ([]byte, error) {
	arm.ctx.SetStateReader(arm.reader)
	if arm.ctx.CommitmentDomain() == kv.CommitmentDomain {
		arm.ctx.SetFeed(&cc.feed.Feed)
	} else {
		arm.ctx.SetPBinFeed(cc.binFeed)
	}
	if !cc.ownsChangeset(t.blockNum) {
		rh, flushOwn, err := cc.computeIsolated(ctx, t, arm.ctx, arm.reader.roTx, arm.reader, decorate)
		if err != nil {
			return nil, err
		}
		if flushOwn != nil {
			if err := flushOwn(); err != nil {
				return nil, err
			}
		}
		return rh, nil
	}
	return cc.computeWithBlockAccumulator(ctx, t, arm.ctx, arm.reader.roTx, arm.reader, decorate)
}

// computeIsolated computes with no changeset diff, so a block that owns no
// changeset records into none. It returns the root and the flush of its own
// deferred updates, which the caller runs only once the root is accepted.
func (cc *commitmentCalculator) computeIsolated(ctx context.Context, t commitTarget, sdc *commitmentdb.SharedDomainsCommitmentContext, roTx kv.TemporalTx, reader commitmentdb.StateReader, decorate func(commitment.PatriciaContext) commitment.PatriciaContext) ([]byte, func() error, error) {
	if sdc == cc.doms.GetCommitmentContext() {
		if err := func() error {
			cc.doms.LockChangesetAccumulator()
			defer cc.doms.UnlockChangesetAccumulator()
			defer cc.doms.SwapCommitmentDiffLocked(sdc.CommitmentDomain(), nil)()
			return cc.doms.FlushPendingUpdatesLocked(roTx)
		}(); err != nil {
			return nil, nil, err
		}
	}

	rh, err := sdc.ComputeCommitmentWithDiff(ctx, roTx, true, t.blockNum, t.lastTxNum, cc.logPrefix, cc.progressFor(sdc), nil, reader, decorate)
	if err != nil {
		return nil, nil, err
	}
	if sdc == cc.doms.GetCommitmentContext() {
		return rh, func() error { return cc.doms.FlushPendingUpdatesWithoutChangeset(roTx) }, nil
	}
	return rh, nil, nil
}

func (cc *commitmentCalculator) isUnfrozenStepEdge(txNum uint64) bool {
	if cc.binFeed == nil {
		return cc.doms.IsUnfrozenStepEdge(cc.roTx, kv.CommitmentDomain, txNum)
	}
	if ss := cc.doms.StepSize(); ss == 0 || (txNum+1)%ss != 0 {
		return false
	}
	for _, domain := range cc.doms.CommitmentDomains() {
		if cc.domainFrozenAfter(domain, txNum) {
			continue
		}
		if cc.doms.IsUnfrozenStepEdge(cc.roTx, domain, txNum) {
			return true
		}
	}
	return false
}

func (cc *commitmentCalculator) progressFor(sdc *commitmentdb.SharedDomainsCommitmentContext) func(*commitment.CommitProgress) {
	if sdc == cc.doms.GetCommitmentContext() {
		return cc.recordProgress
	}
	return nil
}

// flushPendingUpdatesWithoutChangeset eagerly applies the pending deferred
// update under a nil accumulator — a pre-window block's branch deltas must
// not pend into the first window block's changeset-routed compute.

func (cc *commitmentCalculator) flushPendingUpdatesWithoutChangeset(ctx context.Context, br *blockResult) {
	err := cc.doms.FlushPendingUpdatesWithoutChangeset(cc.roTx)
	if err != nil {
		cc.publish(ctx, commitmentResult{
			blockNum: br.BlockNum,
			txNum:    br.lastTxNum,
			err:      fmt.Errorf("commitmentCalculator: %w", err),
		})
	}
}

func (cc *commitmentCalculator) publish(ctx context.Context, r commitmentResult) {
	if len(cc.shadowStopped) != 0 {
		r.stopped = maps.Clone(cc.shadowStopped)
	}
	// Best-effort send; log only genuine errors (wrong-root and shutdown cancels
	// are expected). The apply loop surfaces the authoritative error.
	if r.err != nil && cc.logger != nil &&
		!errors.Is(r.err, ErrWrongTrieRoot) &&
		!errors.Is(r.err, context.Canceled) &&
		!errors.Is(r.err, context.DeadlineExceeded) {
		cc.logger.Warn("["+cc.logPrefix+"] commitment compute failed", "block", r.blockNum, "txNum", r.txNum, "err", r.err)
	}
	select {
	case cc.out <- r:
	case <-ctx.Done():
	case <-cc.done:
	}
}

// computeWithBlockAccumulator runs ComputeCommitment with block N's own writes
// (branch nodes and the [state] marker) routed into an explicit diff — N's saved
// changeset when present, else the live accumulator's. Routing through the diff
// needs no changesetMu against a concurrent SetChangesetAccumulator, so the apply
// loop's DomainPut is never blocked by the fold.
//
// Hash-aware lookup is mandatory: pastChangesAccumulator can hold multiple
// changesets per block number after a fork-bounce (canonical and fork block N
// with different hashes), and a number-only lookup returns a non-deterministic
// match, misrouting the [state] write and producing off-by-one wrong roots. It
// also stamps the pending deferred update with the block's hash so the next
// call's FlushPendingUpdates uses the same hash-aware routing.
func (cc *commitmentCalculator) computeWithBlockAccumulator(ctx context.Context, t commitTarget, sdc *commitmentdb.SharedDomainsCommitmentContext, roTx kv.TemporalTx, reader commitmentdb.StateReader, decorate func(commitment.PatriciaContext) commitment.PatriciaContext) ([]byte, error) {
	defer func() {
		if upd := sdc.PeekPendingUpdate(); upd != nil && upd.BlockNum == t.blockNum {
			upd.BlockHash = t.blockHash
		}
	}()

	// Flush block N-1's own pending update (hash-routed to N-1's saved changeset,
	// independent of N's diff below).
	if sdc == cc.doms.GetCommitmentContext() {
		if err := cc.doms.FlushPendingUpdates(roTx); err != nil {
			return nil, err
		}
	}

	// The exec loop saves the accumulator by hash before dispatching the block, so
	// this identifies the block's changeset whatever the loop rotated to since. A
	// live-accumulator fallback would fold these writes into whichever block is bound.
	cs := cc.doms.GetChangesetByHash(t.blockNum, t.blockHash)
	if cs == nil {
		return nil, fmt.Errorf("no changeset accumulator saved for block %d (%x)", t.blockNum, t.blockHash)
	}
	diff := &cs.Diffs[sdc.CommitmentDomain()]
	return sdc.ComputeCommitmentWithDiff(ctx, roTx, true, t.blockNum, t.lastTxNum, cc.logPrefix, cc.progressFor(sdc), diff, reader, decorate)
}

// asOfStateReader reads account/storage/code at a specific txNum via
// sd.GetAsOf (which checks sd.mem first, then falls through to files).
// Commitment domain reads use GetLatest since branches are only written
// by the calculator sequentially.
type asOfStateReader struct {
	sd    *execctx.SharedDomains
	roTx  kv.TemporalTx
	txNum uint64
	// workerCtx, when non-nil, carries a worker's lock-free metrics accumulator so
	// the CommitmentDomain read routes through GetLatestContext instead of racing
	// the shared main accumulator. Nil on the main reader.
	workerCtx context.Context

	// dr is the shared account/storage/code reader (the multi-block versionMap
	// window over sd.mem + files). It carries its own files-fallback tx, so
	// concurrent users never share one.
	dr *state.LayeredDomainReader

	prefetched *branchPrefetcher
	// cur layers the folding block's own writes up to curTxNum (accounts, storage and code): the trie
	// also reads untouched siblings, and dr sees them only after the apply loop lands them in sd.mem.
	cur          *state.VersionMap
	curTxNum     uint64
	ownsBranches bool
}

func (r *asOfStateReader) WithHistory() bool { return false }

func (r *asOfStateReader) OwnsBranches() bool { return r.ownsBranches }

func (r *asOfStateReader) CheckDataAvailable(d kv.Domain, step kv.Step) error {
	return nil
}

func (r *asOfStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	if d == kv.CommitmentDomain || d == kv.CommitmentBinDomain {
		if enc, step, ok := r.prefetchedBranch(d, plainKey); ok {
			return enc, step, nil
		}
		// Branches: use GetLatest — written only by this calculator, sequential.
		if r.workerCtx != nil {
			return r.sd.GetLatestContext(r.workerCtx, d, r.roTx, plainKey)
		}
		return r.sd.GetLatest(d, r.roTx, plainKey)
	}
	if stepSize > 0 {
		step = kv.Step(r.txNum / stepSize)
	}
	if r.cur != nil && (d == kv.AccountsDomain || d == kv.StorageDomain) {
		enc, err = r.readFoldingBlock(d, plainKey)
		return enc, step, err
	}
	if r.cur != nil && d == kv.CodeDomain {
		if code, ok := r.cur.View(r.curTxNum, nil).GetCode(accounts.InternAddress(common.BytesToAddress(plainKey))); ok {
			return code, step, nil
		}
	}
	// Account/storage/code: the window layered over sd.mem + files.
	enc, ok, err := r.dr.ReadDomain(d, plainKey, r.txNum)
	if err != nil {
		return nil, 0, err
	}
	if !ok {
		enc = nil
	}
	return enc, step, nil
}

func (r *asOfStateReader) prefetchedBranch(d kv.Domain, key []byte) ([]byte, kv.Step, bool) {
	if r.prefetched == nil {
		return nil, 0, false
	}
	if _, maxStep, inMem := r.sd.GetLatestFromMemory(d, key); inMem || maxStep != kv.NoStepBound {
		return nil, 0, false
	}
	return r.prefetched.get(key)
}

func (r *asOfStateReader) LeafRefs(key, data []byte) *commitment.LeafRefs {
	if r.prefetched == nil || len(data) == 0 {
		return nil
	}
	return r.prefetched.leafRefs(key, data)
}

func (r *asOfStateReader) Clone(tx kv.TemporalTx) commitmentdb.StateReader {
	return r.clone(tx, nil)
}

func (r *asOfStateReader) readFoldingBlock(d kv.Domain, plainKey []byte) ([]byte, error) {
	view := r.cur.View(r.curTxNum, r.dr.StateReaderAt(r.txNum))
	if d == kv.AccountsDomain {
		acc, ok, _ := view.GetAccount(accounts.InternAddress(common.BytesToAddress(plainKey)))
		if !ok {
			return nil, view.Err()
		}
		return accounts.SerialiseV3(&acc), view.Err()
	}
	val, ok := view.GetStorage(accounts.InternAddress(common.BytesToAddress(plainKey[:length.Addr])), accounts.InternKey(common.BytesToHash(plainKey[length.Addr:])))
	if !ok || val.IsZero() {
		return nil, view.Err()
	}
	return val.Bytes(), view.Err()
}

// CloneForWorker meters the worker's CommitmentDomain reads into the per-worker
// accumulator carried by workerCtx, so a clone used during block assembly (where
// trie-warmup runs concurrently) doesn't write the shared main accumulator.
func (r *asOfStateReader) CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) commitmentdb.StateReader {
	return r.clone(tx, workerCtx)
}

func (r *asOfStateReader) clone(tx kv.TemporalTx, workerCtx context.Context) commitmentdb.StateReader {
	ownsBranches := r.sd != nil && r.sd.GetCommitmentContext() != nil && r.sd.GetCommitmentContext().Trie().Variant() == commitment.VariantCommitmentV3
	return &asOfStateReader{sd: r.sd, roTx: tx, txNum: r.txNum, workerCtx: workerCtx, dr: r.dr.CloneWithTx(tx), prefetched: r.prefetched, cur: r.cur, curTxNum: r.curTxNum, ownsBranches: ownsBranches}
}

// BindsWorkerTx: CloneForWorker rebinds roTx and the domain reader to the handed
// tx, so every read resolves on the worker's own tx and the fold need not serialize.
func (r *asOfStateReader) BindsWorkerTx() bool { return true }

const binaryShadowStoppedRemedy = "convert this datadir with integration commitment convert-pbt --keep-hex --output.datadir=<new dir>, then run integration commitment attach-pbt --from=<new dir>"

func CheckBinaryShadowRunning(tx kv.Getter, config *chain.Config, logger log.Logger) error {
	if config == nil {
		return nil
	}
	stopped, err := rawdb.ReadCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	if err != nil {
		return err
	}
	if lifecycle, ok := tx.(interface{ AggTx() any }); ok {
		if provider, ok := lifecycle.AggTx().(interface{ CommitmentDomainStopped(kv.Domain) bool }); ok {
			stopped = stopped || provider.CommitmentDomainStopped(kv.CommitmentBinDomain)
		}
	}
	if !stopped {
		return nil
	}
	if !config.IsBinaryTrieScheduled() {
		logger.Warn("binary commitment domain is stopped; a node given binaryTrieTime will refuse to start until it is rebuilt: " + binaryShadowStoppedRemedy)
		return nil
	}
	return fmt.Errorf("binary commitment domain is stopped and binaryTrieTime %d is scheduled, so every block from the fork on would fail: %s",
		*config.BinaryTrieTime, binaryShadowStoppedRemedy)
}
