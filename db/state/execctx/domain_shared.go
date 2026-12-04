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

package execctx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var mxFlushTook = metrics.GetOrCreateSummary("domain_flush_took")

// VersionedIO is the read/write tracking for parallel block execution.
// Implemented by execution/state.VersionedIO.
type VersionedIO interface {
	Len() int
}

// VersionMap is the multi-version write map for parallel block execution.
// Implemented by execution/state.VersionMap.
type VersionMap interface {
	SetBaseTxNum(baseTxNum uint64)
}

// KvList sort.Interface to sort write list by keys
type KvList struct {
	Keys []string
	Vals [][]byte
}

func (l *KvList) Push(key string, val []byte) {
	l.Keys = append(l.Keys, key)
	l.Vals = append(l.Vals, val)
}

func (l *KvList) Len() int {
	return len(l.Keys)
}

func (l *KvList) Less(i, j int) bool {
	return l.Keys[i] < l.Keys[j]
}

func (l *KvList) Swap(i, j int) {
	l.Keys[i], l.Keys[j] = l.Keys[j], l.Keys[i]
	l.Vals[i], l.Vals[j] = l.Vals[j], l.Vals[i]
}

type accHolder interface {
	SavePastChangesetAccumulator(blockHash common.Hash, blockNumber uint64, acc *changeset.StateChangeSet)
	SetChangesetAccumulator(acc *changeset.StateChangeSet)
}

// domainVisibleEndMemo caches DomainVisibleEnd per domain for one view at a time.
// Its sequence counter keeps lock-free reads coherent across view changes.
type domainVisibleEndMemo struct {
	ends   [kv.DomainLen]atomic.Uint64
	mu     sync.Mutex
	seq    atomic.Uint64
	viewID atomic.Uint64
	state  atomic.Uint32
}

// state packs two bits per domain into one word so a single atomic load
// returns a consistent (loaded, ok) pair: loadedBit says ends[domain] is
// memoized, okBit is the memoized ok answer of DomainVisibleEnd. The array
// size asserts at compile time that both halves fit in uint32.
var _ [32 - 2*int(kv.DomainLen)]struct{}

func visibleEndBits(domain kv.Domain) (loadedBit, okBit uint32) {
	loadedBit = uint32(1) << uint32(domain)
	return loadedBit, loadedBit << uint32(kv.DomainLen)
}

func (m *domainVisibleEndMemo) get(tx kv.TemporalTx, domain kv.Domain) (uint64, bool) {
	viewID := tx.ViewID()
	loadedBit, okBit := visibleEndBits(domain)
	seq := m.seq.Load()
	if seq&1 == 0 && m.viewID.Load() == viewID {
		if state := m.state.Load(); state&loadedBit != 0 {
			end := m.ends[domain].Load()
			if m.seq.Load() == seq {
				return end, state&okBit != 0
			}
		}
	}
	return m.load(tx, domain, viewID, loadedBit, okBit)
}

func (m *domainVisibleEndMemo) load(tx kv.TemporalTx, domain kv.Domain, viewID uint64, loadedBit, okBit uint32) (uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cachedViewID := m.viewID.Load()
	state := m.state.Load()
	if cachedViewID == viewID && state&loadedBit != 0 {
		return m.ends[domain].Load(), state&okBit != 0
	}

	m.seq.Add(1)
	defer m.seq.Add(1)

	if cachedViewID != viewID {
		state = 0
		m.viewID.Store(viewID)
	}
	end, ok := tx.Debug().DomainVisibleEnd(domain)
	m.ends[domain].Store(end)
	state |= loadedBit
	if ok {
		state |= okBit
	}
	m.state.Store(state)
	return end, ok
}

// reset takes mu so an in-flight load can't re-store pre-reset bits.
func (m *domainVisibleEndMemo) reset() {
	m.mu.Lock()
	m.seq.Add(1)
	m.state.Store(0)
	m.seq.Add(1)
	m.mu.Unlock()
}

func (sd *SharedDomains) domainVisibleEnd(tx kv.TemporalTx, domain kv.Domain) (uint64, bool) {
	if _, ok := tx.(kv.TemporalRwTx); ok {
		return sd.visibleEnds.get(tx, domain)
	}
	return tx.Debug().DomainVisibleEnd(domain)
}

// sdFrontier adapts one (SharedDomains, tx) pair to cache.Frontier: writable
// txs go through the SD's flush-coherent memo, read-only txs use their own
// tx-local memo.
type sdFrontier struct {
	sd *SharedDomains
	tx kv.TemporalTx
}

func (f sdFrontier) DomainVisibleEnd(domain kv.Domain) (uint64, bool) {
	return f.sd.domainVisibleEnd(f.tx, domain)
}

// cacheFrontierFor binds fill authority to the transaction's durable state
// version. StateCache admits it only while that version is current.
func (sd *SharedDomains) cacheFrontierFor(tx kv.TemporalTx) cache.Frontier {
	generationTx := kv.UnderlyingTx(tx)
	if generationTx == nil {
		return nil
	}
	stateVersion := sd.baseStateVersion
	txWritable := kv.UnderlyingTxIsWritable(generationTx)
	// A write transaction's ViewID is the snapshot ID it will create. After
	// commit, a new read transaction can have that ID but a newer state version.
	useBaseStateVersion := generationTx.ViewID() == sd.baseViewID && txWritable == sd.baseTxWritable
	if !useBaseStateVersion {
		var err error
		stateVersion, err = rawdb.GetStateVersion(generationTx)
		if err != nil {
			return nil
		}
	}
	return cache.FrontierWithStateVersion(sdFrontier{sd: sd, tx: tx}, stateVersion)
}

// cacheViewFor binds the shared state cache to tx's read view. Boxing the
// frontier allocates, so per-read paths hold the view in their getter instead
// of rebuilding it per call.
func (sd *SharedDomains) cacheViewFor(tx kv.TemporalTx) cache.ReadView {
	if sd.stateCache == nil || sd.detached.Load() {
		return cache.ReadView{}
	}
	return sd.stateCache.View(sd.cacheFrontierFor(tx))
}

// cacheReader is a frontier-less view: admission-gated fills are disabled,
// content-addressed fills still work. Safe on a nil cache.
func (sd *SharedDomains) cacheReader() cache.ReadView {
	if sd.detached.Load() {
		return cache.ReadView{}
	}
	return sd.stateCache.View(nil)
}

func IsDomainAheadOfBlocks(ctx context.Context, tx kv.TemporalRwTx, logger log.Logger) bool {
	doms, err := NewSharedDomains(ctx, tx, logger)
	if doms != nil {
		defer doms.Close()
	}
	if err != nil {
		logger.Debug("domain ahead of blocks", "err", err, "stack", dbg.Stack())
		return errors.Is(err, commitmentdb.ErrBehindCommitment)
	}
	return false
}

type SharedDomains struct {
	sdCtx *commitmentdb.SharedDomainsCommitmentContext

	stepSize uint64

	logger log.Logger

	txNum uint64
	// preExecStart, when set, makes SeekStart return this txNum as the execution START point instead
	// of the persisted commitment — the PRE-EXEC start model (flashblock resume past the already-
	// executed prefix in a maintained SD, whose advance SeekCommitment cannot recover because fork-
	// validation never commits). SeekCommitment (the commitment start model) is left untouched.
	preExecStart    uint64
	preExecStartSet bool
	receiptBase     ReceiptBase
	receiptBaseSet  bool
	// flashblockReceipts accumulates, in body order, the per-round receipts of the in-progress
	// flashblock block. The SD is the natural home: it is fresh per block (auto-reset) and carried
	// forward across rounds, exactly matching the accumulation lifecycle — so the seal derives
	// ReceiptHash/Bloom/GasUsed over the full body with ZERO re-execution.
	flashblockReceipts types.Receipts
	// flashblockAccess holds, in body order, each round's access record for the block access list, which the
	// close builds over the whole body; its contents belong to the executor.
	flashblockAccess []any
	// flashblockAccessList is the block access list the close built.
	flashblockAccessList types.BlockAccessList
	// flashblockAccumulating marks this SD as a flashblock PRE-EXECUTE accumulation round (set by
	// PreExecute). When set, exec SKIPS the per-round block-END (engine.Finalize): the block-end
	// belongs to the CLOSE, which runs exactly once via ValidateChain (a fresh SD → flag unset →
	// block-end runs). This is the clean discriminator between the two isForkValidation entry points
	// (PreExecute accumulation vs ValidateChain close), replacing the global FlashblockSkipBlockEnd.
	flashblockAccumulating bool
	currentStep            kv.Step
	baseViewID             uint64
	baseTxWritable         bool
	baseStateVersion       uint64

	// disableInlineTouchKey when true, DomainPut skips the TouchKey call.
	// Used when the commitment calculator goroutine owns the Updates buffer
	// and feeds touches via TouchPlainKeyDirect from the fan-out channel.
	disableInlineTouchKey bool
	// discardCommitment mirrors ExecuteBlockCfg.discardCommitment (exec-only mode):
	// the single source of truth is the cfg, threaded here via SetDiscardCommitment
	// at exec start, so IsUnfrozenStepEdge does not read dbg.DiscardCommitment()
	// independently.
	discardCommitment bool
	mem               kv.TemporalMemBatch
	metrics           kvmetrics.DomainMetrics
	nonExecMetrics    kvmetrics.DomainMetrics

	commitmentNanos atomic.Int64

	// blockOverlay is an in-memory overlay for block-level metadata writes (headers, bodies,
	// canonical hashes, TD, stage progress, forkchoice markers). It allows execution to
	// operate without holding an RwTx — writes accumulate here and are flushed atomically
	// alongside domain state via Flush().
	// Atomic because concurrent readers (RPC via LatestSD) may call BlockOverlay()
	// while Close() nils the pointer.
	blockOverlay    atomic.Pointer[membatchwithdb.MemoryMutation]
	borrowedOverlay bool

	// parent is an optional parent SD for read-through chaining. When set,
	// domain reads that miss in the local mem batch fall through to the parent's
	// mem batch before consulting the underlying tx. Used by the block builder
	// to read from the FCU's published SD without writing to it.
	parent *SharedDomains

	// stateCache is an optional cache for state data (accounts, storage, code);
	// cacheApplier is its authoritative writer handle (commit/unwind only).
	stateCache       *cache.StateCache
	cacheApplier     cache.Applier
	cacheUnwind      cacheUnwindState
	localCacheUnwind bool
	commitmentV3     bool

	// detachOnCancel, when set, lets an execution over this SD that its caller cancelled return at once and hand
	// the rest of its shutdown to the SD's owner, who discards the results. detached records that it did: from
	// then on the run's leftover goroutines keep out of the node-wide state cache, which later rounds have already
	// moved on from.
	detachOnCancel func(finish func())
	detached       atomic.Bool

	// Backing frontiers stay fixed while writes and staged unwinds remain in
	// mem; both reach the transaction during flush, which resets the memo.
	visibleEnds domainVisibleEndMemo

	// changesetMu guards the live changeset accumulator and the live commitment
	// diff: the exec loop's installs and binds, and every swap of or write into
	// the live commitment diff. DomainPut and DomainDel do not take it.
	changesetMu sync.Mutex

	// branchCache is the aggregator-scoped commitment cache consulted after local
	// and parent memory. It is nil when the shared branch cache is disabled or
	// unavailable.
	branchCache *commitment.BranchCache

	// versionedIO and versionMap carry the parallel executor's read/write
	// tracking across flashblock boundaries within a slot. The executor
	// populates them on first use (nil = fresh) and resets them at
	// block/slot boundary. The SD is the carrier, not the decision-maker.
	versionedIO VersionedIO
	versionMap  VersionMap
	// collector is the process-level KV-read metrics collector (aggregator
	// scope). Finished per-worker metrics are sent here (ownership transfer)
	// tagged by source. nil for test setups whose AggTx doesn't implement
	// kvmetrics.MetricsCollectorProvider.
	collector *kvmetrics.Collector

	// reqMetrics is an optional request-scoped accumulator for callers that read
	// through the plain AsStateGetter (nil per-read metrics) on a single goroutine —
	// e.g. an RPC handler that owns this SharedDomains for one request. Enabled
	// via StartRequestMetrics(source) and flushed to the collector at Close.
	// Single-owner (the request goroutine); never set on exec SDs, whose workers
	// pass their own per-worker instance through AsStateGetter options.
	reqMetrics *kvmetrics.DomainMetrics
	reqSource  kvmetrics.Source

	// adaptivePinController decides which contracts get pinned based on observed
	// miss pressure. nil when branchCache is nil or the adaptive layer is disabled.
	// Its miss callback is wired via Bind in EnableParaTrieDB; OnBlockComplete fires
	// from Commit using the in-flight (pre-Commit) tx.
	adaptivePinController *commitment.AdaptivePinController
}

// cacheUnwindState records the lowest boundary that the next durable cache
// publication must invalidate. It is separate from mem-batch changesets
// because an unwind without changesets must still revoke cache entries;
// merging states keeps the lowest boundary to cover every discarded range.
type cacheUnwindState struct {
	toTxNum uint64
	pending bool
}

// PickTrieVariant returns the commitment trie variant selected by the
// process-wide statecfg experimental-commitment flags. Callers that
// build a commitment.TrieConfig inline (e.g. short-lived RPC/builder/integrity
// SharedDomains) should use this so the flags are honored consistently across
// entry points instead of leaving Variant unset and relying on an implicit
// fallback inside the trie constructor.
func PickTrieVariant() commitment.TrieVariant {
	if statecfg.ExperimentalCommitmentV3 {
		return commitment.VariantCommitmentV3
	}
	return commitment.VariantParallelHexPatricia
}

func NewSharedDomains(ctx context.Context, tx kv.TemporalTx, logger log.Logger, opts ...SharedDomainOption) (*SharedDomains, error) {
	o := sharedDomainOptions{
		trieCfg:              commitment.DefaultTrieConfig(),
		useSharedBranchCache: true,
	}
	o.trieCfg.Variant = PickTrieVariant()
	for _, opt := range opts {
		opt(&o)
	}
	if o.trieCfg.Variant == commitment.VariantCommitmentV3 {
		o.useSharedBranchCache = false
	}
	trieCfg := o.trieCfg

	generationTx := kv.UnderlyingTx(tx)
	if generationTx == nil {
		return nil, errors.New("state version transaction is nil")
	}
	stateVersion, err := rawdb.GetStateVersion(generationTx)
	if err != nil {
		return nil, fmt.Errorf("read base state version: %w", err)
	}
	sd := &SharedDomains{
		logger:           logger,
		metrics:          kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
		nonExecMetrics:   kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
		stepSize:         tx.Debug().StepSize(),
		baseViewID:       generationTx.ViewID(),
		baseTxWritable:   kv.UnderlyingTxIsWritable(generationTx),
		baseStateVersion: stateVersion,
		localCacheUnwind: o.localCacheUnwind,
		commitmentV3:     trieCfg.Variant == commitment.VariantCommitmentV3,
	}

	if o.mem != nil {
		sd.mem = o.mem
	} else {
		sd.mem = tx.Debug().NewMemBatch(&sd.metrics)
	}
	// Fetch the aggregator-scope branch cache (lives on the commitment
	// Domain, shared across all SharedDomains derived from this
	// aggregator). The duck-typed BranchCacheProvider lookup avoids
	// importing db/state directly — db/state already imports execctx, so
	// the reverse import would create a cycle.
	var branchCache *commitment.BranchCache
	if p, ok := tx.AggTx().(commitment.BranchCacheProvider); ok && o.useSharedBranchCache {
		branchCache = p.BranchCache()
	}
	sd.branchCache = branchCache
	if p, ok := tx.AggTx().(kvmetrics.MetricsCollectorProvider); ok {
		sd.collector = p.MetricsCollector()
	}
	sd.sdCtx = commitmentdb.NewSharedDomainsCommitmentContext(sd, commitment.ModeDirect, tx.Debug().Dirs().Tmp, trieCfg)

	// Attach the read-through parent BEFORE SeekCommitment so a frontier block resolves its start position
	// from the parent's LIVE commitment (parenting), not the lagging DB. See merge-vs-parenting.
	sd.parent = o.parent
	// The pin controller is aggregator-scoped (co-located with branchCache) so pin
	// residency ages by block-access recency across all SharedDomains, not per-SD.
	if p, ok := tx.AggTx().(commitment.AdaptivePinControllerProvider); ok && o.useSharedBranchCache {
		sd.adaptivePinController = p.AdaptivePinController()
	}

	// After adaptivePinController is assigned: the wrapper binds it, and the
	// bare sdCtx call would not.
	if o.paraTrieDB != nil {
		sd.EnableParaTrieDB(o.paraTrieDB)
	}

	_, blockNum, err := sd.SeekCommitment(ctx, tx)
	if err != nil {
		return sd, err
	}

	// ErrBehindCommitment is an environmental signal; sd is fully initialized. SKIP it for a FRONTIER block
	// (a read-through parent is attached): such a block EXTENDS the canonical chain — its commitment resolves
	// from the parent's LIVE (uncommitted) state, so it is EXPECTED to be ahead of the canonical TxNums index
	// (which only advances at FCU). The frontier chains the txnum index through the parent itself
	// (copyFrontierChainTables in PreExecute), so comparing against the canonical TxNums.Last here is wrong and
	// spuriously trips ErrBehindCommitment (blocking a multi-deep extending branch that has not yet FCU'd).
	if blockNum > 0 && sd.parent == nil {
		lastBn, _, err := rawdbv3.TxNums.Last(tx)
		if err != nil {
			return sd, err
		}
		if lastBn < blockNum {
			return sd, fmt.Errorf("%w: TxNums index is at block %d and behind commitment %d", commitmentdb.ErrBehindCommitment, lastBn, blockNum)
		}
	}

	return sd, nil
}

type temporalPutDel struct {
	sd *SharedDomains
	tx kv.TemporalTx
}

func (pd *temporalPutDel) DomainPut(domain kv.Domain, k, v []byte, txNum uint64, prevVal []byte) error {
	return pd.sd.DomainPut(domain, pd.tx, k, v, txNum, prevVal)
}

func (pd *temporalPutDel) DomainDel(domain kv.Domain, k []byte, txNum uint64, prevVal []byte) error {
	return pd.sd.DomainDel(domain, pd.tx, k, txNum, prevVal)
}

func (pd *temporalPutDel) DomainDelPrefix(domain kv.Domain, prefix []byte, txNum uint64) error {
	return pd.sd.DomainDelPrefix(domain, pd.tx, prefix, txNum)
}

func (sd *SharedDomains) AsPutDel(tx kv.TemporalTx) kv.TemporalPutDel {
	return &temporalPutDel{sd, tx}
}

// changesetSwitcher is implemented by TemporalMemBatch to get/set changesets for deferred writes.
type changesetSwitcher interface {
	// GetChangesetByBlockNum returns the changeset for a given block number and
	// the block hash it is keyed under.
	GetChangesetByBlockNum(blockNumber uint64) (common.Hash, *changeset.StateChangeSet)
	// GetChangesetByHash returns the changeset saved under (blockNumber, blockHash).
	// Use in preference to GetChangesetByBlockNum when both are known —
	// pastChangesAccumulator can hold multiple changesets per block number after
	// a fork-bounce reorg, and number-only lookups are non-deterministic in that
	// scenario.
	GetChangesetByHash(blockNumber uint64, blockHash common.Hash) *changeset.StateChangeSet
	GetChangesetAccumulator() *changeset.StateChangeSet
	SetChangesetAccumulator(acc *changeset.StateChangeSet)
	SavePastChangesetAccumulator(blockHash common.Hash, blockNumber uint64, acc *changeset.StateChangeSet)
}

// Merge folds `other`'s state into sd. closeOther (the default true) spends and closes `other`; false keeps
// `other` fully alive and readable afterward so it can remain a live read-through parent (frontier
// parenting). See [[consensus_advance_untested_regression]] merge-vs-parenting.
func (sd *SharedDomains) Merge(ctx context.Context, sdTxNum uint64, other *SharedDomains, otherTxNum uint64, closeOther bool) error {
	if sdTxNum > otherTxNum {
		return fmt.Errorf("can't merge backwards: txnum: %d > %d", sdTxNum, otherTxNum)
	}

	if err := sd.mem.Merge(other.mem, closeOther); err != nil {
		return err
	}
	if other.cacheUnwind.pending {
		if other.localCacheUnwind || sd.stateCache != other.stateCache {
			sd.invalidateCaches(other.cacheUnwind.toTxNum)
		}
		if other.localCacheUnwind && sd.stateCache != other.stateCache {
			other.cacheApplier.Unwind(other.cacheUnwind.toTxNum)
		}
		sd.stageCacheUnwind(other.cacheUnwind.toTxNum)
	}

	// Merge block-level metadata from other's overlay into ours by flushing
	// other's overlay writes directly into our overlay (which implements kv.RwTx).
	if otherOverlay, sdOverlay := other.blockOverlay.Load(), sd.blockOverlay.Load(); otherOverlay != nil && sdOverlay != nil && otherOverlay != sdOverlay {
		if err := otherOverlay.Flush(ctx, sdOverlay); err != nil {
			return fmt.Errorf("blockOverlay merge: %w", err)
		}
	}

	// Transfer pending commitment update from other to sd. Skipped when NOT closing `other`:
	// TakePendingUpdate is destructive (removes it from other), which would break other as a live parent. In
	// the frontier flow the close flushed other's pending before the merge, so there is nothing to transfer.
	if closeOther {
		if otherUpd := other.sdCtx.TakePendingUpdate(); otherUpd != nil {
			sd.sdCtx.SetPendingUpdate(otherUpd)
		}
	}

	// Receipts accumulate in BODY ORDER across rounds and the seal derives gas, receipt count and receipt
	// root from them, so a staged round's receipts must fold with its state.
	sd.flashblockReceipts = append(sd.flashblockReceipts, other.flashblockReceipts...)
	sd.flashblockAccess = append(sd.flashblockAccess, other.flashblockAccess...)

	sd.txNum = otherTxNum
	sd.currentStep = kv.Step(otherTxNum / sd.stepSize)
	return nil
}

// WritesMergedAway reports whether a merge already took this SD's writes, so merging it again would persist nothing.
func (sd *SharedDomains) WritesMergedAway() bool {
	m, ok := sd.mem.(interface{ MergedAway() bool })
	return ok && m.MergedAway()
}

// probedWrites is the optional probe surface on the mem batch. Declared here rather than imported so
// execctx keeps no dependency on db/state (which already depends on execctx).
type probedWrites interface {
	ProbedWriteKeys() map[kv.Domain][][]byte
}

// PendingWriteCheckpoint snapshots, for every key this SD is about to flush, the value the SD itself
// currently holds. Taken immediately BEFORE a commit, it is the expectation a read-back immediately
// AFTER that commit must satisfy for the DB to be a faithful checkpoint of this SD.
//
// Deliberately NOT a correctness model: it asserts only that what was held survives the commit. The
// torn block defeats every derived check (body, receipts, txNum index all follow the receipts and
// agree with each other) — only the committed state dissents, and nothing has yet read it at the
// instant of commit rather than minutes later over RPC.
//
// Probe-only. Returns nil when ERIGON_WRITER_KEY_PROBE is off. `limit` caps the keys per domain so
// the post-commit read stays bounded; the caller is told how many were skipped.
func (sd *SharedDomains) PendingWriteCheckpoint(tx kv.TemporalTx, limit int) (map[kv.Domain]map[string][]byte, int, error) {
	pw, ok := sd.mem.(probedWrites)
	if !ok {
		return nil, 0, nil
	}
	keys := pw.ProbedWriteKeys()
	if len(keys) == 0 {
		return nil, 0, nil
	}
	out := make(map[kv.Domain]map[string][]byte, len(keys))
	skipped := 0
	for d, ks := range keys {
		vals := make(map[string][]byte, len(ks))
		for _, k := range ks {
			if limit > 0 && len(vals) >= limit {
				skipped++
				continue
			}
			if _, seen := vals[string(k)]; seen {
				continue
			}
			v, _, err := sd.GetLatest(d, tx, k)
			if err != nil {
				return nil, 0, fmt.Errorf("pending-write checkpoint: %s: %w", d.String(), err)
			}
			vals[string(k)] = append([]byte(nil), v...)
		}
		out[d] = vals
	}
	return out, skipped, nil
}

// ResetPendingUpdates clears all pending commitment updates.
func (sd *SharedDomains) ResetPendingUpdates() {
	if sd != nil && sd.sdCtx != nil {
		sd.sdCtx.ResetPendingUpdates()
	}
}

// FlushPendingUpdates applies the pending deferred commitment update.
// When the update's block has a saved changeset, the writes go straight into
// that changeset's commitment diff and need no lock; otherwise they go to the
// live diff under changesetMu, taken here unless the caller already holds it.
func (sd *SharedDomains) FlushPendingUpdates(tx kv.TemporalTx) error {
	return sd.flushPendingUpdates(tx, false)
}

// FlushPendingUpdatesLocked is the variant for callers that already hold
// changesetMu via LockChangesetAccumulator.
func (sd *SharedDomains) FlushPendingUpdatesLocked(tx kv.TemporalTx) error {
	return sd.flushPendingUpdates(tx, true)
}

// FlushPendingUpdatesWithoutChangeset flushes the pending deferred commitment
// update (if any) into no changeset at all, skipping FlushPendingUpdates's
// hash-aware lookup and its fall-back to whatever accumulator is live — a
// pre-window block's branch deltas must not land in a later block's changeset.
// Needs no lock: see DomainPutCommitmentDiff.
func (sd *SharedDomains) FlushPendingUpdatesWithoutChangeset(tx kv.TemporalTx) error {
	upd := sd.sdCtx.TakePendingUpdate()
	if upd == nil {
		return nil
	}
	defer upd.Clear()
	return sd.applyPendingUpdate(tx, upd, nil)
}

func (sd *SharedDomains) applyPendingUpdate(tx kv.TemporalTx, upd *commitment.PendingCommitmentUpdate, diff *kv.DomainDiff) error {
	if upd.Deltas != nil {
		return sd.PutCommitmentBranches(tx, upd.Deltas, upd.TxNum, diff)
	}
	putBranch := func(prefix, data, prevData []byte) error {
		return sd.DomainPutCommitmentDiff(tx, prefix, data, upd.TxNum, prevData, diff)
	}
	_, err := commitment.ApplyDeferredBranchUpdates(upd.Deferred, runtime.NumCPU(), putBranch, upd.Metrics)
	return err
}

func (sd *SharedDomains) PutCommitmentBranches(roTx kv.TemporalTx, parts [][]commitment.BranchDelta, txNum uint64, diff *kv.DomainDiff) error {
	if batch, ok := sd.mem.(commitmentBranchBatchWriter); ok {
		return batch.PutOwnedCommitmentBranches(parts, txNum, diff)
	}
	for _, part := range parts {
		for i := range part {
			if err := sd.DomainPutCommitmentDiff(roTx, part[i].Key, part[i].Data, txNum, part[i].Prev, diff); err != nil {
				return err
			}
		}
	}
	return nil
}

func (sd *SharedDomains) flushPendingUpdates(tx kv.TemporalTx, lockHeld bool) error {
	upd := sd.sdCtx.TakePendingUpdate()
	if upd == nil {
		return nil
	}
	defer upd.Clear()

	if switcher, ok := sd.mem.(changesetSwitcher); ok {
		// Hash-aware lookup when the pending update carries a BlockHash. This
		// disambiguates pastChangesAccumulator entries when multiple changesets
		// exist for the same block number (canonical + fork during a reorg-bounce).
		// Falls back to the legacy number-only lookup if the hash isn't set
		// (zero hash) — preserves behavior for callers that don't yet thread
		// the hash through.
		var cs *changeset.StateChangeSet
		if upd.BlockHash != (common.Hash{}) {
			cs = switcher.GetChangesetByHash(upd.BlockNum, upd.BlockHash)
		} else {
			_, cs = switcher.GetChangesetByBlockNum(upd.BlockNum)
		}
		if cs != nil {
			// Writing into the changeset's own diff leaves the commitment writer's
			// diff alone, so the apply fold's changeset binds do not wait on the flush.
			return sd.applyPendingUpdate(tx, upd, &cs.Diffs[kv.CommitmentDomain])
		}
	}

	// No saved changeset: write into the live diff, which the exec loop also rewrites.
	if !lockHeld {
		sd.changesetMu.Lock()
		defer sd.changesetMu.Unlock()
	}
	return sd.applyPendingUpdate(tx, upd, sd.mem.(commitmentDiffSwapper).CommitmentDiff())
}

// AsStateGetter returns an execution-aware getter with optimized code reads.
func (sd *SharedDomains) AsStateGetter(tx kv.TemporalTx, opts execctxapi.StateGetterOptions) execctxapi.StateGetter {
	metrics := opts.Metrics()
	if !dbg.KVReadLevelledMetrics {
		metrics = nil
	}
	g := &stateGetter{sd: sd, tx: tx, m: metrics, view: sd.cacheViewFor(tx), codeBuf: opts.CodeBuf()}
	if g.codeBuf == nil {
		g.codeBuf = &g.ownCodeBuf
	}
	return g
}

// MergeMetrics hands a boundary producer's accumulator to three sinks: the
// per-batch sd.metrics (under one lock, for the per-batch log line), the
// process-level collector (grouped by source), and, unless the source is exec,
// sd.nonExecMetrics, subtracted back out of a block's read breakdown. For low-frequency
// boundary producers (commitment fold, warmup teardown) off the per-tx hot path:
// the collector send blocks if the buffer is momentarily full (rare, brief, and
// lossless). Ownership of wm transfers to the collector — the caller must not
// touch wm again. The exec hot path does NOT use this (see MergeExecMetrics +
// Collector().TrySend, which never blocks and retains on a full buffer).
func (sd *SharedDomains) MergeMetrics(source kvmetrics.Source, wm *kvmetrics.DomainMetrics) {
	sd.metrics.Merge(wm)
	if dbg.KVReadLevelledMetrics && source != kvmetrics.SourceExec {
		sd.nonExecMetrics.Merge(wm)
	}
	sd.collector.Send(source, wm)
}

// MergeExecMetrics folds wm into the per-batch sd.metrics aggregate only (the log
// line), without touching the collector. The exec hot path calls this each task
// for the log, and feeds the collector separately via a retained accumulator so
// a full collector buffer can never block or drop. wm is read, not retained.
// Reads only, and exec-only by contract: writes never reach nonExecMetrics, and a
// non-exec producer that skips MergeMetrics has its reads billed to execution.
func (sd *SharedDomains) MergeExecMetrics(wm *kvmetrics.DomainMetrics) {
	sd.metrics.Merge(wm)
}

// Collector returns the process-level KV-read metrics collector (may be nil).
func (sd *SharedDomains) Collector() *kvmetrics.Collector {
	return sd.collector
}

// StartRequestMetrics enables request-scoped metering for plain AsStateGetter reads on
// this SharedDomains, tagged with source. For single-goroutine owners (an RPC
// handler). The accumulator is flushed to the collector at Close. No-op when read
// metrics are off or there is no collector. Do NOT use on a SharedDomains shared
// across goroutines — the accumulator is single-owner.
func (sd *SharedDomains) StartRequestMetrics(source kvmetrics.Source) {
	if !dbg.KVReadLevelledMetrics || sd.collector == nil {
		return
	}
	sd.reqMetrics = kvmetrics.NewDomainMetrics()
	sd.reqSource = source
}

// flushRequestMetrics hands any request-scoped accumulator to the collector.
// Called at Close. Idempotent.
func (sd *SharedDomains) flushRequestMetrics() {
	if sd.reqMetrics == nil {
		return
	}
	sd.collector.Send(sd.reqSource, sd.reqMetrics)
	sd.reqMetrics = nil
}

// LockChangesetAccumulator and UnlockChangesetAccumulator hold changesetMu
// across several *Locked calls, such as a swap of the live accumulator, a
// flush into it and the restore.
//
// Inside the locked window callers must use the *Locked variants
// (SwapCommitmentDiffLocked) — the public Set/Get acquire the same Mutex
// and would self-deadlock.
func (sd *SharedDomains) LockChangesetAccumulator()   { sd.changesetMu.Lock() }
func (sd *SharedDomains) UnlockChangesetAccumulator() { sd.changesetMu.Unlock() }

// SetChangesetAccumulator installs the given accumulator as the global
// "current" target for DomainPut/DomainDel diff recording. Locks
// changesetMu internally for the brief write — concurrent apply/calc
// paths cannot torn-write or torn-read this pointer.
func (sd *SharedDomains) SetChangesetAccumulator(acc *changeset.StateChangeSet) {
	sd.changesetMu.Lock()
	sd.setChangesetAccumulatorLocked(acc)
	sd.changesetMu.Unlock()
}

// setChangesetAccumulatorLocked is the unlocked variant of
// SetChangesetAccumulator for use under changesetMu.
func (sd *SharedDomains) setChangesetAccumulatorLocked(acc *changeset.StateChangeSet) {
	sd.mem.(accHolder).SetChangesetAccumulator(acc)
}

// GetChangesetAccumulator returns the currently-installed live changeset
// accumulator (the one DomainPut writes diff entries into). Returns nil if
// none is installed. Locks changesetMu internally — must NOT be called
// while already holding the lock (locked-window callers use
// SwapCommitmentDiffLocked).
func (sd *SharedDomains) GetChangesetAccumulator() *changeset.StateChangeSet {
	sd.changesetMu.Lock()
	defer sd.changesetMu.Unlock()
	return sd.getChangesetAccumulatorLocked()
}

// getChangesetAccumulatorLocked is the unlocked variant of
// GetChangesetAccumulator for use under changesetMu.
func (sd *SharedDomains) getChangesetAccumulatorLocked() *changeset.StateChangeSet {
	if h, ok := sd.mem.(changesetSwitcher); ok {
		return h.GetChangesetAccumulator()
	}
	return nil
}

// commitmentBranchDiffWriter must be implemented by every mem batch behind
// SharedDomains: the fallback it would otherwise need is sd.DomainPut, which
// silently drops the explicit diff and records into whatever
// SetChangesetAccumulator last installed.
type commitmentBranchDiffWriter interface {
	PutCommitmentBranchDiff(k string, v []byte, txNum uint64, preval []byte, diff *kv.DomainDiff) error
}

// DomainPutCommitmentDiff is DomainPut(kv.CommitmentDomain, ...) with an
// explicit diff target instead of whatever SetChangesetAccumulator most
// recently installed on the commitment writer. The commitment domain has
// exactly one writer (the parallel commitment calculator), so this needs no
// lock to stay race-free — see TemporalMemBatch.PutCommitmentBranchDiff.
func (sd *SharedDomains) DomainPutCommitmentDiff(roTx kv.TemporalTx, k, v []byte, txNum uint64, prevVal []byte, diff *kv.DomainDiff) error {
	if v == nil {
		return errors.New("DomainPutCommitmentDiff: trying to put nil value, not allowed")
	}
	ks := string(k)
	prevVal, err := sd.resolvePrevVal(kv.CommitmentDomain, roTx, k, ks, v, prevVal)
	if err != nil {
		return err
	}
	if bytes.Equal(prevVal, v) {
		return nil
	}
	return sd.mem.(commitmentBranchDiffWriter).PutCommitmentBranchDiff(ks, v, txNum, prevVal, diff)
}

type commitmentBranchBatchWriter interface {
	PutOwnedCommitmentBranches(parts [][]commitment.BranchDelta, txNum uint64, diff *kv.DomainDiff) error
}

// commitmentDiffPutDel implements kv.TemporalPutDel, routing commitment-domain
// writes through an explicit diff (DomainPutCommitmentDiff) instead of the
// shared, lockable target SetChangesetAccumulator installs. Non-commitment
// domains fall back to the normal DomainPut/DomainDel — TrieContext.PutBranch
// (the only real caller) only ever writes kv.CommitmentDomain.
type commitmentDiffPutDel struct {
	temporalPutDel
	diff *kv.DomainDiff
}

func (p *commitmentDiffPutDel) DomainPut(domain kv.Domain, k, v []byte, txNum uint64, prevVal []byte) error {
	if domain == kv.CommitmentDomain {
		return p.sd.DomainPutCommitmentDiff(p.tx, k, v, txNum, prevVal, p.diff)
	}
	return p.temporalPutDel.DomainPut(domain, k, v, txNum, prevVal)
}

func (p *commitmentDiffPutDel) DomainDel(domain kv.Domain, k []byte, txNum uint64, prevVal []byte) error {
	if domain == kv.CommitmentDomain {
		panic("commitmentDiffPutDel.DomainDel called for kv.CommitmentDomain: branch removal must go through DomainPut with an empty, non-nil value so it routes through the explicit diff")
	}
	return p.temporalPutDel.DomainDel(domain, k, txNum, prevVal)
}

func (p *commitmentDiffPutDel) DomainDelPrefix(domain kv.Domain, prefix []byte, txNum uint64) error {
	if domain == kv.CommitmentDomain {
		panic("commitmentDiffPutDel.DomainDelPrefix called for kv.CommitmentDomain: not supported by the explicit-diff routing path")
	}
	return p.temporalPutDel.DomainDelPrefix(domain, prefix, txNum)
}

// AsPutDelWithDiff is AsPutDel, but commitment-domain writes route
// through diff explicitly rather than the shared SetChangesetAccumulator
// target — see commitmentDiffPutDel.
func (sd *SharedDomains) AsPutDelWithDiff(tx kv.TemporalTx, diff *kv.DomainDiff) kv.TemporalPutDel {
	return &commitmentDiffPutDel{temporalPutDel{sd, tx}, diff}
}

// commitmentDiffSwapper must be implemented by every mem batch behind
// SharedDomains: the only alternative is redirecting all domain writers,
// which is unsafe now that DomainPut takes no lock.
type commitmentDiffSwapper interface {
	SetCommitmentDiff(acc *changeset.StateChangeSet)
	SetCommitmentDiffRaw(d *kv.DomainDiff)
	CommitmentDiff() *kv.DomainDiff
}

// SwapCommitmentDiffLocked points the commitment writer's diff at acc and
// returns a func restoring the previous one. Every other domain writer is left
// alone, so apply-side writes need no lock. Callers must hold changesetMu.
// A write with a known target diff should use DomainPutCommitmentDiff
// instead, which needs no lock.
func (sd *SharedDomains) SwapCommitmentDiffLocked(acc *changeset.StateChangeSet) (restore func()) {
	h := sd.mem.(commitmentDiffSwapper)
	prev := h.CommitmentDiff()
	h.SetCommitmentDiff(acc)
	return func() { h.SetCommitmentDiffRaw(prev) }
}

// GetChangesetByBlockNum returns the saved changeset for a given block
// number (and the block hash it was saved under), or (zero hash, nil) if
// no such changeset has been saved via SavePastChangesetAccumulator.
//
// WARNING: ambiguous when pastChangesAccumulator holds multiple changesets
// for the same block number (e.g. canonical + fork during a reorg-bounce).
// Prefer GetChangesetByHash when the caller has the block hash available.
func (sd *SharedDomains) GetChangesetByBlockNum(blockNumber uint64) (common.Hash, *changeset.StateChangeSet) {
	if h, ok := sd.mem.(changesetSwitcher); ok {
		return h.GetChangesetByBlockNum(blockNumber)
	}
	return common.Hash{}, nil
}

// GetChangesetByHash returns the saved changeset for an exact (blockNumber,
// blockHash) key, or nil if not found. Use this when the caller knows both —
// pastChangesAccumulator can hold multiple changesets per block number after
// a fork-bounce reorg, and number-only lookups are non-deterministic.
func (sd *SharedDomains) GetChangesetByHash(blockNumber uint64, blockHash common.Hash) *changeset.StateChangeSet {
	if h, ok := sd.mem.(changesetSwitcher); ok {
		return h.GetChangesetByHash(blockNumber, blockHash)
	}
	return nil
}

func (sd *SharedDomains) SavePastChangesetAccumulator(blockHash common.Hash, blockNumber uint64, acc *changeset.StateChangeSet) {
	sd.mem.(accHolder).SavePastChangesetAccumulator(blockHash, blockNumber, acc)
}

// TakePastChangeset removes and returns the changeset this SharedDomains holds for blockNumber.
func (sd *SharedDomains) TakePastChangeset(blockNumber uint64) (*changeset.StateChangeSet, error) {
	if sd.mem == nil {
		return nil, nil
	}
	h, ok := sd.mem.(interface {
		TakePastChangeset(uint64) (*changeset.StateChangeSet, error)
	})
	if !ok {
		return nil, fmt.Errorf("take changeset of block %d: %T holds no changesets", blockNumber, sd.mem)
	}
	return h.TakePastChangeset(blockNumber)
}

func (sd *SharedDomains) GetDiffset(tx kv.RwTx, blockHash common.Hash, blockNumber uint64) ([kv.DomainLen][]kv.DomainEntryDiff, bool, error) {
	d, ok, err := sd.mem.GetDiffset(tx, blockHash, blockNumber)
	if ok || err != nil {
		return d, ok, err
	}
	// Resolve through the parent chain: a fork-validation SD is freshly
	// constructed with an empty mem batch, so the diffsets of the canonical
	// blocks it must unwind live in the canonical generation's
	// pastChangesAccumulator, reachable only via the parent link. Without
	// this an unwind silently runs with no unwind set.
	if sd.parent != nil {
		return sd.parent.GetDiffset(tx, blockHash, blockNumber)
	}
	return d, ok, err
}

// Unwind drops [txNumUnwindTo, ∞)
func (sd *SharedDomains) Unwind(txNumUnwindTo uint64, changeset *[kv.DomainLen][]kv.DomainEntryDiff) {
	sd.mem.Unwind(txNumUnwindTo, changeset)
	sd.unwindCollectedTouches(changeset)
	if !sd.localCacheUnwind {
		sd.invalidateCaches(txNumUnwindTo)
	}
	sd.stageCacheUnwind(txNumUnwindTo)
}

func (sd *SharedDomains) unwindCollectedTouches(diffs *[kv.DomainLen][]kv.DomainEntryDiff) {
	updates := sd.sdCtx.GetUpdates()
	if updates.Mode() != commitment.ModeCollect {
		return
	}
	retouch := func(key string) {
		domain := kv.StorageDomain
		if len(key) == length.Addr {
			domain = kv.AccountsDomain
		}
		if v, _, _, ok := sd.latestFromMem(domain, []byte(key)); ok {
			sd.sdCtx.TouchKey(domain, key, v)
		}
	}
	if diffs == nil {
		for _, key := range updates.UntouchAll() {
			retouch(key)
		}
		return
	}
	for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		for _, diff := range diffs[d] {
			key := diff.Key[:len(diff.Key)-8]
			if updates.Untouch(key) {
				retouch(strings.Clone(key))
			}
		}
	}
}

func (sd *SharedDomains) invalidateCaches(txNum uint64) {
	if sd.branchCache != nil {
		sd.branchCache.Unwind(txNum)
	}
	sd.cacheApplier.Unwind(txNum)
}

func (sd *SharedDomains) hasLocalCacheUnwind() bool {
	return sd.localCacheUnwind && sd.cacheUnwind.pending
}

func (sd *SharedDomains) rejectedByLocalUnwind(cTxNum uint64) bool {
	return sd.hasLocalCacheUnwind() && cTxNum >= sd.cacheUnwind.toTxNum
}

// stageCacheUnwind retains the lowest boundary so every staged discarded
// range is covered by the next durable cache publication.
func (sd *SharedDomains) stageCacheUnwind(txNumUnwindTo uint64) {
	if !sd.cacheUnwind.pending || txNumUnwindTo < sd.cacheUnwind.toTxNum {
		sd.cacheUnwind.toTxNum = txNumUnwindTo
	}
	sd.cacheUnwind.pending = true
}

func (sd *SharedDomains) GetMemBatch() kv.TemporalMemBatch { return sd.mem }
func (sd *SharedDomains) SetInMemHistoryReads(v bool)      { sd.mem.SetInMemHistoryReads(v) }
func (sd *SharedDomains) InMemHistoryReads() bool          { return sd.mem.InMemHistoryReads() }

// GetLatestFromMemory reads local and parent memory. On a miss, maxStep is the
// upper bound that a fallback read must honor.
func (sd *SharedDomains) GetLatestFromMemory(domain kv.Domain, key []byte) (v []byte, maxStep kv.Step, ok bool) {
	v, _, maxStep, ok = sd.latestFromMem(domain, key)
	return v, maxStep, ok
}

// SetParent sets a parent SD for read-through domain chaining. Domain reads
// that miss in the local mem batch will check the parent's mem batch before
// falling through to the underlying tx/aggregator.
func (sd *SharedDomains) SetParent(parent *SharedDomains) { sd.parent = parent }

// BlockOverlay returns the in-memory overlay for block-level metadata (headers, bodies,
// canonical hashes, TD, stage progress, forkchoice markers). Callers can use this
// as a kv.RwTx to route rawdb writes through the overlay instead of a real RwTx.
// Returns nil if no overlay has been initialized via InitBlockOverlay.
func (sd *SharedDomains) BlockOverlay() *membatchwithdb.MemoryMutation { return sd.blockOverlay.Load() }

func (sd *SharedDomains) CloseBlockOverlay() {
	if sd.borrowedOverlay {
		sd.blockOverlay.Store(nil)
		return
	}
	if overlay := sd.blockOverlay.Swap(nil); overlay != nil {
		overlay.Close()
	}
}

// BorrowBlockOverlay points this SD at another's block overlay WITHOUT taking ownership: the block metadata
// in it is written by the insert, not by execution, and is identical whether a round is kept or dropped.
func (sd *SharedDomains) BorrowBlockOverlay(owner *SharedDomains) {
	if owner == nil {
		return
	}
	if old := sd.blockOverlay.Swap(owner.blockOverlay.Load()); old != nil && !sd.borrowedOverlay {
		old.Close()
	}
	sd.borrowedOverlay = true
}

// BlockOverlayTemporalTx returns a read-only temporal view of the block overlay.
// This allows consumers (RPC, shutter) to read uncommitted block data with
// temporal (state history) support. Returns nil if no overlay is active.
func (sd *SharedDomains) BlockOverlayTemporalTx(roTx kv.TemporalTx) kv.TemporalTx {
	overlay := sd.blockOverlay.Load()
	if overlay == nil {
		return nil
	}
	return overlay.NewTemporalReadView(roTx)
}

// InitBlockOverlay creates (or replaces) the block-level metadata overlay backed by
// the given base transaction. Writes to the overlay are visible to subsequent reads
// and are flushed atomically alongside domain state via Flush().
func (sd *SharedDomains) InitBlockOverlay(tx kv.TemporalTx) error {
	if old := sd.blockOverlay.Load(); old != nil {
		old.Close()
	}
	overlay, err := membatchwithdb.NewMemoryBatch(tx)
	if err != nil {
		return fmt.Errorf("init block overlay: %w", err)
	}
	overlay.DomainReader = sd
	sd.blockOverlay.Store(overlay)
	return nil
}

func (sd *SharedDomains) GetCommitmentCtx() *commitmentdb.SharedDomainsCommitmentContext {
	return sd.sdCtx
}

func (sd *SharedDomains) Logger() log.Logger { return sd.logger }

// SetStateCache hands this SD the process-global state cache to manage:
// Commit applies committed updates after a successful DB commit, Unwind
// invalidates them, and the SD's reads populate it through admission-gated
// fills. No-op when USE_STATE_CACHE is off or the cache is nil.
func (sd *SharedDomains) SetStateCache(stateCache *cache.StateCache) {
	if !dbg.UseStateCache || stateCache == nil {
		return
	}
	sd.BindStateCache(stateCache)
}

// BindStateCache attaches a cache unconditionally, bypassing the USE_STATE_CACHE
// check in SetStateCache. Tests use it so they always exercise the cache without
// mutating the process-global flag, which would race t.Parallel tests.
func (sd *SharedDomains) BindStateCache(stateCache *cache.StateCache) {
	sd.stateCache = stateCache
	sd.cacheApplier = stateCache.Applier()
	sd.cacheApplier.Initialize(sd.baseStateVersion)
}

// SetDetachOnCancel marks this SD's results as disposable: an execution over it that is cancelled may return
// without waiting for its shutdown, handing fn the rest of that shutdown (finish). fn then owns releasing the SD.
func (sd *SharedDomains) SetDetachOnCancel(fn func(finish func())) { sd.detachOnCancel = fn }

// CanDetachOnCancel reports whether a cancelled execution over this SD may return before its shutdown.
func (sd *SharedDomains) CanDetachOnCancel() bool { return sd.detachOnCancel != nil }

// DetachOnCancel hands the rest of a cancelled execution's shutdown to this SD's owner. It does nothing and
// reports false when the SD's results are not disposable.
func (sd *SharedDomains) DetachOnCancel(finish func()) bool {
	if sd.detachOnCancel == nil || !sd.detached.CompareAndSwap(false, true) {
		return false
	}
	sd.detachOnCancel(finish)
	return true
}

// Detached reports whether an execution over this SD returned before its shutdown; its owner closes the SD.
func (sd *SharedDomains) Detached() bool { return sd.detached.Load() }

func (sd *SharedDomains) SetVersionedIO(v VersionedIO) { sd.versionedIO = v }
func (sd *SharedDomains) GetVersionedIO() VersionedIO  { return sd.versionedIO }
func (sd *SharedDomains) SetVersionMap(v VersionMap)   { sd.versionMap = v }
func (sd *SharedDomains) GetVersionMap() VersionMap    { return sd.versionMap }
func (sd *SharedDomains) ResetParallelExecState() {
	sd.versionedIO = nil
	sd.versionMap = nil
}

// GuardAggregatorForCache forbids visibility lowering on db's aggregator when
// sc is a fill-enabled StateCache: fill admission relies on view frontiers
// never decreasing. This is the one place that binds the invariant — call it
// wherever a fill-enabled cache is wired over a DB. Duck-typed so the storage
// layer need not know the cache type (and vice versa) — but load-bearing, so
// a db that cannot produce its aggregator fails loudly instead of silently
// dropping the guard. A nil or apply-only cache needs no guard.
func GuardAggregatorForCache(db any, sc *cache.StateCache) {
	if sc == nil || !sc.FillsEnabled() {
		return
	}
	h, ok := db.(interface{ Agg() any })
	if !ok {
		panic(fmt.Sprintf("assert: fill-enabled StateCache wired over %T, which cannot produce its aggregator — the visibility-lowering guard would be silently dropped", db))
	}
	agg := h.Agg()
	f, ok := agg.(interface{ ForbidVisibilityLowering() })
	if !ok {
		panic(fmt.Sprintf("assert: aggregator %T lacks ForbidVisibilityLowering — the visibility-lowering guard would be silently dropped", agg))
	}
	f.ForbidVisibilityLowering()
}

// InitStateCacheVersion lets read-only txs use the state cache before the first
// executed block binds it. Only a node with executed blocks qualifies: snapshot
// downloads add state without advancing the state version, and Execution
// progress is raised only after the initial download completes.
func InitStateCacheVersion(ctx context.Context, db kv.RoDB, sc *cache.StateCache) error {
	return db.View(ctx, func(tx kv.Tx) error {
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil || progress == 0 {
			return err
		}
		stateVersion, err := rawdb.GetStateVersion(tx)
		if err != nil {
			return err
		}
		sc.Applier().Initialize(stateVersion)
		return nil
	})
}

// PrintCacheStats logs the state cache hit/miss counters and resets them.
// No-op when the cache is disabled. The cache is an SD-internal detail, so
// callers observe it through SD rather than reaching for the cache directly.
func (sd *SharedDomains) PrintCacheStats() {
	if sd.stateCache != nil {
		sd.stateCache.PrintStatsAndReset()
	}
}

func (sd *SharedDomains) Size() uint64 {
	return sd.mem.SizeEstimate()
}

func (sd *SharedDomains) IndexAdd(table kv.InvertedIdx, key []byte, txNum uint64) (err error) {
	return sd.mem.IndexAdd(table, key, txNum)
}

func (sd *SharedDomains) StepSize() uint64 { return sd.stepSize }

// IsUnfrozenStepEdge reports whether txNum is the last tx of a step whose
// commitment is not yet frozen into files — where a step-boundary checkpoint
// must be written.
func (sd *SharedDomains) IsUnfrozenStepEdge(roTx kv.TemporalTx, txNum uint64) bool {
	ss := sd.stepSize
	if ss == 0 || sd.discardCommitment {
		return false
	}
	if (txNum+1)%ss != 0 {
		return false
	}
	return txNum/ss >= uint64(roTx.StepsInFiles(kv.CommitmentDomain))
}

// SetTxNum sets txNum for all domains as well as common txNum for all domains
// Requires for sd.rwTx because of commitment evaluation in shared domains if stepSize is reached
func (sd *SharedDomains) SetTxNum(txNum uint64) {
	sd.txNum = txNum
	sd.currentStep = kv.Step(txNum / sd.stepSize)
}

func (sd *SharedDomains) TxNum() uint64 { return sd.txNum }

// SetPreExecStart selects the PRE-EXEC start model for SeekStart: execution resumes at txNum
// (the flashblock prefix end) rather than the persisted commitment. Set by PreExecute per round.
func (sd *SharedDomains) SetPreExecStart(txNum uint64) {
	sd.preExecStart = txNum
	sd.preExecStartSet = true
}

// ClearPreExecStart reverts SeekStart to the commitment start model.
func (sd *SharedDomains) ClearPreExecStart() { sd.preExecStartSet = false }

// ReceiptBase is what a block's transactions before a resume point used: the receipts of the transactions that
// follow continue from it.
type ReceiptBase struct {
	CumulativeGasUsed uint64
	BlobGasUsed       uint64
	NextLogIndex      uint32
}

// SetPreExecReceiptBase gives a round that resumes mid-block the receipt offsets of the block so far.
func (sd *SharedDomains) SetPreExecReceiptBase(b ReceiptBase) {
	sd.receiptBase = b
	sd.receiptBaseSet = true
}

func (sd *SharedDomains) ClearPreExecReceiptBase() { sd.receiptBaseSet = false }

// PreExecReceiptBase returns the receipt offsets a resumed round continues from, if set.
func (sd *SharedDomains) PreExecReceiptBase() (ReceiptBase, bool) {
	return sd.receiptBase, sd.receiptBaseSet
}

// AppendFlashblockReceipts appends a flashblock round's new-tx receipts to this SD's accumulated
// full-body receipt list (in body order). Called by the executor per round on the fork-validation
// path. Because the SD is fresh per block and carried forward across rounds, the accumulation is
// naturally scoped to the in-progress block with no explicit reset.
func (sd *SharedDomains) AppendFlashblockReceipts(r types.Receipts) {
	if len(r) == 0 {
		return
	}
	sd.flashblockReceipts = append(sd.flashblockReceipts, r...)
}

// AppendFlashblockAccess appends a round's access record.
func (sd *SharedDomains) AppendFlashblockAccess(a any) {
	sd.flashblockAccess = append(sd.flashblockAccess, a)
}

// FlashblockAccess returns the rounds' access records in body order.
func (sd *SharedDomains) FlashblockAccess() []any { return sd.flashblockAccess }

// SetFlashblockAccessList records the block access list the close built.
func (sd *SharedDomains) SetFlashblockAccessList(bal types.BlockAccessList) {
	sd.flashblockAccessList = bal
}

// FlashblockAccessList returns the block access list the close built, nil before it.
func (sd *SharedDomains) FlashblockAccessList() types.BlockAccessList { return sd.flashblockAccessList }

// FlashblockReceipts returns the receipts accumulated across the in-progress flashblock's rounds,
// in body order (the seal input).
func (sd *SharedDomains) FlashblockReceipts() types.Receipts { return sd.flashblockReceipts }

// SetFlashblockAccumulating marks this SD as a flashblock PreExecute accumulation round (block-end
// skipped). PreExecute sets true; ValidateChain (the close, on a fresh SD) leaves it false so the
// block-end runs exactly once at the seal.
func (sd *SharedDomains) SetFlashblockAccumulating(v bool) { sd.flashblockAccumulating = v }

// FlashblockAccumulating reports whether this SD is a flashblock accumulation round (skip block-end).
func (sd *SharedDomains) FlashblockAccumulating() bool { return sd.flashblockAccumulating }

// SetDisableInlineTouchKey disables the TouchKey call inside DomainPut/DomainDel.
// When the commitment calculator goroutine owns the Updates buffer, the inline
// TouchKey must be disabled to avoid concurrent writes.
func (sd *SharedDomains) SetDisableInlineTouchKey(disable bool) {
	sd.disableInlineTouchKey = disable
}

// SetDiscardCommitment threads ExecuteBlockCfg.discardCommitment (exec-only mode)
// into the domains so IsUnfrozenStepEdge uses the cfg value, not a separate env read.
func (sd *SharedDomains) SetDiscardCommitment(v bool) {
	sd.discardCommitment = v
}

func (sd *SharedDomains) IteratePrefix(domain kv.Domain, prefix []byte, roTx kv.Tx, it func(k []byte, v []byte) (cont bool, err error)) error {
	return sd.mem.IteratePrefix(domain, prefix, roTx, it)
}

func (sd *SharedDomains) Close() {
	if sd.sdCtx == nil { // idempotency
		return
	}

	sd.flushRequestMetrics()
	sd.SetTxNum(0)
	sd.ResetPendingUpdates()
	sd.ResetParallelExecState()

	//sd.walLock.Lock()
	//defer sd.walLock.Unlock()

	sd.mem.Close()

	sd.CloseBlockOverlay()

	sd.sdCtx.Close()
	sd.sdCtx = nil
}

// SharedDomains owns the cache lifecycle for the account/storage StateCache
// and the commitment BranchCache: population, invalidation and commit-gating
// all happen here, and callers drive state through Flush / Commit /
// GetLatest / DomainPut. The one exception is read-ahead warmup, which fills
// the StateCache directly through its own ReadView, under the same
// admission.

// Flush writes the in-memory batch into tx without committing. It deliberately
// does NOT touch the caches: plain Flush leaves the commit to the caller (who
// may still roll back), so it must not warm a cache with state that could be
// rolled back. Cache entries are populated elsewhere — by Commit after a
// successful commit, and by reads (GetLatest). Committed writes carry transaction
// stamps; read fills use the StateCache's observed frontier or the BranchCache's
// unwind generation. Mem-first reads ensure later in-memory writes shadow cached values.
//
// An SD with an attached state cache must route every flush through Commit:
// Flush neither applies nor invalidates, so a populated cache would keep
// serving pre-flush values for the flushed keys after the caller's own
// commit — and Commit collects its cache updates only from its own flush, so
// an earlier plain Flush's keys would never be applied. Cache-less callers
// may Flush and commit themselves.
func (sd *SharedDomains) Flush(ctx context.Context, tx kv.RwTx) error {
	defer mxFlushTook.ObserveDuration(time.Now())
	return sd.flushMem(ctx, tx)
}

func (sd *SharedDomains) flushMem(ctx context.Context, tx kv.RwTx, opts ...kv.FlushOption) error {
	defer sd.visibleEnds.reset()
	if sd.sdCtx.HasPendingUpdate() {
		if ttx, ok := tx.(kv.TemporalTx); ok {
			if err := sd.FlushPendingUpdates(ttx); err != nil {
				return err
			}
		}
	}
	if overlay := sd.blockOverlay.Load(); overlay != nil {
		if err := overlay.Flush(ctx, tx); err != nil {
			return err
		}
	}
	return sd.mem.Flush(ctx, tx, opts...)
}

type branchCacheUpdate struct {
	key  []byte
	val  []byte
	step kv.Step
	txN  uint64
}

// ProjectedStateVersion returns the durable state version produced by the next
// successful Commit.
func (sd *SharedDomains) ProjectedStateVersion() (uint64, error) {
	if sd.baseStateVersion == math.MaxUint64 {
		return 0, errors.New("state version overflow")
	}
	return sd.baseStateVersion + 1, nil
}

func (sd *SharedDomains) stateVersionsForCommit(tx kv.Tx) (source, target uint64, err error) {
	target, err = sd.ProjectedStateVersion()
	if err != nil {
		return 0, 0, err
	}
	current, err := rawdb.GetStateVersion(tx)
	if err != nil {
		return 0, 0, fmt.Errorf("read state version before flush: %w", err)
	}
	if current != sd.baseStateVersion {
		return 0, 0, fmt.Errorf("state version changed since SharedDomains was created: base=%d current=%d", sd.baseStateVersion, current)
	}
	return sd.baseStateVersion, target, nil
}

func requireStateVersion(tx kv.Tx, expected uint64) error {
	actual, err := rawdb.GetStateVersion(tx)
	if err != nil {
		return fmt.Errorf("read state version before commit: %w", err)
	}
	if actual != expected {
		return fmt.Errorf("unexpected state version after flush: expected=%d actual=%d", expected, actual)
	}
	return nil
}

// Commit flushes the in-memory batch into tx, commits tx, and only then applies
// the flushed domain bytes to the in-memory caches — CommitmentDomain to the
// BranchCache, Accounts/Storage/Code to the StateCache. The flush is implicit in
// committing the shared-domain state. Tying cache population to commit success
// makes it impossible by construction for an aggregator-lifetime cache to hold a
// value a failed commit rolled back — so no caller clears a cache or reaches into
// the SD's internal caches after committing. Committed writes carry their per-key
// txNum. Read fills use conservative view bounds in StateCache and expire on every
// unwind in BranchCache. Invalidation can discard additional entries because the
// unwind floor stays at the lowest unwind point until the cache is reset.
// tx MUST be a flush-specific transaction: it is committed here. Commit is
// terminal for this SharedDomains value; continue with a new one on a fresh
// transaction. The domain flush advances PlainStateVersion exactly once;
// Commit verifies both its starting version and the version it will publish.
// Validation callbacks run after the domain flush and before the MDBX commit.
// A callback error leaves the transaction uncommitted for the caller to roll back.
func (sd *SharedDomains) Commit(ctx context.Context, tx kv.RwTx, validate ...func(tx kv.RwTx) error) error {
	defer mxFlushTook.ObserveDuration(time.Now())
	sourceStateVersion, committedStateVersion, err := sd.stateVersionsForCommit(tx)
	if err != nil {
		return err
	}

	runValidate := func() error {
		for _, v := range validate {
			if v == nil {
				continue
			}
			if err := v(tx); err != nil {
				return err
			}
		}
		return nil
	}

	if sd.branchCache == nil && sd.stateCache == nil {
		if err := sd.flushMem(ctx, tx); err != nil {
			return err
		}
		if err := runValidate(); err != nil {
			return err
		}
		if err := requireStateVersion(tx, committedStateVersion); err != nil {
			return err
		}
		return tx.Commit()
	}

	// Stash every cache-bound domain tuple during the flush and publish it only
	// after the commit succeeds. If the commit fails, the stash is discarded, so
	// the cache never advances ahead of durable MDBX state.
	// It borrows the batch's buffers rather than holding a second image of the
	// whole flush; see FlushConfig.DomainCallbacks.
	var pendingBranches []branchCacheUpdate
	var pendingState []cache.StateUpdate
	stash := func(domain kv.Domain) kv.FlushOption {
		return kv.WithFlushCallback(domain, func(k []byte, v []byte, step kv.Step, txNum uint64) {
			if domain == kv.CommitmentDomain {
				pendingBranches = append(pendingBranches, branchCacheUpdate{
					key:  k,
					val:  v,
					step: step,
					txN:  txNum,
				})
				return
			}
			pendingState = append(pendingState, cache.StateUpdate{
				Domain: domain,
				Key:    k,
				Value:  v,
				TxNum:  txNum,
			})
		})
	}
	var opts []kv.FlushOption
	if sd.branchCache != nil {
		opts = append(opts, stash(kv.CommitmentDomain))
	}
	if sd.stateCache != nil {
		opts = append(opts, stash(kv.AccountsDomain), stash(kv.StorageDomain), stash(kv.CodeDomain))
	}
	if err := sd.flushMem(ctx, tx, opts...); err != nil {
		return err
	}
	if err := runValidate(); err != nil {
		return err
	}
	// Adaptive pin promotions/demotions run on the in-flight (pre-Commit) tx so
	// the preload sees the just-flushed bytes.
	if sd.adaptivePinController != nil {
		if ttx, ok := tx.(kv.TemporalTx); ok {
			provider := func(contractHash []byte, budget int) map[string][]byte {
				m := map[string][]byte{}
				c, cerr := ttx.CursorDupSort(kv.TblCommitmentVals)
				if cerr != nil {
					return m
				}
				defer c.Close()
				evenFrom, evenTo, oddFrom, oddTo := commitment.ContractTrunkKeyRanges(commitment.ContractNibbles(contractHash))
				// Bound the scan by what this step can pin — gathering further is
				// pure waste on the Commit path, and a key left out of the hint
				// still resolves authoritatively through pinBranchResolver. A nil
				// `to` (all-0xff prefix) means scan to the range's natural end, not
				// stop immediately.
				scanned := 0
				scan := func(from, to []byte) {
					for k, v, err := c.Seek(from); k != nil; k, v, err = c.NextNoDup() {
						if err != nil {
							return // best-effort residency hint: keep what was gathered
						}
						if to != nil && bytes.Compare(k, to) >= 0 {
							return
						}
						if len(v) < 8 {
							continue
						}
						m[string(k)] = bytes.Clone(v[8:])
						if scanned += len(k) + len(v); scanned >= budget {
							return
						}
					}
				}
				scan(evenFrom, evenTo)
				scan(oddFrom, oddTo)
				return m
			}
			sd.adaptivePinController.OnBlockComplete(ctx, sd.txNum, pinBranchResolver(ttx), provider)
		}
	}
	if err := requireStateVersion(tx, committedStateVersion); err != nil {
		return err
	}
	viewID := tx.ViewID()
	if err := tx.Commit(); err != nil {
		return err
	}
	// Reads opened before the commit still see the replaced or unwound branches and may fill them.
	if sd.branchCache != nil {
		if sd.cacheUnwind.pending {
			sd.branchCache.UnwindCommitted(sd.cacheUnwind.toTxNum, viewID)
		} else {
			sd.branchCache.Committed(viewID)
		}
	}
	for i := range pendingBranches {
		u := &pendingBranches[i]
		if len(u.val) == 0 {
			sd.branchCache.Invalidate(u.key)
		} else {
			sd.branchCache.Put(u.key, u.val, uint64(u.step), u.txN)
		}
	}
	if sd.stateCache != nil {
		if sd.cacheUnwind.pending {
			sd.cacheApplier.PublishUnwind(sourceStateVersion, committedStateVersion, sd.cacheUnwind.toTxNum, pendingState)
		} else {
			sd.cacheApplier.Publish(sourceStateVersion, committedStateVersion, pendingState)
		}
	}
	sd.cacheUnwind = cacheUnwindState{}
	return nil
}

// TemporalDomain satisfaction. Direct reads use request metrics when configured.
func (sd *SharedDomains) GetLatest(domain kv.Domain, tx kv.TemporalTx, k []byte) (v []byte, step kv.Step, err error) {
	return sd.getLatest(domain, tx, k, nil, time.Time{}, kv.NoStepBound, sd.cacheReader(), getLatestOptions{})
}

// servableUnderBound gates a value against an in-flight unwind's per-key
// maxStep. StateCache validity stamps must first be converted from txNums;
// mem batches already use step indices.
func servableUnderBound(cStep, maxStep kv.Step) bool {
	return cStep <= maxStep
}

// latestFromMem carries a child's staged-unwind bound into its parent lookup.
// A parent value above that bound belongs to the discarded fork and is skipped.
func (sd *SharedDomains) latestFromMem(domain kv.Domain, key []byte) (v []byte, step, maxStep kv.Step, ok bool) {
	maxStep = kv.NoStepBound
	v, step, ok = sd.mem.GetLatest(domain, key)
	// An empty commitment branch is never a usable value, so on a parent chain it must not shadow the parent's branch.
	if ok && !(domain == kv.CommitmentDomain && len(v) == 0 && sd.parent != nil) {
		return v, step, maxStep, true
	}
	maxStep = min(maxStep, step)

	for p := sd.liveParent(); p != nil && p.sdCtx != nil; p = p.parent {
		v, step, ok = p.mem.GetLatest(domain, key)
		if ok {
			if servableUnderBound(step, maxStep) {
				return v, step, maxStep, true
			}
			return nil, 0, maxStep, false
		}
		maxStep = min(maxStep, step)
	}
	return nil, 0, maxStep, false
}

// liveParent is the nearest ancestor that is not closed; a closed ancestor's contents are already persisted.
func (sd *SharedDomains) liveParent() *SharedDomains {
	p := sd.parent
	for p != nil && p.sdCtx == nil {
		p = p.parent
	}
	return p
}

type getLatestOptions struct {
	codeHash    []byte
	buf         []byte
	hashFromMem bool
	noFill      bool // decode the code into buf and leave the cache as it is
}

// getLatest is the read implementation. wm is the caller's lock-free
// per-task/per-worker metrics accumulator (nil disables metrics for the call).
// No global metrics lock is taken on this hot path — accumulators are combined
// into the shared DomainMetrics later via Merge.
func (sd *SharedDomains) getLatest(domain kv.Domain, tx kv.TemporalTx, k []byte, wm kv.GetLatestMetrics, start time.Time, stepBound kv.Step, view cache.ReadView, opts getLatestOptions) (v []byte, step kv.Step, err error) {
	if tx == nil {
		return nil, 0, errors.New("sd.GetLatest: unexpected nil tx")
	}
	if dbg.KVReadLevelledMetrics {
		if start.IsZero() {
			start = time.Now()
		}
		// Plain AsStateGetter reads (wm == nil) on a request-scoped SD fold into the
		// request accumulator. Short-circuits for exec workers (wm != nil), which
		// never touch reqMetrics — so no cross-goroutine access.
		if wm == nil && sd.reqMetrics != nil {
			wm = sd.reqMetrics
		}
	} else {
		wm = nil
	}
	// Mem batches hold the current transaction's uncommitted state, so a hit
	// needs no shared-cache fill. Parent hits also obey any bound from the child.
	v, step, stagedMaxStep, ok := sd.latestFromMem(domain, k)
	maxStep := min(stagedMaxStep, stepBound)
	if ok && servableUnderBound(step, maxStep) {
		if wm != nil {
			wm.UpdateCacheReads(domain, start)
		}
		return v, step, nil
	}
	// stateCache holds committed values shared across domain readers.
	if sd.stateCache != nil {
		v, cTxNum, ok := view.GetWithTxNum(domain, k)
		// The stamp bounds validity, which can be newer than the stored row's step.
		cStep := kv.Step(cTxNum / sd.StepSize())
		if ok && (!servableUnderBound(cStep, maxStep) || sd.rejectedByLocalUnwind(cTxNum)) {
			ok = false
		}
		if wm != nil {
			if ok {
				wm.UpdateStateCacheHit(domain, start)
			} else {
				wm.UpdateStateCacheMiss(domain)
			}
		}
		if ok {
			// The divergence assert is skipped while the mem overlay bounds this
			// key (in-flight unwind): MDBX still holds the not-yet-deleted dying
			// rows inside the bound, so the "authoritative" read can return
			// dead-fork bytes and blame the cache for a legitimate hit.
			if dbg.AssertStateCache && maxStep == kv.NoStepBound {
				// Fetch authoritative value from the backing tx and panic on any divergence.
				// sd.mem and sd.parent.mem were already checked above and missed, so the
				// backing tx is the single source of truth for this key at this point.
				var vDB []byte
				var err error
				getOpts := kv.GetLatestOptions{}
				if wm != nil {
					getOpts = getOpts.WithMetrics(wm, start)
				}
				vDB, _, err = tx.GetLatest(domain, k, getOpts)
				if err != nil {
					return nil, 0, fmt.Errorf("AssertStateCache: authoritative read failed: %w", err)
				}
				if !bytes.Equal(v, vDB) {
					panic(fmt.Sprintf("stateCache divergence: domain=%v key=%x cached=%x db=%x txNum=%d",
						domain, k, v, vDB, sd.txNum))
				}
			}
			return v, cStep, nil
		}
	}

	// branchCache sits between sd.mem/parent.mem and the aggTx files for
	// CommitmentDomain only. Snapshot-isolated readers must disable it because
	// concurrent commits can advance the cache beyond their transaction view.
	useBranchCache := domain == kv.CommitmentDomain && sd.branchCache != nil && maxStep == kv.NoStepBound
	if useBranchCache {
		branchBound := uint64(math.MaxUint64)
		if sd.hasLocalCacheUnwind() {
			branchBound = sd.cacheUnwind.toTxNum
		}
		if cv, cStepU64, ok := sd.branchCache.GetBefore(k, branchBound); ok {
			return cv, kv.Step(cStepU64), nil
		}
	}

	getOpts := kv.GetLatestOptions{}
	if wm != nil {
		getOpts = getOpts.WithMetrics(wm, start)
	}
	if maxStep != kv.NoStepBound {
		getOpts = getOpts.WithMaxStep(maxStep)
	}
	if useBranchCache && !sd.hasLocalCacheUnwind() {
		getOpts = getOpts.WithBranchCache()
	}
	willFill := !opts.noFill && !sd.hasLocalCacheUnwind() && maxStep == kv.NoStepBound && sd.stateCache != nil && sd.stateCache.Caches(domain)
	fillsCode := willFill && len(opts.codeHash) == len(common.Hash{})
	if fillsCode || opts.noFill {
		getOpts = getOpts.WithBuf(opts.buf)
	}

	v, step, err = tx.GetLatest(domain, k, getOpts)
	if err != nil {
		return nil, 0, fmt.Errorf("storage %x read error: %w", k, err)
	}
	if domain == kv.CommitmentDomain && sd.commitmentV3 {
		v = bytes.Clone(v)
	}

	// A bounded read observes a staged unwind, not stable committed state.
	if willFill {
		readTxNum := step.LastTxNum(sd.StepSize())
		if !kv.UnderlyingTxIsWritable(tx) {
			readTxNum = cache.ClampFillTxNum(tx.Debug(), domain, readTxNum)
		}
		fillView := view
		if fillView.NeedsFrontier() {
			// Frontier-less views retry on the miss path, where binding cost is
			// amortized by the backing read. Stale views do not request a retry.
			fillView = fillView.WithFrontier(sd.cacheFrontierFor(tx))
		}
		switch {
		case fillsCode && opts.hashFromMem:
			fillView.Fill(domain, k, v, readTxNum)
			v = bytes.Clone(v)
		case fillsCode:
			v = fillView.FillCode(k, v, opts.codeHash, readTxNum)
		default:
			fillView.Fill(domain, k, v, readTxNum)
		}
	}
	return v, step, nil
}

// GetCodeSize returns the length of the contract code at addr, probing a
// size-only cache before falling through to the
// full bytes path. For workloads dominated by EXTCODESIZE / EXTCODEHASH
// this avoids the file-accessor + decompression cost of the full bytes on
// the second-and-later access to any codeHash seen anywhere in the process.
//
// READ-ONLY contract (same as GetCode): the codeHash fast path resolves from
// the account record, so it must not feed a DomainPut prevVal — setters use
// the addr-keyed GetLatest. Only pure getters (EXTCODESIZE / EXTCODEHASH) use
// this shortcut.
//
// Correctness invariant: the fast path is purely additive. When it cannot
// answer, the function delegates to GetLatest(CodeDomain, addr) — the
// authoritative path that hits L1/parent/stateCache/codeHashToCode/file in order.
// Never short-circuits to (0, false, nil) based on account-record
// resolution alone; that broke EIP-7002 / EIP-7251 system-contract
// syscalls (the predeploy has CodeDomain entries but the AccountsDomain
// record may be empty at block boundary).
//
// Returns (size, true, nil) on success and (0, false, nil) only when
// CodeDomain itself confirms no code.
func (sd *SharedDomains) GetCodeSize(tx kv.TemporalTx, addr []byte, txNum uint64) (int, bool, error) {
	return sd.getCodeSize(tx, sd.cacheReader(), addr, txNum)
}

func (sd *SharedDomains) getCodeSize(tx kv.TemporalTx, view cache.ReadView, addr []byte, txNum uint64) (int, bool, error) {
	if tx == nil {
		return 0, false, errors.New("sd.GetCodeSize: unexpected nil tx")
	}

	// Fast path: when we can resolve codeHash from the account cache AND
	// the size is in the size cache, return without loading bytes.
	var codeHash, fillHash []byte
	if sd.stateCache != nil {
		if codeHash = sd.codeHashForAddr(tx, view, addr, txNum); len(codeHash) > 0 {
			if !sd.uncommittedCodeInMem(addr) {
				fillHash = codeHash
			}
			if size, ok := view.GetCodeSizeByHash(codeHash); ok {
				return size, true, nil
			}
			if cv, ok := view.GetCodeByHash(codeHash); ok {
				// txNum is a conservative upper bound: >= the live code's write
				// txNum, so the size drops on any unwind that drops the code.
				view.FillCodeSize(codeHash, len(cv), txNum)
				return len(cv), true, nil
			}
		}
	}

	size, found, answered, err := sd.getLatestValSize(kv.CodeDomain, tx, addr, view)
	if err != nil {
		return 0, false, err
	}
	if answered {
		if !found || size == 0 {
			return 0, false, nil
		}
		if len(fillHash) == len(common.Hash{}) && !sd.uncommittedCodeInMem(addr) {
			view.FillCodeSize(fillHash, size, txNum)
		}
		return size, true, nil
	}

	v, _, err := sd.getLatest(kv.CodeDomain, tx, addr, nil, time.Time{}, kv.NoStepBound, view, getLatestOptions{codeHash: codeHash})
	if err != nil {
		return 0, false, err
	}
	if len(v) == 0 {
		return 0, false, nil
	}
	return len(v), true, nil
}

func (sd *SharedDomains) uncommittedCodeInMem(addr []byte) bool {
	if _, _, _, ok := sd.latestFromMem(kv.AccountsDomain, addr); ok {
		return true
	}
	_, _, _, ok := sd.latestFromMem(kv.CodeDomain, addr)
	return ok
}

func (sd *SharedDomains) getLatestValSize(domain kv.Domain, tx kv.TemporalTx, k []byte, view cache.ReadView) (size int, found bool, answered bool, err error) {
	v, _, maxStep, ok := sd.latestFromMem(domain, k)
	if ok {
		return len(v), true, true, nil
	}
	if sd.stateCache != nil {
		if v, txNum, ok := view.GetWithTxNum(domain, k); ok && servableUnderBound(kv.Step(txNum/sd.StepSize()), maxStep) && !sd.rejectedByLocalUnwind(txNum) {
			return len(v), true, true, nil
		}
	}
	if maxStep != kv.NoStepBound {
		return 0, false, false, nil
	}
	size, found, err = tx.GetLatestValSize(domain, k)
	return size, found, true, err
}

// GetCode returns the contract code at addr. The fast path resolves the
// account's codeHash and returns the content-addressed bytes from the code
// cache without touching the per-address CodeDomain — so many addresses
// sharing one bytecode (proxies, clones) resolve to a single cached copy with
// no disk read. The cold path is the authoritative addr-keyed GetLatest, which
// also populates the caches.
//
// READ-ONLY contract: this is for pure getters (EVM EXTCODECOPY / CALL,
// ReaderV3.ReadAccountCode). It MUST NOT resolve a DomainPut prevVal. The fast
// path answers from the account record, which during a deploy is updated with
// the new codeHash before the code write lands; a write's prevVal read through
// it would see the about-to-be-written bytes and the DomainPut diff would elide
// the write. Setters therefore resolve prevVal through GetLatest, which is
// addr-keyed (domain-faithful); only getters use this codeHash shortcut.
func (sd *SharedDomains) GetCode(tx kv.TemporalTx, addr []byte, txNum uint64) ([]byte, bool, error) {
	return sd.getCode(tx, sd.cacheReader(), addr, txNum, nil)
}

func (sd *SharedDomains) getCode(tx kv.TemporalTx, view cache.ReadView, addr []byte, txNum uint64, buf []byte) ([]byte, bool, error) {
	if tx == nil {
		return nil, false, errors.New("sd.GetCode: unexpected nil tx")
	}

	var codeHash []byte
	if sd.stateCache != nil {
		if codeHash = sd.codeHashForAddr(tx, view, addr, txNum); len(codeHash) > 0 {
			if cv, ok := view.GetCodeByHash(codeHash); ok {
				return cv, true, nil
			}
		}
	}

	// Cold path: authoritative addr-keyed read (also populates the caches).
	v, _, err := sd.getLatest(kv.CodeDomain, tx, addr, nil, time.Time{}, kv.NoStepBound, view, getLatestOptions{codeHash: codeHash, buf: buf, hashFromMem: sd.stateCache != nil && len(codeHash) > 0 && sd.uncommittedCodeInMem(addr)})
	if err != nil {
		return nil, false, err
	}
	if len(v) == 0 {
		return nil, false, nil
	}
	return v, true, nil
}

// codeForSegment returns the code of addr for a segment copy: the code-cache bytes on a hit, else a
// decode into buf that does not fill the cache. ok is false when the in-memory batch holds the code
// or the account has none.
func (sd *SharedDomains) codeForSegment(tx kv.TemporalTx, view cache.ReadView, addr []byte, txNum uint64, buf []byte, memo *accounts.Code) (code []byte, ok bool, err error) {
	if tx == nil {
		return nil, false, nil
	}
	codeHash := sd.codeHashForAddr(tx, view, addr, txNum)
	if len(codeHash) == 0 || sd.uncommittedCodeInMem(addr) {
		return nil, false, nil
	}
	if cached, ok := view.GetCodeByHash(codeHash); ok {
		return cached, true, nil
	}
	if h := memo.Hash.Value(); memo.Bytes != nil && bytes.Equal(h[:], codeHash) {
		return memo.Bytes, true, nil
	}
	memo.Bytes = nil // a failed decode may leave buf half written
	v, _, err := sd.getLatest(kv.CodeDomain, tx, addr, nil, time.Time{}, kv.NoStepBound, view, getLatestOptions{codeHash: codeHash, buf: buf, noFill: true})
	if err != nil || len(v) == 0 {
		return nil, false, err
	}
	memo.Bytes = v
	memo.Hash = accounts.InternCodeHash(common.BytesToHash(codeHash))
	return v, true, nil
}

// codeHashForAddr returns the Ethereum codeHash for an account, or nil if the
// account cannot be resolved or has no code. Reads the account through this
// SD's normal layered lookup chain so the AccountsDomain cache absorbs the
// cost (the typical case for any address the EVM has already loaded).
//
// Returns nil quietly on any error or missing account — the caller falls
// through to the addr-keyed file read so correctness is unaffected.
//
// txNum stamps a positive addr→codeHash cache entry as a conservative upper
// bound for unwind invalidation. ReadView stamps a negative entry at the
// committed account frontier that established the absence of code. The value
// is passed in by the caller rather than read from sd.txNum, which the parallel
// execution loop advances concurrently.
// CodeHashForAddr resolves the code hash for addr as of txNum, reading through
// the shared domains' cache view.
func (sd *SharedDomains) CodeHashForAddr(tx kv.TemporalTx, addr []byte, txNum uint64) []byte {
	return sd.codeHashForAddr(tx, sd.cacheReader(), addr, txNum)
}

func (sd *SharedDomains) codeHashForAddr(tx kv.TemporalTx, view cache.ReadView, addr []byte, txNum uint64) []byte {
	if len(addr) == 0 {
		return nil
	}
	// In-batch state is authoritative: sd.mem / parent.mem hold this batch's
	// uncommitted account writes, while the addr→codeHash LRU is invalidated only
	// on flush. Route mem-first; the LRU is a committed-state layer that may only
	// answer once mem has missed.
	v, _, maxStep, ok := sd.latestFromMem(kv.AccountsDomain, addr)
	if ok {
		return accounts.DeserialiseV3CodeHash(v)
	}
	if maxStep != kv.NoStepBound || sd.hasLocalCacheUnwind() {
		// A staged unwind bounds the committed lookup. Reuse the normal account
		// path so every cache and database source observes the same bound.
		v, _, err := sd.getLatest(kv.AccountsDomain, tx, addr, nil, time.Time{}, kv.NoStepBound, view, getLatestOptions{})
		if err != nil {
			return nil
		}
		return accounts.DeserialiseV3CodeHash(v)
	}

	// Below mem: the addr → codeHash LRU caches committed state
	// (flush-invalidated). The zero-hash sentinel means "no code / missing
	// account" (negative cache).
	if sd.stateCache != nil {
		if h, ok := view.GetAddrCodeHash(addr); ok {
			if h == ([32]byte{}) {
				return nil
			}
			return h[:]
		}
	}

	// Resolve from the committed layers (stateCache → MDBX/files). mem is
	// intentionally not consulted here — it was checked above. fromReadView
	// reports whether the record was read from the tx's read view.
	resolve := func() ([]byte, bool) {
		if sd.stateCache != nil {
			if v, ok := view.Get(kv.AccountsDomain, addr); ok {
				return accounts.DeserialiseV3CodeHash(v), false
			}
		}
		v, _, err := tx.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
		if err != nil {
			return nil, false
		}
		if len(v) == 0 {
			return nil, true
		}
		return accounts.DeserialiseV3CodeHash(v), true
	}

	h, fromReadView := resolve()
	if fromReadView && sd.stateCache != nil {
		var fixed [32]byte
		if len(h) == 32 {
			copy(fixed[:], h)
		}
		// Only a view-sourced record (including the zero-hash sentinel for
		// misses) may seed the mapping: the admission gate vouches for the tx's
		// frontier, and a cache-sourced record can lag a just-committed flush,
		// slipping pre-apply state past the gate.
		seedView := view
		if seedView.NeedsFrontier() {
			// Resolve fill authority only after the account lookup has missed the
			// cache. A stale view is terminal and skips this retry.
			seedView = seedView.WithFrontier(sd.cacheFrontierFor(tx))
		}
		seedView.SeedAddrCodeHash(addr, fixed, txNum)
	}
	return h
}

func (sd *SharedDomains) Metrics() *kvmetrics.DomainMetrics {
	return &sd.metrics
}

func (sd *SharedDomains) NonExecMetrics() *kvmetrics.DomainMetrics {
	return &sd.nonExecMetrics
}

func (sd *SharedDomains) AddCommitmentTime(d time.Duration) {
	sd.commitmentNanos.Add(int64(d))
}

func (sd *SharedDomains) TakeCommitmentTime() time.Duration {
	return time.Duration(sd.commitmentNanos.Swap(0))
}

func (sd *SharedDomains) LogMetrics() []any {
	var metrics []any

	sd.metrics.RLock()
	defer sd.metrics.RUnlock()

	if readCount := sd.metrics.CacheReadCount; readCount > 0 {
		metrics = append(metrics, "cache", common.PrettyCounter(readCount),
			"puts", common.PrettyCounter(sd.metrics.CachePutCount),
			"size", fmt.Sprintf("%s(%s/%s)",
				common.PrettyCounter(sd.metrics.CachePutSize), common.PrettyCounter(sd.metrics.CachePutKeySize), common.PrettyCounter(sd.metrics.CachePutValueSize)),
			"gets", common.PrettyCounter(sd.metrics.CacheGetCount), "size", common.PrettyCounter(sd.metrics.CacheGetSize),
			"cdur", common.Round(sd.metrics.CacheReadDuration/time.Duration(readCount), 0))
	}

	if hits, misses := sd.metrics.StateCacheHitCount, sd.metrics.StateCacheMissCount; hits+misses > 0 {
		metrics = append(metrics, "stateCache",
			fmt.Sprintf("hit=%s miss=%s rate=%.0f%%",
				common.PrettyCounter(hits),
				common.PrettyCounter(misses),
				100*float64(hits)/float64(hits+misses)))
	}

	if readCount := sd.metrics.DbReadCount; readCount > 0 {
		metrics = append(metrics, "db", common.PrettyCounter(readCount), "dbdur", common.Round(sd.metrics.DbReadDuration/time.Duration(readCount), 0))
	}

	if readCount := sd.metrics.FileReadCount; readCount > 0 {
		metrics = append(metrics, "files", common.PrettyCounter(readCount), "fdur", common.Round(sd.metrics.FileReadDuration/time.Duration(readCount), 0))
	}

	return metrics
}

func (sd *SharedDomains) DomainLogMetrics() map[kv.Domain][]any {
	logMetrics := map[kv.Domain][]any{}

	sd.metrics.RLock()
	defer sd.metrics.RUnlock()

	for domain, dm := range sd.metrics.Domains {
		var metrics []any

		if readCount := dm.CacheReadCount; readCount > 0 {
			metrics = append(metrics, "cache", common.PrettyCounter(readCount), "cdur", common.Round(dm.CacheReadDuration/time.Duration(readCount), 0))
		}

		if hits, misses := dm.StateCacheHitCount, dm.StateCacheMissCount; hits+misses > 0 {
			metrics = append(metrics, "stateCache",
				fmt.Sprintf("hit=%s miss=%s rate=%.0f%%",
					common.PrettyCounter(hits),
					common.PrettyCounter(misses),
					100*float64(hits)/float64(hits+misses)))
		}

		if readCount := dm.DbReadCount; readCount > 0 {
			metrics = append(metrics, "db", common.PrettyCounter(readCount), "dbdur", common.Round(dm.DbReadDuration/time.Duration(readCount), 0))
		}

		if readCount := dm.FileReadCount; readCount > 0 {
			metrics = append(metrics, "files", common.PrettyCounter(readCount), "fdur", common.Round(dm.DbReadDuration/time.Duration(readCount), 0))
		}

		if len(metrics) > 0 {
			logMetrics[domain] = metrics
		}
	}

	return logMetrics
}

func (sd *SharedDomains) GetAsOf(domain kv.Domain, key []byte, ts uint64) (v []byte, ok bool, err error) {
	if v, ok, err = sd.mem.GetAsOf(domain, key, ts); err != nil || ok {
		return v, ok, err
	}
	for p := sd.liveParent(); p != nil && p.sdCtx != nil; p = p.parent {
		if v, ok, err = p.mem.GetAsOf(domain, key, ts); err != nil || ok {
			return v, ok, err
		}
	}
	return nil, false, nil
}

func (sd *SharedDomains) HistorySeek(domain kv.Domain, key []byte, ts uint64) (v []byte, ok bool, err error) {
	return sd.mem.HistorySeek(domain, key, ts)
}

// DomainPut
// Optimizations:
//   - user can provide `prevVal != nil` - then it will not read prev value from storage
//   - user can append k2 into k1, then underlying methods will not preform append
//   - if `val == nil` it will call DomainDel
func (sd *SharedDomains) DomainPut(domain kv.Domain, roTx kv.TemporalTx, k, v []byte, txNum uint64, prevVal []byte) error {
	return sd.domainPut(domain, roTx, k, v, txNum, prevVal)
}

func (sd *SharedDomains) domainPut(domain kv.Domain, roTx kv.TemporalTx, k, v []byte, txNum uint64, prevVal []byte) error {
	if v == nil {
		return fmt.Errorf("DomainPut: %s, trying to put nil value. not allowed", domain)
	}
	ks := string(k)
	prevVal, err := sd.resolvePrevVal(domain, roTx, k, ks, v, prevVal)
	if err != nil {
		return err
	}
	if domain != kv.RCacheDomain && bytes.Equal(prevVal, v) {
		return nil
	}

	// The shared state cache is not updated here. The write remains isolated in
	// sd.mem and is published to the cache only after a successful Commit;
	// publishing it earlier could expose uncommitted, fork-specific state.

	return sd.mem.DomainPut(domain, ks, v, txNum, prevVal)
}

// resolvePrevVal runs DomainPut's shared prologue: touches ks for the
// commitment fold, and resolves prevVal via GetLatest when the caller didn't
// supply it.
func (sd *SharedDomains) resolvePrevVal(domain kv.Domain, roTx kv.TemporalTx, k []byte, ks string, v, prevVal []byte) ([]byte, error) {
	if !sd.disableInlineTouchKey {
		sd.sdCtx.TouchKey(domain, ks, v)
	}
	if prevVal == nil {
		var err error
		prevVal, _, err = sd.GetLatest(domain, roTx, k)
		if err != nil {
			return nil, err
		}
	}
	return prevVal, nil
}

// DomainDel
// Optimizations:
//   - user can prvide `prevVal != nil` - then it will not read prev value from storage
//   - user can append k2 into k1, then underlying methods will not preform append
//   - if `val == nil` it will call DomainDel
func (sd *SharedDomains) DomainDel(domain kv.Domain, tx kv.TemporalTx, k []byte, txNum uint64, prevVal []byte) error {
	ks := string(k)
	if !sd.disableInlineTouchKey {
		sd.sdCtx.TouchKey(domain, ks, nil)
	}

	if prevVal == nil {
		var err error
		prevVal, _, err = sd.GetLatest(domain, tx, k)
		if err != nil {
			return err
		}
	}

	// Deleting an account cascades to its storage and code — run before the
	// absent-key skip so leftover storage/code is still wiped even if the
	// account itself is already gone.
	if domain == kv.AccountsDomain {
		if err := sd.DomainDelPrefix(kv.StorageDomain, tx, k, txNum); err != nil {
			return err
		}
		if err := sd.DomainDel(kv.CodeDomain, tx, k, txNum, nil); err != nil {
			return err
		}
	}

	// Deleting an already-absent key is a no-op: recording it would append a
	// redundant empty->empty history row (mirrors domainPut's bytes.Equal
	// dedup). prevVal is nil when the key was never written, but []byte{} for a
	// flushed tombstone (getLatestFromDb strips the step prefix) — so test len,
	// not nil.
	if len(prevVal) == 0 {
		return nil
	}

	// As in DomainPut, a deletion reaches the shared state cache only after a
	// successful Commit.
	return sd.mem.DomainDel(domain, ks, txNum, prevVal)
}

func (sd *SharedDomains) DomainDelPrefix(domain kv.Domain, roTx kv.TemporalTx, prefix []byte, txNum uint64) error {
	if domain != kv.StorageDomain {
		return errors.New("DomainDelPrefix: not supported")
	}

	type tuple struct {
		k, v []byte
	}
	tombs := make([]tuple, 0, 8)

	if err := sd.IteratePrefix(kv.StorageDomain, prefix, roTx, func(k, v []byte) (bool, error) {
		tombs = append(tombs, tuple{k, v})
		return true, nil
	}); err != nil {
		return err
	}
	for _, tomb := range tombs {
		if err := sd.DomainDel(kv.StorageDomain, roTx, tomb.k, txNum, tomb.v); err != nil {
			return err
		}
	}

	if dbg.AssertEnabled {
		forgotten := 0
		if err := sd.IteratePrefix(kv.StorageDomain, prefix, roTx, func(k, v []byte) (bool, error) {
			forgotten++
			return true, nil
		}); err != nil {
			return err
		}
		if forgotten > 0 {
			panic(fmt.Errorf("DomainDelPrefix: %d forgotten keys after '%x' prefix removal", forgotten, prefix))
		}
	}
	return nil
}

// DiscardWrites disables updates collection for further flushing into db;
// the values stay readable in memory.
func (sd *SharedDomains) DiscardWrites(d kv.Domain) {
	// TODO: Deprecated - need convert this method to Constructor-Builder configuration
	if d >= kv.DomainLen {
		return
	}
	sd.mem.DiscardWrites(d)
}

func (sd *SharedDomains) GetCommitmentContext() *commitmentdb.SharedDomainsCommitmentContext {
	return sd.sdCtx
}

// SeekCommitment lookups latest available commitment and sets it as current
func (sd *SharedDomains) SeekCommitment(ctx context.Context, tx kv.TemporalTx) (txNum, blockNum uint64, err error) {
	txNum, blockNum, err = sd.sdCtx.SeekCommitment(ctx, tx)
	if err != nil {
		return 0, 0, err
	}
	sd.SetTxNum(txNum)
	return txNum, blockNum, nil
}

// SeekStart returns the txNum/blockNum at which execution should START. It resolves one of two
// models:
//   - COMMITMENT (default): the persisted commitment, via SeekCommitment — normal chain execution.
//   - PRE-EXEC: an explicit start set by PreExecute (SetPreExecStart) — the flashblock resume point
//     past the already-executed prefix carried in a maintained SD. SeekCommitment cannot recover it
//     because fork-validation never commits, so the start is fed explicitly.
//
// ExecV3 resolves its start point through here rather than calling SeekCommitment directly, so the
// commitment model stays pure and the pre-exec model is a distinct, opt-in path.
func (sd *SharedDomains) SeekStart(ctx context.Context, tx kv.TemporalTx) (txNum, blockNum uint64, err error) {
	// SeekCommitment RESTORES the commitment trie from the persisted commitment state — that is how
	// the accumulated (progressive) trie is loaded each round; do NOT skip it. Then, if a PRE-EXEC
	// resume point is set (maintained flashblock SD), override only the START txNum so exec resumes
	// past the already-executed prefix (the trie stays the restored accumulated state).
	txNum, blockNum, err = sd.SeekCommitment(ctx, tx)
	if err != nil {
		return 0, 0, err
	}
	if sd.preExecStartSet {
		txNum = sd.preExecStart
		sd.SetTxNum(txNum)
	}
	return txNum, blockNum, nil
}

// ComputeCommitment evaluates commitment for gathered updates.
func (sd *SharedDomains) ComputeCommitment(ctx context.Context, tx kv.TemporalTx, saveStateAfter bool, blockNum, txNum uint64, logPrefix string, onProgress func(*commitment.CommitProgress)) (rootHash []byte, err error) {
	// Flush any pending deferred commitment updates from the previous block
	// into the CORRECT block's changeset (via the hash-aware lookup in
	// FlushPendingUpdates). This ensures the branch writes are recorded in
	// the original block's diffset so they can be properly reverted on unwind.
	if err := sd.FlushPendingUpdates(tx); err != nil {
		return nil, err
	}
	rootHash, err = sd.sdCtx.ComputeCommitment(ctx, tx, saveStateAfter, blockNum, txNum, logPrefix, onProgress)
	return rootHash, err
}

func (sd *SharedDomains) EnableParaTrieDB(db kv.TemporalRoDB) {
	sd.sdCtx.EnableParaTrieDB(db)
	if sd.adaptivePinController != nil {
		sd.adaptivePinController.Bind()
	}
}

// SetDeferCommitmentUpdates enables or disables deferred commitment updates.
// When enabled, commitment branch updates are stored in the commitment context
// instead of being applied inline, and must be flushed later via FlushPendingUpdates.
func (sd *SharedDomains) SetDeferCommitmentUpdates(defer_ bool) {
	sd.sdCtx.SetDeferCommitmentUpdates(defer_)
}

func (sd *SharedDomains) SetStorageFanOutMin(n int) {
	sd.sdCtx.SetStorageFanOutMin(n)
}

// TouchChangedKeysFromHistory touches the changed keys in the commitment trie by reading the historical updates.
func (sd *SharedDomains) TouchChangedKeysFromHistory(tx kv.TemporalTx, fromTxNum, toTxNum uint64) (int, int, error) {
	var accountChanges, storageChanges int
	var err error
	accountChanges, err = sd.touchChangedKeys(tx, kv.AccountsDomain, fromTxNum, toTxNum)
	if err != nil {
		return accountChanges, storageChanges, err
	}
	storageChanges, err = sd.touchChangedKeys(tx, kv.StorageDomain, fromTxNum, toTxNum)
	if err != nil {
		return accountChanges, storageChanges, err
	}
	return accountChanges, storageChanges, err
}

// touchChangedKeys retrieves the stream of changed keys for the specified domain in [fromTxNum, toTxNum) range and
// touches them onto the commitment trie.
func (sd *SharedDomains) touchChangedKeys(tx kv.TemporalTx, d kv.Domain, fromTxNum uint64, toTxNum uint64) (int, error) {
	changes := 0
	it, err := tx.Debug().HistoryKeyTxNumRange(d, int(fromTxNum), int(toTxNum), order.Asc, -1)
	if err != nil {
		return changes, err
	}
	defer it.Close()
	var k, prev []byte
	for it.HasNext() {
		k, _, err = it.Next()
		if err != nil {
			return changes, err
		}
		if sd.commitmentV3 {
			if bytes.Equal(k, prev) {
				changes++
				continue
			}
			prev = append(prev[:0], k...)
		}
		if !sd.disableInlineTouchKey {
			if err := sd.GetCommitmentContext().TouchKeyFromState(tx, k); err != nil {
				return changes, err
			}
		}
		changes++
	}
	return changes, nil
}

type DomainReader interface {
	membatchwithdb.DomainReader
	AsGetter(tx kv.TemporalTx) execctxapi.StateGetter
	AsOfGetter(tx kv.TemporalTx) *AsOfGetter
	IteratePrefix(domain kv.Domain, prefix []byte, roTx kv.Tx, it func(k []byte, v []byte) (cont bool, err error)) error
}

// AsGetter returns a metrics-free execution getter.
func (sd *SharedDomains) AsGetter(tx kv.TemporalTx) execctxapi.StateGetter {
	return sd.AsStateGetter(tx, execctxapi.StateGetterOptions{})
}

// AsGetterMetered returns a getter that records reads into the caller's single-owner metrics instance m.
func (sd *SharedDomains) AsGetterMetered(tx kv.TemporalTx, m *kvmetrics.DomainMetrics) execctxapi.StateGetter {
	return sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}.WithMetrics(m))
}

// SwapChangesetAccumulatorLocked installs the given changeset accumulator
// and returns a func that restores the previous one. Callers must hold
// changesetMu.
func (sd *SharedDomains) SwapChangesetAccumulatorLocked(acc *changeset.StateChangeSet) (restore func()) {
	prev := sd.getChangesetAccumulatorLocked()
	sd.setChangesetAccumulatorLocked(acc)
	return func() { sd.setChangesetAccumulatorLocked(prev) }
}

// GetLatestContext is GetLatest with per-worker metrics carried on ctx: the
// commitment worker's lock-free accumulator (a nil ctx-value collects nothing,
// so concurrent workers neither share metrics state nor take a lock).
func (sd *SharedDomains) GetLatestContext(ctx context.Context, domain kv.Domain, tx kv.TemporalTx, k []byte) (v []byte, step kv.Step, err error) {
	var wm kv.GetLatestMetrics
	if m := kvmetrics.MetricsFromContext(ctx); m != nil {
		wm = m
	}
	return sd.getLatest(domain, tx, k, wm, time.Time{}, kv.NoStepBound, sd.cacheReader(), getLatestOptions{})
}
