package commitmentdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/commitment/trie"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	mxCommitmentRunning = metrics.GetOrCreateGauge("domain_running_commitment")
	mxCommitmentTook    = metrics.GetOrCreateSummary("domain_commitment_took")
)

type sd interface {
	SetTxNum(blockNum uint64)
	AsStateGetter(tx kv.TemporalTx, opts execctxapi.StateGetterOptions) execctxapi.StateGetter
	AsPutDel(tx kv.TemporalTx) kv.TemporalPutDel
	// AsPutDelWithDiff is AsPutDel, but routes commitment-domain
	// writes into diff explicitly instead of through SetChangesetAccumulator
	// — see SharedDomainsCommitmentContext.ComputeCommitmentWithDiff.
	AsPutDelWithDiff(tx kv.TemporalTx, diff *kv.DomainDiff, domain kv.Domain) kv.TemporalPutDel
	GetLatestFromMemory(domain kv.Domain, key []byte) (v []byte, maxStep kv.Step, ok bool)
	// MergeMetrics hands a finished worker's lock-free metrics accumulator to
	// the per-batch aggregate and the process-level collector (once, not per
	// read), tagged with source.
	MergeMetrics(source kvmetrics.Source, wm *kvmetrics.DomainMetrics)
	StepSize() uint64

	AddCommitmentTime(d time.Duration)

	// Metrics exposes the per-SD DomainMetrics so callers can read
	// per-domain (cache, db, file) read counters. Used by the
	// cache-fp log line to break the aggregate `files=N` count down
	// per domain (Storage value loads vs Commitment branch reads
	// vs Account loads).
	Metrics() *kvmetrics.DomainMetrics

	// HasSharedBranchCache reports whether commitment-branch reads go through
	// the aggregator-scope BranchCache shared across SharedDomains instances.
	HasSharedBranchCache() bool
}

type SharedDomainsCommitmentContext struct {
	sharedDomains      sd
	commitmentDomain   kv.Domain
	updates            *commitment.Updates
	codeKeys           map[string]struct{}
	pbinWipes          map[string]struct{}
	feed               *commitment.Feed
	pbinFeed           *commitment.PBinFeed
	pbinOps            []pbt.Op
	patriciaTrie       commitment.Trie
	variant            commitment.TrieVariant
	justRestored       atomic.Bool
	traceW             io.Writer
	stateReader        StateReader
	paraTrieDB         kv.TemporalRoDB
	verifyPointLookups *atomic.Uint64
	verifyRangePlan    *verifyRangePlan
	// warmupBase holds the construction-time portion of the per-call WarmupConfig.
	// CtxFactory / MaxDepth / LogPrefix are per-call and filled in ComputeCommitment.
	warmupBase commitment.WarmupConfig
	tmpDir     string // temp directory for ETL collectors

	// deferCommitmentUpdates when true, deferred branch updates are stored as a pending update
	// instead of being applied inline after Process(). Used during fork validation.
	deferCommitmentUpdates bool
	// pendingUpdate stores a single deferred branch update to be flushed at the next ComputeCommitment call.
	pendingUpdate *commitment.PendingCommitmentUpdate

	// pendingVariant holds a parallel trie selection that waits for
	// EnableParaTrieDB: that variant needs the DB-backed TrieContextFactory.
	pendingVariant commitment.TrieVariant
	pendingCfg     commitment.TrieConfig
	warnedUnwired  sync.Once
}

type v3Trie interface {
	ProcessFeed(ctx context.Context, feed *commitment.Feed, onProgress func(*commitment.CommitProgress)) ([]byte, error)
	WitnessNodes(ctx context.Context, updates *commitment.Updates, produceExclusionProofs bool) (nodes [][]byte, rootHash []byte, err error)
	SetDeferCommitmentUpdates(bool)
	TakeDeferredDeltas() [][]commitment.BranchDelta
	SetStorageFanOutMin(int)
	SetStorageWorkersMax(int)
	TraceCollapsesRoot(ctx context.Context, updates *commitment.Updates, tracer commitment.CollapseTracer) ([]byte, error)
	BranchChildCount(read func([]byte) ([]byte, error), nibblePrefix []byte) (int, error)
}

type deferredDeltaTrie interface {
	SetDeferCommitmentUpdates(bool)
	TakeDeferredDeltas() [][]commitment.BranchDelta
}

type trieContextFactorySetter interface {
	SetTrieContextFactory(commitment.TrieContextFactory)
}

type workerContextDecorator interface {
	DecorateWorkerContext(commitment.PatriciaContext) commitment.PatriciaContext
}

// checkParaTrieWired reports a context that selected the parallel trie and never
// received the DB it needs. Falling back to the sequential trie is deliberate for
// the DB-less RPC and integrity contexts, and a bug for anything that computes a
// root, so make the difference visible instead of silently computing.
//
// An error rather than a panic: the calculator drives ComputeCommitment from a
// goroutine whose result the exec loop waits on, so panicking here parks the loop
// instead of failing it.
func (sdc *SharedDomainsCommitmentContext) checkParaTrieWired() error {
	if sdc.pendingVariant == "" {
		return nil
	}
	if dbg.AssertEnabled {
		return errors.New("commitment: parallel trie selected but no DB was wired; pass execctx.WithParaTrieDB or WithSequentialCommitment")
	}
	sdc.warnedUnwired.Do(func() {
		log.Warn("[commitment] parallel trie selected but no DB was wired, computing on the sequential trie",
			"pass", "execctx.WithParaTrieDB or WithSequentialCommitment")
	})
	return nil
}

// SetStateReader can be used to set a custom state reader (otherwise the default one is set in SharedDomainsCommitmentContext.trieContext).
func (sdc *SharedDomainsCommitmentContext) SetStateReader(stateReader StateReader) {
	sdc.stateReader = stateReader
}

// StateReader returns the currently installed custom state reader, or nil when
// none is set (trieContext then builds the default latest-state reader).
func (sdc *SharedDomainsCommitmentContext) StateReader() StateReader {
	return sdc.stateReader
}

func (sdc *SharedDomainsCommitmentContext) EnableParaTrieDB(db kv.TemporalRoDB) {
	sdc.paraTrieDB = db
	if sdc.pendingVariant == "" {
		return
	}
	if sdc.updates.Size() != 0 {
		panic("EnableParaTrieDB after touches: keys collected on the sequential buffer would be dropped")
	}
	prev, ok := sdc.patriciaTrie.(*v2.HexPatriciaHashed)
	if !ok {
		panic("pending trie upgrade expects the sequential trie")
	}
	cfg := sdc.pendingCfg
	cfg.Variant = sdc.pendingVariant
	sdc.updates.Close()
	sdc.patriciaTrie, sdc.updates = InitializeTrieAndUpdates(commitment.ModeDirect, sdc.tmpDir, cfg)
	if ppht, ok := sdc.patriciaTrie.(*v2.ParallelPatriciaHashed); ok {
		// State may already be restored (SeekCommitment can run before the DB
		// is wired); adopting the trie carries it over losslessly.
		ppht.AdoptRootTrie(prev)
	}
	sdc.variant = sdc.pendingVariant
	sdc.pendingVariant = ""
	if sdc.traceW != nil {
		sdc.patriciaTrie.SetTraceWriter(sdc.traceW)
	}
}

// SetDeferCommitmentUpdates enables or disables deferred commitment updates.
// When enabled, branch updates from Process() are stored as a pending update
// instead of being applied inline. Used during fork validation where the update is
// flushed later via FlushPendingUpdate.
func (sdc *SharedDomainsCommitmentContext) SetDeferCommitmentUpdates(defer_ bool) {
	sdc.deferCommitmentUpdates = defer_
}

func (sdc *SharedDomainsCommitmentContext) DeferCommitmentUpdates() bool {
	return sdc.deferCommitmentUpdates
}

// pbinUnsupported names a code path only the hex trie implements — collapse
// tracing, hex-prefixed branch reads, trie-trace replay — so asking for one
// under the bin variant fails instead of yielding a zero value.
func pbinUnsupported(what string) error {
	return fmt.Errorf("%w: %s", commitment.ErrPBinUnsupported, what)
}

func (sdc *SharedDomainsCommitmentContext) SetStorageFanOutMin(n int) {
	if trie, ok := sdc.patriciaTrie.(v3Trie); ok {
		trie.SetStorageFanOutMin(n)
	}
}

func (sdc *SharedDomainsCommitmentContext) SetStorageWorkersMax(n int) {
	if trie, ok := sdc.patriciaTrie.(v3Trie); ok {
		trie.SetStorageWorkersMax(n)
	}
}

// TakePendingUpdate returns the pending update and clears the field.
// Caller takes ownership of the returned value.
func (sdc *SharedDomainsCommitmentContext) TakePendingUpdate() *commitment.PendingCommitmentUpdate {
	upd := sdc.pendingUpdate
	sdc.pendingUpdate = nil
	return upd
}

// SetPendingUpdate sets the pending update (used during Merge to transfer from another context).
func (sdc *SharedDomainsCommitmentContext) SetPendingUpdate(upd *commitment.PendingCommitmentUpdate) {
	sdc.pendingUpdate = upd
}

// PeekPendingUpdate returns the current pending update without taking ownership.
// Returns nil if no pending update is set. Used by the parallel commitment
// calculator to annotate the pending update with the block hash after a
// per-block ComputeCommitment, so the next FlushPendingUpdates can route to
// the exact (BlockNum, BlockHash) past changeset.
func (sdc *SharedDomainsCommitmentContext) PeekPendingUpdate() *commitment.PendingCommitmentUpdate {
	return sdc.pendingUpdate
}

// ResetPendingUpdates clears the pending update, returning deferred updates to the pool.
func (sdc *SharedDomainsCommitmentContext) ResetPendingUpdates() {
	sdc.ResetCodeKeys()
	if sdc.pendingUpdate != nil {
		sdc.pendingUpdate.Clear()
		sdc.pendingUpdate = nil
	}
}

func (sdc *SharedDomainsCommitmentContext) ResetCodeKeys() {
	clear(sdc.codeKeys)
	clear(sdc.pbinWipes)
}

// HasPendingUpdate returns true if there is a pending update to flush.
func (sdc *SharedDomainsCommitmentContext) HasPendingUpdate() bool {
	return sdc.pendingUpdate != nil
}

// SetHistoryStateReader sets the state reader to read *full* historical state at specified txNum.
func (sdc *SharedDomainsCommitmentContext) SetHistoryStateReader(roTx kv.TemporalTx, limitReadAsOfTxNum uint64) {
	sdc.SetStateReader(NewHistoryStateReader(roTx, limitReadAsOfTxNum))
}

func (sdc *SharedDomainsCommitmentContext) SetPBinWitnessStateReader(reader StateReader) {
	sdc.SetStateReader(reader)
	stepSize := uint64(0)
	if sdc.sharedDomains != nil {
		stepSize = sdc.sharedDomains.StepSize()
	}
	sdc.patriciaTrie.ResetContext(&TrieContext{
		commitmentDomain: sdc.CommitmentDomain(),
		stepSize:         stepSize,
		stateReader:      reader,
		readCodeSize:     sdc.variant == commitment.VariantBinPatriciaTrie,
	})
}

func (sdc *SharedDomainsCommitmentContext) SetTraceWriter(w io.Writer) {
	// Wrap once so the main and per-worker TrieContexts share one mutex-guarded
	// writer: concurrent workers trace branch reads/writes without racing.
	sdc.traceW = v2.NewSyncWriter(w)
	sdc.patriciaTrie.SetTraceWriter(sdc.traceW)
}

// GetUpdates returns the current updates buffer. Used by the commitment
// calculator to swap in its accumulated touches.
func (sdc *SharedDomainsCommitmentContext) GetUpdates() *commitment.Updates {
	return sdc.updates
}

// SetUpdates replaces the updates buffer. Used by the commitment calculator
// to install its accumulated touches before calling ComputeCommitment.
func (sdc *SharedDomainsCommitmentContext) SetUpdates(updates *commitment.Updates) {
	sdc.updates = updates
	sdc.codeKeys = make(map[string]struct{})
	clear(sdc.pbinWipes)
}

func (sdc *SharedDomainsCommitmentContext) CodeKeys() map[string]struct{} {
	keys := make(map[string]struct{}, len(sdc.codeKeys))
	for key := range sdc.codeKeys {
		keys[key] = struct{}{}
	}
	return keys
}

func (sdc *SharedDomainsCommitmentContext) AcceptsFeed() bool {
	if _, ok := sdc.patriciaTrie.(v3Trie); ok {
		return true
	}
	_, ok := sdc.patriciaTrie.(interface {
		ProcessPBinFeed(context.Context, *commitment.PBinFeed, func(*commitment.CommitProgress)) ([]byte, error)
	})
	return ok
}

func (sdc *SharedDomainsCommitmentContext) SetFeed(feed *commitment.Feed) {
	sdc.feed = feed
}

func (sdc *SharedDomainsCommitmentContext) TouchPBinStorageWipe(key string) {
	if sdc.pbinWipes == nil {
		sdc.pbinWipes = make(map[string]struct{})
	}
	sdc.pbinWipes[key] = struct{}{}
	sdc.TouchKey(kv.CodeDomain, key, nil)
}

func (sdc *SharedDomainsCommitmentContext) SetPBinFeed(feed *commitment.PBinFeed) {
	sdc.pbinFeed = feed
}

func (sdc *SharedDomainsCommitmentContext) SetPBinOps(ops []pbt.Op) {
	sdc.pbinOps = ops
}

func NewSharedDomainsCommitmentContext(sd sd, commitmentDomain kv.Domain, mode commitment.Mode, tmpDir string, cfg commitment.TrieConfig) (*SharedDomainsCommitmentContext, error) {
	variant := cfg.Variant
	if variant == "" {
		variant = commitment.VariantHexPatriciaTrie
	}
	if variant == commitment.VariantBinPatriciaTrie {
		// The shared BranchCache indexes trunk slots by hex compact prefixes;
		// distinct bin bit-path keys collapse onto one slot, so a shared cache
		// would serve another node's record as a well-formed hit.
		sharedBranchCache := sd != nil && sd.HasSharedBranchCache()
		if domainAware, ok := sd.(interface{ HasSharedBranchCacheFor(kv.Domain) bool }); ok {
			sharedBranchCache = domainAware.HasSharedBranchCacheFor(commitmentDomain)
		}
		if sharedBranchCache {
			return nil, fmt.Errorf("commitment variant %s cannot use the shared branch cache: bit-path keys collide in its trunk slots", variant)
		}
	}
	ctx := &SharedDomainsCommitmentContext{
		sharedDomains:    sd,
		commitmentDomain: commitmentDomain,
		tmpDir:           tmpDir,
		variant:          variant,
		codeKeys:         make(map[string]struct{}),
		warmupBase: commitment.WarmupConfig{
			Enabled:    cfg.EnableTrieWarmup,
			NumWorkers: cfg.WarmupNumWorkersOrDefault(),
		},
	}
	// The parallel trie needs a per-worker TrieContextFactory that only DB-backed
	// consumers can provide (via EnableParaTrieDB). Start on the sequential trie
	// and upgrade when the DB arrives, so context holders that never wire one
	// (RPC, integrity, tests) keep working under a global variant selection.
	if variant == commitment.VariantParallelHexPatricia {
		ctx.variant = commitment.VariantHexPatriciaTrie
		ctx.pendingVariant = variant
		cfg.Variant = commitment.VariantHexPatriciaTrie
		ctx.pendingCfg = cfg
	}
	ctx.patriciaTrie, ctx.updates = InitializeTrieAndUpdates(mode, tmpDir, cfg)
	ctx.variant = ctx.patriciaTrie.Variant()
	return ctx, nil
}

func (sdc *SharedDomainsCommitmentContext) CommitmentDomain() kv.Domain {
	if sdc.commitmentDomain == kv.CommitmentBinDomain {
		return kv.CommitmentBinDomain
	}
	return kv.CommitmentDomain
}

// trieContext builds the main (root-fold) trie read context. readCtx carries
// the per-ComputeCommitment lock-free metrics accumulator (nil-value => no
// metrics); the main fold is single-goroutine so it owns that accumulator
// exclusively. Warmup/concurrent-mount readers get their own via the factories.
func (sdc *SharedDomainsCommitmentContext) trieContext(tx kv.TemporalTx, blockNum, txNum uint64, readCtx context.Context, putter kv.TemporalPutDel, stateReader StateReader) *TrieContext {
	if putter == nil {
		putter = sdc.sharedDomains.AsPutDel(tx)
	}
	mainTtx := &TrieContext{
		putter:             putter,
		commitmentDomain:   sdc.CommitmentDomain(),
		stepSize:           sdc.sharedDomains.StepSize(),
		txNum:              txNum,
		blockNum:           blockNum,
		traceW:             sdc.traceW,
		readCodeSize:       sdc.variant == commitment.VariantBinPatriciaTrie,
		verifyPointLookups: sdc.verifyPointLookups,
	}
	if directPutter, ok := putter.(interface {
		PutCommitmentBranchDirect([]byte, []byte, []byte, uint64) error
	}); ok {
		mainTtx.directPutter = directPutter
	}
	switch {
	case stateReader != nil:
		mainTtx.stateReader = stateReader
	case sdc.stateReader != nil:
		mainTtx.stateReader = sdc.stateReader.CloneForWorker(readCtx, tx)
	default:
		mainTtx.stateReader = NewLatestStateReader(tx, sdc.sharedDomains, LatestStateReaderOptions{}.WithMetrics(kvmetrics.MetricsFromContext(readCtx)))
	}
	sdc.patriciaTrie.ResetContext(mainTtx)
	return mainTtx
}

func (sdc *SharedDomainsCommitmentContext) Close() {
	sdc.ResetCodeKeys()
	sdc.updates.Close()
	sdc.patriciaTrie.Release()
}

func (sdc *SharedDomainsCommitmentContext) Reset() {
	sdc.ResetCodeKeys()
	if !sdc.justRestored.Load() {
		sdc.patriciaTrie.Reset()
	}
}

func (sdc *SharedDomainsCommitmentContext) KeysCount() uint64 {
	return sdc.updates.Size()
}

func (sdc *SharedDomainsCommitmentContext) Trie() commitment.Trie {
	return sdc.patriciaTrie
}

func (sdc *SharedDomainsCommitmentContext) SetVerifyPointLookupCounter(counter *atomic.Uint64) {
	sdc.verifyPointLookups = counter
}

func (sdc *SharedDomainsCommitmentContext) PrepareForVerification(tx kv.TemporalTx) error {
	sdc.verifyRangePlan = nil
	var verifyLiveKeys, verifyStateKeys uint64
	verifyKeyCount := false
	if planner, ok := tx.AggTx().(verifyRangePlanner); ok {
		sdc.verifyRangePlan = &verifyRangePlan{planner: planner, domain: sdc.CommitmentDomain(), tx: tx}
		if counter, ok := tx.AggTx().(verifyDomainKeyCounter); ok {
			var err error
			verifyLiveKeys, verifyStateKeys, err = counter.DebugRangeLatestCount(tx, sdc.CommitmentDomain())
			if err != nil {
				return err
			}
			verifyKeyCount = true
		}
	}
	ctx := sdc.trieContext(tx, 0, 0, context.Background(), nil, nil)
	ctx.verifyRange = verifyRangeReader(tx, sdc.CommitmentDomain(), sdc.verifyRangePlan)
	ctx.verifyRangePlan = sdc.verifyRangePlan
	ctx.verifyLiveKeys = verifyLiveKeys
	ctx.verifyStateKeys = verifyStateKeys
	ctx.verifyKeyCount = verifyKeyCount
	return nil
}

var errVerificationViewDrifted = errors.New("verification worker view drifted from the caller's snapshot")

func (sdc *SharedDomainsCommitmentContext) VerificationContextFactory(tx kv.TemporalTx) (commitment.TrieContextFactory, func()) {
	caller := resolveCallerView(tx)
	pinner, ok := tx.(filesPinner)
	if caller.unresolved || caller.writer || !ok {
		return nil, func() {}
	}
	pin := pinner.Pin()
	if pin == nil {
		return nil, func() {}
	}
	factory := func(ctx context.Context) (commitment.PatriciaContext, func()) {
		roTx, err := BeginWorkerRo(ctx, nil, pin)
		if err != nil {
			return &errorTrieContext{err: err}, func() {}
		}
		if caller.mayDrift(roTx) {
			roTx.Rollback()
			return &errorTrieContext{err: errVerificationViewDrifted}, func() {}
		}
		return &TrieContext{
			putter:             sdc.sharedDomains.AsPutDel(roTx),
			stateReader:        NewLatestStateReader(roTx, sdc.sharedDomains, LatestStateReaderOptions{}),
			commitmentDomain:   sdc.CommitmentDomain(),
			stepSize:           sdc.sharedDomains.StepSize(),
			verifyRange:        verifyRangeReader(roTx, sdc.CommitmentDomain(), sdc.verifyRangePlan),
			verifyRangePlan:    sdc.verifyRangePlan,
			verifyPointLookups: sdc.verifyPointLookups,
		}, roTx.Rollback
	}
	return factory, pin.Close
}

// TouchKey marks plainKey as updated and applies different fn for different key types
// (different behaviour for Code, Account and Storage key modifications).
func (sdc *SharedDomainsCommitmentContext) TouchKey(d kv.Domain, key string, val []byte) {
	if sdc.updates.Mode() == commitment.ModeDisabled {
		return
	}
	if dbg.TraceTouchKey {
		fmt.Printf("TOUCHKEY %s key=%x val=%x\n", d, key, val)
	}

	switch d {
	case kv.AccountsDomain:
		sdc.updates.TouchPlainKey(key, val, sdc.updates.TouchAccount)
	case kv.CodeDomain:
		if sdc.codeKeys == nil {
			sdc.codeKeys = make(map[string]struct{})
		}
		sdc.codeKeys[key] = struct{}{}
		sdc.updates.TouchPlainKey(key, val, sdc.updates.TouchCode)
	case kv.StorageDomain:
		sdc.updates.TouchPlainKey(key, val, sdc.updates.TouchStorage)
	// case kv.CommitmentDomain, kv.ReceiptDomain:
	default:
		//panic(fmt.Errorf("TouchKey: unknown domain %s", d))
	}
}

func (sdc *SharedDomainsCommitmentContext) TouchChangedKey(tx kv.TemporalTx, d kv.Domain, plainKey []byte) error {
	if sdc.updates.Mode() != commitment.ModeCollect {
		sdc.TouchKey(d, string(plainKey), nil)
		return nil
	}
	return sdc.TouchKeyFromState(tx, plainKey)
}

func (sdc *SharedDomainsCommitmentContext) TouchKeyFromState(tx kv.TemporalTx, plainKey []byte) error {
	d, err := plainKeyDomain(plainKey)
	if err != nil {
		return err
	}
	if sdc.updates.Mode() != commitment.ModeCollect {
		sdc.TouchKey(d, string(plainKey), nil)
		return nil
	}
	reader := sdc.stateReader
	if reader == nil {
		reader = NewLatestStateReader(tx, sdc.sharedDomains, LatestStateReaderOptions{})
	}
	val, _, err := reader.Read(d, plainKey, sdc.sharedDomains.StepSize())
	if err != nil {
		return err
	}
	return sdc.TouchKeyValue(plainKey, val)
}

// TouchKeyValue uses the latest value only in ModeUpdate and ModeCollect.
func (sdc *SharedDomainsCommitmentContext) TouchKeyValue(plainKey, val []byte) error {
	d, err := plainKeyDomain(plainKey)
	if err != nil {
		return err
	}
	sdc.TouchKey(d, string(plainKey), val)
	return nil
}

func plainKeyDomain(plainKey []byte) (kv.Domain, error) {
	switch len(plainKey) {
	case length.Addr:
		return kv.AccountsDomain, nil
	case length.Addr + length.Hash:
		return kv.StorageDomain, nil
	default:
		return 0, fmt.Errorf("touch key: unexpected plain key length %d (%x)", len(plainKey), plainKey)
	}
}

// TouchHashedKey touches a hashed key which can be anywhere from 1 to 128 nibbles
// This can be used to generate witnesses for intermediate trie nodes
func (sdc *SharedDomainsCommitmentContext) TouchHashedKey(hashedKey []byte) {
	if sdc.updates.Mode() == commitment.ModeDisabled {
		return
	}
	sdc.updates.TouchHashedKey(hashedKey)
}

type witnessTrie interface {
	WitnessesByHash(ctx context.Context, updates *commitment.Updates, produceExclusionProofs bool) (byHash map[string][]byte, provedKeys [][]byte, rootHash []byte, err error)
}

func (sdc *SharedDomainsCommitmentContext) witnessTrie() (witnessTrie, error) {
	wt, ok := sdc.Trie().(witnessTrie)
	if !ok {
		return nil, fmt.Errorf("commitment trie %s cannot build witnesses", sdc.Trie().Variant())
	}
	return wt, nil
}

func (sdc *SharedDomainsCommitmentContext) WitnessNodesByHash(ctx context.Context) (map[string][]byte, []byte, error) {
	wt, err := sdc.witnessTrie()
	if err != nil {
		return nil, nil, err
	}
	byHash, _, rootHash, err := wt.WitnessesByHash(ctx, sdc.updates, false)
	return byHash, rootHash, err
}

// WitnessNodes builds the lean execution-witness node set: it prunes the captured
// superset to the proof paths of the fold's keys, returning the RLP node bytes
// (root first) and the root hash. This is the strict-verifier (reth) form.
func (sdc *SharedDomainsCommitmentContext) WitnessNodes(ctx context.Context, produceExclusionProofs bool) (nodes [][]byte, rootHash []byte, err error) {
	if wt, ok := sdc.Trie().(v3Trie); ok {
		return wt.WitnessNodes(ctx, sdc.updates, produceExclusionProofs)
	}
	wt, err := sdc.witnessTrie()
	if err != nil {
		return nil, nil, err
	}
	byHash, provedKeys, rootHash, err := wt.WitnessesByHash(ctx, sdc.updates, produceExclusionProofs)
	if err != nil {
		return nil, nil, err
	}
	lean, err := trie.WitnessNodesForKeysByHash(byHash, rootHash, provedKeys, produceExclusionProofs)
	if err != nil {
		return nil, nil, fmt.Errorf("prune witness nodes: %w", err)
	}
	return lean, rootHash, nil
}

// SetCollapseTracer sets a callback that will be invoked when a node collapse occurs
// during commitment calculation. This is used by witness generation to capture paths
// to HashNodes that need resolution when a FullNode is reduced to a single child.
func (sdc *SharedDomainsCommitmentContext) SetCollapseTracer(tracer commitment.CollapseTracer) {
	if tracer != nil && sdc.variant == commitment.VariantBinPatriciaTrie {
		panic(pbinUnsupported("collapse tracing"))
	}
	if t, ok := sdc.Trie().(interface {
		SetCollapseTracer(commitment.CollapseTracer)
	}); ok {
		t.SetCollapseTracer(tracer)
	}
}

func (sdc *SharedDomainsCommitmentContext) TraceCollapses(ctx context.Context, tx kv.TemporalTx, blockNum, txNum uint64, tracer commitment.CollapseTracer) (bool, []byte, error) {
	sdc.trieContext(tx, blockNum, txNum, ctx, nil, nil)
	if t, ok := sdc.patriciaTrie.(v3Trie); ok {
		root, err := t.TraceCollapsesRoot(ctx, sdc.updates, tracer)
		return true, root, err
	}
	return false, nil, nil
}

// BranchChildCount returns a branch's child count from the post-compute view.
// It reads branches written during computation from domain memory and falls
// back to the installed state reader for unchanged branches.
func (sdc *SharedDomainsCommitmentContext) BranchChildCount(nibblePrefix []byte) (int, error) {
	if sdc.variant == commitment.VariantBinPatriciaTrie {
		return 0, pbinUnsupported("branch child count by hex nibble prefix")
	}
	stateReader := sdc.stateReader
	if stateReader == nil {
		return 0, errors.New("BranchChildCount requires an installed state reader")
	}
	if stateReader.WithHistory() {
		return 0, errors.New("BranchChildCount requires a reader that permits branch writes")
	}
	if sdc.pendingUpdate != nil {
		return 0, errors.New("BranchChildCount cannot read while deferred branch updates are pending")
	}

	read := func(key []byte) ([]byte, error) {
		enc, maxStep, ok := sdc.sharedDomains.GetLatestFromMemory(sdc.CommitmentDomain(), key)
		if ok {
			return enc, nil
		}
		if maxStep != kv.NoStepBound {
			return nil, fmt.Errorf("BranchChildCount cannot fall through a staged unwind at step %d", maxStep)
		}
		enc, _, err := stateReader.Read(sdc.CommitmentDomain(), key, sdc.sharedDomains.StepSize())
		return enc, err
	}
	if t, ok := sdc.patriciaTrie.(v3Trie); ok {
		return t.BranchChildCount(read, nibblePrefix)
	}

	enc, err := read(nibbles.HexToCompact(nibblePrefix))
	if err != nil {
		return 0, err
	}
	return branch.BranchData(enc).ChildCount(), nil
}

// trieTraceFile returns where blockNum's trie trace goes, or "" when tracing is
// off or aimed at another block. TRIE_TRACE_BLOCK alone picks a default path.
func trieTraceFile(blockNum uint64) string {
	if dbg.TrieTraceBlock != 0 {
		if blockNum != dbg.TrieTraceBlock {
			return ""
		}
		if dbg.TrieTraceFile == "" {
			return fmt.Sprintf("/tmp/trie-trace-block-%d.toml", blockNum)
		}
	}
	return dbg.TrieTraceFile
}

// ComputeCommitment Evaluates commitment for gathered updates.
// If TrieConfig.EnableTrieWarmup is set, pre-warms MDBX page cache by reading Branch data in parallel before processing.
// ComputeCommitment should normally be called via SharedDomains.ComputeCommitment,
// which flushes pending deferred updates first. Direct callers must ensure
// pendingUpdate is nil (i.e. deferred mode is not active or was flushed).
func (sdc *SharedDomainsCommitmentContext) ComputeCommitment(ctx context.Context, tx kv.TemporalTx, saveState bool, blockNum uint64, txNum uint64, logPrefix string, onProgress func(*commitment.CommitProgress)) (rootHash []byte, err error) {
	return sdc.computeCommitment(ctx, tx, saveState, blockNum, txNum, logPrefix, onProgress, nil, nil, nil)
}

func (sdc *SharedDomainsCommitmentContext) ComputeCommitmentWithDiff(ctx context.Context, tx kv.TemporalTx, saveState bool, blockNum uint64, txNum uint64, logPrefix string, onProgress func(*commitment.CommitProgress), diff *kv.DomainDiff, stateReader StateReader, decorate func(commitment.PatriciaContext) commitment.PatriciaContext) (rootHash []byte, err error) {
	return sdc.computeCommitment(ctx, tx, saveState, blockNum, txNum, logPrefix, onProgress, sdc.sharedDomains.AsPutDelWithDiff(tx, diff, sdc.CommitmentDomain()), stateReader, decorate)
}

func (sdc *SharedDomainsCommitmentContext) computeCommitment(ctx context.Context, tx kv.TemporalTx, saveState bool, blockNum uint64, txNum uint64, logPrefix string, onProgress func(*commitment.CommitProgress), putter kv.TemporalPutDel, stateReader StateReader, decorate func(commitment.PatriciaContext) commitment.PatriciaContext) (rootHash []byte, err error) {
	defer func() {
		sdc.ResetCodeKeys()
		sdc.pbinFeed = nil
		sdc.pbinOps = nil
	}()
	if sdc.pendingUpdate != nil {
		panic("sdCtx.ComputeCommitment called directly with non-nil pendingUpdate; use SharedDomains.ComputeCommitment wrapper instead")
	}
	traceFile := trieTraceFile(blockNum)
	if sdc.variant == commitment.VariantBinPatriciaTrie && traceFile != "" {
		return nil, pbinUnsupported("trie trace capture")
	}
	if err := sdc.checkParaTrieWired(); err != nil {
		return nil, err
	}
	if dbg.KVReadLevelledMetrics {
		mxCommitmentRunning.Inc()
		defer mxCommitmentRunning.Dec()
		defer mxCommitmentTook.ObserveDuration(time.Now())
	}

	feed := sdc.feed
	sdc.feed = nil
	pbinFeed := sdc.pbinFeed
	sdc.pbinFeed = nil
	pbinOps := sdc.pbinOps
	sdc.pbinOps = nil
	updateCount := sdc.updates.Size()
	switch {
	case feed != nil:
		updateCount = uint64(feed.Keys)
	case pbinFeed != nil:
		updateCount = uint64(len(pbinFeed.Accounts))
	case pbinOps != nil:
		updateCount = uint64(len(pbinOps))
	}
	start := time.Now()
	defer func() {
		took := time.Since(start)
		sdc.sharedDomains.AddCommitmentTime(took)
		var keysPerSec uint64
		if took > 0 {
			keysPerSec = uint64(float64(updateCount) / took.Seconds())
		}
		log.Debug("[commitment] processed", "block", blockNum, "txNum", txNum, "keys", common.PrettyCounter(updateCount), "keys/s", common.PrettyCounter(keysPerSec), "mode", sdc.variant, "bufmode", sdc.updates.Mode(), "spent", took, "rootHash", hex.EncodeToString(rootHash))
	}()
	// Re-apply the trace writer before any trie operations (including the early-return
	// RootHash below); GenerateWitness clears it, so it must be restored on each call.
	sdc.patriciaTrie.SetTraceWriter(sdc.traceW)

	// Per-ComputeCommitment metrics accumulator for the main (root-fold) reads.
	// The fold is single-goroutine, so this lock-free accumulator is owned
	// exclusively here; merged into the shared metrics when commitment finishes.
	// Warmup/concurrent-mount workers accumulate + merge independently.
	commitMetrics := kvmetrics.NewDomainMetrics()
	defer sdc.sharedDomains.MergeMetrics(kvmetrics.SourceCommitment, commitMetrics)
	readCtx := kvmetrics.ContextWithMetrics(ctx, commitMetrics)

	trieContext := sdc.trieContext(tx, blockNum, txNum, readCtx, putter, stateReader)
	var activeContext commitment.PatriciaContext = trieContext
	if decorate != nil {
		activeContext = decorate(activeContext)
		sdc.patriciaTrie.ResetContext(activeContext)
	}
	if updateCount == 0 {
		rootHash, err = sdc.patriciaTrie.RootHash()
		if err == nil && saveState {
			err = sdc.encodeAndStoreCommitmentState(activeContext, blockNum, txNum)
		}
		return rootHash, err
	}
	binFromUpdates := sdc.variant == commitment.VariantBinPatriciaTrie && pbinFeed == nil && pbinOps == nil
	if binFromUpdates {
		pbinFeed, err = BinFeedFromState(sdc.updates.PlainKeys(), sdc.CodeKeys(), sdc.pbinWipes, trieContext.stateReader)
		if err != nil {
			return nil, err
		}
	}

	var recorder *commitment.RecordingContext
	if traceFile != "" {
		recorder = commitment.NewRecordingContext(activeContext)
		sdc.patriciaTrie.ResetContext(recorder)
		// Capture input keys before Process consumes them — fold operations may
		// read Account/Storage for neighboring cells, and we must not include
		// those reads as input updates in the trace.
		inputKeys := sdc.updates.PlainKeys()

		// Capture internal trie state before Process — required for replay.
		// In production the trie has been restored via seekCommitment/SetState;
		// without this snapshot, replay starts from empty state and diverges.
		var trieState []byte
		if st, ok := sdc.statefulTrie(); ok {
			trieState, err = st.EncodeCurrentState(nil)
		}
		if err != nil {
			log.Warn("[commitment] failed to encode trie state for trace", "err", err)
			trieState = nil // non-fatal, continue without state
			err = nil
		}

		defer func() {
			if recorder == nil {
				return
			}
			trace, traceErr := commitment.BuildTrieTrace(recorder, inputKeys, trieState)
			if traceErr != nil {
				log.Warn("[commitment] failed to build trie trace", "err", traceErr)
				return
			}
			trace.BlockNum = blockNum
			trace.TxNum = txNum

			savePath := traceFile
			// Save trace on error too — this is the primary debugging use case.
			// Partial data (whatever was read before the error) is still valuable.
			if err != nil {
				trace.Error = err.Error()
				savePath = commitment.ErrorTracePath(traceFile)
			}
			if traceErr = trace.Save(savePath); traceErr != nil {
				log.Warn("[commitment] failed to save trie trace", "path", savePath, "err", traceErr)
				return
			}
			if err != nil {
				log.Info("[commitment] trie trace saved (Process error captured)", "path", savePath, "error", trace.Error, "branches", len(trace.Branches), "accounts", len(trace.Accounts), "storages", len(trace.Storages))
			} else {
				log.Info("[commitment] trie trace saved", "path", savePath, "branches", len(trace.Branches), "accounts", len(trace.Accounts), "storages", len(trace.Storages), "updates", len(trace.Updates))
			}
		}()
	}

	var warmupConfig commitment.WarmupConfig
	var drainCollectors func() []*etl.Collector
	if sdc.paraTrieDB != nil {
		warmupConfig = sdc.warmupBase
		warmupConfig.MaxDepth = commitment.WarmupMaxDepth
		warmupConfig.LogPrefix = logPrefix
		warmupConfig.CtxFactory = sdc.warmupTrieContextFactory(sdc.paraTrieDB, txNum)
		if trie, ok := sdc.patriciaTrie.(trieContextFactorySetter); ok {
			// The parallel fold workers compute the root, so they must read the same
			// file generation the main tx was built against: pin it and open worker
			// txns from that pin. Otherwise a worker could pin a newer generation and
			// read one domain (e.g. code) inconsistent with another (e.g. accounts).
			var workerPin kv.TemporalFilesPin
			if p, ok := tx.(filesPinner); ok {
				if wp := p.Pin(); wp != nil {
					workerPin = wp
					defer workerPin.Close()
				}
			}
			if workerPin == nil {
				log.Warn("[commitment] parallel commitment without a pinned file snapshot; worker reads not generation-consistent", "logPrefix", logPrefix)
			}
			// Each worker writes its branch updates through a private collector
			// so concurrent PutBranch calls never race; collectors are drained
			// after Process and merged into the main writer below.
			var concurrentFactory commitment.TrieContextFactory
			concurrentFactory, drainCollectors = sdc.concurrentTrieContextFactory(ctx, sdc.paraTrieDB, workerPin, tx, txNum, trieContext)
			if decorator, ok := activeContext.(workerContextDecorator); ok {
				undecorated := concurrentFactory
				concurrentFactory = func(ctx context.Context) (commitment.PatriciaContext, func()) {
					worker, cleanup := undecorated(ctx)
					return decorator.DecorateWorkerContext(worker), cleanup
				}
			}
			trie.SetTrieContextFactory(concurrentFactory)
		}
	}

	// Note: pending deferred updates are flushed before this method is called —
	// by SharedDomains.ComputeCommitment for the wrapper's callers, and by the
	// calculator itself for the explicit-diff paths. Either way the flush is
	// hash-routed into the correct block's changeset.

	// When deferring commitment updates, tell Process() to leave deferred updates
	// on the branch encoder instead of applying inline — we'll take them after.
	switch trie := sdc.patriciaTrie.(type) {
	case *v2.HexPatriciaHashed:
		if sdc.deferCommitmentUpdates {
			trie.SetLeaveDeferredForCaller(true)
			defer trie.SetLeaveDeferredForCaller(false)
		}
	case *v2.ParallelPatriciaHashed:
		if sdc.deferCommitmentUpdates {
			trie.SetLeaveDeferredForCaller(true)
			defer trie.SetLeaveDeferredForCaller(false)
		}
	}
	if trie, ok := sdc.patriciaTrie.(deferredDeltaTrie); ok && sdc.deferCommitmentUpdates {
		trie.SetDeferCommitmentUpdates(true)
		defer trie.SetDeferCommitmentUpdates(false)
	}

	switch {
	case sdc.variant == commitment.VariantBinPatriciaTrie:
		if pbinOps != nil {
			processor, ok := sdc.patriciaTrie.(interface {
				ProcessPBinOps(context.Context, []pbt.Op, func(*commitment.CommitProgress)) ([]byte, error)
			})
			if !ok {
				return nil, errors.New("pbin: trie does not process operations")
			}
			rootHash, err = processor.ProcessPBinOps(ctx, pbinOps, onProgress)
		} else {
			processor, ok := sdc.patriciaTrie.(interface {
				ProcessPBinFeed(context.Context, *commitment.PBinFeed, func(*commitment.CommitProgress)) ([]byte, error)
			})
			if !ok {
				return nil, errors.New("pbin: trie does not process feeds")
			}
			rootHash, err = processor.ProcessPBinFeed(ctx, pbinFeed, onProgress)
		}
	case feed != nil:
		rootHash, err = sdc.patriciaTrie.(v3Trie).ProcessFeed(ctx, feed, onProgress)
	default:
		rootHash, err = sdc.patriciaTrie.Process(ctx, sdc.updates, logPrefix, onProgress, warmupConfig)
	}
	if err != nil {
		if drainCollectors != nil {
			for _, c := range drainCollectors() {
				c.Close()
			}
		}
		return nil, err
	}
	// Merge per-goroutine ETL collectors into the main writer via PutBranch.
	// This ensures all callers (rebuild, exec3, RPC, etc.) get the data merged
	// automatically without needing to drain externally.
	if drainCollectors != nil {
		collectors := drainCollectors()
		defer func() {
			for _, c := range collectors {
				c.Close()
			}
		}()
		for _, c := range collectors {
			if loadErr := c.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
				return activeContext.PutBranch(k, v, nil)
			}, etl.TransformArgs{}); loadErr != nil {
				return nil, loadErr
			}
		}
	}

	// Handle deferred branch updates left by Process() on the trie. Reached only
	// when deferCommitmentUpdates is true (fork validation / parallel apply),
	// since Process() applies inline by default.
	switch trie := sdc.patriciaTrie.(type) {
	case *v2.HexPatriciaHashed:
		if trie.HasPendingDeferredUpdates() {
			sdc.pendingUpdate = &commitment.PendingCommitmentUpdate{
				BlockNum: blockNum,
				TxNum:    txNum,
				Deferred: trie.TakeDeferredUpdates(),
				Metrics:  trie.Metrics(),
			}
		}
	case *v2.ParallelPatriciaHashed:
		if trie.HasPendingDeferredUpdates() {
			sdc.pendingUpdate = &commitment.PendingCommitmentUpdate{
				BlockNum: blockNum,
				TxNum:    txNum,
				Deferred: trie.TakeDeferredUpdates(),
				Metrics:  trie.Metrics(),
			}
		}
	}
	if trie, ok := sdc.patriciaTrie.(deferredDeltaTrie); ok && sdc.deferCommitmentUpdates {
		if deltas := trie.TakeDeferredDeltas(); deltas != nil {
			sdc.pendingUpdate = &commitment.PendingCommitmentUpdate{
				BlockNum: blockNum,
				TxNum:    txNum,
				Deltas:   deltas,
			}
		}
	}

	sdc.justRestored.Store(false)

	if saveState {
		if err := sdc.encodeAndStoreCommitmentState(activeContext, blockNum, txNum); err != nil {
			return nil, err
		}
	}

	if binFromUpdates {
		sdc.updates.Reset()
	}
	return rootHash, err
}

// filesPinner is the optional capability of a temporal tx to pin its visible
// file generation (see kv.TemporalFilesPin).
type filesPinner interface {
	Pin() kv.TemporalFilesPin
}

// beginWorkerRo opens a per-worker read tx for parallel/warmup commitment reads,
// bound to the pinned file snapshot when one is available so all workers observe
// the main tx's generation. Falls back to an independent snapshot when the
// backend can't pin files.
func BeginWorkerRo(ctx context.Context, db kv.TemporalRoDB, pin kv.TemporalFilesPin) (kv.TemporalTx, error) {
	if pin != nil {
		return pin.BeginTemporalRo(ctx)
	}
	return db.BeginTemporalRo(ctx)
}

// callerView is the caller half of the drift check, resolved once per fold.
// ViewID memoizes inside libmdbx's txn, so asking the shared caller tx from
// each worker is a write race on that memo.
type callerView struct {
	unresolved bool
	writer     bool
	viewID     uint64
}

func resolveCallerView(callerTx kv.TemporalTx) callerView {
	callerTx = kv.UnderlyingTx(callerTx)
	if callerTx == nil {
		return callerView{unresolved: true}
	}
	// A write-tx caller holds MDBX's single writer, so nothing can commit under
	// the fold and a fresh read view cannot move past it.
	if _, writable := callerTx.(kv.TemporalRwTx); writable {
		return callerView{writer: true}
	}
	return callerView{viewID: callerTx.ViewID()}
}

// mayDrift reports whether workerTx can resolve DB-resident reads at a snapshot
// newer than the caller's.
func (c callerView) mayDrift(workerTx kv.TemporalTx) bool {
	workerTx = kv.UnderlyingTx(workerTx)
	if c.unresolved || workerTx == nil {
		return true
	}
	if c.writer {
		return false
	}
	// A write tx's ViewID is the snapshot it will create, not one it reads.
	if _, workerWritable := workerTx.(kv.TemporalRwTx); workerWritable {
		return true
	}
	return c.viewID != workerTx.ViewID()
}

func (sdc *SharedDomainsCommitmentContext) warmupTrieContextFactory(db kv.TemporalRoDB, txNum uint64) commitment.TrieContextFactory {
	// avoid races like this
	stepSize := sdc.sharedDomains.StepSize()
	return func(ctx context.Context) (commitment.PatriciaContext, func()) {
		// Warmup is best-effort: never queue on the read-tx semaphore. A blocking
		// acquire here can starve execution workers of slots and stall shutdown.
		ctx = kv.WithNonBlockingAcquire(ctx)
		roTx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
		if err != nil {
			return &errorTrieContext{err: err}, func() {}
		}
		// Warmup workers run concurrently with the main commitment goroutine.
		// Each gets its own lock-free metrics accumulator carried in a per-worker
		// context, so reads neither share metrics state with the main goroutine
		// (a data race) nor take the global metrics write lock (the prior hard
		// serialization point). The accumulator is folded into the shared metrics
		// once at teardown.
		wm := kvmetrics.NewDomainMetrics()
		workerCtx := kvmetrics.ContextWithMetrics(ctx, wm)
		warmupCtx := &TrieContext{
			putter:           sdc.sharedDomains.AsPutDel(roTx),
			commitmentDomain: sdc.CommitmentDomain(),
			stepSize:         stepSize,
			txNum:            txNum,
			traceW:           sdc.traceW,
			readCodeSize:     sdc.variant == commitment.VariantBinPatriciaTrie,
		}
		if sdc.stateReader != nil {
			warmupCtx.stateReader = sdc.stateReader.CloneForWorker(workerCtx, roTx)
		} else {
			warmupCtx.stateReader = NewLatestStateReader(roTx, sdc.sharedDomains, LatestStateReaderOptions{}.WithMetrics(wm))
		}
		cleanup := func() {
			sdc.sharedDomains.MergeMetrics(kvmetrics.SourceWarmup, wm)
			roTx.Rollback()
		}
		return warmupCtx, cleanup
	}
}

// concurrentTrieContextFactory takes no read-tx slot for readers that share the source.
// Otherwise it waits for a slot or, in v3 with kv.WithNonBlockingAcquire, returns nil, nil at the limit.
// The drain function collects the etl.Collector each worker creates on its first PutBranch.
func (sdc *SharedDomainsCommitmentContext) concurrentTrieContextFactory(foldCtx context.Context, db kv.TemporalRoDB, pin kv.TemporalFilesPin, tx kv.TemporalTx, txNum uint64, main *TrieContext) (commitment.TrieContextFactory, func() []*etl.Collector) {
	stepSize := sdc.sharedDomains.StepSize()
	var mu sync.Mutex
	var collectors []*etl.Collector
	newCollector := func() *etl.Collector {
		collector := etl.NewCollector("[concurrent_branch]", sdc.tmpDir, etl.NewSortableBuffer(etl.BufferOptimalSize/16), log.Root()) //nolint:gocritic
		collector.LogLvl(log.LvlDebug)

		mu.Lock()
		collectors = append(collectors, collector)
		mu.Unlock()
		return collector
	}

	// A custom reader whose clones keep their own source hands every worker the
	// same transaction; only the worker's own view is per-worker.
	sharedSource := sdc.stateReader != nil && !sdc.stateReader.BindsWorkerTx()
	caller := resolveCallerView(tx)

	// Workers that cannot read on their own view fall back to this one reader
	// over the caller's tx, taken in turns. It is built here and not in the
	// factory because the factory runs inside each worker goroutine, and
	// building a reader touches tx: AsStateGetter reads the state version off it.
	var pinnedMu sync.Mutex
	var pinnedMetrics *kvmetrics.DomainMetrics
	var pinned *syncStateReader
	if sharedSource || (tx != nil && !caller.writer) {
		pinnedMetrics = kvmetrics.NewDomainMetrics()
		src := sdc.stateReader
		if src != nil {
			src = src.CloneForWorker(kvmetrics.ContextWithMetrics(foldCtx, pinnedMetrics), tx)
		} else {
			src = NewLatestStateReader(tx, sdc.sharedDomains, LatestStateReaderOptions{}.WithMetrics(pinnedMetrics))
		}
		pinned = newSyncStateReader(&pinnedMu, src)
		if main != nil && sdc.patriciaTrie != nil && (sdc.patriciaTrie.Variant() == commitment.VariantCommitmentV3 || sdc.patriciaTrie.Variant() == commitment.VariantBinPatriciaTrie) {
			main.stateReader = newSyncStateReader(&pinnedMu, main.stateReader)
		}
	}

	factory := func(ctx context.Context) (commitment.PatriciaContext, func()) {
		var roTx kv.TemporalTx
		if !sharedSource {
			var err error
			roTx, err = BeginWorkerRo(ctx, db, pin) //nolint:gocritic
			if errors.Is(err, kv.ErrReadTxLimitExceeded) && sdc.patriciaTrie != nil && sdc.patriciaTrie.Variant() == commitment.VariantCommitmentV3 {
				return nil, nil
			}
			if err != nil {
				return &errorTrieContext{err: err}, func() {}
			}
		}

		// Concurrent mounts run in parallel; each gets its own lock-free metrics
		// accumulator via a per-worker context so they don't share metrics state
		// (a race) or take the global metrics lock. Folded in at teardown.
		wm := kvmetrics.NewDomainMetrics()
		workerCtx := kvmetrics.ContextWithMetrics(ctx, wm)
		warmupCtx := &TrieContext{
			commitmentDomain: sdc.CommitmentDomain(),
			stepSize:         stepSize,
			txNum:            txNum,
			newCollector:     newCollector,
			traceW:           sdc.traceW,
			readCodeSize:     sdc.variant == commitment.VariantBinPatriciaTrie,
		}
		switch {
		case pinned != nil && caller.mayDrift(roTx):
			// A read view opened at fold time sits at the then-current head, which
			// is the caller's snapshot only while no commit can land between them.
			// Clones share the reader and its lock; only the scratch buffer is
			// per worker.
			warmupCtx.stateReader = pinned.CloneForWorker(workerCtx, roTx)
		case sdc.stateReader != nil:
			warmupCtx.stateReader = sdc.stateReader.CloneForWorker(workerCtx, roTx)
		default:
			warmupCtx.stateReader = NewLatestStateReader(roTx, sdc.sharedDomains, LatestStateReaderOptions{}.WithMetrics(wm))
		}
		cleanup := func() {
			sdc.sharedDomains.MergeMetrics(kvmetrics.SourceWarmup, wm)
			if roTx != nil {
				roTx.Rollback()
			}
		}
		return warmupCtx, cleanup
	}

	drain := func() []*etl.Collector {
		mu.Lock()
		defer mu.Unlock()
		if pinnedMetrics != nil {
			sdc.sharedDomains.MergeMetrics(kvmetrics.SourceWarmup, pinnedMetrics)
			pinnedMetrics = nil
		}
		c := collectors
		collectors = nil
		return c
	}

	return factory, drain
}

// errorTrieContext is a PatriciaContext that always returns an error.
// Used when transaction creation fails in warmup factory.
type errorTrieContext struct {
	err error
}

func (e *errorTrieContext) Branch(prefix []byte) ([]byte, kv.Step, error) {
	return nil, 0, e.err
}

func (e *errorTrieContext) PutBranch(prefix []byte, data []byte, prevData []byte) error {
	return e.err
}

func (e *errorTrieContext) Account(plainKey []byte) (*commitment.Update, error) {
	return nil, e.err
}

func (e *errorTrieContext) Storage(plainKey []byte) (*commitment.Update, error) {
	return nil, e.err
}

// KeyCommitmentState aliases commitment.KeyCommitmentState — single source of
// truth so BranchCache can exclude it by construction.
var KeyCommitmentState = commitment.KeyCommitmentState

var CommitmentStateKeys = commitment.CommitmentStateKeys

var (
	ErrBehindCommitment      = errors.New("behind commitment")
	ErrTornCommitmentDatadir = errors.New("torn commitment datadir")
)

func DecodeTxBlockNums(v []byte) (txNum, blockNum uint64) {
	return binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:16])
}

// LatestCommitmentState searches for last encoded state for CommitmentContext.
// Found value does not become current state.
func (sdc *SharedDomainsCommitmentContext) LatestCommitmentState(trieContext *TrieContext) (blockNum, txNum uint64, state []byte, err error) {
	if _, ok := sdc.statefulTrie(); !ok {
		if _, ok := sdc.patriciaTrie.(commitment.TrieStateCodec); !ok {
			return 0, 0, nil, fmt.Errorf("commitment state is not supported by trie %T", sdc.patriciaTrie)
		}
	}
	var step kv.Step

	state, step, err = trieContext.Branch(sdc.commitmentStateKey())
	if err != nil {
		return 0, 0, nil, err
	}

	if err := trieContext.stateReader.CheckDataAvailable(sdc.CommitmentDomain(), step); err != nil {
		return 0, 0, nil, err
	}

	if len(state) != 0 && sdc.patriciaTrie.Variant() == commitment.VariantCommitmentV3 {
		blockNum, txNum, _, err := commitment.DecodeCommitmentV3State(state)
		if err != nil {
			return 0, 0, nil, err
		}
		return blockNum, txNum, bytes.Clone(state), nil
	}
	if len(state) < 16 {
		return 0, 0, nil, nil
	}

	txNum, blockNum = DecodeTxBlockNums(state)
	// Outlives this call: Branch hands back a buffer it reuses on the next read.
	return blockNum, txNum, bytes.Clone(state), nil
}

func OtherTrieMismatch(v3 bool) (mismatch, selected, selectHeld string) {
	held, selected, flag := "legacy commitment", "commitment v3", "--experimental.commitment-v3=false"
	if !v3 {
		held, selected, flag = "commitment v3", "legacy commitment", "--experimental.commitment-v3"
	}
	mismatch = fmt.Sprintf("%s state, but the %s trie is selected", held, selected)
	selectHeld = fmt.Sprintf("select the %s trie with %s (erigon seg and the other tools: ERIGON_COMMITMENT_V3=%t, or COMMITMENT_V3=%t where it is set)", held, flag, !v3, !v3)
	return mismatch, selected, selectHeld
}

// SeekCommitment searches for last encoded state from DomainCommitted
// and if state found, sets it up to current domain
func (sdc *SharedDomainsCommitmentContext) SeekCommitment(ctx context.Context, tx kv.TemporalTx) (txNum, blockNum uint64, err error) {
	return SeekCommitments(ctx, tx, sdc)
}

type commitmentStateCandidate struct {
	context  *SharedDomainsCommitmentContext
	domain   kv.Domain
	state    []byte
	txNum    uint64
	blockNum uint64
}

func SeekCommitments(ctx context.Context, tx kv.TemporalTx, contexts ...*SharedDomainsCommitmentContext) (txNum, blockNum uint64, err error) {
	activeContexts := make([]*SharedDomainsCommitmentContext, 0, len(contexts))
	candidates := make([]commitmentStateCandidate, 0, len(contexts))
	frozenCandidates := make([]commitmentStateCandidate, 0, len(contexts))
	frozenProvider, _ := tx.AggTx().(interface {
		IsDomainFrozen(kv.Domain) (uint64, bool)
	})
	stoppedProvider, _ := tx.AggTx().(interface{ CommitmentDomainStopped(kv.Domain) bool })
	for _, sdc := range contexts {
		if sdc == nil {
			continue
		}
		domain := sdc.CommitmentDomain()
		if stoppedProvider != nil && stoppedProvider.CommitmentDomainStopped(domain) {
			sdc.ResetPendingUpdates()
			continue
		}
		var frozenAt uint64
		var frozen bool
		if frozenProvider != nil {
			frozenAt, frozen = frozenProvider.IsDomainFrozen(domain)
		}
		if !frozen {
			activeContexts = append(activeContexts, sdc)
		}
		trieContext := sdc.trieContext(tx, 0, 0, ctx, nil, nil)
		candidateBlock, candidateTx, state, candidateErr := sdc.LatestCommitmentState(trieContext)
		if candidateErr != nil {
			return 0, 0, candidateErr
		}
		if frozen && (state == nil || candidateTx != frozenAt) {
			return 0, 0, fmt.Errorf("%w: frozen domain %s must have commitment state at tx %d, got tx %d", ErrTornCommitmentDatadir, domain, frozenAt, candidateTx)
		}
		if frozen {
			trieContext.stateReader = NewCommitmentSplitStateReader(trieContext.stateReader, NewHistoryStateReader(tx, frozenAt+1), domain, true)
		}
		if state == nil {
			continue
		}
		candidate := commitmentStateCandidate{
			context:  sdc,
			domain:   domain,
			state:    state,
			txNum:    candidateTx,
			blockNum: candidateBlock,
		}
		if frozen {
			frozenCandidates = append(frozenCandidates, candidate)
		} else {
			candidates = append(candidates, candidate)
		}
	}

	if len(candidates) != 0 || len(frozenCandidates) != 0 {
		if len(candidates) != len(activeContexts) {
			return 0, 0, fmt.Errorf("%w: commitment state is missing for one or more domains", ErrTornCommitmentDatadir)
		}
		allCandidates := slices.Concat(candidates, frozenCandidates)
		first := allCandidates[0]
		for _, candidate := range candidates {
			if candidate.txNum != first.txNum || candidate.blockNum != first.blockNum {
				return 0, 0, fmt.Errorf("%w: %s is at block %d tx %d, %s is at block %d tx %d",
					ErrTornCommitmentDatadir, first.domain, first.blockNum, first.txNum,
					candidate.domain, candidate.blockNum, candidate.txNum)
			}
		}
		for _, candidate := range frozenCandidates {
			if candidate.txNum > first.txNum {
				return 0, 0, fmt.Errorf("%w: frozen domain %s at tx %d is ahead of live commitment at tx %d", ErrTornCommitmentDatadir, candidate.domain, candidate.txNum, first.txNum)
			}
		}
		for _, candidate := range allCandidates {
			if _, _, restoreErr := candidate.context.restorePatriciaState(candidate.state); restoreErr != nil {
				return 0, 0, restoreErr
			}
		}
		return first.txNum, first.blockNum, nil
	}
	for _, sdc := range contexts {
		if sdc == nil || sdc.CommitmentDomain() != kv.CommitmentDomain {
			continue
		}
		if sdc.patriciaTrie.Variant() == commitment.VariantBinPatriciaTrie {
			continue
		}
		v3 := sdc.patriciaTrie.Variant() == commitment.VariantCommitmentV3
		otherKey := commitment.KeyCommitmentV3State
		if v3 {
			otherKey = KeyCommitmentState
		}
		other, _, err := tx.GetLatest(kv.CommitmentDomain, otherKey, kv.GetLatestOptions{})
		if err != nil {
			return 0, 0, err
		}
		if len(other) > 0 {
			mismatch, _, selectHeld := OtherTrieMismatch(v3)
			return 0, 0, fmt.Errorf("the datadir holds %s: %s", mismatch, selectHeld)
		}
	}
	// handle case when we have no commitment, but have executed blocks
	bnBytes, err := tx.GetOne(kv.SyncStageProgress, []byte("Execution"))
	if err != nil {
		return 0, 0, err
	}
	if len(bnBytes) == 8 {
		blockNum = binary.BigEndian.Uint64(bnBytes)
		// blockNum=0 means genesis (block 0) executed — NOT "no progress".
		// The "no progress" case is len(bnBytes)==0 (no SyncStageProgress
		// entry at all) which is handled by the outer if branch leaving
		// blockNum/txNum at their zero defaults. When the entry exists,
		// blockNum is the last executed block and TxNums.Max(blockNum)
		// returns its last txNum — for genesis, that's 1 (txIndex=-1 at
		// txNum=0 + block-end at txNum=1, per genesiswrite.WriteGenesisBesideState
		// which calls TxNums.Append(tx, 0, len(txs)+1)). Returning txNum=0
		// for blockNum=0 would falsely match the "never executed" case and
		// make exec3.go's skip logic re-execute genesis on subsequent cycles.
		txNum, err = rawdbv3.TxNums.Max(ctx, tx, blockNum)
		if err != nil {
			return 0, 0, err
		}
	}
	return txNum, blockNum, nil
}

// encodes current trie state and saves it in SharedDomains
func (sdc *SharedDomainsCommitmentContext) encodeAndStoreCommitmentState(trieContext commitment.PatriciaContext, blockNum, txNum uint64) error {
	if trieContext == nil {
		return errors.New("store commitment state: AggregatorContext is not initialized")
	}
	encodedState, err := sdc.encodeCommitmentState(blockNum, txNum)
	if err != nil {
		return err
	}
	stateKey := sdc.commitmentStateKey()
	prevState, _, err := trieContext.Branch(stateKey)
	if err != nil {
		return err
	}
	if len(prevState) == 0 && prevState != nil {
		prevState = nil
	}
	// state could be equal but txnum/blocknum could be different.
	// We do skip only full matches
	if bytes.Equal(prevState, encodedState) {
		// fmt.Printf("[commitment] skip store txn %d block %d (prev b=%d t=%d) rh %x\n",/
		//	binary.BigEndian.Uint64(prevState[8:16]), binary.BigEndian.Uint64(prevState[:8]), dc.ht.iit.txNum, blockNum, rh)
		return nil
	}

	return trieContext.PutBranch(stateKey, encodedState, prevState)
}

func (sdc *SharedDomainsCommitmentContext) commitmentStateKey() []byte {
	if _, ok := sdc.patriciaTrie.(commitment.TrieStateCodec); ok {
		return commitment.KeyCommitmentV3State
	}
	return KeyCommitmentState
}

// Encodes current trie state and returns it
func (sdc *SharedDomainsCommitmentContext) statefulTrie() (commitment.StatefulTrie, bool) {
	if p, ok := sdc.patriciaTrie.(*v2.ParallelPatriciaHashed); ok {
		return p.RootTrie(), true
	}
	t, ok := sdc.patriciaTrie.(commitment.StatefulTrie)
	return t, ok
}

func (sdc *SharedDomainsCommitmentContext) encodeCommitmentState(blockNum, txNum uint64) ([]byte, error) {
	if trie, ok := sdc.patriciaTrie.(commitment.TrieStateCodec); ok {
		return trie.EncodeState(blockNum, txNum)
	}
	st, ok := sdc.statefulTrie()
	if !ok {
		return nil, fmt.Errorf("unsupported state storing for patricia trie type: %T", sdc.patriciaTrie)
	}
	state, err := st.EncodeCurrentState(nil)
	if err != nil {
		return nil, err
	}

	cs := &commitmentState{trieState: state, blockNum: blockNum, txNum: txNum}
	encoded, err := cs.Encode()
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// After commitment state is retored, method .Reset() should NOT be called until new updates.
// Otherwise state should be restorePatriciaState()d again.
func (sdc *SharedDomainsCommitmentContext) restorePatriciaState(value []byte) (uint64, uint64, error) {
	if trie, ok := sdc.patriciaTrie.(commitment.TrieStateCodec); ok {
		blockNum, txNum, err := trie.RestoreState(value)
		if err != nil {
			return 0, 0, fmt.Errorf("failed restore v3 state: %w", err)
		}
		sdc.justRestored.Store(true)
		return blockNum, txNum, nil
	}
	cs := new(commitmentState)
	if err := cs.Decode(value); err != nil {
		if len(value) > 0 {
			return 0, 0, fmt.Errorf("failed to decode previous stored commitment state: %w", err)
		}
		// nil value is acceptable for SetState and will reset trie
	}
	st, ok := sdc.statefulTrie()
	if !ok {
		return 0, 0, fmt.Errorf("state restore is not supported by trie %T", sdc.patriciaTrie)
	}

	if err := st.SetState(cs.trieState); err != nil {
		return 0, 0, fmt.Errorf("failed restore state : %w", err)
	}
	sdc.justRestored.Store(true) // to prevent double reset
	if sdc.traceW != nil {
		rootHash, err := sdc.patriciaTrie.RootHash()
		if err != nil {
			return 0, 0, fmt.Errorf("failed to get root hash after state restore: %w", err)
		}
		log.Debug(fmt.Sprintf("[commitment] restored state: block=%d txn=%d rootHash=%x\n", cs.blockNum, cs.txNum, rootHash))
	}
	return cs.blockNum, cs.txNum, nil
}

type TrieContext struct {
	putter       kv.TemporalPutDel
	directPutter interface {
		PutCommitmentBranchDirect([]byte, []byte, []byte, uint64) error
	}
	commitmentDomain kv.Domain
	txNum            uint64
	blockNum         uint64

	stepSize           uint64
	traceW             io.Writer // nil = disabled; traces branch reads/writes (see [SDC] lines)
	stateReader        StateReader
	newCollector       func() *etl.Collector
	localCollector     *etl.Collector // per-goroutine collector for concurrent PutBranch
	verifyPointLookups *atomic.Uint64
	// readCodeSize makes Account resolve the account's code length. Only the
	// binary trie hashes code_size, and the extra CodeDomain read is not free.
	readCodeSize bool

	branchBuf       []byte // reused across Branch calls; see the ownership note on Branch
	verifyRange     func([]byte, []byte, func([]byte, []byte) error) (uint64, error)
	verifyRangePlan *verifyRangePlan
	verifyLiveKeys  uint64
	verifyStateKeys uint64
	verifyKeyCount  bool
}

type verifyRangePlanner interface {
	DebugRangeLatestVerifyData(kv.Tx, kv.Domain, []byte, int16) (map[uint64][]uint64, []uint64, map[string][]byte, error)
}

type verifyDomainKeyCounter interface {
	DebugRangeLatestCount(kv.Tx, kv.Domain) (uint64, uint64, error)
}

type verifyRangeAt interface {
	DebugRangeLatestWithOffsets(kv.Tx, kv.Domain, []byte, []byte, int, []uint64) (stream.KV, error)
}

type verifyRangePlan struct {
	planner        verifyRangePlanner
	domain         kv.Domain
	tx             kv.Tx
	offsets        map[string][]uint64
	offsetReads    *atomic.Uint64
	prefixOffsets  map[uint64][]uint64
	fileEnds       []uint64
	upperRows      map[string][]byte
	upperBits      int16
	upperRowsReady bool
}

func (p *verifyRangePlan) prepare(starts [][]byte) error {
	p.offsets = make(map[string][]uint64, len(starts))
	for _, start := range starts {
		if len(start)*8 < int(p.upperBits) {
			continue
		}
		path := eip8297.PathFromBits(start, p.upperBits)
		prefix := path.Words[0] >> uint(64-p.upperBits)
		offsets := make([]uint64, len(p.fileEnds))
		copy(offsets, p.fileEnds)
		if planned := p.prefixOffsets[prefix]; planned != nil {
			for fileIndex, offset := range planned {
				if offset != ^uint64(0) {
					offsets[fileIndex] = offset
				}
			}
		}
		p.offsets[string(start)] = offsets
	}
	return nil
}

func (p *verifyRangePlan) prepareUpper(rootKey []byte, upperBits int16) (map[string][]byte, error) {
	if p.upperRowsReady {
		return p.upperRows, nil
	}
	prefixOffsets, fileEnds, upperRows, err := p.planner.DebugRangeLatestVerifyData(p.tx, p.domain, rootKey, upperBits)
	if err != nil {
		return nil, err
	}
	p.prefixOffsets = prefixOffsets
	p.fileEnds = fileEnds
	p.upperRows = upperRows
	p.upperBits = upperBits
	p.upperRowsReady = true
	return upperRows, nil
}

func (p *verifyRangePlan) forStart(start []byte) []uint64 {
	if p == nil || p.offsets == nil {
		return nil
	}
	return p.offsets[string(start)]
}

func (p *verifyRangePlan) recordRangeAtOffset() {
	if p != nil && p.offsetReads != nil {
		p.offsetReads.Add(1)
	}
}

func (sdc *TrieContext) PrepareVerifyRanges(starts [][]byte) error {
	if sdc.verifyRangePlan == nil {
		return nil
	}
	return sdc.verifyRangePlan.prepare(starts)
}

func (sdc *TrieContext) PrepareVerifyUpper(rootKey []byte, upperBits int16) (map[string][]byte, error) {
	if sdc.verifyRangePlan == nil {
		return nil, nil
	}
	return sdc.verifyRangePlan.prepareUpper(rootKey, upperBits)
}

func (sdc *TrieContext) SetVerifyRangeOffsetCounter(counter *atomic.Uint64) {
	if sdc.verifyRangePlan != nil {
		sdc.verifyRangePlan.offsetReads = counter
	}
}

func (sdc *TrieContext) VerifyKeyCount(referenced uint64) error {
	if !sdc.verifyKeyCount {
		return nil
	}
	if referenced+sdc.verifyStateKeys != sdc.verifyLiveKeys {
		return fmt.Errorf("unreferenced verification row count: referenced %d plus state %d of %d live keys", referenced, sdc.verifyStateKeys, sdc.verifyLiveKeys)
	}
	return nil
}

func verifyRangeReader(tx kv.TemporalTx, domain kv.Domain, plan *verifyRangePlan) func([]byte, []byte, func([]byte, []byte) error) (uint64, error) {
	agg, ok := tx.AggTx().(interface {
		DebugRangeLatest(kv.Tx, kv.Domain, []byte, []byte, int) (stream.KV, error)
	})
	if !ok {
		return nil
	}
	return func(from, to []byte, emit func([]byte, []byte) error) (uint64, error) {
		var it stream.KV
		var err error
		if rangeAt, ok := agg.(verifyRangeAt); ok {
			if offsets := plan.forStart(from); offsets != nil {
				plan.recordRangeAtOffset()
				it, err = rangeAt.DebugRangeLatestWithOffsets(tx, domain, from, to, -1, offsets)
			}
		}
		if it == nil {
			it, err = agg.DebugRangeLatest(tx, domain, from, to, -1)
		}
		if err != nil {
			return 0, err
		}
		defer it.Close()
		var rows uint64
		for it.HasNext() {
			key, value, nextErr := it.Next()
			if nextErr != nil {
				return rows, nextErr
			}
			if emitErr := emit(key, value); emitErr != nil {
				return rows, emitErr
			}
			rows++
		}
		return rows, nil
	}
}

func (sdc *TrieContext) HasVerifyRange() bool { return sdc.verifyRange != nil }

func (sdc *TrieContext) ReadVerifyRange(from, to []byte, emit func([]byte, []byte) error) (uint64, error) {
	if sdc.verifyRange == nil {
		return 0, errors.New("verification range reader is unavailable")
	}
	return sdc.verifyRange(from, to, emit)
}

func (sdc *TrieContext) SetReadCodeSize(v bool) { sdc.readCodeSize = v }

// NewTrieContextRo creates a read-only TrieContext for Branch-only lookups.
// Only Branch() is functional; PutBranch/Account/Storage will return errors or nil.
func NewTrieContextRo(reader StateReader, stepSize uint64) *TrieContext {
	return &TrieContext{stateReader: reader, stepSize: stepSize, commitmentDomain: kv.CommitmentDomain}
}

func (sdc *TrieContext) Branch(pref []byte) ([]byte, kv.Step, error) {
	if sdc.verifyPointLookups != nil {
		sdc.verifyPointLookups.Add(1)
	}
	enc, step, err := sdc.readDomain(sdc.commitmentDomainValue(), pref)
	if err != nil {
		return nil, 0, err
	}
	if sdc.traceW != nil {
		fmt.Fprintf(sdc.traceW, "[SDC] Branch read %x => %x\n", pref, enc)
	}
	// The slice from the underlying state cache / getter aliases storage another
	// commitment worker can recycle, so the bytes have to be owned here. They are
	// copied into a per-context buffer rather than a fresh allocation: a trie
	// context belongs to exactly one goroutine (every mount worker builds its own
	// via TrieContextFactory), and every caller finishes with one branch before
	// reading the next. LatestCommitmentState is the sole caller that keeps the
	// bytes past its own return, and clones them itself.
	if enc == nil {
		return nil, step, nil
	}
	if sdc.branchBuf == nil {
		sdc.branchBuf = make([]byte, 0, len(enc))
	}
	sdc.branchBuf = append(sdc.branchBuf[:0], enc...)
	return sdc.branchBuf, step, nil
}

type branchOwner interface {
	OwnsBranches() bool
}

func ownsBranches(r StateReader) bool {
	o, ok := r.(branchOwner)
	return ok && o.OwnsBranches()
}

type leafRefReader interface {
	LeafRefs(key, data []byte) *commitment.LeafRefs
}

func (sdc *TrieContext) LeafRefs(key, data []byte) *commitment.LeafRefs {
	if r, ok := sdc.stateReader.(leafRefReader); ok {
		return r.LeafRefs(key, data)
	}
	return nil
}

func (sdc *TrieContext) BranchOwned(pref []byte) ([]byte, kv.Step, error) {
	enc, step, err := sdc.readDomain(sdc.commitmentDomainValue(), pref)
	if err != nil {
		return nil, 0, err
	}
	if sdc.traceW != nil {
		fmt.Fprintf(sdc.traceW, "[SDC] Branch read %x => %x\n", pref, enc)
	}
	if !ownsBranches(sdc.stateReader) {
		enc = bytes.Clone(enc)
	}
	return enc, step, nil
}

func (sdc *TrieContext) PutBranch(prefix []byte, data []byte, prevData []byte) error {
	if sdc.stateReader.WithHistory() { // do not store branches if explicitly operate on history
		return nil
	}
	if sdc.traceW != nil {
		fmt.Fprintf(sdc.traceW, "[SDC] PutBranch %x: %x\n", prefix, data)
	}
	if sdc.newCollector == nil {
		return sdc.putter.DomainPut(sdc.commitmentDomainValue(), prefix, data, sdc.txNum, prevData)
	}
	if sdc.localCollector == nil {
		sdc.localCollector = sdc.newCollector()
	}
	return sdc.localCollector.Collect(prefix, data)
}

func (sdc *TrieContext) PutBranchDirect(prefix []byte, data []byte, prevData []byte) error {
	if sdc.stateReader.WithHistory() {
		return nil
	}
	if sdc.directPutter == nil {
		return sdc.PutBranch(prefix, data, prevData)
	}
	return sdc.directPutter.PutCommitmentBranchDirect(prefix, data, prevData, sdc.txNum)
}

func (sdc *TrieContext) commitmentDomainValue() kv.Domain {
	if sdc.commitmentDomain == kv.CommitmentBinDomain {
		return kv.CommitmentBinDomain
	}
	return kv.CommitmentDomain
}

// readDomain reads data from domain, dereferences key and returns encoded value and step.
// Step returned only when reading from domain files, otherwise it is always 0.
// Step is used in Trie for memo stats and file depth access statistics.
func (sdc *TrieContext) readDomain(d kv.Domain, plainKey []byte) (enc []byte, step kv.Step, err error) {
	enc, step, err = sdc.stateReader.Read(d, plainKey, sdc.stepSize)
	return enc, step, err
}

func (sdc *TrieContext) Account(plainKey []byte) (u *commitment.Update, err error) {
	encAccount, _, err := sdc.readDomain(kv.AccountsDomain, plainKey)
	if err != nil {
		return nil, err
	}

	u = &commitment.Update{CodeHash: empty.CodeHash}
	if len(encAccount) == 0 {
		u.Flags = commitment.DeleteUpdate
		return u, nil
	}

	acc := new(accounts.Account)
	if err := accounts.DeserialiseV3(acc, encAccount); err != nil {
		return nil, err
	}

	// encAccount is the whole account record, so flag every field: a cell may skip its
	// state read only when the update it was given covers the account completely. A
	// zero code hash is the empty one the initialiser already put in u.
	u.Flags |= commitment.NonceUpdate | commitment.BalanceUpdate | commitment.CodeUpdate
	u.Nonce = acc.Nonce
	u.Balance = acc.Balance
	if !acc.CodeHash.IsZero() {
		u.CodeHash = acc.CodeHash.Value()
	}

	// The read is keyed on the account's own code hash, never on what the
	// CodeDomain happens to hold: a cleared EIP-7702 delegation leaves a residue
	// there that no longer belongs to the account, so a code-less account keeps
	// code_size 0. A code-bearing account with no code behind it would hash as
	// code_size 0 instead — an eth_simulateV1 overlay the domain read doesn't
	// see, or a truncated datadir — so it is an error rather than a wrong root.
	if (sdc.readCodeSize || dbg.AssertEnabled) && !acc.IsEmptyCodeHash() {
		code, _, err := sdc.readDomain(kv.CodeDomain, plainKey)
		if err != nil {
			return nil, err
		}
		if len(code) > 0 {
			if codeHash := crypto.Keccak256Hash(code); acc.CodeHash.Value() != codeHash {
				return nil, fmt.Errorf("code hash mismatch: account '%x' != codeHash '%x'", acc.CodeHash, codeHash[:])
			}
		} else if sdc.readCodeSize {
			return nil, fmt.Errorf("code missing for account '%x' with codeHash '%x'", plainKey, acc.CodeHash.Value())
		}
		if sdc.readCodeSize {
			u.CodeSize = uint64(len(code))
		}
	}
	return u, nil
}

// Code serves the bytecode the binary trie chunks into leaves. Only that trie
// asks for it; the hex trie hashes an account's code hash and never its bytes.
func (sdc *TrieContext) Code(plainKey []byte) ([]byte, error) {
	code, _, err := sdc.readDomain(kv.CodeDomain, plainKey)
	if err != nil {
		return nil, err
	}
	return code, nil
}

func (sdc *TrieContext) Storage(plainKey []byte) (u *commitment.Update, err error) {
	enc, _, err := sdc.readDomain(kv.StorageDomain, plainKey)
	if err != nil {
		return nil, err
	}
	u = &commitment.Update{
		Flags:      commitment.DeleteUpdate,
		StorageLen: int8(len(enc)),
	}

	if u.StorageLen > 0 {
		u.Flags = commitment.StorageUpdate
		copy(u.Storage[:u.StorageLen], enc)
	}

	return u, nil
}

type ValueMerger func(prev, current []byte) (merged []byte, err error)

// TODO revisit encoded commitmentState.
//   - Add versioning
//   - add trie variant marker
//   - simplify decoding. Rn it's 3 embedded structure: RootNode encoded, Trie state encoded and commitmentState wrapper for search.
//     | search through states seems mostly useless so probably commitmentState should become header of trie state.
type commitmentState struct {
	txNum     uint64
	blockNum  uint64
	trieState []byte
}

func NewCommitmentState(txNum uint64, blockNum uint64, trieState []byte) *commitmentState {
	return &commitmentState{txNum, blockNum, trieState}
}

func (cs *commitmentState) Decode(buf []byte) error {
	payload, err := commitment.CommitmentStatePayload(buf)
	if err != nil {
		return err
	}
	cs.txNum, cs.blockNum = DecodeTxBlockNums(buf)
	cs.trieState = bytes.Clone(payload)
	return nil
}

func (cs *commitmentState) Encode() ([]byte, error) {
	buf := bytes.NewBuffer(nil)
	var v [18]byte
	binary.BigEndian.PutUint64(v[:], cs.txNum)
	binary.BigEndian.PutUint64(v[8:16], cs.blockNum)
	binary.BigEndian.PutUint16(v[16:18], uint16(len(cs.trieState)))
	if _, err := buf.Write(v[:]); err != nil {
		return nil, err
	}
	if _, err := buf.Write(cs.trieState); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func LatestBlockNumWithCommitment(tx kv.TemporalGetter, domain kv.Domain) (uint64, error) {
	for _, key := range CommitmentStateKeys {
		v, _, err := tx.GetLatest(domain, key, kv.GetLatestOptions{})
		if err != nil {
			return 0, err
		}
		if len(v) == 0 {
			continue
		}
		if bytes.Equal(key, commitment.KeyCommitmentV3State) {
			blockNum, _, _, err := commitment.DecodeCommitmentV3State(v)
			return blockNum, err
		}
		if len(v) < 16 {
			return 0, nil
		}
		_, minUnwindable := DecodeTxBlockNums(v)
		return minUnwindable, nil
	}
	return 0, nil
}

func InitializeTrieAndUpdates(mode commitment.Mode, tmpdir string, cfg commitment.TrieConfig) (commitment.Trie, *commitment.Updates) {
	switch cfg.Variant {
	case commitment.VariantBinPatriciaTrie:
		return pbt.NewCommitmentTrie(tmpdir, cfg)
	case commitment.VariantCommitmentV3:
		return v3.NewTrie(tmpdir)
	case commitment.VariantParallelHexPatricia:
		// ParallelPatriciaHashed requires ModeParallel to allocate the prefix-trie state it reads.
		trie := v2.NewParallelPatriciaHashed(nil, length.Addr, cfg)
		tree := commitment.NewUpdates(commitment.ModeParallel, tmpdir, commitment.KeyToHexNibbleHash)
		return trie, tree
	case commitment.VariantHexPatriciaTrie:
		fallthrough
	default:

		trie := v2.NewHexPatriciaHashed(length.Addr, nil, cfg)
		tree := commitment.NewUpdates(mode, tmpdir, commitment.KeyToHexNibbleHash)
		return trie, tree
	}
}
