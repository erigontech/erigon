package commitmentdb

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type StateReader interface {
	WithHistory() bool
	CheckDataAvailable(d kv.Domain, step kv.Step) error
	Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error)
	Clone(tx kv.TemporalTx) StateReader
	// CloneForWorker clones the reader for a concurrent worker (trie-warmup /
	// concurrent-commitment mount). Behaves like Clone except reads are metered
	// into the per-worker accumulator carried by workerCtx, so concurrent
	// workers never touch the main goroutine's lock-free accumulator (a race)
	// or take the global metrics lock.
	CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) StateReader
	// BindsWorkerTx reports whether CloneForWorker resolves every read on the tx
	// it is handed. A reader that keeps its own source instead gives all workers
	// one transaction, which a concurrent fold has to serialize.
	BindsWorkerTx() bool
}

type LatestStateReader struct {
	sharedDomains sd
	getter        execctxapi.StateGetter
	srcTx         kv.TemporalTx
	metrics       *kvmetrics.DomainMetrics
}

type LatestStateReaderOptions struct {
	metrics *kvmetrics.DomainMetrics
}

func (opts LatestStateReaderOptions) WithMetrics(metrics *kvmetrics.DomainMetrics) LatestStateReaderOptions {
	opts.metrics = metrics
	return opts
}

// NewLatestStateReader creates a reader over latest shared-domain state.
func NewLatestStateReader(tx kv.TemporalTx, sd sd, opts LatestStateReaderOptions) *LatestStateReader {
	getterOpts := execctxapi.StateGetterOptions{}
	if opts.metrics != nil {
		getterOpts = getterOpts.WithMetrics(opts.metrics)
	}
	getter := sd.AsStateGetter(tx, getterOpts)
	return &LatestStateReader{
		sharedDomains: sd,
		getter:        getter,
		srcTx:         tx,
		metrics:       opts.metrics,
	}
}

func (r *LatestStateReader) WithHistory() bool {
	return false
}

func (r *LatestStateReader) CheckDataAvailable(d kv.Domain, step kv.Step) error {
	// we're processing the latest state - in which case it needs to be writable
	if frozenSteps := r.getter.StepsInFiles(d); step < frozenSteps {
		return fmt.Errorf("%q state out of date: step %d, expected step %d", d, step, frozenSteps)
	}
	return nil
}

func (r *LatestStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	enc, step, err = r.getter.GetLatest(d, plainKey, kv.GetLatestOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("LatestStateReader(GetLatest) %q: %w", d, err)
	}
	return enc, step, nil
}

func (r *LatestStateReader) Clone(_ kv.TemporalTx) StateReader {
	// Keep reading the source this reader was bound to. The tx passed by
	// clone/warmup callers targets the *compute* database, which may differ
	// from this reader's source — e.g. recomputing commitment in an empty db
	// while reading committed state from the source db (TouchChangedKeysFromHistory).
	// Before flush drained sd.mem this was masked because the in-memory batch
	// still held the source values; rebinding the getter to the foreign compute
	// tx reads the wrong database and yields empty state (wrong root).
	if r.metrics != nil {
		return NewLatestStateReader(r.srcTx, r.sharedDomains, LatestStateReaderOptions{}.WithMetrics(r.metrics))
	}
	return NewLatestStateReader(r.srcTx, r.sharedDomains, LatestStateReaderOptions{})
}

// CloneForWorker clones into a worker reader that meters into workerCtx's
// per-worker accumulator. Source tx preserved, same as Clone.
func (r *LatestStateReader) CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) StateReader {
	return NewLatestStateReader(r.srcTx, r.sharedDomains, LatestStateReaderOptions{}.WithMetrics(kvmetrics.MetricsFromContext(workerCtx)))
}

func (r *LatestStateReader) BindsWorkerTx() bool { return false }

// syncStateReader lets several fold workers share one reader bound to the
// caller's snapshot: the tx behind it takes one goroutine at a time, and the
// bytes it hands back alias a buffer its next read reuses, so the copy is made
// under the same lock.
type syncStateReader struct {
	mu    *sync.Mutex
	src   StateReader
	buf   []byte
	owned bool
}

var _ StateReader = (*syncStateReader)(nil)

func newSyncStateReader(mu *sync.Mutex, src StateReader) *syncStateReader {
	return &syncStateReader{mu: mu, src: src, owned: ownsBranches(src)}
}

func (r *syncStateReader) OwnsBranches() bool { return r.owned }

func (r *syncStateReader) WithHistory() bool { return r.src.WithHistory() }

func (r *syncStateReader) CheckDataAvailable(d kv.Domain, step kv.Step) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.src.CheckDataAvailable(d, step)
}

func (r *syncStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	enc, step, err := r.src.Read(d, plainKey, stepSize)
	if err != nil || enc == nil || (r.owned && d == kv.CommitmentDomain) {
		return enc, step, err
	}
	r.buf = append(r.buf[:0], enc...)
	return r.buf, step, nil
}

// Clone/CloneForWorker keep the source reader and its lock: the point of this
// wrapper is that every copy resolves against the one pinned snapshot.
func (r *syncStateReader) Clone(kv.TemporalTx) StateReader { return newSyncStateReader(r.mu, r.src) }

func (r *syncStateReader) CloneForWorker(context.Context, kv.TemporalTx) StateReader {
	return newSyncStateReader(r.mu, r.src)
}

func (r *syncStateReader) BindsWorkerTx() bool { return false }

func (r *syncStateReader) LeafRefs(key, data []byte) *commitment.LeafRefs {
	if refs, ok := r.src.(leafRefReader); ok {
		return refs.LeafRefs(key, data)
	}
	return nil
}

// HistoryStateReader reads *full* historical state at specified txNum.
// `limitReadAsOfTxNum` here is used as timestamp for usual GetAsOf.
type HistoryStateReader struct {
	roTx               kv.TemporalTx
	limitReadAsOfTxNum uint64
}

func NewHistoryStateReader(roTx kv.TemporalTx, limitReadAsOfTxNum uint64) *HistoryStateReader {
	return &HistoryStateReader{
		roTx:               roTx,
		limitReadAsOfTxNum: limitReadAsOfTxNum,
	}
}

func (r *HistoryStateReader) WithHistory() bool {
	return true
}

func (r *HistoryStateReader) CheckDataAvailable(kv.Domain, kv.Step) error {
	return nil
}

func (r *HistoryStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	enc, _, err = r.roTx.GetAsOf(d, plainKey, r.limitReadAsOfTxNum)
	if err != nil {
		return nil, 0, fmt.Errorf("HistoryStateReader(GetAsOf) %q: (limitTxNum=%d): %w", d, r.limitReadAsOfTxNum, err)
	}
	return enc, kv.Step(r.limitReadAsOfTxNum / stepSize), nil
}

// AsOf reports the history txNum this reader resolves state at.
func (r *HistoryStateReader) AsOf() uint64 { return r.limitReadAsOfTxNum }

func (r *HistoryStateReader) Clone(tx kv.TemporalTx) StateReader {
	return NewHistoryStateReader(tx, r.limitReadAsOfTxNum)
}

// CloneForWorker: history reads go straight to roTx.GetAsOf (no shared metrics
// accumulator), so it's identical to Clone.
func (r *HistoryStateReader) CloneForWorker(_ context.Context, tx kv.TemporalTx) StateReader {
	return NewHistoryStateReader(tx, r.limitReadAsOfTxNum)
}

// HistoryStateReaderBounded mirrors HistoryStateReader but replaces its
// unbounded GetAsOf fallback with a step-bounded read that excludes
// files whose endStep is past the target step. Used by Provider.Unwind's
// dual-root diagnostic: after the current compute produces a wrong
// root, re-run with this reader and log the resulting root — if it
// matches the header stateRoot, the unbounded fallback IS the bug.
type HistoryStateReaderBounded struct {
	roTx               kv.TemporalTx
	limitReadAsOfTxNum uint64
}

func NewHistoryStateReaderBounded(roTx kv.TemporalTx, limitReadAsOfTxNum uint64) *HistoryStateReaderBounded {
	return &HistoryStateReaderBounded{roTx: roTx, limitReadAsOfTxNum: limitReadAsOfTxNum}
}

func (r *HistoryStateReaderBounded) WithHistory() bool                           { return true }
func (r *HistoryStateReaderBounded) CheckDataAvailable(kv.Domain, kv.Step) error { return nil }

func (r *HistoryStateReaderBounded) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	histSeek, hOk, hErr := r.roTx.HistorySeek(d, plainKey, r.limitReadAsOfTxNum)
	if hErr != nil {
		return nil, 0, fmt.Errorf("HistoryStateReaderBounded(HistorySeek) %q: (limitTxNum=%d): %w", d, r.limitReadAsOfTxNum, hErr)
	}
	if hOk {
		return histSeek, kv.Step(r.limitReadAsOfTxNum / stepSize), nil
	}
	// A file holds records below its end, so one ending at the limit holds
	// none at or past it. Rounding the limit up to the next step admits the
	// whole step the limit sits inside, records past it included.
	boundedVal, endStep, found, bErr := r.roTx.Debug().GetLatestFromFilesUpToTxNum(d, plainKey, r.limitReadAsOfTxNum)
	if bErr != nil {
		return nil, 0, fmt.Errorf("HistoryStateReaderBounded(GetLatestFromFilesUpToTxNum) %q: (limitTxNum=%d): %w", d, r.limitReadAsOfTxNum, bErr)
	}
	if !found {
		return nil, 0, nil
	}
	return boundedVal, endStep, nil
}

func (r *HistoryStateReaderBounded) AsOf() uint64 { return r.limitReadAsOfTxNum }

func (r *HistoryStateReaderBounded) Clone(tx kv.TemporalTx) StateReader {
	return NewHistoryStateReaderBounded(tx, r.limitReadAsOfTxNum)
}

func (r *HistoryStateReaderBounded) CloneForWorker(_ context.Context, tx kv.TemporalTx) StateReader {
	return NewHistoryStateReaderBounded(tx, r.limitReadAsOfTxNum)
}

// BindsWorkerTx: GetAsOf on the worker's own tx resolves at limitReadAsOfTxNum
// whatever that tx's view is, so a newer view cannot change the answer.
func (r *HistoryStateReader) BindsWorkerTx() bool { return true }

// FilesOnlyStateReader reads from .kv files only, capped at limitTxNum.
// On miss (key not present in any frozen .kv file ≤ limitTxNum), returns nil
// without any fallback. This is the right semantic for integrity checks and
// commitment rebuild that validate "what does the .kv snapshot at this
// boundary actually contain?": no consultation of history index, no
// consultation of current DB state, no consultation of .kv files past the
// boundary.
type FilesOnlyStateReader struct {
	roTx       kv.TemporalTx
	limitTxNum uint64
}

func NewFilesOnlyStateReader(roTx kv.TemporalTx, limitTxNum uint64) *FilesOnlyStateReader {
	return &FilesOnlyStateReader{roTx: roTx, limitTxNum: limitTxNum}
}

func (r *FilesOnlyStateReader) WithHistory() bool { return false }

func (r *FilesOnlyStateReader) CheckDataAvailable(kv.Domain, kv.Step) error { return nil }

func (r *FilesOnlyStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	enc, ok, _, endTxNum, err := r.roTx.Debug().GetLatestFromFiles(d, plainKey, r.limitTxNum)
	if err != nil {
		return nil, 0, fmt.Errorf("FilesOnlyStateReader %q (limitTxNum=%d): %w", d, r.limitTxNum, err)
	}
	if !ok {
		return nil, 0, nil
	}
	return enc, kv.Step(endTxNum / stepSize), nil
}

func (r *FilesOnlyStateReader) Clone(tx kv.TemporalTx) StateReader {
	return NewFilesOnlyStateReader(tx, r.limitTxNum)
}

func (r *FilesOnlyStateReader) CloneForWorker(_ context.Context, tx kv.TemporalTx) StateReader {
	return NewFilesOnlyStateReader(tx, r.limitTxNum)
}

// StepBoundedStateReader reads the state at a step boundary rather than at a
// txnum, for domains with HistoryDisabled=true where GetAsOf cannot
// time-travel. Rows first, then files, each bounded to what it can say about
// that boundary.
//
// The two bounds differ by one and have to: a file entry's bound is on the step
// its range ends at, a row's on the step it completes, so a row at maxStep
// carries state from past the boundary where a file ending there does not.
// See spec/lean/Format/Stores.lean.
type StepBoundedStateReader struct {
	roTx     kv.TemporalTx
	maxStep  kv.Step
	maxTxNum uint64
}

// NewStepBoundedStateReader bounds rows by step and files by txNum. The two
// cannot share a coordinate: a row is written at a step, while a v4 file
// covers part of one, so no step names the position inside a step that an
// unwind into the volatile range cuts at.
func NewStepBoundedStateReader(roTx kv.TemporalTx, maxStep kv.Step, maxTxNum uint64) *StepBoundedStateReader {
	return &StepBoundedStateReader{roTx: roTx, maxStep: maxStep, maxTxNum: maxTxNum}
}

func (r *StepBoundedStateReader) WithHistory() bool                           { return false }
func (r *StepBoundedStateReader) CheckDataAvailable(kv.Domain, kv.Step) error { return nil }

func (r *StepBoundedStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	if r.maxStep > 0 {
		enc, rowStep, found, err := r.roTx.Debug().GetLatestFromDBUpToStep(d, plainKey, r.maxStep-1)
		if err != nil {
			return nil, 0, fmt.Errorf("StepBoundedStateReader %q db (maxStep=%d): %w", d, r.maxStep-1, err)
		}
		if found {
			return enc, rowStep, nil
		}
	}
	enc, fileEndStep, found, err := r.roTx.Debug().GetLatestFromFilesUpToTxNum(d, plainKey, r.maxTxNum)
	if err != nil {
		return nil, 0, fmt.Errorf("StepBoundedStateReader %q files (maxTxNum=%d): %w", d, r.maxTxNum, err)
	}
	if !found {
		return nil, 0, nil
	}
	return enc, fileEndStep, nil
}

func (r *StepBoundedStateReader) Clone(tx kv.TemporalTx) StateReader {
	return NewStepBoundedStateReader(tx, r.maxStep, r.maxTxNum)
}

func (r *StepBoundedStateReader) CloneForWorker(_ context.Context, tx kv.TemporalTx) StateReader {
	return NewStepBoundedStateReader(tx, r.maxStep, r.maxTxNum)
}
func (r *FilesOnlyStateReader) BindsWorkerTx() bool { return true }

// BindsWorkerTx: the bounded read resolves at its own limit whatever the worker
// tx's view is, so a newer view cannot change the answer.
func (r *HistoryStateReaderBounded) BindsWorkerTx() bool { return true }

func (r *StepBoundedStateReader) BindsWorkerTx() bool { return true }

// SplitStateReader implements commitmentdb.StateReader using (potentially) different state readers for commitment
// data and account/storage/code data.
type SplitStateReader struct {
	commitmentReader StateReader
	plainStateReader StateReader
	withHistory      bool
}

var _ StateReader = (*SplitStateReader)(nil) // compile-time type assertion

// A history reader that reads:
//   - commitment data as-of txnum commitmentAsOf
//   - account/storage/code data as-of txnum dataAsOf
func NewSplitHistoryReader(tx kv.TemporalTx, commitmentAsOf uint64, dataAsOf uint64, withHistory bool) *SplitStateReader {
	return &SplitStateReader{
		commitmentReader: NewHistoryStateReader(tx, commitmentAsOf),
		plainStateReader: NewHistoryStateReader(tx, dataAsOf),
		withHistory:      withHistory,
	}
}

func (r *SplitStateReader) WithHistory() bool {
	return r.withHistory
}

// PlainStateAsOf reports the history txNum the plain-state (account/storage/code)
// reader resolves at, when that reader is history-backed (ok=false otherwise).
func (r *SplitStateReader) PlainStateAsOf() (uint64, bool) {
	if h, ok := r.plainStateReader.(*HistoryStateReader); ok {
		return h.limitReadAsOfTxNum, true
	}
	return 0, false
}

func (r *SplitStateReader) CheckDataAvailable(_ kv.Domain, _ kv.Step) error {
	return nil
}

func (r *SplitStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	if d == kv.CommitmentDomain {
		return r.commitmentReader.Read(d, plainKey, stepSize)
	}
	return r.plainStateReader.Read(d, plainKey, stepSize)
}

func (r *SplitStateReader) Clone(tx kv.TemporalTx) StateReader {
	return NewCommitmentSplitStateReader(r.commitmentReader.Clone(tx), r.plainStateReader.Clone(tx), r.withHistory)
}

// CloneForWorker propagates the worker clone to sub-readers so an embedded
// LatestStateReader (the commitment reader) meters into the per-worker
// accumulator instead of the shared one.
func (r *SplitStateReader) CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) StateReader {
	return NewCommitmentSplitStateReader(r.commitmentReader.CloneForWorker(workerCtx, tx), r.plainStateReader.CloneForWorker(workerCtx, tx), r.withHistory)
}

func (r *SplitStateReader) BindsWorkerTx() bool {
	return r.commitmentReader.BindsWorkerTx() && r.plainStateReader.BindsWorkerTx()
}

func NewCommitmentSplitStateReader(commitmentReader StateReader, plainStateReader StateReader, withHistory bool) *SplitStateReader {
	return &SplitStateReader{
		commitmentReader: commitmentReader,
		plainStateReader: plainStateReader,
		withHistory:      withHistory,
	}
}

type CommitmentReplayStateReader struct {
	*SplitStateReader
}

func NewCommitmentReplayStateReader(ttx, tx kv.TemporalTx, tsd sd, plainStateAsOf uint64) *CommitmentReplayStateReader {
	return &CommitmentReplayStateReader{
		NewCommitmentSplitStateReader(NewLatestStateReader(ttx, tsd, LatestStateReaderOptions{}), NewHistoryStateReader(tx, plainStateAsOf), false),
	}
}

type ParentRecords struct {
	BlockNum   uint64
	BlockHash  common.Hash
	ParentHash common.Hash
	Get        func(key []byte) ([]byte, kv.Step, bool)
	State      ParentState
}

type ParentState interface {
	GetCommittedAccount(addr accounts.Address) (*accounts.Account, bool)
	GetCommittedStorage(addr accounts.Address, key accounts.StorageKey) ([]byte, bool)
}

var (
	parentRecords     atomic.Pointer[ParentRecords]
	parentReadsWanted atomic.Bool
)

func WantParentReads(want bool) { parentReadsWanted.Store(want) }

func ParentReadsWanted() bool { return parentReadsWanted.Load() }

func PublishParentRecords(r *ParentRecords) { parentRecords.Store(r) }

func ParentRecordsFor(blockNum uint64, blockHash, parentHash common.Hash) *ParentRecords {
	r := parentRecords.Load()
	if r == nil || r.BlockNum != blockNum || r.BlockHash != blockHash || r.ParentHash != parentHash {
		return nil
	}
	return r
}

// txLatestReader reads directly from a pinned parent view, bypassing the
// build's SharedDomains memory so commitment reads remain on that view.
type txLatestReader struct {
	tx   kv.TemporalGetter
	recs *ParentRecords
}

func (r *txLatestReader) WithHistory() bool                           { return false }
func (r *txLatestReader) CheckDataAvailable(kv.Domain, kv.Step) error { return nil }

func (r *txLatestReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	if d == kv.CommitmentDomain && r.recs != nil {
		if enc, step, ok := r.recs.Get(plainKey); ok {
			return bytes.Clone(enc), step, nil
		}
	}
	enc, step, err := r.tx.GetLatest(d, plainKey, kv.GetLatestOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("txLatestReader(GetLatest) %q: %w", d, err)
	}
	return enc, step, nil
}

// Clone/CloneForWorker keep reading the pinned snapshot: the tx passed by
// warmup callers targets a different (compute) database and would read empty
// parent commitment. The witness build runs sequential commitment, so these
// are not exercised on the hot path, but preserving the pinned tx is correct.
func (r *txLatestReader) Clone(kv.TemporalTx) StateReader {
	return &txLatestReader{tx: r.tx, recs: r.recs}
}

func (r *txLatestReader) CloneForWorker(context.Context, kv.TemporalTx) StateReader {
	return &txLatestReader{tx: r.tx, recs: r.recs}
}

func (r *txLatestReader) BindsWorkerTx() bool { return false }

// NewHeadCaptureStateReader composes the dual-tx reader used by minimal-node
// witness head-capture collapse detection. The CommitmentDomain resolves from
// pinnedParentTx's latest state read directly (the parent(B) commitment plane held
// by a pinned RO snapshot, the only source a minimal node has for parent commitment)
// while account/storage/code resolve from committedTx's history at plainStateAsOf.
// withHistory=false so the collapse-detection fold's PutBranch calls accumulate
// branches in the build's own in-memory batch (discarded on Close, never flushed).
func NewHeadCaptureStateReader(pinnedParentTx kv.TemporalGetter, committedTx kv.TemporalTx, plainStateAsOf uint64) *CommitmentReplayStateReader {
	return newHeadCaptureStateReader(pinnedParentTx, committedTx, plainStateAsOf, false)
}

// NewHeadCaptureTrieStateReader is the head-capture reader for the witness-trie phase:
// it reads identically to NewHeadCaptureStateReader but reports WithHistory()==true so
// the read-only witness-capture fold's PutBranch calls no-op, matching the durable path
// (whose trie phase uses a history reader). Writing branches during capture would corrupt
// the captured node set.
func NewHeadCaptureTrieStateReader(pinnedParentTx kv.TemporalGetter, committedTx kv.TemporalTx, plainStateAsOf uint64) *CommitmentReplayStateReader {
	return newHeadCaptureStateReader(pinnedParentTx, committedTx, plainStateAsOf, true)
}

func newHeadCaptureStateReader(pinnedParentTx kv.TemporalGetter, committedTx kv.TemporalTx, plainStateAsOf uint64, withHistory bool) *CommitmentReplayStateReader {
	return &CommitmentReplayStateReader{
		NewCommitmentSplitStateReader(
			&txLatestReader{tx: pinnedParentTx},
			NewHistoryStateReader(committedTx, plainStateAsOf),
			withHistory,
		),
	}
}

func (crsr *CommitmentReplayStateReader) WithParentRecords(recs *ParentRecords) *CommitmentReplayStateReader {
	if l, ok := crsr.commitmentReader.(*txLatestReader); ok {
		l.recs = recs
	}
	return crsr
}

func (crsr *CommitmentReplayStateReader) Clone(tx kv.TemporalTx) StateReader {
	// commitmentReader (LatestStateReader) gets the new tx so warmup goroutines
	// use a fresh read-only transaction on the temp DB.
	// plainStateReader (HistoryStateReader) keeps its original outer-DB tx:
	// that tx holds the real account/storage history that GetAsOf needs.
	// Replacing it with the temp-DB tx (ttx) would make GetAsOf return empty
	// data and produce wrong post-state roots.
	return &CommitmentReplayStateReader{
		SplitStateReader: NewCommitmentSplitStateReader(
			crsr.commitmentReader.Clone(tx),
			crsr.plainStateReader,
			crsr.withHistory,
		),
	}
}

// CloneForWorker mirrors Clone but meters the commitment (Latest) reader into
// the per-worker accumulator carried by workerCtx.
func (crsr *CommitmentReplayStateReader) CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) StateReader {
	return &CommitmentReplayStateReader{
		SplitStateReader: NewCommitmentSplitStateReader(
			crsr.commitmentReader.CloneForWorker(workerCtx, tx),
			crsr.plainStateReader,
			crsr.withHistory,
		),
	}
}

// BindsWorkerTx: CloneForWorker hands plainStateReader on unchanged, so every
// clone reads history through the one outer-DB tx.
func (crsr *CommitmentReplayStateReader) BindsWorkerTx() bool { return false }

// RebuildStateReader creates a StateReader for building commitment from scratch, block-by-block.
// Commitment is read from SharedDomains' in-memory batch (LatestStateReader) because we are generating
// it incrementally - prior commitment state lives in the MemBatch, not yet on disk.
// Plain state (acc/storage/code) is read from history since it already exists in DB/files.
//
//   - commitment domain: LatestStateReader via SharedDomains (reads in-memory MemBatch being built)
//   - acc/storage/code:  HistoryStateReader as-of plainStateAsOf (reads persisted plain state)
type RebuildStateReader struct {
	commitmentReader StateReader
	plainStateReader StateReader
	plainStateAsOf   uint64
	sd               sd
}

var _ StateReader = (*RebuildStateReader)(nil)

func NewRebuildStateReader(tx kv.TemporalTx, sharedDomains sd, plainStateAsOf uint64) *RebuildStateReader {
	return &RebuildStateReader{
		commitmentReader: NewLatestStateReader(tx, sharedDomains, LatestStateReaderOptions{}),
		plainStateReader: NewHistoryStateReader(tx, plainStateAsOf),
		plainStateAsOf:   plainStateAsOf,
		sd:               sharedDomains,
	}
}

func (r *RebuildStateReader) WithHistory() bool {
	// we lie it is without history so we can exercise SharedDomain's in-memory DomainPut(kv.CommitmentDomain)
	return false
}

func (r *RebuildStateReader) CheckDataAvailable(_ kv.Domain, _ kv.Step) error {
	return nil
}

func (r *RebuildStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	if d == kv.CommitmentDomain {
		return r.commitmentReader.Read(d, plainKey, stepSize)
	}
	return r.plainStateReader.Read(d, plainKey, stepSize)
}

func (r *RebuildStateReader) Clone(tx kv.TemporalTx) StateReader {
	return NewRebuildStateReader(tx, r.sd, r.plainStateAsOf)
}

// CloneForWorker mirrors Clone but the commitment (Latest) reader meters into
// the per-worker accumulator carried by workerCtx.
func (r *RebuildStateReader) CloneForWorker(workerCtx context.Context, tx kv.TemporalTx) StateReader {
	return &RebuildStateReader{
		commitmentReader: NewLatestStateReader(tx, r.sd, LatestStateReaderOptions{}.WithMetrics(kvmetrics.MetricsFromContext(workerCtx))),
		plainStateReader: NewHistoryStateReader(tx, r.plainStateAsOf),
		plainStateAsOf:   r.plainStateAsOf,
		sd:               r.sd,
	}
}

func (r *RebuildStateReader) BindsWorkerTx() bool { return true }
