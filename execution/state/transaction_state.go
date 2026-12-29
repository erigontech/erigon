// Copyright 2019 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

// Package state provides a caching layer atop the Ethereum state trie.
package state

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

var _ evmtypes.TransactionState = new(TransactionState) // compile-time interface-check

type revision struct {
	id           int
	journalIndex int
	logCount     int
}

type revisions struct {
	nextId int
	valid  []revision
	buf    [16]revision
}

func (r *revisions) init() {
	r.valid = r.buf[:0]
}

func (r *revisions) snapshot(journal *journal, logCount int) int {
	id := r.nextId
	r.nextId++
	r.valid = append(r.valid, revision{id, journal.length(), logCount})
	journal.slotEpoch++
	return id
}

func (r *revisions) returnSnapshot(id int) {
	if lv := len(r.valid); lv > 0 && r.valid[lv-1].id == id {
		r.valid = r.valid[0 : lv-1]
		if r.nextId == id+1 {
			r.nextId = id
		}
	}
}

// openJournalIndex is the journal index of the newest open snapshot, 0 for none.
func (r *revisions) openJournalIndex() int {
	if n := len(r.valid); n > 0 {
		return r.valid[n-1].journalIndex
	}
	return 0
}

func (r *revisions) reset() {
	if cap(r.valid) > maxRetainedRevisionsCap {
		r.valid = r.buf[:0]
	} else {
		r.valid = r.valid[:0]
	}
	r.nextId = 0
}

func (r *revisions) revertToSnapshot(revid int) revision {
	// Find the snapshot in the stack of valid snapshots.
	idx := sort.Search(len(r.valid), func(i int) bool {
		return r.valid[i].id >= revid
	})
	if idx == len(r.valid) || r.valid[idx].id != revid {
		var id int
		if idx < len(r.valid) {
			id = r.valid[idx].id
		}
		panic(fmt.Errorf("revision id %v cannot be reverted (idx=%v,len=%v,id=%v)", revid, idx, len(r.valid), id))
	}
	snapshot := r.valid[idx]
	r.valid = r.valid[:idx]
	if r.nextId == snapshot.id+1 {
		r.nextId = snapshot.id
	}
	return snapshot
}

// A revisions slice grown beyond this cap indicates broken push/pop discipline;
// reset falls back to the inline buf rather than retaining it for the TransactionState lifetime.
const maxRetainedRevisionsCap = 2048

type accessOptions struct {
	revertable bool
}

type AccessSet map[accounts.Address]accessOptions

func (aa AccessSet) Merge(other AccessSet) AccessSet {
	if len(other) == 0 {
		return aa
	}
	dst := make(AccessSet, len(aa)+len(other))
	maps.Copy(dst, aa)
	maps.Copy(dst, other)
	return dst
}

// TransactionState is responsible for caching and managing state changes
// that occur during block's execution.
// NOT THREAD SAFE!
type TransactionState struct {
	stateReader StateReader
	codeAccess  codeAccessTracker // stateReader, if it tracks code access

	// The refund counter, also used by state transitioning.
	refund uint64

	txIndex  int
	blockNum uint64
	logs     logArena

	// ripemdEmptiness memoizes the EIP-161 emptiness verdict for the ripemd160
	// precompile (0x3), which — unlike other addresses — re-touches on every CALL
	// (see TouchAccount). A repeat touch does not change ripemd's state, so the
	// verdict is reused instead of re-reading the account. Invalidated by any
	// balance write to ripemd; nonce/code writes to a precompile cannot occur.
	// TODO(PR3): drop once the account read path is zero-alloc and the recompute is free.
	ripemdEmptiness int8

	txOutput     []byte
	txOutputFree bool

	// Per-transaction access list
	accessList accessList

	// Transient storage
	transientStorage transientStorage

	// Journal of state modifications. This is the backbone of
	// Snapshot and RevertToSnapshot.
	journal      *journal
	trace        bool
	tracingHooks *tracing.Hooks
	recordAccess bool // gates MarkAddressAccess — enabled in Prepare
	noOrigins    bool // a run whose writes are never finalized skips origin collection

	// Versioned storage used for parallel tx processing, versions
	// are maintaned across transactions until they are reset
	// at the block level.
	blockState *BlockState
	writes     WriteSet
	reads      *ReadSet

	relativeCreditsOn bool
	relativeSender    accounts.Address
	relativeCoinbase  accounts.Address
	relativeBurnt     accounts.Address
	// origins collects committed pre-block base cells (at originIndex) that a cold
	// read resolves this tx. Reads record here (tx-local, lock-free) instead of writing the
	// shared versionMap mid-execution; the executor publishes them batched at flush, so the
	// Block-STM invariant holds (versionMap mutated only at pre-exec seed and flush).
	origins originSet
	// committedBase memoizes the per-tx committed (pre-block) account fallback for
	// accountBase. The base reader can serve the published writes of lower txs,
	// so the memo keeps the attempt's view consistent; its read-only callers share the
	// cached pointer. Reset per tx.
	committedBase       map[accounts.Address]*accounts.Account
	accountReadDuration time.Duration
	accountReadCount    int64
	storageReadDuration time.Duration
	storageReadCount    int64
	codeReadDuration    time.Duration
	codeReadCount       int64
	version             Incarnation
	dep                 int
	cancel              func() // cancels the running EVM once a read dependency voids the run
	stateReadErr        error

	// Per-attempt memo of the shared-versionMap SelfDestruct probe: it reads only
	// prior-tx SD writes, stable within one execution attempt. sdProbeEpoch is
	// bumped on Reset/WithTxContext to discard the memo without a per-tx map clear.
	sdProbe      map[accounts.Address]sdProbeEntry
	sdProbeEpoch uint64

	codeByHash CodeByHash

	revisions revisions

	lastCode accounts.Code // last code stored by SetCode
	// Intern tables survive Reset and the pool on purpose: an idle pooled state keeps ~51 KB of
	// tables and the canon table entries they point to alive, which is the reuse the next call pays for.
	internCache *storageKeyCache
	addrCache   *addressCache
	internOps   uint32
	addrOps     uint32
}

type sdProbeEntry struct {
	epoch      uint64
	res        ReadResult
	destructed bool
	ok         bool
}

// Create a new state from a given trie
func New(stateReader StateReader) *TransactionState {
	ts := &TransactionState{
		stateReader:      stateReader,
		journal:          newJournal(),
		accessList:       accessList{addresses: make(map[accounts.Address]int)},
		transientStorage: newTransientStorage(),
		recordAccess:     false,
		txIndex:          0,
		trace:            false,
		dep:              UnknownDep,
	}
	ts.codeAccess, _ = stateReader.(codeAccessTracker)
	ts.ensureReads()
	ts.revisions.init()
	// The TransactionState is always versioned: it reads through the version-map view and never
	// materializes a stateObject. Callers that need a shared block-level map construct
	// with NewWithVersionMap; the rest get a private empty map.
	ts.setVersionMap(NewVersionMap(nil))
	// A fresh state is positioned at (0, 0) by its zero values; a caller that wants
	// another transaction's context chains WithTxContext onto construction.
	return ts
}

func NewWithVersionMap(stateReader StateReader, mvhm *VersionMap) *TransactionState {
	ts := New(stateReader)
	ts.setVersionMap(mvhm)
	return ts
}

// NewVersionedBlock returns a state that reads through the version-map view, for
// re-executing a block's txs in order (a later tx may re-create an account an
// earlier one destroyed, so conflict detection stays on).
func NewVersionedBlock(stateReader StateReader) *TransactionState {
	return New(stateReader)
}

// NewVersionedCall is NewVersionedBlock for a single call.
func NewVersionedCall(stateReader StateReader) *TransactionState {
	return NewVersionedBlock(stateReader)
}

func (ts *TransactionState) ReadDuration() time.Duration {
	return ts.accountReadDuration + ts.storageReadDuration + ts.codeReadDuration
}

func (ts *TransactionState) ReadCount() int64 {
	return ts.accountReadCount + ts.storageReadCount + ts.codeReadCount
}

func (ts *TransactionState) AccountReadDuration() time.Duration {
	return ts.accountReadDuration
}

func (ts *TransactionState) AccountReadCount() int64 {
	return ts.accountReadCount
}

func (ts *TransactionState) StorageReadDuration() time.Duration {
	return ts.storageReadDuration
}

func (ts *TransactionState) StorageReadCount() int64 {
	return ts.storageReadCount
}

func (ts *TransactionState) CodeReadDuration() time.Duration {
	return ts.codeReadDuration
}

func (ts *TransactionState) CodeReadCount() int64 {
	return ts.codeReadCount
}

// setVersionMap binds the TransactionState to a non-nil version map at construction. The TransactionState always
// reads and writes through a version map; a nil map is an invariant violation, not a state.
func (ts *TransactionState) setVersionMap(versionMap *VersionMap) {
	if versionMap == nil {
		panic("TransactionState requires a non-nil version map")
	}
	ts.blockState = &BlockState{VersionMap: versionMap}
}

// StateReader returns the committed-base reader. The parallel executor uses it to
// retune a per-task overlay (PrevBlockReader.SetBlock) without rebuilding the TransactionState.
func (ts *TransactionState) StateReader() StateReader {
	return ts.stateReader
}

func (ts *TransactionState) VersionMap() *VersionMap {
	return ts.blockState.VersionMap
}

// BlockState returns the shared block store this state reads and writes through, so a
// caller can construct further per-transaction states over the same store (AcquireExec)
// rather than re-pointing one reused state across a block's transactions.
func (ts *TransactionState) BlockState() *BlockState {
	return ts.blockState
}

func (ts *TransactionState) SetHooks(hooks *tracing.Hooks) {
	ts.tracingHooks = hooks
}

func (ts *TransactionState) SetTrace(trace bool) {
	ts.trace = trace
}

func (ts *TransactionState) hasWrite(addr accounts.Address, path AccountPath, key accounts.StorageKey) bool {
	return ts.writes.Has(WriteHeader{Address: addr, Path: path, Key: key})
}

// Reset clears out all ephemeral state objects from the state db, but keeps
// the underlying state trie to avoid reloading data for the next operations.
// It binds a fresh empty version map so the state is immediately reusable
// standalone; the pooled path (resetForPool) skips that bind, since every
// acquire rebinds the block's shared store anyway.
func (ts *TransactionState) Reset() {
	ts.resetFields()
	ts.setVersionMap(NewVersionMap(nil))
}

// resetFields clears every per-run field except the block store binding, which
// the caller sets: Reset binds a fresh map, resetForPool nils it for the next
// acquire to overwrite.
func (ts *TransactionState) resetFields() {
	ts.relativeCreditsOn = false
	ts.lastCode = accounts.Code{}
	ts.logs.reset()
	ts.clearJournalAndRefund()
	ts.txIndex = 0
	ts.ripemdEmptiness = ripemdEmptinessUnknown
	ts.sdProbeEpoch++
	ts.accessList.Reset()
	clear(ts.transientStorage)
	ts.codeByHash = nil
	clear(ts.committedBase)
	// Read side: rebind to a fresh read-set and relinquish the old reference. The old set
	// is either owned by the task slot (executor path, recycled once the block is applied)
	// or unshared (standalone/pool reuse, dropped); either way clearing it in place would
	// be wrong, so Reset never clears — it rebinds. resetForPool may override to reuse the
	// old set when it knows it wasn't handed out (the call path).
	ts.reads = AcquireReadSet()
	// Write side: Writes() returns Cloned snapshots, so the
	// originals in ts.writes are no longer referenced after the
	// boundary call, so recycle can take every VW back.
	ts.writes.recycle()
	ts.origins.reset()
	ts.recordAccess = false
	ts.noOrigins = false
	ts.accountReadDuration = 0
	ts.accountReadCount = 0
	ts.storageReadDuration = 0
	ts.storageReadCount = 0
	ts.codeReadDuration = 0
	ts.codeReadCount = 0
	ts.dep = UnknownDep
	ts.stateReadErr = nil
}

// ResetReader is Reset over another committed-base reader. It also replaces the maps
// that clear keeps at their largest size and drops an oversized journal and output
// buffer, so a state kept across blocks does not keep its largest transaction's memory.
func (ts *TransactionState) ResetReader(stateReader StateReader) {
	ts.Reset()
	ts.stateReader = stateReader
	ts.codeAccess, _ = stateReader.(codeAccessTracker)
	ts.accessList = accessList{addresses: make(map[accounts.Address]int)}
	ts.sdProbe = nil
	ts.committedBase = nil
	ts.journal.dirties = make(map[accounts.Address]int)
	ts.transientStorage = newTransientStorage()
	if cap(ts.journal.entries) > maxKeptJournalEntries {
		ts.journal.entries = nil
	}
	if cap(ts.txOutput) > maxKeptTxOutput {
		ts.txOutput = nil
	}
}

// statePool is sync.Pool's surface, so a test can substitute one that keeps
// what it is given: sync.Pool may discard any item.
type statePool interface {
	Get() any
	Put(any)
}

var tsPool statePool = &sync.Pool{}

// NewPooled is New over a TransactionState reused from an earlier call, whose
// maps keep their capacity. Release it with ReleasePooled.
func NewPooled(stateReader StateReader) *TransactionState {
	ts, ok := tsPool.Get().(*TransactionState)
	if !ok {
		return New(stateReader)
	}
	ts.stateReader = stateReader
	ts.codeAccess, _ = stateReader.(codeAccessTracker)
	ts.setVersionMap(NewVersionMap(nil))
	ts.ensureReads()
	// A pooled state is reset to (0, 0); resetForPool cleared its probe cache.
	return ts
}

// ReleasePooled hands ts to the next NewPooled, or closes it when it grew too
// large to keep.
func ReleasePooled(ts *TransactionState) {
	if ts.journal == nil { // closed
		return
	}
	if ts.resetForPool(true) {
		tsPool.Put(ts)
		return
	}
	ts.Close()
}

// AcquireExec returns a pooled state constructed for one transaction's execution on the
// parallel path, bound to the block's shared
// store bs (a private empty store when bs is nil) and to the transaction's (blockNum,
// txIndex) context. Release it with ReleaseExec once the result's reads/writes are
// extracted.
func AcquireExec(stateReader StateReader, bs *BlockState, blockNum uint64, txIndex int) *TransactionState {
	if bs == nil {
		bs = NewBlockState(nil)
	}
	ts, ok := tsPool.Get().(*TransactionState)
	if !ok {
		ts = New(stateReader)
	} else {
		ts.stateReader = stateReader
		ts.codeAccess, _ = stateReader.(codeAccessTracker)
	}
	ts.blockNum, ts.txIndex = blockNum, txIndex
	ts.blockState = bs
	ts.ensureReads()
	return ts
}

// ReleaseExec returns an AcquireExec state to the pool. Unlike ReleasePooled it does not
// reuse the read-set maps: the executor's result escapes them (result.TxIn is ts.reads),
// so Reset hands them over and the next acquire starts fresh.
func ReleaseExec(ts *TransactionState) {
	if ts.journal == nil { // closed
		return
	}
	if ts.resetForPool(false) {
		tsPool.Put(ts)
		return
	}
	ts.Close()
}

// Maps never shrink, so a call that grew past this must not pin its capacity
// for every later one.
const maxPooledEntries = 16 * 1024

// resetForPool clears everything one call left and reports whether ts is
// small enough to pool.
func (ts *TransactionState) resetForPool(reuseReads bool) bool {
	reads := ts.reads // *ReadSet; nil once Reads() transferred it to the result
	readEntries := 0
	if reads != nil {
		readEntries = reads.entries()
	}
	poolable := ts.accessList.entries()+readEntries <= maxPooledEntries
	ts.resetFields()
	// Skip Reset's fresh version-map bind: the next AcquireExec/NewPooled rebinds
	// the block store before use, so allocating one here is pure waste.
	ts.blockState = nil
	if !poolable {
		return false
	}
	// A call path never hands its read set out, so keep the OLD component and its capacity
	// for this pooled TS's next run (dropping the fresh one Reset just bound). An executor
	// run's read-set escaped into the result/slot and is recycled once the block is applied,
	// so there we keep Reset's fresh set.
	if reuseReads && reads != nil {
		RecycleReadSet(ts.reads)
		reads.clearForReuse()
		ts.reads = reads
	}
	// Reset only bumps the probe epoch; a pooled ts would collect every
	// address later calls touch.
	clear(ts.sdProbe)
	ts.tracingHooks = nil
	ts.trace = false
	// The caller reads this call's output after the ts goes back to the pool.
	ts.txOutput = nil
	ts.stateReader, ts.codeAccess = nil, nil
	// Reset keeps the tx context; New starts it at zero.
	ts.blockNum, ts.version = 0, 0
	return true
}

// SetNoOrigins marks a run whose writes are never finalized, such as the message of
// eth_call: only FinalizedWrites publishes the origins cold reads collect, so they are
// not collected. Reset clears it.
func (ts *TransactionState) SetNoOrigins() { ts.noOrigins = true }

func (ts *TransactionState) SetCodeByHash(c CodeByHash) { ts.codeByHash = c }

// Close returns pooled resources (like journal, versioned writes)
// back to their pools. Call this when the TransactionState is no longer needed.
// Call Reset() to re-use TransactionState object
// Idempotent, thread-unsafe
func (ts *TransactionState) Close() {
	if ts == nil || ts.journal == nil {
		return
	}

	journal := ts.journal
	ts.journal = nil
	ts.logs.release()
	ts.revisions.reset()
	// Safe to pool: Writes/FinalizedWrites hand out deep clones, and the
	// set is unexported, so nothing outside holds a raw VersionedWrite.
	ts.writes.ReleaseAndReset()
	ts.origins.reset()
	journal.release()
}

// TxOutputBuffer gives the first top-level frame after Prepare a buffer for its
// output that the next transaction reuses, and nil to any other caller. Whoever
// keeps a transaction's output past the next Prepare must copy it.
func (ts *TransactionState) TxOutputBuffer() *[]byte {
	if !ts.txOutputFree {
		return nil
	}
	ts.txOutputFree = false
	if cap(ts.txOutput) > maxKeptTxOutput {
		ts.txOutput = nil
	}
	return &ts.txOutput
}

// maxKeptTxOutput bounds the output buffer one transaction leaves to the next.
const maxKeptTxOutput = int(datasize.MB)

// maxKeptJournalEntries bounds the journal a kept state carries to its next block: about 1 MB.
const maxKeptJournalEntries = 1 << 14

// AllocLog reserves the next log slot of the current tx and returns it sized for
// numTopics/dataSize. The caller must write every topic and every data byte, then
// call NotifyLog; whatever it leaves unwritten belongs to whichever transaction
// held the entry before. The entry is owned by the arena and handed to a later
// transaction, so it must never be passed on without copying.
func (ts *TransactionState) AllocLog(addr common.Address, numTopics, dataSize int) *types.Log {
	return ts.logs.alloc(addr, ts.txIndex, numTopics, dataSize)
}

// NotifyLog runs the OnLog hook after a log's fields are populated.
func (ts *TransactionState) NotifyLog(lp *types.Log) {
	if dbg.TraceLogs && (ts.trace || dbg.TraceAccount(lp.Address)) {
		var topics string
		for i := 0; i < len(lp.Topics); i++ {
			topics += "[" + hex.EncodeToString(lp.Topics[i][:]) + "]"
		}
		if topics == "" {
			topics = "[]"
		}
		fmt.Printf("%d (%d.%d) Log: Index:%d Account:%x Topics: %s Data:%x\n", ts.blockNum, ts.txIndex, ts.version, lp.Index, lp.Address, topics, lp.Data)
	}
	if ts.tracingHooks != nil && ts.tracingHooks.OnLog != nil {
		// The hook may retain the value; the arena entry is reused by later blocks.
		logCopy := lp.Copy()
		// The arena index counts the logs EndTransaction already folded into the shared
		// receipt accumulator; the block-wide index is the accumulator's count plus this
		// log's position among the unfolded ones.
		logCopy.Index = hexutil.Uint(ts.blockState.receipts.LogIndex() + uint32(int(lp.Index)-ts.logs.folded))
		ts.tracingHooks.OnLog(logCopy)
	}
}

// AddLog copies log into the next slot. TxIndex and Index are assigned by the
// state; every other field comes from the caller.
func (ts *TransactionState) AddLog(log *types.Log) {
	lp := ts.AllocLog(log.Address, len(log.Topics), len(log.Data))
	copy(lp.Topics, log.Topics)
	copy(lp.Data, log.Data)
	lp.Removed = log.Removed
	lp.BlockNumber = log.BlockNumber
	lp.TxHash, lp.BlockHash = log.TxHash, log.BlockHash
	ts.NotifyLog(lp)
}

// GetLogs deep-copies the tx's logs, so the result is safe to hold after the
// arena reuses the entry.
func (ts *TransactionState) GetLogs(txIndex int, txnHash common.Hash, blockNumber uint64, blockHash common.Hash) types.Logs {
	logs := ts.logs.forTx(txIndex).Copy()
	for _, l := range logs {
		l.TxHash = txnHash
		l.BlockHash = blockHash
		l.BlockNumber = hexutil.Uint64(blockNumber)
	}
	return logs
}

// GetRawLogs - is like GetLogs, but allow postpone calculation of `txn.Hash()`.
// Example: if you need filter logs and only then set `txn.Hash()` for filtered logs - then no reason to calc for all transactions.
func (ts *TransactionState) GetRawLogs(txIndex int) types.Logs {
	return ts.logs.forTx(txIndex).Copy()
}

func (ts *TransactionState) LogCount() int { return len(ts.logs.entries) }

// LogsSince deep-copies entries added after a saved LogCount.
func (ts *TransactionState) LogsSince(first int) types.Logs {
	logs := ts.logs.entries[first:]
	if len(logs) == 0 {
		return nil
	}
	return logs.Copy()
}

// Logs returns the block's logs: the per-transaction logs already folded into the block
// aggregate, plus the current transaction's logs not yet folded in.
func (ts *TransactionState) Logs() types.Logs {
	folded := ts.blockState.receipts.Logs()
	unfolded := ts.logs.entries[ts.logs.folded:]
	if len(unfolded) == 0 {
		return folded
	}
	return slices.Concat(folded, unfolded)
}

// LogsRlpHash is rlpHash of the block's Logs (folded aggregate plus the current tx's unfolded logs).
func (ts *TransactionState) LogsRlpHash() common.Hash { return types.RlpHashLogs(ts.Logs()) }

// AddRefund adds gas to the refund counter
func (ts *TransactionState) AddRefund(gas uint64) {
	ts.journal.refundChange(ts.refund)
	ts.refund += gas
}

// SubRefund removes gas from the refund counter.
// This method will panic if the refund counter goes below zero
func (ts *TransactionState) SubRefund(gas uint64) error {
	ts.journal.refundChange(ts.refund)
	if gas > ts.refund {
		return errors.New("refund counter below zero")
	}
	ts.refund -= gas
	return nil
}

// Exist reports whether the given account address exists in the state.
// Notably this also returns true for self destructed accounts.
func (ts *TransactionState) Exist(addr accounts.Address) (exists bool, err error) {
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		defer func() {
			fmt.Printf("%d (%d.%d) Exists %x: %v\n", ts.blockNum, ts.txIndex, ts.version, addr, exists)
		}()
	}
	// Existence needs only the base record + self-destruct gate, not the
	// per-field overlay. A same-tx self-destruct is still alive (EIP-6780); a
	// cross-tx one makes accountBase return nil.
	readAccount, _, _, err := ts.accountBase(addr, true)
	if err != nil {
		return false, err
	}
	return readAccount != nil, nil
}

// Empty returns whether the state object is either non-existent
// or empty according to the EIP161 specification (balance = nonce = code = 0)
func (ts *TransactionState) Empty(addr accounts.Address) (empty bool, err error) {
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		defer func() {
			fmt.Printf("%d (%d.%d) Empty %x: %v\n", ts.blockNum, ts.txIndex, ts.version, addr, empty)
		}()
	}
	if warmEmpty, ok := ts.emptyFromWarmReads(addr); ok {
		return warmEmpty, nil
	}
	// Existence + the self-destruct/revival gate, without reconstructing the
	// whole account: the EIP-161 verdict needs only the current balance, nonce
	// and code hash, read per-field below (short-circuiting), so the per-field
	// overlay and a full-account allocation are avoided.
	account, source, _, err := ts.accountBase(addr, true)
	if err != nil {
		return false, err
	}
	if account == nil {
		if source == ReadSetRead {
			return true, nil
		}
		// accountBase already recorded the ValuesPath read with Val=nil.
		// Overwriting it with a non-nil empty account would make downstream reads
		// treat the account as existing, skipping create and its
		// ValuesPath write that OCC needs.
		// The empty verdict depends on the balance being zero; record that balance
		// read anchored on the destruct so a later funding write invalidates this
		// reader. The destruct records a balance-clear write at this version (real
		// SELFDESTRUCT and EIP-161 removal alike), so the read matches the cell and
		// only a funding write bumps it. A balance read the tx already made is kept:
		// it can be of a live balance a run of the destruct's tx left there. It is
		// conflict-detection only — Empty on an absent account is not a real EVM
		// balance access, so it stays out of the block access list.
		_, seen := ts.reads.GetBalance(addr)
		if destructed, sdRes, ok := ts.readSelfDestructMemo(addr); !seen && ok && sdRes.resolved() && destructed {
			ts.reads.SetBalance(addr, VersionedRead[uint256.Int]{
				ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: sdRes.DepIdx(), Incarnation: sdRes.Incarnation()}, internal: true, wiped: true},
			})
		}
		return true, nil
	}

	// EIP-6780: an account self-destructed in THIS tx stays alive until end-of-tx
	// cleanup, so it must not read as empty. The self-destruct has already
	// cleared the versioned nonce/code-hash/balance cells, so recognize the own-tx
	// SelfDestruct write directly. CreateAccount records SelfDestructPath=false for
	// a new or revived account, so only a true write counts as destroyed.
	if sd, ok := ts.ownSelfDestruct(addr); ok && sd {
		return false, nil
	}

	return ts.emptyFromFields(addr, account)
}

// emptyFromWarmReads answers Empty from reads this attempt already recorded, so that a
// repeat Empty looks each one up once. ok is false when the full path must decide: addr
// has an own write, a read is missing, or the account read found no account (a field cell
// can exist with no account record, so a recorded balance does not prove existence).
func (ts *TransactionState) emptyFromWarmReads(addr accounts.Address) (empty, ok bool) {
	if !ts.warmReadable(addr) {
		return false, false
	}
	account, ok := ts.reads.GetAccountValues(addr)
	if !ok || !warmSource(account.Source) || account.Val == nil || account.Val.IsNil() {
		return false, false
	}
	if ts.relativeCreditsOn {
		return ts.emptyFromWarmReadsCodeFirst(addr)
	}
	balance, ok := ts.reads.GetBalance(addr)
	if !ok || !warmSource(balance.Source) {
		return false, false
	}
	if !balance.Val.IsZero() {
		return false, true
	}
	nonce, ok := ts.reads.GetNonce(addr)
	if !ok || !warmSource(nonce.Source) {
		return false, false
	}
	if nonce.Val != 0 {
		return false, true
	}
	codeHash, ok := ts.warmCodeHash(addr)
	if !ok {
		return false, false
	}
	return codeHash.Val == accounts.EmptyCodeHash, true
}

// emptyFromWarmReadsCodeFirst lets one recorded non-empty field decide, because Empty with
// relative credits records no balance read for an account with code.
func (ts *TransactionState) emptyFromWarmReadsCodeFirst(addr accounts.Address) (empty, ok bool) {
	codeHash, hasCodeHash := ts.warmCodeHash(addr)
	if hasCodeHash && !codeHash.Val.IsEmpty() {
		return false, true
	}
	balance, hasBalance := ts.reads.GetBalance(addr)
	hasBalance = hasBalance && warmSource(balance.Source)
	if hasBalance && !balance.Val.IsZero() {
		return false, true
	}
	nonce, hasNonce := ts.reads.GetNonce(addr)
	hasNonce = hasNonce && warmSource(nonce.Source)
	if hasNonce && nonce.Val != 0 {
		return false, true
	}
	if !hasBalance || !hasNonce || !hasCodeHash {
		return false, false
	}
	return codeHash.Val == accounts.EmptyCodeHash, true
}

func (ts *TransactionState) warmCodeHash(addr accounts.Address) (VersionedRead[accounts.CodeHash], bool) {
	codeHash, ok := ts.reads.GetCodeHash(addr)
	return codeHash, ok && warmSource(codeHash.Source)
}

// emptyFromFields computes the EIP-161 emptiness verdict for an
// account that accountBase resolved as existing, reading the current
// balance/nonce/codeHash per-field (short-circuiting on the first non-empty
// field) instead of reconstructing the whole account. The per-field refresh
// reads apply the same self-destruct gate as the whole-account path.
func (ts *TransactionState) emptyFromFields(addr accounts.Address, account *accounts.Account) (bool, error) {
	// A pending relative credit this tx makes the balance strictly positive (a credit only ever
	// adds to a non-negative base), so the account is non-empty even though the delta is not yet
	// resolved to an absolute balance cell. This reads only the local write, not the origin, and
	// covers the worker's own EIP-161 sweep (FinalizedWrites) as well as Empty.
	if hasRelativeCredit(&ts.writes, addr) {
		return false, nil
	}
	if ts.relativeCreditsOn {
		codeHash, _, _, err := refreshCodeHash(ts, addr, account.CodeHash)
		if err != nil {
			return false, err
		}
		if !codeHash.IsEmpty() {
			return false, nil
		}
		nonce, _, _, err := refreshNonce(ts, addr, account.Nonce)
		if err != nil {
			return false, err
		}
		if nonce != 0 {
			return false, nil
		}
		balance, _, _, err := refreshBalance(ts, addr, account.Balance)
		if err != nil {
			return false, err
		}
		return balance.IsZero() && codeHash == accounts.EmptyCodeHash, nil
	}
	balance, _, _, err := refreshBalance(ts, addr, account.Balance)
	if err != nil {
		return false, err
	}
	if !balance.IsZero() {
		return false, nil
	}
	nonce, _, _, err := refreshNonce(ts, addr, account.Nonce)
	if err != nil {
		return false, err
	}
	if nonce != 0 {
		return false, nil
	}
	codeHash, _, _, err := refreshCodeHash(ts, addr, account.CodeHash)
	if err != nil {
		return false, err
	}
	return codeHash == accounts.EmptyCodeHash, nil
}

// GetBalance retrieves the balance from the given address or 0 if object not found
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetBalance(addr accounts.Address) (uint256.Int, error) {
	balance, _, err := ts.getBalance(addr)
	return balance, err
}

func (ts *TransactionState) getBalance(addr accounts.Address) (uint256.Int, bool, error) {
	balance, source, _, err := readBalance(ts, addr)
	if err != nil {
		return uint256.Int{}, false, err
	}
	// The flip: a value read resolves this tx's own pending relative credit and writes it
	// absolute, so the account is absolute for the rest of the tx (relative XOR absolute).
	// readBalance already summed other txs' deltas below; fold the own record (excluded from
	// that sum at txIndex) and collapse it via an absolute balance write.
	if vw, ok := ts.writes.GetAccountValues(addr); ok && !vw.Val.IsNil() && vw.Val.balanceType != BalanceAbsolute {
		resolved, _ := ResolveRelativeBalance(balance, vw.Val.balance, vw.Val.balanceType == BalanceCredit)
		if err := ts.writeBalance(addr, &resolved, resolved, !ts.hasWrite(addr, BalancePath, accounts.NilKey), tracing.BalanceChangeTransfer); err != nil {
			return uint256.Int{}, false, err
		}
		if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
			fmt.Printf("%d (%d.%d) GetBalance %x: %s (flipped)\n", ts.blockNum, ts.txIndex, ts.version, addr, resolved.String())
		}
		return resolved, false, nil
	}

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) GetBalance %x: %s\n", ts.blockNum, ts.txIndex, ts.version, addr, balance.String())
	}
	return balance, source == StorageRead || source == MapRead, err
}

// materializeRelativeRecord resolves an own pending relative balance record to an absolute balance
// before a non-balance field (nonce/code/self-destruct) is written to the account, so the account
// record stays coherent. A no-op when no relative record is pending; otherwise getBalance's flip
// writes the resolved balance absolute and collapses the record to the barrier.
func (ts *TransactionState) materializeRelativeRecord(addr accounts.Address) error {
	vw, ok := ts.writes.GetAccountValues(addr)
	if !ok || vw.Val.IsNil() || vw.Val.balanceType == BalanceAbsolute {
		return nil
	}
	_, _, err := ts.getBalance(addr)
	return err
}

// collapseRelativeRecord flips an own pending relative balance record to an absolute barrier
// carrying resolved, so an absolute balance write supersedes the delta — no double-count on a
// later read or at the in-order apply. The record's account was a balance-only delta carrier
// (synthetic nonce/incarnation/code-hash); populate the real fields from base so the now-absolute
// record reads as a true account at commitment. Journaled so a revert restores the relative delta.
func (ts *TransactionState) collapseRelativeRecord(addr accounts.Address, resolved uint256.Int, base *accounts.Account) {
	vw, ok := ts.writes.GetAccountValues(addr)
	if !ok || vw.Val.IsNil() || vw.Val.balanceType == BalanceAbsolute {
		return
	}
	ts.journal.balanceDelta(addr, vw.Val.balance, vw.Val.balanceType, true)
	if base != nil {
		vw.Val.setAccount(addr, base)
	}
	vw.Val.balance = resolved
	vw.Val.balanceType = BalanceAbsolute
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetNonce(addr accounts.Address) (uint64, error) {
	nonce, _, _, err := readNonce(ts, addr)

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) GetNonce %x: %d\n", ts.blockNum, ts.txIndex, ts.version, addr, nonce)
	}

	return nonce, err
}

// TxIndex returns the current transaction index set by Prepare.
func (ts *TransactionState) TxnIndex() int {
	return ts.txIndex
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetCode(addr accounts.Address) ([]byte, error) {
	code, err := ts.getCode(addr)
	return code.Bytes, err
}

// ReadCodeSegmentTo copies the code of addr from offset from into dst, zero-padded past its
// end. On a code-cache miss a reader that serves segments copies without caching the code; any
// other reader reads the whole code, which fills the cache. With a code-access hook it always
// reads the whole code.
func (ts *TransactionState) ReadCodeSegmentTo(addr accounts.Address, from uint64, dst []byte) error {
	if ts.codeAccess != nil {
		code, err := ts.GetCode(addr)
		common.CopySegment(dst, code, from)
		return err
	}
	seg := codeSegment{from: from, dst: dst}
	code, source, _, err := readCodeSegment(ts, addr, &seg)
	if !seg.copied {
		common.CopySegment(dst, code.Bytes, from)
	}
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) ReadCodeSegmentTo (%s) %x: from %d, %d bytes, err: %v\n", ts.blockNum, ts.txIndex, ts.version, source, addr, from, len(dst), err)
	}
	return err
}

func (ts *TransactionState) getCode(addr accounts.Address) (accounts.Code, error) {
	code, source, _, err := readCode(ts, addr)

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		if err != nil {
			fmt.Printf("%d (%d.%d) GetCode (%s) %x: err: %s\n", ts.blockNum, ts.txIndex, ts.version, source, addr, err)
		} else {
			fmt.Printf("%d (%d.%d) GetCode (%s) %x: size: %d\n", ts.blockNum, ts.txIndex, ts.version, source, addr, code.Len())
		}
	}
	if err == nil {
		ts.callCodeAccessHook(addr, code.Bytes)
	}

	return code, err
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetCodeSize(addr accounts.Address) (int, error) {
	if ts.codeAccess != nil {
		code, err := ts.getCode(addr)
		return code.Len(), err
	}
	size, source, _, err := readCodeSize(ts, addr)

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) GetCodeSize (%s) %x: %d\n", ts.blockNum, ts.txIndex, ts.version, source, addr, size)
	}

	return size, err
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
// codeAccessTracker lets a stateReader observe code accesses (EIP-7928 BAL /
// EIP-7702 delegation). No-op when the reader doesn't implement it.
type codeAccessTracker interface {
	OnCodeAccess(accounts.Address, []byte)
}

type codeChangeTracker interface {
	OnCodeChange(accounts.Code) (undo func())
}

func (ts *TransactionState) callCodeAccessHook(addr accounts.Address, code []byte) {
	if ts.codeAccess != nil {
		ts.codeAccess.OnCodeAccess(addr, code)
	}
}

func (ts *TransactionState) GetCodeHash(addr accounts.Address) (accounts.CodeHash, error) {
	hash, _, _, err := readCodeHash(ts, addr, false)
	if err != nil {
		return accounts.NilCodeHash, err
	}
	// EIP-6780: a contract self-destructed in THIS tx stays alive until end-of-tx
	// cleanup, so EXTCODEHASH within the same tx must return its real code hash.
	// The SELFDESTRUCT cleared the CodeHashPath cell but the code is still present,
	// so recompute the hash from it.
	if hash == accounts.EmptyCodeHash && ts.hasWrite(addr, SelfDestructPath, accounts.NilKey) {
		if cw, ok := ts.writes.GetCode(addr); ok && len(cw.Val.Bytes) > 0 {
			return accounts.InternCodeHash(crypto.Keccak256Hash(cw.Val.Bytes)), nil
		}
	}
	if hash == accounts.NilCodeHash {
		// A prior tx's balance-preserving SELFDESTRUCT leaves an empty-code account,
		// but its CodeHashPath is dropped from the version map, so recover the
		// codehash from the reconstructed account (EmptyCodeHash), distinguishing it
		// from a genuinely absent account (NilCodeHash). Branch-agnostic: a burned
		// account reconstructs as nil here and falls through to NilCodeHash.
		acc, _, _, err := ts.accountBase(addr, false)
		if err != nil {
			return accounts.NilCodeHash, err
		}
		if acc != nil {
			return acc.CodeHash, nil
		}
	}
	return hash, err
}

// GetCommittedCodeHash returns the code hash at tx start (this-tx-exclusive),
// read through readCore so a predecessor's in-flight code write is seen
// as a dependency rather than silently falling back to the pre-block value. It is
// the code-hash analogue of GetCommittedState; SetCode's net-zero baseline uses
// it. Absent/code-less accounts normalise to EmptyCodeHash.
func (ts *TransactionState) GetCommittedCodeHash(addr accounts.Address) (accounts.CodeHash, error) {
	hash, _, _, err := readCodeHash(ts, addr, true)
	if err != nil {
		return accounts.EmptyCodeHash, err
	}
	if hash == accounts.NilCodeHash || hash.IsEmpty() {
		return accounts.EmptyCodeHash, nil
	}
	return hash, nil
}

// ResolveCode returns the account's code, following one EIP-7702 delegation if requested.
func (ts *TransactionState) ResolveCode(addr accounts.Address, followDelegation bool) (accounts.Code, error) {
	// An EIP-7702 authorization in this transaction may already have changed the delegation.
	code, err := ts.getCode(addr)
	if err != nil {
		return accounts.Code{}, err
	}
	if followDelegation {
		if delegation, ok := types.ParseECDSAEnabledDelegation(code.Bytes); ok {
			return ts.getCode(delegation)
		}
	}
	return code, nil
}

// GetDelegatedDesignation returns the target stored in the account's raw code.
// EIP-7851 execution accepts both indicators. ECDSA authorization accepts only EIP-7702.
func (ts *TransactionState) GetDelegatedDesignation(addr accounts.Address, allowECDSADisabled bool) (accounts.Address, bool, error) {
	// Parallel execution tracks the authority's code read for conflict detection.
	// The caller handles any gas charge and warming for the delegate.
	code, _, _, err := readCode(ts, addr)
	if err != nil {
		return accounts.ZeroAddress, false, err
	}
	ts.callCodeAccessHook(addr, code.Bytes)
	if delegation, ok := types.ParseDelegationForExecution(code.Bytes, allowECDSADisabled); ok {
		return delegation, true, nil
	}
	return accounts.ZeroAddress, false, nil
}

// GetState retrieves a value from the given account's storage trie.
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetState(addr accounts.Address, key accounts.StorageKey) (uint256.Int, error) {
	value, source, _, err := readState(ts, addr, key)

	if dbg.TraceTransactionIO && (ts.trace || (dbg.TraceAccount(addr.Value()) && traceKey(key))) {
		fmt.Printf("%d (%d.%d) GetState (%s) %x, %x=%s\n", ts.blockNum, ts.txIndex, ts.version, source, addr, key, value.Hex()[2:])
	}

	return value, err
}

// GetCommittedState retrieves a value from the given account's committed storage trie.
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) GetCommittedState(addr accounts.Address, key accounts.StorageKey) (uint256.Int, error) {
	value, source, _, err := readCommittedState(ts, addr, key)

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) GetCommittedState (%s) %x, %x=%s\n", ts.blockNum, ts.txIndex, ts.version, source, addr, key, value.Hex()[2:])
	}

	return value, err
}

func (ts *TransactionState) HasSelfdestructed(addr accounts.Address) (bool, error) {
	destructed, source, _, err := readSelfDestruct(ts, addr)
	// A destruct read from the version map is an earlier transaction's, not this one's.
	return destructed && source != MapRead, err
}

func (ts *TransactionState) ReadVersion(addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int) ReadResult {
	return ts.blockState.ReadStatus(addr, path, key, txIdx)
}

// writeBalance records a balance change on the versionMap write-set and the journal.
// An absent account (base == nil) is created via create, which records the ValuesPath
// write OCC needs; the create path never reads balance, so its journal prev is the fresh
// account's zero. A live account — including one with an in-block lifecycle event such as
// a SELFDESTRUCT — keeps its record and journals its own balance, read from the caller
// or, when nil, here so a create does not widen the OCC read-set with a spurious balance read.
func (ts *TransactionState) writeBalance(addr accounts.Address, prev *uint256.Int, update uint256.Int, wasCommited bool, reason tracing.BalanceChangeReason) error {
	base, _, _, err := ts.accountBase(addr, true)
	if err != nil {
		return err
	}
	if base == nil {
		ts.create(addr, false)
		prev = &uint256.Int{}
	} else if prev == nil {
		cur, _, err := ts.getBalance(addr)
		if err != nil {
			return err
		}
		prev = &cur
	}
	ts.journal.balanceChange(addr, *prev, wasCommited, ts.writes.balanceDeleted(addr))
	if ts.tracingHooks != nil && ts.tracingHooks.OnBalanceChange != nil {
		ts.tracingHooks.OnBalanceChange(addr, *prev, update, reason)
	}
	ts.recordWriteBalance(addr, update)
	ts.collapseRelativeRecord(addr, update, base)
	return nil
}

// AddBalance adds amount to the account associated with addr.
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) AddBalance(addr accounts.Address, amount uint256.Int, reason tracing.BalanceChangeReason) error {
	// EIP161: We must check emptiness for the objects such that the account
	// clearing (0,0,0 objects) can take effect.
	if amount.IsZero() {
		return ts.TouchAccount(addr)
	}
	if deferred, err := ts.tryRelativeCredit(addr, amount, reason); err != nil || deferred {
		if deferred && dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
			fmt.Printf("%d (%d.%d) AddBalance %x, deferred +%s\n", ts.blockNum, ts.txIndex, ts.version, addr, amount.String())
		}
		return err
	}

	prev, wasCommited, err := ts.getBalance(addr)
	if err != nil {
		return err
	}

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		defer func() {
			bal, _ := ts.GetBalance(addr)
			prev := prev     // avoid capture allocation unless we're tracing
			amount := amount // avoid capture allocation unless we're tracing
			expected := (&uint256.Int{}).Add(&prev, &amount)
			if bal.Cmp(expected) != 0 {
				panic(fmt.Sprintf("add failed: expected: %d got: %s", expected, bal.String()))
			}
			fmt.Printf("%d (%d.%d) AddBalance %x, %s+%s=%s\n", ts.blockNum, ts.txIndex, ts.version, addr, prev.String(), amount.String(), bal.String())
		}()
	}

	update := u256.Add(prev, amount)

	return ts.writeBalance(addr, &prev, update, wasCommited, reason)
}

func (ts *TransactionState) tryRelativeCredit(addr accounts.Address, amount uint256.Int, reason tracing.BalanceChangeReason) (bool, error) {
	if !ts.relativeCreditsOn || addr == ts.relativeSender {
		return false, nil
	}
	// A blind credit adds to the balance without reading the origin: a value transfer, a SELFDESTRUCT
	// beneficiary credit (the amount read from the self, not the beneficiary), and the fee to the
	// coinbase or burnt recipient. Other credit reasons read the balance and stay absolute.
	if reason != tracing.BalanceChangeTransfer && reason != tracing.BalanceIncreaseSelfdestruct &&
		addr != ts.relativeCoinbase && addr != ts.relativeBurnt {
		return false, nil
	}
	// Once this tx has read or written the balance, the account is latched absolute; the credit then
	// adds to the resolved balance rather than recording a blind delta.
	if _, read := ts.reads.GetBalance(addr); read || ts.hasWrite(addr, BalancePath, accounts.NilKey) {
		return false, nil
	}
	// spec:relative_read_sound (spec/cellstore/CellStore.lean) — a relative credit is a unilateral,
	// value-free write, so its existence probe is the spec's value-free existsRead (readAccount !=
	// nil, no base read). Unlike accountBase, readAccountInternal performs no EIP-8246 reconstruction
	// (which reads balance/nonce/codeHash), so a destruct-preserved or absent account reads nil here
	// and falls to the absolute path, where crediting its reconstructed value is a genuine dependency.
	base, _, _, err := readAccountInternal(ts, addr)
	if err != nil || base == nil {
		return false, err
	}
	// A credit that would overflow the base wraps modulo 2^256; a relative delta hides that from
	// the hasRelativeCredit emptiness check, so stay absolute (serial reads, adds and wraps too)
	// to keep the EIP-161 verdict exact. Reachable only with a near-2^256 custom-genesis balance.
	if _, overflow := new(uint256.Int).AddOverflow(&base.Balance, &amount); overflow {
		return false, nil
	}
	ts.recordWriteBalanceDelta(addr, amount, true)
	return true, nil
}

// EnableRelativeCredits arms the relative-credit producer for this tx: a blind credit (a value
// transfer to any existing account, or the fee to the coinbase or burnt recipient) records a
// relative balance delta instead of reading the balance, so concurrent crediters of a hot account
// do not serialise. The sender is excluded (its charge reads the balance).
func (ts *TransactionState) EnableRelativeCredits(sender, coinbase, burnt accounts.Address) {
	ts.relativeCreditsOn = true
	ts.relativeSender = sender
	ts.relativeCoinbase = coinbase
	ts.relativeBurnt = burnt
}

// TouchAccount materializes an empty account and records the zero-balance touch
// needed for state clearing and trie consistency.
const (
	ripemdEmptinessUnknown int8 = iota
	ripemdEmptinessEmpty
	ripemdEmptinessNotEmpty
)

func (ts *TransactionState) TouchAccount(addr accounts.Address) error {
	// An own balance write settles the touch: zero already is the touch, non-zero is a non-empty account.
	if addr != ripemd {
		if _, ok := ts.writes.GetBalance(addr); ok {
			return nil
		}
	}
	// ripemd re-touches on every CALL (above exclusion), so a memoized verdict lets a
	// repeat touch skip the account read; TODO(PR3) remove once that read is zero-alloc.
	if addr == ripemd && ts.ripemdEmptiness != ripemdEmptinessUnknown {
		if ts.ripemdEmptiness == ripemdEmptinessNotEmpty {
			return nil
		}
	} else {
		// The touch only depends on emptiness. For an existing account compute it
		// from field reads without reconstructing the account.
		account, _, _, err := ts.accountBase(addr, true)
		if err != nil {
			return err
		}
		if account != nil {
			empty, err := ts.emptyFromFields(addr, account)
			if err != nil {
				return err
			}
			if !empty {
				if addr == ripemd {
					ts.ripemdEmptiness = ripemdEmptinessNotEmpty
				}
				return nil
			}
		} else {
			// Absent or destroyed-no-revival: (re)create as empty and touch, recording
			// the ValuesPath write for OCC create detection. A fresh account is empty.
			ts.create(addr, false)
		}
	}
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) Touch %x\n", ts.blockNum, ts.txIndex, ts.version, addr)
	}
	// Pair the BalancePath=0 write with a journal entry that reverts it, so the
	// write-set stays in step through reverts.
	prevWrite, had := ts.writes.GetBalance(addr)
	var prev uint256.Int
	if had {
		prev = prevWrite.Val
	}
	ts.recordWriteBalance(addr, uint256.Int{})
	ts.journal.touchAccount(addr, !had, prev)
	if addr == ripemd {
		// recordWriteBalance above invalidated the memo; this touch left ripemd empty,
		// so re-cache that verdict for the next touch.
		ts.ripemdEmptiness = ripemdEmptinessEmpty
	}
	return nil
}

// sdProbeMemo returns the SelfDestruct probe memoized for the current execution
// attempt, or a zero entry, without probing the version map.
func (ts *TransactionState) sdProbeMemo(addr accounts.Address) (sdProbeEntry, bool) {
	if e, hit := ts.sdProbe[addr]; hit && e.epoch == ts.sdProbeEpoch {
		return e, true
	}
	return sdProbeEntry{}, false
}

// readSelfDestructMemo returns the shared-versionMap SelfDestruct probe for the
// current execution attempt, caching it so a warm multi-field read does not
// re-acquire the versionMap RWMutex per field. The probe reads only prior-tx SD
// writes, so the memoized value is stable for the attempt.
func (ts *TransactionState) readSelfDestructMemo(addr accounts.Address) (bool, ReadResult, bool) {
	if e, hit := ts.sdProbeMemo(addr); hit {
		return e.destructed, e.res, e.ok
	}
	destructed, res, ok := ts.blockState.ReadSelfDestruct(addr, ts.txIndex)
	// An address with no cells costs no lock to probe; memoizing it only grows the map.
	if !ok && ts.blockState.load(addr) == nil {
		return destructed, res, ok
	}
	if ts.sdProbe == nil {
		ts.sdProbe = make(map[accounts.Address]sdProbeEntry, 8)
	}
	ts.sdProbe[addr] = sdProbeEntry{epoch: ts.sdProbeEpoch, res: res, destructed: destructed, ok: ok}
	return destructed, res, ok
}

// eip8246PreservedAccount reconstructs the live account a prior tx left behind
// when EIP-8246 removed the SELFDESTRUCT burn: the balance survives, code and
// nonce are cleared at destruction, and any later per-field map writes overlay
// the reconstruction so account-level reads agree with the field-level ones.
// Returns nil when the result is EIP-161 empty: the balance was moved out and
// no later tx re-established a nonce or code, so the account is gone.
func (ts *TransactionState) eip8246PreservedAccount(addr accounts.Address) (*accounts.Account, error) {
	bal, _, _, err := readBalance(ts, addr)
	if err != nil {
		return nil, err
	}
	nonce, _, _, err := readNonce(ts, addr)
	if err != nil {
		return nil, err
	}
	codeHash, _, _, err := readCodeHash(ts, addr, false)
	if err != nil {
		return nil, err
	}
	acc := accounts.NewAccount()
	acc.Balance = bal
	acc.Nonce = nonce
	if codeHash != accounts.NilCodeHash && !codeHash.IsZero() {
		acc.CodeHash = codeHash
	}
	if acc.Empty() {
		return nil, nil
	}
	return &acc, nil
}

// readAbsentFromMap reports whether this tx already read addr as absent from the
// version map (a destruct with no revival). That verdict is final for the tx: the
// committed record must not revive it, and validation catches a later re-creation.
func (ts *TransactionState) readAbsentFromMap(addr accounts.Address) bool {
	tr, ok := ts.reads.GetAccountValues(addr)
	return ok && tr.Source == MapRead && (tr.Val == nil || tr.Val.Account() == nil)
}

// readAbsentFromCommitted reports whether this tx already read addr as absent from the committed state.
func (ts *TransactionState) readAbsentFromCommitted(addr accounts.Address) bool {
	tr, ok := ts.reads.GetAccountValues(addr)
	return ok && tr.Source == StorageRead && (tr.Val == nil || tr.Val.Account() == nil)
}

// readAbsent is like readAbsentFromMap, but also counts an absence read from the committed state:
// the base reader can serve a lower tx's creation later in the attempt.
func (ts *TransactionState) readAbsent(addr accounts.Address) bool {
	tr, ok := ts.reads.GetAccountValues(addr)
	return ok && (tr.Val == nil || tr.Val.Account() == nil)
}

// absenceIsFinal is readAbsentFromMap, except for an absence recorded at a destruct that
// kept a balance: this tx read the kept account there, and validation rejects it if a
// re-creation stays.
func (ts *TransactionState) absenceIsFinal(addr accounts.Address) bool {
	if !ts.readAbsentFromMap(addr) {
		return false
	}
	tr, _ := ts.reads.GetAccountValues(addr)
	return !ts.blockState.destructKeptBalance(addr, tr.Version.TxIndex)
}

// accountBase resolves account existence via the ValuesPath read (and
// storage fallback), applying the self-destruct/revival gate, but does NOT
// overlay the per-field versionMap cells. It returns nil when the account is
// absent or was destroyed with no revival. The ValuesPath read it performs
// records the nil-read that OCC uses to detect create/absent conflicts.
func (ts *TransactionState) accountBase(addr accounts.Address, readStorage bool) (*accounts.Account, ReadSource, Version, error) {
	readAccount, source, version, err := readAccount(ts, addr)
	if err != nil {
		return nil, UnknownSource, UnknownVersion, err
	}

	// A prior tx's balance-preserving SELFDESTRUCT (EIP-8246) keeps the account
	// alive (balance kept, code/nonce cleared); ValuesPath reads zero under SD, so
	// reconstruct the surviving account from the version map here, covering both
	// committed and in-block-created accounts — unless a later tx re-created it.
	// Branch-agnostic: a burn stamps the balance ValueDeleted, so the
	// reconstruction yields nil and this falls through.
	// A repeat read keeps a recorded committed absence: validation rejects it if a
	// destruct or re-creation was flushed since.
	repeatedCommittedAbsence := readAccount == nil && source == StorageRead && ts.readAbsentFromCommitted(addr)
	var recreation *ReadResult
	if readAccount == nil && !repeatedCommittedAbsence {
		if ts.blockState.absentAccountHook != nil {
			ts.blockState.absentAccountHook()
		}
		// Prefer the destruct that the read above saw, so that an in-flight re-creation
		// does not hide it; without one, probe the version map, as a destruct may have
		// been flushed since.
		memo, _ := ts.sdProbeMemo(addr)
		destructed, sdRes, ok := memo.destructed, memo.res, memo.ok
		if !ok || !sdRes.resolved() || !destructed {
			destructed, sdRes, ok = ts.blockState.ReadSelfDestruct(addr, ts.txIndex)
		}
		if ok && sdRes.resolved() && destructed {
			destructTxIndex := sdRes.DepIdx()
			// Only a genuine re-creation (a later CreateAccount writing ValuesPath)
			// skips reconstruction. Later Balance/Nonce/CodeHash writes are updates
			// to the still-preserved account, not a revival.
			revived := false
			if hi, ok := ts.blockState.LatestTxIndex(addr, ValuesPath, accounts.NilKey, ts.txIndex-1); ok && hi > destructTxIndex {
				// The re-creation may have been flushed after the read above. If the
				// re-read finds no account either and this tx has no final absence of it,
				// the re-creation was withdrawn, or this tx read the account before the
				// re-creation, which validation rejects. The reconstruction applies.
				readAccount, source, version, err = readAccountInternal(ts, addr)
				if err != nil {
					return nil, UnknownSource, UnknownVersion, err
				}
				revived = readAccount != nil || ts.absenceIsFinal(addr)
			}
			if !revived {
				preserved, err := ts.eip8246PreservedAccount(addr)
				if err != nil {
					return nil, StorageRead, UnknownVersion, err
				}
				if preserved != nil {
					return preserved, MapRead, Version{TxIndex: destructTxIndex}, nil
				}
				// A destruct this attempt has read stays in force even if its cell becomes an
				// estimate again, so the committed record must not revive the account, here or
				// in a later load of it. Only a re-creation by the destroying tx itself is left to
				// the committed reader.
				_, res, _ := ts.blockState.ReadAccountValues(addr, destructTxIndex+1)
				if res.DepIdx() != destructTxIndex || res.accSource() == AccountFromBAL {
					destructVersion := sdRes.Version()
					if _, ok := ts.reads.GetAccountValues(addr); !ok {
						ts.reads.SetAccountValues(addr, VersionedRead[AccountView]{ReadHeader: ReadHeader{Source: MapRead, Version: destructVersion}})
					}
					return nil, MapRead, destructVersion, nil
				}
				recreation = &res
			}
		}
	}

	if readAccount == nil {
		if ts.readAbsentFromMap(addr) {
			return nil, StorageRead, UnknownVersion, nil
		}
		if readStorage {
			readAccount, err = ts.committedAccount(addr)
			source = StorageRead
		}

		if readAccount == nil && err == nil && repeatedCommittedAbsence {
			return nil, ReadSetRead, UnknownVersion, nil
		}
		if readAccount == nil || err != nil {
			return nil, StorageRead, UnknownVersion, err
		}

		// The base reader bypasses the versionMap, so a prior in-block SD'd
		// address still returns its pre-SD record. Without this gate the
		// stale nonce/codeHash flows through the per-field refresh (which
		// only overwrites fields a versionMap cell exists for), so Empty()
		// returns false and the EVM misses CallNewAccountGas.
		state, destructDep := ts.blockState.AccountLifecycleWithDestructDep(addr, ts.txIndex)
		if state == LifecycleAbsent {
			return nil, StorageRead, UnknownVersion, nil
		}
		// An in-flight destruct below is not net-absent yet, but the committed record predates it.
		if destructDep != UnknownDep {
			ts.recordDep(destructDep)
		}
		// Only the re-creation keeps the account present, so the read must fail validation once it is gone.
		if recreation != nil {
			if recreation.Status() == MVReadResultDependency {
				ts.recordDep(recreation.DepIdx())
			}
			if _, ok := ts.reads.GetAccountValues(addr); !ok {
				acc := *readAccount
				ts.reads.SetAccountValues(addr, VersionedRead[AccountView]{ReadHeader: ReadHeader{Source: MapRead, Version: recreation.Version()}, Val: NewAccountView(&acc)})
			}
		}
	}

	return readAccount, source, version, nil
}

// committedAccount reads the committed (pre-block) account once per tx.
func (ts *TransactionState) committedAccount(addr accounts.Address) (*accounts.Account, error) {
	if cached, ok := ts.committedBase[addr]; ok {
		return cached, nil
	}
	if dbg.TraceDomainIO || (dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value()))) {
		ts.stateReader.SetTrace(true, fmt.Sprintf("%d (%d.%d)", ts.blockNum, ts.txIndex, ts.version))
	}
	var readStart time.Time
	if dbg.KVReadLevelledMetrics {
		readStart = time.Now()
	}
	acc, err := ts.stateReader.ReadAccountData(addr)
	if dbg.KVReadLevelledMetrics {
		ts.accountReadDuration += time.Since(readStart)
		ts.accountReadCount++
	}
	ts.stateReader.SetTrace(false, "")
	if err != nil {
		// Route a committed-base read failure (e.g. a corrupt account record) operationally
		// like the origin* readers, so the executor surfaces it instead of letting the
		// EVM swallow it as a gas failure and condemn the block as invalid.
		ts.RecordStateReadError(err)
		return nil, err
	}
	if ts.committedBase == nil {
		ts.committedBase = make(map[accounts.Address]*accounts.Account)
	}
	ts.committedBase[addr] = acc
	return acc, nil
}

// SubBalance subtracts amount from the account associated with addr.
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) SubBalance(addr accounts.Address, amount uint256.Int, reason tracing.BalanceChangeReason) error {
	if amount.IsZero() {
		if addr == params.SystemAddress {
			// Gnosis/AuRa keeps an empty system account even after Spurious Dragon.
			return ts.TouchAccount(addr)
		}
		return nil
	}

	prev, wasCommited, err := ts.getBalance(addr)
	if err != nil {
		return err
	}

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		defer func() {
			bal, _ := ts.GetBalance(addr)
			prev := prev     // avoid capture allocation unless we're tracing
			amount := amount // avoid capture allocation unless we're tracing
			fmt.Printf("%d (%d.%d) SubBalance %x, %s-%s=%s\n", ts.blockNum, ts.txIndex, ts.version, addr, prev.String(), amount.String(), bal.String())
		}()
	}

	update := u256.Sub(prev, amount)

	return ts.writeBalance(addr, &prev, update, wasCommited, reason)
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) SetBalance(addr accounts.Address, amount uint256.Int, reason tracing.BalanceChangeReason) error {
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		amount := amount
		fmt.Printf("%d (%d.%d) SetBalance %x, %s\n", ts.blockNum, ts.txIndex, ts.version, addr, amount.String())
	}
	return ts.writeBalance(addr, nil, amount, !ts.hasWrite(addr, BalancePath, accounts.NilKey), reason)
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) SetNonce(addr accounts.Address, nonce uint64, reason tracing.NonceChangeReason) error {
	if err := ts.materializeRelativeRecord(addr); err != nil {
		return err
	}
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) SetNonce %x, %d\n", ts.blockNum, ts.txIndex, ts.version, addr, nonce)
	}

	wasCommited := !ts.hasWrite(addr, NoncePath, accounts.NilKey)
	return ts.writeNonce(addr, nonce, wasCommited, reason)
}

// writeNonce records a nonce write on the parallel (versionMap) path without
// materializing a stateObject. A nonce SET does not depend on the prior value,
// so prev is read WITHOUT recording an OCC read. An absent account (base == nil)
// is created via create with no stateObject; a live account with an in-block
// lifecycle event keeps its record and code.
func (ts *TransactionState) writeNonce(addr accounts.Address, nonce uint64, wasCommited bool, reason tracing.NonceChangeReason) error {
	base, _, _, err := ts.accountBase(addr, true)
	if err != nil {
		return err
	}
	// The journal prev is the fresh account's zero on a create, else the live account's
	// nonce, finally overridden by this tx's own nonce cell, which is authoritative when
	// it leads the base record.
	prev := uint64(0)
	if base == nil {
		ts.create(addr, false)
	} else {
		prev = base.Nonce
	}
	if vw, ok := ts.writes.GetNonce(addr); ok {
		prev = vw.Val
	}
	ts.journal.nonceChange(addr, prev, wasCommited)
	if ts.tracingHooks != nil {
		if ts.tracingHooks.OnNonceChangeV2 != nil {
			ts.tracingHooks.OnNonceChangeV2(addr, prev, nonce, reason)
		} else if ts.tracingHooks.OnNonceChange != nil {
			ts.tracingHooks.OnNonceChange(addr, prev, nonce)
		}
	}
	ts.recordWriteNonce(addr, nonce)
	return nil
}

func printCode(c []byte) (int, string) {
	lenc := len(c)

	if lenc == 0 {
		return 0, ""
	}

	if lenc > 41 {
		return lenc, fmt.Sprintf("%x...", c[0:40])
	}

	return lenc, fmt.Sprintf("%x...", c)
}

// SetCode keeps code, also after a revert or Reset: the caller must not modify it afterwards.
//
// DESCRIBED: docs/programmers_guide/guide.md#code-hash
// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) SetCode(addr accounts.Address, code []byte, reason tracing.CodeChangeReason) error {
	if err := ts.materializeRelativeRecord(addr); err != nil {
		return err
	}
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		lenc, cs := printCode(code)
		fmt.Printf("%d (%d.%d) SetCode %x, %d: %s\n", ts.blockNum, ts.txIndex, ts.version, addr, lenc, cs)
	}

	// Factories deploy the same bytes many times: reuse the last hash instead of re-hashing.
	canonical := ts.lastCode
	if len(code) == 0 || !bytes.Equal(code, canonical.Bytes) {
		canonical = accounts.NewCode(code)
		ts.lastCode = canonical
	}
	// A live account this tx created: no own self-destruct, and createObject wrote its ValuesPath.
	if !ts.warmReadable(addr) && ts.hasWrite(addr, ValuesPath, accounts.NilKey) && !ts.accountLifecycle(addr) {
		return ts.setCreatedCode(addr, canonical, reason)
	}
	return ts.writeCode(addr, canonical, reason)
}

// PendingDelegation returns NilAddress until the authority records a delegate in this top-level frame.
func (ts *TransactionState) PendingDelegation(authority accounts.Address) accounts.Address {
	return ts.journal.pendingDelegations[authority]
}

// SetPendingDelegation records the last delegate chosen by this authority.
// The change remains invisible to account reads until the top-level frame succeeds.
func (ts *TransactionState) SetPendingDelegation(authority, delegate accounts.Address) {
	j := ts.journal
	if j.pendingDelegations == nil {
		j.pendingDelegations = make(map[accounts.Address]accounts.Address)
	}
	if prev := j.pendingDelegations[authority]; prev != delegate {
		j.pendingDelegationChange(authority, prev)
		j.pendingDelegations[authority] = delegate
	}
}

// CommitPendingDelegations makes the new delegates visible to later frames.
// An enclosing atomic batch can still roll back these changes.
func (ts *TransactionState) CommitPendingDelegations() error {
	j := ts.journal
	if len(j.pendingDelegations) == 0 {
		return nil
	}
	authorities := make([]accounts.Address, 0, len(j.pendingDelegations))
	authorities = slices.AppendSeq(authorities, maps.Keys(j.pendingDelegations))
	// Write in address order so tracing is deterministic.
	slices.SortFunc(authorities, accounts.Address.Cmp)
	for _, authority := range authorities {
		delegate := j.pendingDelegations[authority]
		if err := ts.SetCode(authority, types.AddressToECDSADisabledDelegation(delegate), tracing.CodeChangeSelfDelegation); err != nil {
			return err
		}
		j.pendingDelegationChange(authority, delegate)
		delete(j.pendingDelegations, authority)
	}
	return nil
}

// writeCodeCells records code as this tx's Code, CodeHash and CodeSize writes, or
// drops those writes when the code is unchanged.
func (ts *TransactionState) writeCodeCells(addr accounts.Address, code accounts.Code, unchanged bool) {
	if unchanged {
		ts.writes.DelCode(addr)
		ts.writes.DelCodeHash(addr)
		ts.writes.DelCodeSize(addr)
		return
	}
	ts.recordWriteCode(addr, code)
	ts.recordWriteCodeHash(addr, code.Hash)
	ts.recordWriteCodeSize(addr, code.Len())
}

// journalCodeChange journals a code change and calls the tracing hooks.
func (ts *TransactionState) journalCodeChange(addr accounts.Address, prev, code accounts.Code, reason tracing.CodeChangeReason) {
	_, hadWrite := ts.writes.GetCode(addr)
	entry := ts.journal.codeChange(addr, prev, !hadWrite)
	if tracker, ok := ts.stateReader.(codeChangeTracker); ok {
		if undo := tracker.OnCodeChange(code); undo != nil {
			if entry.extra == nil {
				entry.extra = &journalExtra{prevCode: accounts.EmptyCode}
			}
			entry.extra.undoCodeChange = undo
		}
	}
	if ts.tracingHooks != nil && ts.tracingHooks.OnCodeChangeV2 != nil {
		ts.tracingHooks.OnCodeChangeV2(addr, prev.Hash, prev.Bytes, code.Hash, code.Bytes, reason)
	} else if ts.tracingHooks != nil && ts.tracingHooks.OnCodeChange != nil {
		ts.tracingHooks.OnCodeChange(addr, prev.Hash, prev.Bytes, code.Hash, code.Bytes)
	}
}

// setCreatedCode is SetCode for an account this tx created: its prior code is this
// tx's own cells, so the net-zero check against the tx-start code does not apply.
func (ts *TransactionState) setCreatedCode(addr accounts.Address, code accounts.Code, reason tracing.CodeChangeReason) error {
	cw, hadCode := ts.writes.GetCode(addr)
	hw, hadHash := ts.writes.GetCodeHash(addr)
	var prev accounts.Code
	switch {
	case hadCode:
		prev = cw.Val
	case hadHash && hw.Val == accounts.EmptyCodeHash:
		prev = accounts.Code{Hash: accounts.EmptyCodeHash}
	default:
		// An unchanged SetCode drops the code hash write createObject made.
		baseCodeHash, err := ts.GetCodeHash(addr)
		if err != nil {
			return err
		}
		if prev, err = ts.codeSeed(addr, baseCodeHash); err != nil {
			return err
		}
	}
	if prev.Hash == code.Hash && bytes.Equal(prev.Bytes, code.Bytes) {
		return nil
	}
	ts.journalCodeChange(addr, prev, code, reason)
	ts.writeCodeCells(addr, code, code.Hash == prev.Hash)
	return nil
}

// getOrCreate ensures addr has a record — creating one when the version map has
// none — and reports whether this tx created it (its own ValuesPath write, from the
// create here or an earlier op in this tx).
func (ts *TransactionState) getOrCreate(addr accounts.Address) (created bool, err error) {
	base, _, _, err := ts.accountBase(addr, false)
	if err != nil {
		return false, err
	}
	if base == nil {
		ts.create(addr, false)
	}
	_, created = ts.writes.GetAccountValues(addr)
	return created, nil
}

// writeCode is SetCode for an account not caught by setCreatedCode (an existing,
// warm or lifecycle account). An absent account is created first, which makes the
// pre-write code empty and disables the net-zero check.
func (ts *TransactionState) writeCode(addr accounts.Address, code accounts.Code, reason tracing.CodeChangeReason) error {
	// createdThisTx is the own ValuesPath write (from the create here or an earlier
	// op in this tx, e.g. create→SELFDESTRUCT), not base == nil: the create's own
	// ValuesPath write already makes base non-nil.
	createdThisTx, err := ts.getOrCreate(addr)
	if err != nil {
		return err
	}
	// baseCodeHash ("what this SetCode saw") is the current cell, including this
	// tx's own earlier code writes. origHash (the cumulative net-zero baseline) is
	// the versionMap floor at txIndex — the tx-start value.
	baseCodeHash, err := ts.GetCodeHash(addr)
	if err != nil {
		return err
	}
	origHash, err := ts.GetCommittedCodeHash(addr)
	if err != nil {
		return err
	}
	seed, err := ts.codeSeed(addr, baseCodeHash)
	if err != nil {
		return err
	}
	// bytes.Equal guards the codeHash-without-code case: a matching hash against
	// empty prev bytes must still heal the CodeDomain, not skip.
	if seed.Hash == code.Hash && bytes.Equal(seed.Bytes, code.Bytes) {
		return nil
	}
	// Pass seed.Hash (the actual previous code's hash), not baseCodeHash (the
	// CodeHashPath cell, which can lag this tx's own Code write), so a revert restores
	// exactly what the materialized path restored.
	ts.journalCodeChange(addr, seed, code, reason)
	// Skip when the new code matches either the value seen by this SetCode call
	// (revert to in-tx base) or the pre-tx original (cumulative net-zero, e.g. an
	// EIP-7702 delegate-then-reset in the same tx). The net-zero case is disabled
	// for an account this tx created — its origHash is a pre-creation snapshot, not a
	// value the tx reverts to.
	matchesOriginal := !createdThisTx && code.Hash == origHash
	unchanged := code.Hash == baseCodeHash || matchesOriginal
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		if unchanged {
			fmt.Printf("%d (%d.%d) SetCode SKIP (matches base) %x codeHash=%x baseHash=%x originalHash=%x codeLen=%d\n",
				ts.blockNum, ts.txIndex, ts.version, addr, code.Hash, baseCodeHash, origHash, len(code.Bytes))
		} else {
			fmt.Printf("%d (%d.%d) SetCode WRITE %x codeHash=%x baseHash=%x codeLen=%d\n",
				ts.blockNum, ts.txIndex, ts.version, addr, code.Hash, baseCodeHash, len(code.Bytes))
		}
	}
	ts.writeCodeCells(addr, code, unchanged)
	return nil
}

var tracedKeys map[accounts.StorageKey]struct{}

func traceKey(key accounts.StorageKey) bool {
	if tracedKeys == nil {
		tracedKeys = map[accounts.StorageKey]struct{}{}
		for _, key := range dbg.TraceStateKeys {
			key, _ = strings.CutPrefix(strings.ToLower(key), "Ox")
			tracedKeys[accounts.InternKey(common.HexToHash(key))] = struct{}{}
		}
	}
	_, ok := tracedKeys[key]
	return len(tracedKeys) == 0 || ok
}

func (ts *TransactionState) Trace() bool {
	return ts.trace || dbg.Trace
}

func (ts *TransactionState) BlockNumber() uint64 {
	return ts.blockNum
}

func (ts *TransactionState) TxIndex() int {
	return ts.txIndex
}

func (ts *TransactionState) Incarnation() int {
	return int(ts.version)
}

// DESCRIBED: docs/programmers_guide/guide.md#address---identifier-of-an-account
func (ts *TransactionState) SetState(addr accounts.Address, key accounts.StorageKey, value uint256.Int) error {
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) SetState %x, %x=%s\n", ts.blockNum, ts.txIndex, ts.version, addr, key, value.Hex())
	}
	prev, source, _, commited, err := readStateForSet(ts, addr, key)
	if err != nil {
		return err
	}
	// A value resolved from a cached read or the version map has no versioned
	// write for this key this tx, so this is the first write and commited must be
	// true for storageChange.revert to delete (not update) the cell.
	if source != WriteSetRead && source != UnknownSource && source != StorageRead {
		commited = true
	}
	if source != UnknownSource && prev == value {
		return nil
	}
	if ts.tracingHooks != nil && ts.tracingHooks.OnStorageChange != nil {
		ts.tracingHooks.OnStorageChange(addr, key, prev, value)
	}
	// A revert needs only the slot's value at the latest snapshot, so one entry per slot per snapshot is enough.
	if vw := ts.recordWriteStorage(addr, key, value, prev); vw.journaled == ts.journal.slotEpoch {
		ts.journal.epoch++ // an unjournalled change still moves the frame slot cache stamp
	} else {
		ts.journal.storageChange(addr, key, prev, commited)
		vw.journaled = ts.journal.slotEpoch
	}
	return nil
}

type Storage map[accounts.StorageKey]uint256.Int

// SetStorage replaces the entire storage for the specified account with given
// storage. This function should only be used for debugging.
func (ts *TransactionState) SetStorage(addr accounts.Address, storage Storage) error {
	if _, err := ts.getOrCreate(addr); err != nil {
		return err
	}
	code, err := ts.getCode(addr)
	if err != nil {
		return err
	}
	if code.Len() > 0 {
		ts.writeCodeCells(addr, code, false)
	}
	// The own-createContract cell gives the account fresh storage and code: a slot or
	// code without a newer cell reads empty, so the code is written again above. This is
	// the folded-lifecycle form of the incarnation-cell wipe.
	ts.recordWriteCreateContract(addr, true)
	// The createContract cell does not hide a slot cell of an earlier transaction.
	for _, key := range ts.blockState.StorageKeys(addr) {
		prev, _, _ := ts.blockState.ReadStorage(addr, key, ts.txIndex)
		ts.recordWriteStorage(addr, key, uint256.Int{}, prev)
	}
	for key, value := range storage {
		prev, _, _ := ts.blockState.ReadStorage(addr, key, ts.txIndex)
		ts.recordWriteStorage(addr, key, value, prev)
	}
	return nil
}

func (ts *TransactionState) GetIncarnation(addr accounts.Address) (uint64, error) {
	incarnation, _, _, err := readIncarnation(ts, addr)

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) GetIncarnation %x: %d\n", ts.blockNum, ts.txIndex, ts.version, addr, incarnation)
	}

	return incarnation, err
}

// StorageWrites returns a copy of the storage writes this tx recorded for addr.
func (ts *TransactionState) StorageWrites(addr accounts.Address) Storage {
	slots := ts.writes.storage[addr]
	storage := make(Storage, len(slots))
	for key, vw := range slots {
		storage[key] = vw.Val
	}
	return storage
}

// Selfdestruct marks the given account as suicided. When preserveBalance is
// false the account balance is burned (pre-EIP-6780/6780 behaviour); when true
// the balance is left untouched (EIP-8246) and only cleared at finalization if
// the account ends up empty.
func (ts *TransactionState) Selfdestruct(addr accounts.Address, preserveBalance bool) (bool, error) {
	if err := ts.materializeRelativeRecord(addr); err != nil {
		return false, err
	}
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		fmt.Printf("%d (%d.%d) SelfDestruct %x\n", ts.blockNum, ts.txIndex, ts.version, addr)
	}
	return ts.selfdestruct(addr, preserveBalance)
}

// selfdestruct records a self-destruct as versioned writes.
func (ts *TransactionState) selfdestruct(addr accounts.Address, preserveBalance bool) (bool, error) {
	sdW, hadSD := ts.writes.GetSelfDestruct(addr)
	balW, hadBalance := ts.writes.GetBalance(addr)
	// Destructed earlier in this tx and sent nothing since: every cell below already holds its value.
	if !preserveBalance && hadSD && sdW.Val && hadBalance && balW.Val.IsZero() {
		return true, nil
	}
	base, _, _, err := ts.accountBase(addr, true)
	if err != nil {
		return false, err
	}
	// base is nil for an absent account and for one destroyed in a prior tx and
	// not revived. A same-tx repeat SELFDESTRUCT still proceeds.
	if base == nil {
		return false, nil
	}

	prev := hadSD && sdW.Val
	prevBalance := base.Balance
	// Capture the pre-destruct versioned balance write, which the self-destruct
	// clears below, so a revert restores it rather than the cleared value.
	if hadBalance {
		prevBalance = balW.Val
	}
	ts.journal.selfdestructChange(addr, prev, prevBalance,
		!ts.hasWrite(addr, SelfDestructPath, accounts.NilKey),
		hadBalance, hadBalance && balW.Deletes())

	if !preserveBalance && ts.tracingHooks != nil && ts.tracingHooks.OnBalanceChange != nil && !prevBalance.IsZero() {
		ts.tracingHooks.OnBalanceChange(addr, prevBalance, zeroBalance, tracing.BalanceDecreaseSelfdestruct)
	}

	ts.recordWriteSelfDestruct(addr, true)
	// Stamp the balance with the branch-agnostic delete/preserve instruction. A
	// balance-preserving destruct (EIP-8246) keeps the account alive — even at zero
	// balance, so a later same-tx credit still lands on an existing account and
	// end-of-tx EIP-161 removes it only if it stays empty. Every other destruct
	// deletes the leaf (ValueDeleted → nil). Derived from preserveBalance, not the
	// value, so a burn that happens to leave a non-zero balance (e.g. a pre-Cancun
	// self-beneficiary) still reads deleted.
	if preserveBalance {
		ts.recordWriteBalance(addr, prevBalance)
	} else {
		ts.recordWriteBalanceDeleted(addr)
	}
	// Nonce and code hash are not written here: Snapshot (finalize) drops them for a
	// self-destructed account. Explicit cells here would also make a same-tx
	// re-creation abort on a phantom collision.
	return true, nil
}

var zeroBalance uint256.Int

// ContractCreatedInTx reports whether the current transaction created a contract at addr.
// Creating an account through a transfer or authorization does not set this marker.
// The marker survives SELFDESTRUCT and is cleared if the creation is rolled back.
func (ts *TransactionState) ContractCreatedInTx(addr accounts.Address) bool {
	created, _ := ts.ownCreateContract(addr)
	return created
}

// SetTransientState sets transient storage for a given account. It
// adds the change to the journal so that it can be rolled back
// to its previous value if there is a revert.
func (ts *TransactionState) SetTransientState(addr accounts.Address, key *TransientKey, value *uint256.Int) {
	ts.transientStorage.Set(ts.journal, ts.revisions.openJournalIndex(), addr, key, value)
}

// HasTransientSlots reports whether addr has any allocated transient slots.
// A cleared or reverted slot can remain allocated with a zero value.
func (ts *TransactionState) HasTransientSlots(addr accounts.Address) bool {
	return ts.transientStorage[addr] != nil
}

// GetTransientState gets transient storage for a given account.
func (ts *TransactionState) GetTransientState(addr accounts.Address, key *TransientKey) uint256.Int {
	return ts.transientStorage.Get(addr, key)
}

// ClearTransientStorage empties transient storage, as at the start of a transaction.
func (ts *TransactionState) ClearTransientStorage() {
	clear(ts.transientStorage)
}

// IsolateTransientStorage gives ts an empty transient storage and returns a function
// that puts the previous one back, so a read-only call cannot change it.
func (ts *TransactionState) IsolateTransientStorage() (restore func()) {
	prev := ts.transientStorage
	ts.transientStorage = newTransientStorage()
	return func() { ts.transientStorage = prev }
}

// create records the creation of addr into the version map and journal.
// hadPrevious means the account resolved to a live record (a cross-tx-destructed
// account resolves to nil), so the create is a reset whose fields the journal
// snapshots for revert rather than a fresh createObjectChange entry.
func (ts *TransactionState) create(addr accounts.Address, hadPrevious bool) {
	account := accounts.NewAccount() // Root=empty.RootHash, CodeHash=EmptyCodeHash: newObject's normalized output
	if !hadPrevious {
		ts.journal.createObjectChange(addr)
		ts.recordCreateCells(addr, &account)
		return
	}
	prevWrites := ts.writes.snapshotCreateFields(addr)
	ts.journal.resetObjectChange(addr, prevWrites)
	ts.recordWriteAccountValues(addr, &account)
	ts.recordWriteCodeHash(addr, account.CodeHash)
	ts.recordWriteNonce(addr, account.Nonce)
}

// recordCreateCells records the version-map cells a fresh account's creation
// emits, without journaling — the caller records the journal entry. Address and code
// hash are always written (the code-hash write invalidates any stale pre-create
// GetCodeHash read); the balance too, since a lower tx's removal of the account can be
// flushed after this tx ran and its deleted balance would then decide it. The nonce is
// not: readers skip a nonce cell at or below a destruct and the fresh address cell gives
// nonce 0, so the write is not needed, and a write that depended on such a cell would
// rest on a read the tx does not record.
func (ts *TransactionState) recordCreateCells(addr accounts.Address, account *accounts.Account) {
	ts.recordWriteAccountValues(addr, account)
	ts.recordWriteCodeHash(addr, account.CodeHash)
	ts.recordWriteBalance(addr, account.Balance)
}

// traceCreateAccount returns the deferred CreateAccount logger; the error and the
// balance closure are evaluated at defer time.
func (ts *TransactionState) traceCreateAccount(addr accounts.Address, contractCreation bool, errp *error, balance func() string) func() {
	return func() {
		var creatingContract string
		if contractCreation {
			creatingContract = " (contract)"
		}
		if *errp != nil {
			fmt.Printf("%d (%d.%d) Create Account%s: %x, err=%s\n", ts.blockNum, ts.txIndex, ts.version, creatingContract, addr, *errp)
			return
		}
		fmt.Printf("%d (%d.%d) Create Account%s: %x, balance=%s\n", ts.blockNum, ts.txIndex, ts.version, creatingContract, addr, balance())
	}
}

// createAccount resolves the prior account's lifecycle (existence,
// self-destruct, carried balance, prior incarnation) from the version map and
// base reader.
func (ts *TransactionState) createAccount(addr accounts.Address, contractCreation bool) (err error) {
	var hadPrevious, prevSelfdestructed bool
	var prevIncarnation, prevPrevIncarnation uint64
	var prevBalance uint256.Int

	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
		defer ts.traceCreateAccount(addr, contractCreation, &err, func() string { return prevBalance.String() })()
	}

	readAccount, _, _, err := ts.accountBase(addr, true)
	if err != nil {
		return err
	}
	if readAccount != nil {
		hadPrevious = true
		prevIncarnation = readAccount.Incarnation
		prevPrevIncarnation = readAccount.PrevIncarnation
		prevBalance = readAccount.Balance

		destructed, _, _, err := refreshSelfDestruct(ts, addr)
		if err != nil {
			return err
		}
		_, ownSD := ts.ownSelfDestruct(addr)
		// The versionMap may hold a prior tx's SelfDestructPath=true that
		// readCore short-circuits, so read the versionMap directly.
		if !destructed {
			if d, res, ok := ts.blockState.ReadSelfDestruct(addr, ts.txIndex); ok && res.resolved() && d {
				destructed = true
			}
		}
		// A later tx that left the account non-empty revived it after a prior
		// tx's self-destruct. Check the field cells, as the record lags them.
		if destructed && !ownSD {
			if destructed, err = ts.emptyFromFields(addr, readAccount); err != nil {
				return err
			}
		}
		prevSelfdestructed = destructed
	} else if sd, ok := ts.ownSelfDestruct(addr); ok && sd {
		// A within-tx create→self-destruct leaves no base record and no cell; treat
		// the destroyed account as the previous so the resurrect write is emitted.
		hadPrevious = true
		prevSelfdestructed = true
	}

	var prevInc uint64
	if prevSelfdestructed {
		prevInc = prevIncarnation
	}
	prevInc = max(prevInc, prevPrevIncarnation)
	// Incarnation rides an IN-BLOCK create's ValuesPath record cell (spec:R4a — a version/cell concern;
	// the committed base's incarnation is carried by prevIncarnation above, only when self-destructed).
	// Use the record-cell resolver, not ReadAccountValues' origin-value fallback, so the committed base
	// never leaks into the new incarnation.
	if val, res, ok := readFloorRecord(ts.blockState.VersionMap, addr, ts.txIndex); ok && res.resolved() && !val.IsNil() {
		prevInc = max(prevInc, val.incarnation)
	}
	balSource, balVersion := StorageRead, UnknownVersion
	var preTxBalance uint256.Int
	balWiped := false
	if bal, res, ok := ts.blockState.ReadBalance(addr, ts.txIndex); ok && res.resolved() {
		balSource = MapRead
		balVersion = Version{TxIndex: res.DepIdx(), Incarnation: res.Incarnation()}
		preTxBalance = bal
		// A burning destruct at or above the cell wipes the balance. As on the read
		// path, the zero depends on the destruct, not on the wiped cell.
		if destructed, sdRes, ok := ts.blockState.ReadSelfDestruct(addr, ts.txIndex); ok && sdRes.resolved() && destructed &&
			sdRes.DepIdx() >= res.DepIdx() && res.ValStatus() == ValueDeleted {
			preTxBalance.Clear()
			balWiped = true
			ts.reads.SetSelfDestruct(addr, VersionedRead[bool]{
				ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: sdRes.DepIdx(), Incarnation: sdRes.Incarnation()}},
				Val:        true,
			})
		}
	}
	// Carry the live balance over the create (the EVM preserves funds sent to a
	// not-yet-created address). Normally zero for a self-destructed previous, but a
	// same-tx credit may have revived the account before this create, so carry a
	// non-zero revived balance too.
	var carryBalance uint256.Int
	carryBalanceValid := hadPrevious && !prevSelfdestructed
	if hadPrevious {
		b, _, err := ts.getBalance(addr)
		if err != nil {
			return err
		}
		// Carry a credit above a pinned wipe without replacing the read that must invalidate.
		if b.IsZero() && !preTxBalance.IsZero() && !ts.hasWrite(addr, BalancePath, accounts.NilKey) {
			if prior, ok := ts.reads.GetBalance(addr); ok && prior.wiped && balVersion.TxIndex > prior.Version.TxIndex {
				b = preTxBalance
			}
		}
		if carryBalanceValid || !b.IsZero() {
			carryBalance = b
			carryBalanceValid = true
		}
	}

	ts.create(addr, hadPrevious)
	if prevSelfdestructed {
		// The reset-object journal entry marks addr dirty, but that mark is dropped
		// on revert; this un-journalled increment keeps a resurrected address in
		// journal.dirties across an intra-tx revert.
		ts.journal.dirty(addr)
	}

	var writeBalance uint256.Int
	if carryBalanceValid {
		writeBalance.Set(&carryBalance)
	} else if !hadPrevious && balSource == MapRead {
		// This tx already read the account destroyed, so there is no record, but a
		// prior tx's fee or transfer revived it: carry that recorded pre-tx balance.
		writeBalance.Set(&preTxBalance)
	}

	var incarnation uint64
	if contractCreation {
		// Record contract creation so FinalizedWrites does not remove a newly
		// deployed contract as empty.
		ts.recordWriteCreateContract(addr, true)
		incarnation = prevInc + 1
		if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(addr.Value())) {
			fmt.Printf("%d (%d.%d) New Incarnation %x: %d\n", ts.blockNum, ts.txIndex, ts.version, addr, incarnation)
		}
	}

	// The account record carries incarnation; create() wrote it with 0, so stamp
	// the real value.
	if vw, ok := ts.writes.GetAccountValues(addr); ok {
		vw.Val.incarnation = incarnation
	}

	// Synthetic reads let creation clashes between transactions be detected. The
	// balance read carries the pre-tx balance (zero without a cell: the account was
	// absent), since later reads, also after a revert, are served from it. An earlier
	// internal read is promoted to give the balance write a block-access-list baseline.
	ts.MarkAddressAccess(addr, true)
	if vr, seen := ts.reads.GetBalance(addr); !seen && !balWiped {
		ts.reads.SetBalance(addr, VersionedRead[uint256.Int]{ReadHeader{Source: balSource, Version: balVersion}, preTxBalance})
	} else if seen && vr.internal {
		vr.internal = false
		ts.reads.SetBalance(addr, vr)
	}
	ts.recordWriteBalance(addr, writeBalance)
	if !hadPrevious || prevSelfdestructed {
		ts.recordWriteSelfDestruct(addr, false)
	}
	return nil
}

// CreateAccount explicitly creates a state object. If a state object with the address
// already exists the balance is carried over to the new account.
//
// CreateAccount is called during the EVM CREATE operation. The situation might arise that
// a contract does the following:
//
//  1. sends funds to sha(account ++ (nonce + 1))
//  2. tx_create(sha(account ++ nonce)) (note that this gets the address of 1)
//
// Carrying over the balance ensures that Ether doesn't disappear.
func (ts *TransactionState) CreateAccount(addr accounts.Address, contractCreation bool) (err error) {
	return ts.createAccount(addr, contractCreation)
}

// Snapshot returns an identifier for the current revision of the state.
func (ts *TransactionState) PushSnapshot() int {
	return ts.revisions.snapshot(ts.journal, len(ts.logs.entries))
}

func (ts *TransactionState) PopSnapshot(snapshot int) {
	ts.revisions.returnSnapshot(snapshot)
}

// RevertToSnapshot reverts all state changes made since the given revision.
func (ts *TransactionState) RevertToSnapshot(revid int, err error) {
	var traced bool
	if dbg.TraceTransactionIO && (ts.trace || dbg.TracingAccounts()) {
		for addr := range ts.journal.dirties {
			if ts.trace || dbg.TraceAccount(addr.Value()) {
				traced = true
				if err == nil {
					fmt.Printf("%d (%d.%d) Reverting %x, revid: %d\n", ts.blockNum, ts.txIndex, ts.version, addr, revid)
				} else {
					fmt.Printf("%d (%d.%d) Reverting %x, revid: %d: %s\n", ts.blockNum, ts.txIndex, ts.version, addr, revid, err)
				}
			}
		}
	}

	snapshot := ts.revisions.revertToSnapshot(revid)
	// Replay the journal to undo changes and remove invalidated snapshots
	ts.journal.revert(ts, snapshot.journalIndex)
	ts.logs.truncate(snapshot.logCount)

	if traced {
		fmt.Printf("%d (%d.%d) Reverted: %d:%d\n", ts.blockNum, ts.txIndex, ts.version, revid, snapshot.journalIndex)
	}
}

// GetRefund returns the current value of the refund counter.
func (ts *TransactionState) GetRefund() uint64 {
	return ts.refund
}

// hasRelativeCredit reports whether writes hold a pending relative credit for addr — a positive
// credit that makes the balance strictly positive (so the account is not EIP-161 empty) even
// though the delta is not yet resolved to an absolute balance cell.
func hasRelativeCredit(writes *WriteSet, addr accounts.Address) bool {
	vw, ok := writes.GetAccountValues(addr)
	return ok && !vw.Val.IsNil() && vw.Val.balanceType == BalanceCredit && !vw.Val.balance.IsZero()
}

// EIP161EmptyRemoval reports whether an empty account at addr is removed under
// EIP-161 (SpuriousDragon). AuRa retains its SystemAddress even when empty, to
// match the reference implementation.
func EIP161EmptyRemoval(eip161Enabled, isAura bool, addr accounts.Address) bool {
	return eip161Enabled && (!isAura || addr != params.SystemAddress)
}

// BurnSelfDestructs makes every self-destruct of this state delete its account, also one
// that ran with balance-preserving (EIP-8246) rules. For genesis only, which finalizes
// without EIP-8246: a block keeps the balance that EIP-8246 preserves.
func (ts *TransactionState) BurnSelfDestructs() {
	for addr, sd := range ts.writes.SelfDestructs() {
		if b, ok := ts.writes.GetBalance(addr); sd.Val && ok && !b.Deletes() {
			ts.recordWriteBalanceDeleted(addr)
		}
	}
}

// FinalizedWrites applies EIP-6780 normalization and EIP-161 filtering, then
// returns a detached committable snapshot. The EIP-161 filtering reads pre-tx state,
// so it returns the TransactionState state read error, which ResetIO would clear.
func (ts *TransactionState) FinalizedWrites(chainRules *chain.Rules) (*WriteSet, error) {
	if ts.noOrigins {
		return nil, errors.New("FinalizedWrites: SetNoOrigins marked this run as never finalized, so it collected no origins")
	}
	// Publish this tx's cold-read committed origins to the versionMap before EIP-161
	// composition below reads it (encodeExistingEmptyRemovals reads the pre-tx account
	// fields). Every FinalizedWrites caller is covered here, so no read path needs
	// to remember to publish separately.
	ts.PublishOrigins()
	writes := ts.writes.Finalize()
	var replaced map[accounts.Address]struct{}
	if chainRules != nil && chainRules.IsAmsterdam {
		replaced = ts.publishCreateDestructAsBalances(writes)
	}
	// Snapshot the accounts the tx really self-destructed (a SELFDESTRUCT opcode)
	// before the removal encoders synthesize their own SelfDestruct cells, so the
	// contract-vs-EOA removal verdict reads the genuine signal, not a synthesized one.
	var realSelfDestruct map[accounts.Address]struct{}
	for a, w := range writes.SelfDestructs() {
		if w.Val {
			if realSelfDestruct == nil {
				realSelfDestruct = map[accounts.Address]struct{}{}
			}
			realSelfDestruct[a] = struct{}{}
		}
	}
	ts.withholdCreatedEmptyAccounts(chainRules, writes)
	ts.encodeExistingEmptyRemovals(chainRules, writes, realSelfDestruct, replaced)
	return writes, ts.StateReadError()
}

// publishCreateDestructAsBalances replaces the writes of a contract the tx created and destroyed
// with those of an account holding its kept balance: under EIP-8246 that balance is all the tx
// leaves, and withholdCreatedEmptyAccounts then treats an account at an absent address like any
// created account. At an address that existed, the creation stays, as it replaces the old storage,
// with the zero incarnation that the destruct leaves and the dead contract's zeroed slots, which
// readers of the state changes see; such an account that ends empty keeps the destruct, which
// removes it. It returns the replaced addresses.
func (ts *TransactionState) publishCreateDestructAsBalances(writes *WriteSet) map[accounts.Address]struct{} {
	var replaced map[accounts.Address]struct{}
	var createDestructed []accounts.Address
	for addr, vw := range writes.accountValues {
		if vw.Val.selfDestruct && vw.Val.createContract {
			createDestructed = append(createDestructed, addr)
		}
	}
	for _, addr := range createDestructed {
		balance, ok := writes.balance[addr]
		if !ok || balance.Deletes() {
			continue // a burning destruct leaves no balance-only account
		}
		existed := !ts.readAbsent(addr)
		if existed && balance.Val.IsZero() {
			continue
		}
		slots := writes.storage[addr]
		version := ts.Version()
		writes.deleteAddr(addr)
		created := accounts.NewAccount()
		createdVW := &VersionedWrite[accountValues]{WriteHeader: WriteHeader{Address: addr, Path: ValuesPath, Version: version}}
		createdVW.Val.setAccount(addr, &created)
		writes.SetAccountValues(addr, createdVW)
		writes.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: version}, Val: accounts.EmptyCodeHash})
		writes.SetBalance(addr, balance)
		if existed {
			cc := writes.accountValuesVW(addr, version)
			cc.Val.createContract = true
			if slots != nil {
				writes.storage[addr] = slots
			}
		}
		if replaced == nil {
			replaced = map[accounts.Address]struct{}{}
		}
		replaced[addr] = struct{}{}
	}
	return replaced
}

// createdSelfDestructEmpty decides emptiness without a state read for an account this tx created as a contract
// and really self-destructed: the create collision rule means it had nonce 0 and no code before the tx, so its
// balance write is the only field left to check.
func createdSelfDestructEmpty(writes *WriteSet, realSelfDestruct map[accounts.Address]struct{}, addr accounts.Address) (empty, known bool) {
	if _, sd := realSelfDestruct[addr]; !sd {
		return false, false
	}
	if cc, ok := writes.GetCreateContract(addr); !ok || !cc.Val {
		return false, false
	}
	bal, ok := writes.GetBalance(addr)
	if !ok {
		return false, false
	}
	return bal.Val.IsZero(), true
}

func (ts *TransactionState) encodeExistingEmptyRemovals(chainRules *chain.Rules, writes *WriteSet, realSelfDestruct, replaced map[accounts.Address]struct{}) {
	if chainRules == nil {
		return
	}
	for addr := range writes.addrs() {
		if !EIP161EmptyRemoval(chainRules.IsEIP161Enabled(), chainRules.IsAura, addr) {
			continue
		}
		if _, ok := replaced[addr]; ok {
			continue // withholdCreatedEmptyAccounts settled an absent one, and one that existed keeps a balance
		}
		if empty, known := createdSelfDestructEmpty(writes, realSelfDestruct, addr); known {
			if empty {
				writes.SetContractRemoval(addr, ts.Version())
			}
			continue
		}
		if hasRelativeCredit(writes, addr) {
			continue // a pending relative credit makes the balance strictly positive
		}
		if !ts.endsEmpty(addr, writes) {
			continue
		}
		// Clear the whole account footprint, not just the fields: a surviving ValuesPath
		// write alongside the SelfDestruct reads as a same-tx SD+CREATE2 recreate, so
		// AccountLifecycleAt would see the removed account as Revived. A real SELFDESTRUCT
		// was a contract: keep the CodeHash ValueDeleted "code removed" signal so the fee
		// calc burns its delayed fee instead of reviving it as an EOA. A touched-empty EOA
		// (e.g. a self-destruct beneficiary) carries no real self-destruct, so it is not one.
		if _, sd := realSelfDestruct[addr]; sd {
			writes.SetContractRemoval(addr, ts.Version())
		} else {
			writes.SetEmptyRemoval(addr, ts.Version())
		}
	}
}

func (ts *TransactionState) endsEmpty(addr accounts.Address, writes *WriteSet) bool {
	bal, hasBal := writes.GetBalance(addr)
	nonce, hasNonce := writes.GetNonce(addr)
	codeHash, hasCodeHash := writes.GetCodeHash(addr)
	if (hasBal && !bal.Val.IsZero()) || (hasNonce && nonce.Val != 0) || (hasCodeHash && !codeHash.Val.IsEmpty()) {
		return false
	}
	if !hasCodeHash {
		if h, _, _, err := readCodeHash(ts, addr, false); err != nil || !h.IsEmpty() {
			return false
		}
	}
	if !hasNonce {
		if n, _, _, err := readNonce(ts, addr); err != nil || n != 0 {
			return false
		}
	}
	if !hasBal {
		if b, _, _, err := readBalance(ts, addr); err != nil || !b.IsZero() {
			return false
		}
	}
	return true
}

// withholdCreatedEmptyAccounts drops the writes of accounts the tx observed as absent
// and left empty (EIP-161), or replaces them with the EIP-161 removal when the version
// map holds cells for the account. An account that existed
// before is kept even when it ends empty — clearing it needs an explicit delete,
// which encodeExistingEmptyRemovals emits.
func (ts *TransactionState) withholdCreatedEmptyAccounts(chainRules *chain.Rules, writes *WriteSet) {
	if chainRules == nil {
		return
	}
	for addr := range writes.accountValues {
		if !EIP161EmptyRemoval(chainRules.IsEIP161Enabled(), chainRules.IsAura, addr) {
			continue
		}
		read, _ := ts.reads.GetAccountValues(addr)
		if (read.Val != nil && !read.Val.IsNil()) || !writes.createdEmpty(addr) {
			continue
		}
		if hasRelativeCredit(writes, addr) {
			continue // a pending relative credit makes the balance strictly positive
		}
		// With no version-map cell the account is absent before and after the tx, so dropping the
		// writes is exact; a removal stamp would make every later toucher depend on this tx.
		if ts.blockState.load(addr) == nil {
			writes.deleteAddr(addr)
			continue
		}
		// Stamp the uniform removal rather than silently dropping the writes: the
		// during-tx exec cells already live in the version map, so a bare deleteAddr
		// here leaves the commitment reading the created-empty account as present. A
		// balance ValueDeleted at the finalize index removes the leaf, matching the
		// domain delete.
		writes.SetEmptyRemoval(addr, ts.Version())
	}
}

// FlushWritesToVersionMap publishes the supplied writes to this state's version map.
func (ts *TransactionState) FlushWritesToVersionMap(writes *WriteSet) {
	writes.assertNotArena("flush")
	ts.blockState.FlushWrites(writes, true)
}

// WriteFlushedTo hands the current tx's writes, already flushed to the versionMap, to
// stateWriter the way FinalizeTx hands a materialized tx's: each account as it reads
// before and after the tx, each storage slot with its value at tx start.
func (ts *TransactionState) WriteFlushedTo(writes *WriteSet, stateWriter StateWriter) error {
	for addr := range writes.addrs() {
		before := NewVersionedAccountView(addr, ts.txIndex, ts.blockState.VersionMap, ts.stateReader)
		original := before.Account()
		if err := before.Err(); err != nil {
			return err
		}
		if original == nil {
			original = &accounts.Account{}
		}
		after := NewVersionedAccountView(addr, ts.txIndex+1, ts.blockState.VersionMap, ts.stateReader)
		account := after.Account()
		if err := after.Err(); err != nil {
			return err
		}
		// A ValueDeleted balance write is the removal verdict (an EIP-161 touched-empty or a
		// burning self-destruct) encoded as data at finalization; compose() does not gate on
		// it, so force the account absent to take the delete / EIP-8246-preserve path below.
		if bal, ok := writes.GetBalance(addr); ok && bal.Deletes() {
			account = nil
		}
		if account == nil {
			if bal, ok := writes.GetBalance(addr); ok && !bal.Deletes() && !bal.Val.IsZero() {
				// An EIP-8246 SELFDESTRUCT leaves a balance-only account, as updateAccount does.
				preserved := accounts.NewAccount()
				preserved.Balance = bal.Val
				if err := stateWriter.CreateContract(addr); err != nil {
					return err
				}
				if err := stateWriter.UpdateAccountData(addr, original, &preserved); err != nil {
					return err
				}
				continue
			}
			if err := stateWriter.DeleteAccount(addr, original); err != nil {
				return err
			}
			continue
		}
		// See updateAccount: the account write of a recreate below the original incarnation clears
		// the old code and storage, so it must land before the new ones.
		downRev := original.Incarnation > account.Incarnation
		if downRev {
			if err := stateWriter.UpdateAccountData(addr, original, account); err != nil {
				return err
			}
		}
		if code, ok := writes.GetCode(addr); ok {
			if err := stateWriter.UpdateAccountCode(addr, account.Incarnation, account.CodeHash, code.Val.Bytes); err != nil {
				return err
			}
		}
		if created, ok := writes.GetCreateContract(addr); ok && created.Val {
			if err := stateWriter.CreateContract(addr); err != nil {
				return err
			}
		}
		for key, vw := range writes.storage[addr] {
			if err := stateWriter.WriteAccountStorage(addr, account.Incarnation, key, vw.orig, vw.Val); err != nil {
				return err
			}
		}
		if !downRev {
			if err := stateWriter.UpdateAccountData(addr, original, account); err != nil {
				return err
			}
		}
	}
	return nil
}

// WithTxContext binds a state to its transaction's (blockNum, txIndex) context and
// returns it, so a per-tx state is created already positioned. Chain it onto a
// constructor at the call site; it is the only way to set the context, which a state
// otherwise carries unchanged from construction.
func (ts *TransactionState) WithTxContext(blockNum uint64, txIndex int) *TransactionState {
	ts.blockNum, ts.txIndex = blockNum, txIndex
	// Bump the probe-cache generation so a state reused for another transaction
	// does not read the previous transaction's cached self-destruct probes.
	ts.sdProbeEpoch++
	return ts
}

// ResetLogs empties the block's aggregated logs and the per-tx logs and takes the
// numbering back to zero, keeping the state changes Reset would drop.
func (ts *TransactionState) ResetLogs() {
	ts.blockState.receipts.Reset()
	ts.logs.reset()
}

// EndTransaction is the versioned per-transaction boundary: it clears the
// journal and refund so a later transaction cannot revert this one's changes.
// The writes stay in the tx write-set; the caller takes them with FinalizedWrites.
func (ts *TransactionState) EndTransaction() {
	ts.blockState.receipts.CommitLogs(ts.logs.entries[ts.logs.folded:])
	ts.logs.folded = len(ts.logs.entries)
	ts.clearJournalAndRefund()
}

// ResetTxLogs clears the per-transaction log arena. A caller that reuses one state
// across a block's transactions calls it at each transaction's start, so the arena
// holds only the current transaction's logs; EndTransaction folds them into the block
// aggregate but no longer clears them, leaving them readable until the next transaction.
func (ts *TransactionState) ResetTxLogs() { ts.logs.reset() }

// StampReceipt numbers a per-transaction receipt's logs with their block-wide indices
// and records its FirstLogIndexWithinBlock, from the block's log count so far. Call
// after building the receipt and before EndTransaction folds the transaction's logs.
func (ts *TransactionState) StampReceipt(receipt *types.Receipt) {
	ts.blockState.receipts.StampReceipt(receipt)
}

func (ts *TransactionState) clearJournalAndRefund() {
	ts.journal.Reset()
	ts.revisions.reset()
	ts.refund = uint64(0)
}

// Prepare handles the preparatory steps for executing a state transition.
// This method must be invoked before state transition.
//
// Berlin fork:
// - Add sender to access list (EIP-2929)
// - Add destination to access list (EIP-2929)
// - Add precompiles to access list (EIP-2929)
// - Add the contents of the optional txn access list (EIP-2930)
//
// Shanghai fork:
// - Add coinbase to access list (EIP-3651)
//
// Cancun fork:
// - Reset transient storage (EIP-1153)
func (ts *TransactionState) Prepare(rules *chain.Rules, sender, coinbase accounts.Address, dst accounts.Address,
	precompiles []accounts.Address, list types.AccessList,
) {
	if dbg.TraceTransactionIO && (ts.trace || dbg.TraceAccount(sender.Value()) || !dst.IsNil() && dbg.TraceAccount(dst.Value())) {
		fmt.Printf("%d (%d.%d) ts.Prepare: sender: %x, coinbase: %x, dest: %x, %x, %v, %v\n", ts.blockNum, ts.txIndex, ts.version, sender, coinbase, dst, precompiles, list, rules)
	}
	ts.txOutputFree = true
	if rules.IsBerlin {
		// Clear out any leftover from previous executions
		ts.accessList.Reset()
		al := &ts.accessList

		al.AddAddress(sender)
		if !dst.IsNil() {
			al.AddAddress(dst)
			// If it's a create-tx, the destination will be added inside evm.create
		}
		for _, addr := range precompiles {
			al.AddAddress(addr)
		}
		for _, el := range list {
			address := accounts.InternAddress(el.Address)
			al.AddAddress(address)
			for _, key := range el.StorageKeys {
				al.AddSlot(address, accounts.InternKey(key))
			}
		}
		if rules.IsShanghai { // EIP-3651: warm coinbase
			al.AddAddress(coinbase)
		}
	}
	ts.ClearTransientStorage()
	ts.reads.access = nil
	ts.recordAccess = rules.IsAmsterdam || ts.balRequested()

	// EIP-7928 records the EIP-3651 coinbase access even without a priority fee.
	// The coinbase is the block's fee recipient, a real (non-revertable) access,
	// so the system address is kept in the BAL when it is itself the coinbase.
	if rules.IsShanghai {
		ts.MarkAddressAccess(coinbase, false)
	}
}

// AddAddressToAccessList adds the given address to the access list
func (ts *TransactionState) AddAddressToAccessList(addr accounts.Address) (addrMod bool) {
	addrMod = ts.accessList.AddAddress(addr)
	if addrMod {
		ts.journal.accessListAddAccountChange(addr)
	}
	return addrMod
}

// AddSlotToAccessList adds the given (address, slot)-tuple to the access list
func (ts *TransactionState) AddSlotToAccessList(addr accounts.Address, slot accounts.StorageKey) (addrMod, slotMod bool) {
	addrMod, slotMod = ts.accessList.AddSlot(addr, slot)
	if addrMod {
		// In practice, this should not happen, since there is no way to enter the
		// scope of 'address' without having the 'address' become already added
		// to the access list (via call-variant, create, etc).
		// Better safe than sorry, though
		ts.journal.accessListAddAccountChange(addr)
	}
	if slotMod {
		ts.journal.accessListAddSlotChange(addr, slot)
	}
	return addrMod, slotMod
}

// AddressInAccessList returns true if the given address is in the access list.
func (ts *TransactionState) AddressInAccessList(addr accounts.Address) bool {
	return ts.accessList.ContainsAddress(addr)
}

func (ts *TransactionState) SlotInAccessList(addr accounts.Address, slot accounts.StorageKey) (addressPresent bool, slotPresent bool) {
	return ts.accessList.Contains(addr, slot)
}

// SlotKnownWarm is a conservative fast check: true means the (addr, slot) pair
// is warm; false means unknown — callers must fall back to AddSlotToAccessList.
// It stays cheap enough to inline at every SLOAD/SSTORE gas-charge site.
func (ts *TransactionState) SlotKnownWarm(addr accounts.Address, slot accounts.StorageKey) bool {
	return ts.accessList.lastSlots != nil && ts.accessList.lastAddr == addr && slot == ts.accessList.lastWarmSlot
}

func (ts *TransactionState) MarkAddressAccess(addr accounts.Address, revertable bool) {
	if !ts.recordAccess {
		return
	}
	if ts.reads.access == nil {
		ts.reads.access = make(AccessSet)
	}
	if opts, ok := ts.reads.access[addr]; ok {
		if opts.revertable && !revertable {
			opts.revertable = false
			ts.reads.access[addr] = opts
		}
	} else {
		ts.reads.access[addr] = accessOptions{revertable: revertable}
	}
}

// StartAccessRecording enables versioned access tracking until ResetIO when the active fork
// builds a block access list (EIP-7928, Amsterdam); pre-BAL forks consume no access set, so
// buildsBAL is false and nothing is recorded. Block finalization re-enables it (Prepare only
// runs for user txs) so that an address touched but left absent — e.g. a zero-amount withdrawal
// recipient — still reaches the BAL as an access-only entry: its reads are validation-only and
// FinalizedWrites withholds its created-empty writes.
func (ts *TransactionState) StartAccessRecording(buildsBAL bool) {
	ts.recordAccess = buildsBAL || ts.balRequested()
}

// balRequested reports whether an attached tracer asked for the block access list. Such a
// tracer needs access-only addresses (e.g. an EIP-3651 warmed coinbase with a zero tip)
// recorded even before Amsterdam, where the consensus BAL would not be built.
func (ts *TransactionState) balRequested() bool {
	return ts.tracingHooks != nil && ts.tracingHooks.OnBlockAccessList != nil
}

// StopAccessRecording disables versioned access tracking and drops the recorded
// access set, used on the NoBAL path (eth_call) where no block access list is built.
func (ts *TransactionState) StopAccessRecording() {
	ts.recordAccess = false
	ts.reads.access = nil
}

// MarkReadsInternal marks all versioned reads for addr as internal.
// Internal reads are kept for parallel-execution conflict detection
// but excluded from the block access list (BAL).  This is used when
// a state read was performed for gas calculation but the operation
// was rejected (e.g. CALL with value inside STATICCALL).
func (ts *TransactionState) MarkReadsInternal(addr accounts.Address) {
	ts.reads.ScanAddr(addr, func(_ AccountPath, _ accounts.StorageKey, hdr *ReadHeader) {
		hdr.internal = true
	})
}

func (ts *TransactionState) AccessedAddr(addr accounts.Address) bool {
	_, ok := ts.reads.access[addr]
	return ok
}

// recordWriteX helpers record a versioned write at the specified path
// directly into the typed per-path map.  No generic dispatcher / runtime
// type switch — each helper is monomorphic by path.

// recordWrite* — typed write recorders for each AccountPath.  Pool fast
// path: a repeat write to the same (addr[,key]) reuses the existing
// *VersionedWrite[T] in place (no alloc, no map churn).  Only the first
// write per (addr[,key]) per tx hits getVW* + SetX.  WriteSet.ReleaseAndReset
// takes every VW back.

func (ts *TransactionState) recordWriteBalance(addr accounts.Address, val uint256.Int) {
	ts.MarkAddressAccess(addr, true)
	if addr == ripemd {
		ts.ripemdEmptiness = ripemdEmptinessUnknown
	}
	if vw, ok := ts.writes.GetBalance(addr); ok {
		vw.Version = ts.Version()
		vw.Val = val
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWBalance()
	vw.WriteHeader = WriteHeader{Address: addr, Path: BalancePath, Version: ts.Version()}
	vw.Val = val
	ts.writes.SetBalance(addr, vw)
	traceWrite(ts, vw)
}

// recordWriteBalanceDeleted records a balance write that deletes the account's
// leaf (ValueDeleted ⇒ nil on the projection, absent to the reader). Used by the
// self-destruct burn so the delete decision rides the write, not the balance value.
func (ts *TransactionState) recordWriteBalanceDeleted(addr accounts.Address) {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetBalance(addr); ok {
		vw.Version = ts.Version()
		vw.Val = uint256.Int{}
		vw.valStatus = ValueDeleted
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWBalance()
	vw.WriteHeader = WriteHeader{Address: addr, Path: BalancePath, Version: ts.Version(), valStatus: ValueDeleted}
	vw.Val = uint256.Int{}
	ts.writes.SetBalance(addr, vw)
	traceWrite(ts, vw)
}

// recordWriteBalanceDelta records a relative balance change — a signed delta, not an absolute
// value — on the account record (accountValues), where the reader resolves it against the
// original balance. It replaces the sidecar deferred-credit map: the record's balanceType says
// "this is a delta", account.Balance holds the magnitude, accumulated in place so repeated
// credits/debits to an unread account stay one entry. No balance is read; sufficiency for a debit
// is checked later, at the resolution point (a value read or apply), via the underflow signal.
// Invariant: on a relative (balanceType != BalanceAbsolute) record, only account.Balance is the
// delta — the other account fields are not a materialised record.
func (ts *TransactionState) recordWriteBalanceDelta(addr accounts.Address, amount uint256.Int, credit bool) {
	ts.MarkAddressAccess(addr, true)
	bt := BalanceCredit
	if !credit {
		bt = BalanceDebit
	}
	existing, existed := ts.writes.GetAccountValues(addr)
	var prevType BalanceType
	var prevBalance uint256.Int
	if existed && !existing.Val.IsNil() {
		prevType = existing.Val.balanceType
		prevBalance = existing.Val.balance
	}
	ts.journal.balanceDelta(addr, prevBalance, prevType, existed)
	vw := ts.writes.accountValuesVW(addr, ts.Version())
	if vw.Val.IsNil() {
		vw.Val.address = addr
	}
	if vw.Val.balanceType == BalanceAbsolute {
		vw.Val.balanceType, vw.Val.balance = bt, amount
	} else {
		vw.Val.balanceType, vw.Val.balance = combineBalanceDelta(vw.Val.balanceType, vw.Val.balance, bt, amount)
	}
	vw.Version = ts.Version()
	traceWrite(ts, vw)
}

// combineBalanceDelta nets a new signed delta (bt/amount) onto an existing relative balance
// write (cur/curVal), returning the net type and magnitude. Same sign adds magnitudes;
// opposite signs subtract the smaller from the larger and take the larger's sign.
func combineBalanceDelta(cur BalanceType, curVal uint256.Int, bt BalanceType, amount uint256.Int) (BalanceType, uint256.Int) {
	if cur == bt {
		curVal.Add(&curVal, &amount)
		return cur, curVal
	}
	if curVal.Cmp(&amount) >= 0 {
		curVal.Sub(&curVal, &amount)
		return cur, curVal
	}
	amount.Sub(&amount, &curVal)
	return bt, amount
}

func (ts *TransactionState) recordWriteNonce(addr accounts.Address, val uint64) {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetNonce(addr); ok {
		vw.Version = ts.Version()
		vw.Val = val
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWNonce()
	vw.WriteHeader = WriteHeader{Address: addr, Path: NoncePath, Version: ts.Version()}
	vw.Val = val
	ts.writes.SetNonce(addr, vw)
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteSelfDestruct(addr accounts.Address, val bool) {
	ts.MarkAddressAccess(addr, true)
	vw := ts.writes.accountValuesVW(addr, ts.Version())
	vw.Version = ts.Version()
	vw.Val.selfDestruct = val
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteCreateContract(addr accounts.Address, val bool) {
	ts.MarkAddressAccess(addr, true)
	vw := ts.writes.accountValuesVW(addr, ts.Version())
	vw.Version = ts.Version()
	vw.Val.createContract = val
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteCode(addr accounts.Address, val accounts.Code) {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetCode(addr); ok {
		vw.Version = ts.Version()
		vw.Val = val
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWCode()
	vw.WriteHeader = WriteHeader{Address: addr, Path: CodePath, Version: ts.Version()}
	vw.Val = val
	ts.writes.SetCode(addr, vw)
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteCodeHash(addr accounts.Address, val accounts.CodeHash) {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetCodeHash(addr); ok {
		vw.Version = ts.Version()
		vw.Val = val
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWCodeHash()
	vw.WriteHeader = WriteHeader{Address: addr, Path: CodeHashPath, Version: ts.Version()}
	vw.Val = val
	ts.writes.SetCodeHash(addr, vw)
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteCodeSize(addr accounts.Address, val int) {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetCodeSize(addr); ok {
		vw.Version = ts.Version()
		vw.Val = val
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWCodeSize()
	vw.WriteHeader = WriteHeader{Address: addr, Path: CodeSizePath, Version: ts.Version()}
	vw.Val = val
	ts.writes.SetCodeSize(addr, vw)
	traceWrite(ts, vw)
}

func (ts *TransactionState) recordWriteAccountValues(addr accounts.Address, account *accounts.Account) {
	ts.MarkAddressAccess(addr, true)
	// setAccount copies the account fields by value, so the caller's account may keep changing.
	if vw, ok := ts.writes.GetAccountValues(addr); ok {
		vw.Version = ts.Version()
		vw.Val.setAccount(addr, account)
		traceWrite(ts, vw)
		return
	}
	vw := ts.writes.newVWAccountValues()
	vw.WriteHeader = WriteHeader{Address: addr, Path: ValuesPath, Version: ts.Version()}
	vw.Val = accountValues{}
	vw.Val.setAccount(addr, account)
	ts.writes.SetAccountValues(addr, vw)
	traceWrite(ts, vw)
}

// storageValueStatus classifies a storage write relative to what the tx read (prev),
// which already reflects a same-tx destruct, so no re-derivation or lifecycle guard is
// needed. A zero slot is an absent leaf, so presence is prev != 0.
func storageValueStatus(prev, val uint256.Int) valueStatus {
	if prev.Eq(&val) {
		return ValueUnchanged
	}
	if prev.IsZero() {
		return ValueCreated
	}
	if val.IsZero() {
		return ValueDeleted
	}
	return ValueChanged
}

// recordWriteStorage records a storage write, stamping valStatus against the tx's
// committed origin for the key. prev is the value the tx read for this key; on the
// first write it is that committed origin and is captured, so a later re-write (an
// intra-tx oscillation) still classifies against the origin rather than the prior step.
// It returns the slot's write.
func (ts *TransactionState) recordWriteStorage(addr accounts.Address, key accounts.StorageKey, val uint256.Int, prev uint256.Int) *VersionedWrite[uint256.Int] {
	ts.MarkAddressAccess(addr, true)
	if vw, ok := ts.writes.GetStorage(addr, key); ok {
		vw.Version = ts.Version()
		vw.Val = val
		vw.valStatus = storageValueStatus(vw.orig, val)
		traceWrite(ts, vw)
		return vw
	}
	vw := ts.writes.newVWStorage()
	vw.WriteHeader = WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: ts.Version(), valStatus: storageValueStatus(prev, val)}
	vw.orig = prev
	vw.Val = val
	vw.journaled = 0
	ts.writes.SetStorage(addr, key, vw)
	traceWrite(ts, vw)
	return vw
}

func traceWrite[T any](ts *TransactionState, vw *VersionedWrite[T]) {
	if !dbg.TraceTransactionIO {
		return
	}
	hdr := vw.WriteHeader
	if !(ts.trace || (dbg.TraceAccount(hdr.Address.Value()) && (hdr.Key == accounts.NilKey || traceKey(hdr.Key)))) {
		return
	}
	fmt.Printf("%d (%d.%d) WRT %x %s: %v (%d.%d)\n", ts.blockNum, ts.txIndex, ts.version,
		hdr.Address, AccountKey{Path: hdr.Path, Key: hdr.Key}, vw.Val, hdr.Version.TxIndex, hdr.Version.Incarnation)
}

// accountLifecycle returns the self-destruct verdict for the current tx, layering
// the tx's own field-level SelfDestruct write over the versionMap floor. An own-tx
// write is authoritative (true after a same-tx SD, false after a same-tx recreate);
// with no own write, the floor's destroyed-and-not-revived verdict applies.
func (ts *TransactionState) accountLifecycle(addr accounts.Address) (destroyed bool) {
	if own, ok := ts.ownSelfDestruct(addr); ok {
		return own
	}
	return ts.blockState.IsNetAbsent(addr, ts.txIndex)
}

func (ts *TransactionState) ownSelfDestruct(addr accounts.Address) (bool, bool) {
	vw, ok := ts.writes.GetAccountValues(addr)
	if !ok {
		return false, false
	}
	if _, isDirty := ts.journal.dirties[addr]; !isDirty {
		return false, false
	}
	return vw.Val.selfDestruct, true
}

// ownCreateContract reports whether this tx's own writes created a
// contract at addr (the CreateContract cell). Guarded by journal.dirties so a
// stale entry from a reverted create is ignored.
func (ts *TransactionState) ownCreateContract(addr accounts.Address) (bool, bool) {
	if _, isDirty := ts.journal.dirties[addr]; !isDirty {
		return false, false
	}
	vw, ok := ts.writes.GetAccountValues(addr)
	if !ok {
		return false, false
	}
	return vw.Val.createContract, true
}

// writeHit probes the dirty per-tx write set for a write at
// (addr, path, key) and, when present, populates the corresponding
// per-typed pointer field on r.  Returns true when a write was found.
// The non-storage paths share a single non-nil typed field; the storage
// path uses r.vwStorage.
func (ts *TransactionState) writeHit(addr accounts.Address, path AccountPath, key accounts.StorageKey, r *readPathResult) bool {
	if _, isDirty := ts.journal.dirties[addr]; !isDirty {
		return false
	}
	switch path {
	case ValuesPath:
		// A bare lifecycle marker (account == nil, carrying only selfDestruct/createContract)
		// is not a ValuesPath record write: an account-field read must fall through to the
		// committed base (EIP-6780 keeps a same-tx-destructed contract readable), while the
		// self-destruct fact is observed via ownSelfDestruct / the version map. A relative
		// balance record likewise is not a real account record — its account holds a balance
		// delta, not field values — so field reads fall through to the committed base and the
		// delta is added only by the balance resolve.
		if vw, ok := ts.writes.GetAccountValues(addr); ok && !vw.Val.IsNil() && vw.Val.balanceType == BalanceAbsolute {
			r.vwAccountValues = vw
			return true
		}
	case BalancePath:
		if vw, ok := ts.writes.GetBalance(addr); ok {
			r.vwBalance = vw
			return true
		}
	case NoncePath:
		if vw, ok := ts.writes.GetNonce(addr); ok {
			r.vwNonce = vw
			return true
		}
	case SelfDestructPath:
		if vw, ok := ts.writes.GetSelfDestruct(addr); ok {
			r.vwSelfDestruct = vw
			return true
		}
	case CreateContractPath:
		if vw, ok := ts.writes.GetCreateContract(addr); ok {
			r.vwCreateContract = vw
			return true
		}
	case CodePath:
		if vw, ok := ts.writes.GetCode(addr); ok {
			r.vwCode = vw
			return true
		}
	case CodeHashPath:
		if vw, ok := ts.writes.GetCodeHash(addr); ok {
			r.vwCodeHash = vw
			return true
		}
	case CodeSizePath:
		if vw, ok := ts.writes.GetCodeSize(addr); ok {
			r.vwCodeSize = vw
			return true
		}
	case StoragePath:
		if vw, ok := ts.writes.GetStorage(addr, key); ok {
			r.vwStorage = vw
			return true
		}
	}
	return false
}

func (ts *TransactionState) HadInvalidRead() bool {
	return ts.dep >= 0
}

func (ts *TransactionState) DepTxIndex() int {
	return ts.dep
}

func (ts *TransactionState) StateReadError() error {
	return ts.stateReadErr
}

func (ts *TransactionState) RecordStateReadError(err error) {
	if err != nil && ts.stateReadErr == nil {
		ts.stateReadErr = err
	}
}

func (ts *TransactionState) SetVersion(inc Incarnation) {
	ts.version = inc
}

func (ts *TransactionState) Version() Version {
	return Version{
		BlockNum:    ts.blockNum,
		TxIndex:     ts.txIndex,
		Incarnation: ts.version,
	}
}

// Reads returns the in-flight per-path read set.  The returned
// value shares the underlying maps with the TransactionState; it is handed over at
// end of tx (RecordReads / TxIn), after which ResetIO rebinds
// the TransactionState field to a fresh set.
func (ts *TransactionState) Reads() *ReadSet {
	return ts.reads
}

// ensureReads makes ts.reads a ready-to-use read-set component: a cleared reuse of the
// one it still holds, or a fresh borrow from the pool once a prior run relinquished it.
// Only safe when the held set is not shared elsewhere (construction / pool reuse).
func (ts *TransactionState) ensureReads() {
	if ts.reads == nil {
		ts.reads = AcquireReadSet()
	} else {
		ts.reads.clearForReuse()
	}
}

// ResetIO/ResetReads rebind to a FRESH read-set rather than clearing in place: a phase's
// read-set may already have been shared out (MergeTxIOInto folds it into a BAL VersionedIO
// that keeps those maps), so clearing in place would wipe the handed-over set.
func (ts *TransactionState) ResetIO() {
	ts.relativeCreditsOn = false
	ts.reads = AcquireReadSet()
	ts.writes.recycle()
	ts.dep = UnknownDep
	ts.recordAccess = false
	ts.stateReadErr = nil
}

// ResetCallIO resets the IO for a reused call-path state, reusing the read-set's
// maps when it is small enough rather than acquiring a fresh one.
func (ts *TransactionState) ResetCallIO() {
	reads := ts.reads
	if reads != nil && reads.entries() <= maxPooledEntries {
		reads.clearForReuse()
	} else {
		reads = AcquireReadSet()
	}
	ts.writes.recycle()
	ts.dep = UnknownDep
	ts.recordAccess = false
	ts.stateReadErr = nil
	ts.reads = reads
}

// ResetReads clears tracked reads without affecting writes.
func (ts *TransactionState) ResetReads() {
	ts.reads = AcquireReadSet()
}

// Writes returns a frozen typed snapshot of this tx's recorded writes.
// The snapshot logic lives on the write-set itself (WriteSet.Snapshot); this is
// the TransactionState accessor for it.
func (ts *TransactionState) Writes() *WriteSet {
	return ts.writes.Snapshot()
}

// recordStorageOrigin / recordAddressOrigin collect a cold committed base cell into the
// tx-local origin set (at originIndex) instead of writing the shared versionMap mid-read.
func (ts *TransactionState) recordStorageOrigin(addr accounts.Address, key accounts.StorageKey, val uint256.Int) {
	if ts.noOrigins {
		return
	}
	k := originStorageKey{addr, key}
	ts.origins.slots = append(ts.origins.slots, originSlot{k, val})
	if ts.origins.index != nil {
		ts.origins.index[k] = struct{}{}
	}
}

// recordAddressOrigin seeds the committed base account into the shared origin layer at resolve time,
// write-once and lock-free (spec:R4c, cell_store_rules.md). Seeding here rather than deferring to flush
// means every observer — including a validator that has not executed this tx — resolves the same base
// existence and version, and the account is marshalled from the domain exactly once. The former tx-local
// deferral created a window where a base that existed but had not flushed read as absent to a validator.
func (ts *TransactionState) recordAddressOrigin(addr accounts.Address, acc *accounts.Account) {
	if ts.noOrigins {
		return
	}
	ts.blockState.StoreOriginAccount(addr, acc)
}

// PublishOrigins publishes this tx's collected committed-base origins into the versionMap's
// lock-free origin layer (write-once), so later reads resolve the pre-block base without taking
// an account's e.mu. The origin is immutable pre-block state, so it lives outside the OCC cells.
func (ts *TransactionState) PublishOrigins() {
	for _, o := range slices.Backward(ts.origins.slots) {
		ts.blockState.StoreOriginStorage(o.addr, o.key, o.val)
	}
	ts.origins.reset()
}

type originSlot struct {
	originStorageKey
	val uint256.Int
}

// originSet may hold one slot twice. Publishing is write-once, so PublishOrigins
// walks it newest first and the last record of a slot wins.
type originSet struct {
	slots []originSlot
	index map[originStorageKey]struct{} // slots' keys, built on the first hasSlot
}

func (o *originSet) hasSlot(addr accounts.Address, key accounts.StorageKey) bool {
	if o.index == nil {
		o.index = make(map[originStorageKey]struct{}, len(o.slots))
		for _, s := range o.slots {
			o.index[s.originStorageKey] = struct{}{}
		}
	}
	_, ok := o.index[originStorageKey{addr, key}]
	return ok
}

func (o *originSet) reset() {
	clear(o.slots)
	o.slots = o.slots[:0]
	o.index = nil
	if cap(o.slots) > maxPooledEntries {
		o.slots = nil
	}
}
