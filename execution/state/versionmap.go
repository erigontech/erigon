package state

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/holiman/uint256"
	"github.com/puzpuzpuz/xsync/v4"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// statusFlag is the cell's dependency status: how a reader treats it and whether
// it re-validates. Orthogonal to valueStatus.
type statusFlag uint8

const (
	FlagDone     statusFlag = 0
	FlagEstimate statusFlag = 1
	UnknownDep              = -3
)

// FlagValidated: a pre-seal write whose tx validated its read-set out-of-order. A
// reader continues on it (early break) like Done rather than pausing like an Estimate,
// but it stays revertible until the in-order seal promotes it to Done.
const FlagValidated statusFlag = 2

const flagDeleted statusFlag = 3

// flagSeeded asks noOpBind for the Done cell WriteChanges seeded, untouched since.
const flagSeeded statusFlag = 4

// valueStatus is the cell's value transition relative to what the writing tx read:
// the leaf effect a write has. Stamped at write time from (prev-presence, prev, value),
// never re-derived. Only the domain/commitment projection skips Unchanged; the BAL and
// read path see every cell regardless.
type valueStatus uint8

// ValueChanged is the zero value on purpose: an unstamped cell is treated as a real
// change and kept, so a path that forgets to stamp can never silently drop a write.
// Only ValueUnchanged is skipped by the domain/commitment projection.
const (
	ValueChanged   valueStatus = iota // updated existing value (and the fail-safe default)
	ValueUnchanged                    // value == prev: no leaf change (the noop case, the only skipped state)
	ValueCreated                      // no prior value: insert
	ValueDeleted                      // prior value removed
)

// AccountSource records where a ValuesPath cell's values came from. AccountFromBase
// (the zero value) is the authoritative committed/exec account. AccountFromBAL is a
// partial existence marker the BAL seed wrote: the account exists, but the BAL carries
// no whole-account values, so its field values are not here and must be read through to
// the committed base.
type AccountSource uint8

const (
	AccountFromBase AccountSource = iota
	AccountFromBAL
)

type AccountPath int8

func (p AccountPath) String() string {
	switch p {
	case ValuesPath:
		return "Address"
	case BalancePath:
		return "Balance"
	case NoncePath:
		return "Nonce"
	case CodePath:
		return "Code"
	case CodeHashPath:
		return "Code Hash"
	case CodeSizePath:
		return "Code Size"
	case SelfDestructPath:
		return "Destruct"
	case StoragePath:
		return "Storage"
	case CreateContractPath:
		return "CreateContract"
	default:
		return fmt.Sprintf(" Unknown %d", p)
	}
}

// Numeric order is load-bearing: SelfDestructPath must precede BalancePath so the selfDestructed flag is set before balance writes are evaluated.
const (
	ValuesPath AccountPath = iota
	SelfDestructPath
	BalancePath
	NoncePath
	CodePath
	CodeHashPath
	CodeSizePath
	StoragePath
	CreateContractPath
)

// AffectsAccountLifecycle reports whether a write to this path changes the account's
// whole-account lifecycle (create / self-destruct / revival), which re-derives every
// field. A reader of ANY field at the address therefore depends on such a write, not
// only a reader of the exact cell — the cross-path dependency the revalidation index
// (HasReadDep, markReadersDirty, revalCandidates) must honour.
func (p AccountPath) AffectsAccountLifecycle() bool {
	switch p {
	case ValuesPath, SelfDestructPath, CreateContractPath:
		return true
	default:
		return false
	}
}

// BALSeeded reports whether a block access list pre-populates cells of path p.
func (p AccountPath) BALSeeded() bool {
	return p == BalancePath || p == NoncePath || p == CodePath || p == StoragePath
}

// AccountKey is a (Path, Key) pair used as a field selector within an AccountEntry
// and as a debug-printable identifier.
type AccountKey struct {
	Path AccountPath
	Key  accounts.StorageKey
}

func (k AccountKey) String() string {
	if k.Path == StoragePath {
		return fmt.Sprintf("%x", k.Key)
	}

	return k.Path.String()
}

// accountValues is the value of a ValuesPath cell: the account record plus the
// lifecycle facts that are not account fields. selfDestruct and createContract let the
// single ValuesPath cell carry the whole-account lifecycle; a reader derives them from
// the account cell rather than from separate per-path cells.
// accountValues holds a version-map record's account fields inline (by value, no pointer to a
// separately-allocated accounts.Account): a record owns its fields, so there is no aliasing to break
// on flush and no per-record heap object. Only the fields the executor path reads or serialises
// (SerialiseV3) are kept; Root and PrevIncarnation — dead on records — are dropped.
type accountValues struct {
	// address identifies the account and doubles as the presence sentinel: a nil address (distinct
	// from the interned zero-address) is a bare selfDestruct/createContract marker with no account.
	address        accounts.Address
	balance        uint256.Int
	nonce          uint64
	incarnation    uint64
	codeHash       accounts.CodeHash
	selfDestruct   bool
	createContract bool
	// balanceType carries the balance-write interpretation (abs / credit / debit) on the account
	// record the reader already consults for the original balance. A relative balance write records
	// the delta as the balance value and the kind here; a read resolves original balance + delta.
	balanceType BalanceType
}

// IsNil reports a bare marker with no account (a nil address, distinct from the zero-address).
func (av *accountValues) IsNil() bool { return av.address.IsNil() }

// toAccount materialises a full accounts.Account for the trie/dump boundary, or nil for a bare marker.
func (av *accountValues) toAccount() *accounts.Account {
	if av.address.IsNil() {
		return nil
	}
	return &accounts.Account{
		Nonce:       av.nonce,
		Balance:     av.balance,
		Incarnation: av.incarnation,
		CodeHash:    av.codeHash,
		Root:        empty.RootHash,
	}
}

// setAccount copies a full account's live fields into the record under addr and marks it present.
func (av *accountValues) setAccount(addr accounts.Address, a *accounts.Account) {
	av.address = addr
	av.balance, av.nonce, av.incarnation, av.codeHash = a.Balance, a.Nonce, a.Incarnation, a.CodeHash
}

// AccountEntry holds the multi-version cells for one address, organised per AccountPath.
// Each field is typed by the path's value-type contract, so a wrong-type write is a
// compile-time error. Every operation is (Path,Key)-scoped; the entry is never treated
// as a transactional whole.
type AccountEntry struct {
	AccountValues cellStore[accountValues]
	Balance       cellStore[uint256.Int]
	Nonce         cellStore[uint64]
	Code          cellStore[accounts.Code]
	CodeHash      cellStore[accounts.CodeHash]
	CodeSize      cellStore[int]
	Storage       *xsync.Map[accounts.StorageKey, *cellStore[uint256.Int]]
	// mu serialises writers (putCell / flushCell / Delete) and the locked mark fallback.
	// Pure reads take no lock: each cellStore publishes an immutable snapshot atomically, so
	// a reader may observe a torn cross-path mid-flush view, which only costs an extra OCC
	// re-execution — never a wrong finalized value (finalization reads sealed cells).
	mu         sync.RWMutex
	destructed atomic.Bool
}

// putCell sets/updates a typed cell at txIdx; caller holds e.mu.Lock(). A value write always
// publishes a FRESH cell (never mutates a live one), so a lock-free reader holding an earlier
// published snapshot never observes a torn payload. Returns the new cell.
func putCell[T any](vm *VersionMap, cells *cellStore[T], addr accounts.Address, path AccountPath, txIdx int, incarnation Incarnation, flag statusFlag, value T, valStatus valueStatus) *WriteCell[T] {
	vm.assertUnsealed(txIdx, addr, path, accounts.NilKey)
	if ci, ok := cells.Get(txIdx); ok {
		have, haveFlag := ci.loadState()
		if have > incarnation {
			panic(fmt.Errorf("existing transaction value does not have lower incarnation: %x %s, %v", addr, path, txIdx))
		}
		// On a BAL block an unsealed Done cell is a seed, which a speculative run may still change.
		if dbg.AssertEnabled && !vm.HasBAL && haveFlag == FlagDone && flag == FlagEstimate {
			panic(fmt.Errorf("versionMap: Done->Estimate downgrade addr=%x path=%s txIdx=%d inc %d->%d", addr, path, txIdx, have, incarnation))
		}
	}
	cell := cells.newCell()
	cell.Value, cell.valStatus, cell.accSource = value, valStatus, AccountFromBase
	cell.setState(incarnation, flag)
	cells.Set(txIdx, cell)
	return cell
}

// markCellFlag sets the flag on an existing typed cell, panicking with msg if none is
// present at txIdx. When incarnation >= 0 the cell must be at that incarnation — a newer
// one means the flip targets a stale version, so panic rather than mark the wrong one.
func markCellFlag[T any](cells *cellStore[T], addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int, incarnation Incarnation, flag statusFlag) {
	var ci *WriteCell[T]
	if cells != nil {
		ci, _ = cells.Get(txIdx)
	}
	if ci == nil {
		panic(missingCellMsg("markFlag", addr, path, key, txIdx))
	}
	// A cell at an EARLIER incarnation than the run is legitimate under the equal-value
	// write-side no-bump; only a NEWER one means the flip targets a stale version.
	switch have, outcome := ci.mark(incarnation, flag); outcome {
	case markStale:
		panic(staleMarkMsg(have, incarnation, addr, path, key, txIdx))
	case markDeleted:
		panic(missingCellMsg("markFlag", addr, path, key, txIdx))
	}
}

func staleMarkMsg(have, want Incarnation, addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int) string {
	return fmt.Sprintf("markFlag: incarnation have=%d want=%d addr=%x path=%s key=%x txIdx=%d",
		have, want, addr.Value(), path, key.Value(), txIdx)
}

// missingCellMsg is called from panic paths only: the mark* helpers run once per
// written cell, and formatting an address plus a slot key on every call costs more
// than the check itself.
func missingCellMsg(what string, addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int) string {
	return fmt.Sprintf("%s: missing cell addr=%x path=%s key=%x txIdx=%d", what, addr.Value(), path, key.Value(), txIdx)
}

// markCellComplete advances an existing cell to Done as a consistency check, not a
// write: the cell must already hold value at incarnation (published speculatively when
// the tx's result arrived). A missing cell, newer incarnation, or changed value is a
// one-value-per-version violation and panics. This is the commit-boundary enforcement point.
func markCellComplete[T any](cells *cellStore[T], addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int, incarnation Incarnation, value T) {
	if cells == nil {
		panic(missingCellMsg("markComplete", addr, path, key, txIdx))
	}
	ci, ok := cells.Get(txIdx)
	if !ok {
		panic(missingCellMsg("markComplete", addr, path, key, txIdx))
	}
	if dbg.AssertEnabled {
		// A cell held at an EARLIER incarnation than the committing run is legitimate: an
		// equal-value re-execution keeps the existing incarnation (write-side no-bump), so
		// the value-equality check below is the real one-value-per-version guard. Only a
		// NEWER cell incarnation is a violation.
		if have := ci.loadInc(); have > incarnation {
			panic(fmt.Sprintf("markComplete: incarnation addr=%x path=%s txIdx=%d have=%d want=%d", addr.Value(), path, txIdx, have, incarnation))
		}
		if !sameCellValue(ci.Value, value) {
			panic(fmt.Sprintf("markComplete: value changed at published version addr=%x path=%s txIdx=%d inc=%d old=%v new=%v", addr.Value(), path, txIdx, incarnation, ci.Value, value))
		}
	}
	ci.mark(-1, FlagDone)
}

// sameCellValue compares accounts with Account.Equals: their Root is derived by commitment, not part of the value.
func sameCellValue(a, b any) bool {
	if x, ok := a.(*accounts.Account); ok {
		y, _ := b.(*accounts.Account)
		return x == y || eqAccount(x, y)
	}
	if x, ok := a.(accountValues); ok {
		y, _ := b.(accountValues)
		return x.selfDestruct == y.selfDestruct && x.createContract == y.createContract &&
			x.IsNil() == y.IsNil() && (x.IsNil() || (x.balance == y.balance && x.nonce == y.nonce && x.incarnation == y.incarnation && x.codeHash == y.codeHash))
	}
	return reflect.DeepEqual(a, b)
}

type VersionMap struct {
	// Account lookup is lock-free. Each entry's RWMutex guards only its own cells.
	s atomic.Pointer[xsync.Map[accounts.Address, *AccountEntry]]
	// nonEmpty latches before the first entry is taken: nothing removes entries.
	nonEmpty    atomic.Bool
	HasBAL      bool // A non-empty block access list is available for seeding.
	bal         types.BlockAccessList
	adoptedCode map[accounts.CodeHash]*balAdoption
	// derivedRemovals holds the account and tx of each removal that SeedEmptyRemovals derives from
	// bal and the pre-block state, where it seeds a deleted balance. Seeding writes it before
	// execution, and it is read-only after.
	derivedRemovals map[derivedRemovalKey]struct{}

	// Origin layer: the committed base before the first unpublished tx (published txs are already
	// folded into it); every reader of it has a higher tx index. Immutable and
	// write-once, so it lives in lock-free maps separate from the per-account e.mu-guarded cells
	// (which carry the mutable in-block/OCC writes). A cold read resolves the origin here lock-free
	// at version originIndex; a hot account read by many workers no longer serializes on e.mu.
	originAccounts atomic.Pointer[xsync.Map[accounts.Address, *accounts.Account]] // nil ptr = committed-absent
	originStorage  atomic.Pointer[xsync.Map[originStorageKey, uint256.Int]]

	// sealed/sealedArmed enforce that a finalized tx's cells are immutable: no write/delete at TxIndex <= sealed. SealUpTo is single-writer; assertUnsealed is many-reader.
	sealed      atomic.Int64
	sealedArmed atomic.Bool

	// baseTxNum is the block's first global txNum (block-start system tx, TxIndex -1),
	// so a global txNum maps to the block-relative TxIndex: txNum = baseTxNum + TxIndex + 1.
	baseTxNum atomic.Uint64

	writeSeq atomic.Uint64
	stamps   *writeStamps

	// entryFreeList recycles AccountEntry objects across blocks. Reset harvests a
	// block's entries into it; entryOrCreate draws from it before allocating. It
	// travels with a pooled version map and is not drained by GC, so entry reuse
	// survives block boundaries. Bounded; overflow is dropped to GC.
	entryFreeList chan *AccountEntry

	// fieldMissHook runs after an account-field probe missed, before the
	// fallbacks probe the version map again. Tests set it to land a flush there.
	fieldMissHook func()
	// absentAccountHook runs after an account read found no account, before the
	// self-destruct and revival probes. Tests set it to land a flush there.
	absentAccountHook func()
}

type writeStamps struct {
	n        int
	inflight []atomic.Int32
	last     []atomic.Uint64
}

func (vm *VersionMap) InitStamps(lastTxIndex int) {
	n := lastTxIndex + 2
	vm.stamps = &writeStamps{n: n, inflight: make([]atomic.Int32, n+1), last: make([]atomic.Uint64, n+1)}
	vm.writeSeq.Store(1)
}

func (vm *VersionMap) WriteSeq() uint64 { return vm.writeSeq.Load() }

func (st *writeStamps) slot(txIdx int) int {
	if txIdx < -1 || txIdx > st.n-2 {
		panic(fmt.Sprintf("write stamp: txIdx %d outside [-1, %d]", txIdx, st.n-2))
	}
	return txIdx + 1
}

func (vm *VersionMap) mutBegin(txIdx int) {
	if st := vm.stamps; st != nil {
		for k := st.slot(txIdx) + 1; k <= st.n; k += k & -k {
			st.inflight[k].Add(1)
		}
	}
}

func (vm *VersionMap) mutEnd(txIdx int) {
	st := vm.stamps
	if st == nil {
		return
	}
	seq := vm.writeSeq.Add(1)
	slot := st.slot(txIdx)
	for k := slot + 1; k <= st.n; k += k & -k {
		for {
			old := st.last[k].Load()
			if old >= seq || st.last[k].CompareAndSwap(old, seq) {
				break
			}
		}
	}
	for k := slot + 1; k <= st.n; k += k & -k {
		st.inflight[k].Add(-1)
	}
}

// hasLifecycleCells is checked per entry, not per write set: a read of this account is
// validated against every lifecycle cell in the entry, so promoting any cell of it can
// turn a verdict Valid -> Invalid even when the promoting tx wrote only storage. On an
// entry without lifecycle cells a promotion can only move a verdict Invalid -> Valid.
func hasLifecycleCells(e *AccountEntry) bool {
	if e.AccountValues.Len() == 0 {
		return false
	}
	found := false
	e.AccountValues.Scan(func(_ int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if v.Value.selfDestruct || v.Value.createContract {
			found = true
			return false
		}
		return true
	})
	return found
}

func (vm *VersionMap) QuietBelow(txIdx int, stamp uint64) bool {
	st := vm.stamps
	if st == nil || stamp == 0 {
		return false
	}
	for k := st.slot(txIdx); k > 0; k -= k & -k {
		if st.inflight[k].Load() != 0 || st.last[k].Load() > stamp {
			return false
		}
	}
	return true
}

// lazyMap returns the map behind p, creating it on first use: a VersionMap is built per RPC call and most stay small.
func lazyMap[K comparable, V any](p *atomic.Pointer[xsync.Map[K, V]]) *xsync.Map[K, V] {
	if m := p.Load(); m != nil {
		return m
	}
	// Grow-only: a pooled version map keeps its table across blocks (clearMap empties it
	// without shrinking), so after warmup it settles at the working-set size and the per-block
	// churn of re-growing from a freshly reallocated min table disappears.
	m := xsync.NewMap[K, V](xsync.WithGrowOnly())
	if !p.CompareAndSwap(nil, m) {
		return p.Load()
	}
	return m
}

// clearMap empties m while keeping its bucket table, so a pooled map reuses the buffer it
// already grew instead of reallocating a fresh min table (xsync Clear always allocates one).
// WithGrowOnly keeps the Delete calls from shrinking the table, so RangeRelaxed's bucket walk
// stays valid as entries are removed. Called at the block seam, with no concurrent access.
func clearMap[K comparable, V any](m *xsync.Map[K, V]) {
	m.RangeRelaxed(func(k K, _ V) bool {
		m.Delete(k)
		return true
	})
}

// mapReclaimFactor is how far past the tracked percentile size a pooled map may grow before the
// block seam reclaims it (Clear) instead of reusing it. A rough guard against long-term memory
// growth on a long-running process — we don't know the right cap a priori, so the tracker
// discovers it from observed per-block sizes.
const mapReclaimFactor = 4

// sizePctlUp/sizePctlDown set the percentile the trackers settle at: a frugal estimate drifts to
// where the up and down pulls balance, i.e. F(est) = up/(up+down). 3:1 targets p75, so the cap
// clears the table only on the roughly top quartile of blocks (p50 — 1:1 — would churn on half).
const (
	sizePctlUp   = 3
	sizePctlDown = 1
)

// percentileTracker is a frugal streaming estimate of a percentile of a size stream: one compare
// and an asymmetric unit step per sample, no history buffer, so it is cheap to update every
// block. It lazy-inits to the first sample to start near typical load; an outlier moves it by at
// most one step, so a limit derived from it stays anchored to typical load rather than the spike.
type percentileTracker struct {
	est  atomic.Int64
	init atomic.Bool
}

func (t *percentileTracker) observe(sample int) int64 {
	if t.init.CompareAndSwap(false, true) {
		t.est.Store(int64(sample))
		return int64(sample)
	}
	for {
		old := t.est.Load()
		nw := old
		switch {
		case int64(sample) > old:
			nw = old + sizePctlUp
		case int64(sample) < old:
			nw = old - sizePctlDown
		}
		if nw < 1 {
			nw = 1
		}
		if nw == old || t.est.CompareAndSwap(old, nw) {
			return nw
		}
	}
}

// recycleMap empties m for reuse at the block seam, but when this block drove it past
// mapReclaimFactor times the tracked percentile size it clears instead — reallocating a fresh min
// table so one outlier block cannot pin an oversized table in the pool. A size of zero is not fed
// to the tracker (most account storage maps are empty, which would drag it to nothing).
func recycleMap[K comparable, V any](m *xsync.Map[K, V], t *percentileTracker) {
	size := m.Size()
	if size == 0 {
		clearMap(m)
		return
	}
	if int64(size) > mapReclaimFactor*t.observe(size) {
		m.Clear()
		return
	}
	clearMap(m)
}

var (
	accountSizePctl percentileTracker
	originAcctPctl  percentileTracker
	originStorPctl  percentileTracker
	storageSizePctl percentileTracker
)

type originStorageKey struct {
	addr accounts.Address
	key  accounts.StorageKey
}

// StoreOriginAccount records the committed base account write-once (idempotent across txs).
func (vm *VersionMap) StoreOriginAccount(addr accounts.Address, acc *accounts.Account) {
	lazyMap(&vm.originAccounts).LoadOrStore(addr, acc)
}

// LoadOriginAccount returns the committed base account and whether it was seeded.
func (vm *VersionMap) LoadOriginAccount(addr accounts.Address) (*accounts.Account, bool) {
	m := vm.originAccounts.Load()
	if m == nil {
		return nil, false
	}
	return m.Load(addr)
}

// StoreOriginStorage records the committed base slot value write-once.
func (vm *VersionMap) StoreOriginStorage(addr accounts.Address, key accounts.StorageKey, val uint256.Int) {
	lazyMap(&vm.originStorage).LoadOrStore(originStorageKey{addr, key}, val)
}

// LoadOriginStorage returns the committed base slot value and whether it was seeded.
func (vm *VersionMap) LoadOriginStorage(addr accounts.Address, key accounts.StorageKey) (uint256.Int, bool) {
	m := vm.originStorage.Load()
	if m == nil {
		return uint256.Int{}, false
	}
	return m.Load(originStorageKey{addr, key})
}

// SealUpTo marks every tx at TxIndex <= txIndex as finalized/immutable. Monotonic:
// the frontier never regresses. Called from the single-threaded finalize sweep.
func (vm *VersionMap) SealUpTo(txIndex int) {
	if vm.sealedArmed.Load() && int64(txIndex) <= vm.sealed.Load() {
		return
	}
	vm.sealed.Store(int64(txIndex))
	vm.sealedArmed.Store(true)
}

// assertUnsealed panics if a mutation targets an already-sealed cell. Negative TxIndex
// is the pre-block system-call / block-init domain, written outside the OCC-validated
// regular-tx prefix the seal frontier tracks, so the invariant applies to regular txs only.
func (vm *VersionMap) assertUnsealed(txIdx int, addr accounts.Address, path AccountPath, key accounts.StorageKey) {
	if txIdx >= 0 && vm.sealedArmed.Load() && int64(txIdx) <= vm.sealed.Load() {
		panic(fmt.Sprintf("versionMap: write to sealed cell tx=%d sealedUpTo=%d addr=%x path=%s key=%x",
			txIdx, vm.sealed.Load(), addr.Value(), path, key.Value()))
	}
}

func NewVersionMap(changes types.BlockAccessList) *VersionMap {
	vm := &VersionMap{
		HasBAL: len(changes) > 0,
		bal:    changes,
	}
	vm.WriteChanges(changes)
	return vm
}

// A version map carries a whole per-block reuse chain (its AccountEntry free-list, each entry's
// Storage map and cell/backing pools), so a plain sync.Pool — which GC drains — rebuilds all of it
// every GC cycle, while a plain channel free-list pins its high-water forever (a slow leak).
//
// So: a small bounded hot set kept across GC covers the common low-concurrency case (a handful of
// parked maps is a fixed, bounded cost, not a growing leak), and anything beyond it spills to a
// sync.Pool whose GC reclamation amortizes bursts across time instead of pinning them permanently.
var (
	versionMapHot  = make(chan *VersionMap, versionMapHotCap)
	versionMapPool = sync.Pool{New: func() any { return &VersionMap{} }}
)

// versionMapHotCap should cover the version maps in flight at once (one per block the coordinator
// holds between apply and commit); keep it small so the pinned hot set stays a bounded cost.
const versionMapHotCap = 4

// AcquireVersionMap borrows a version map, reset to the empty state NewVersionMap produces for
// changes — from the hot set first, else the sync.Pool.
func AcquireVersionMap(changes types.BlockAccessList) *VersionMap {
	var vm *VersionMap
	select {
	case vm = <-versionMapHot:
	default:
		vm = versionMapPool.Get().(*VersionMap)
	}
	if vm.entryFreeList == nil {
		vm.entryFreeList = make(chan *AccountEntry, entryFreeListCap)
	}
	vm.Reset(changes)
	return vm
}

// RecycleVersionMap returns a version map once no reader references it (the block is both applied
// and committed), clearing it so it holds no state while parked. It refills the hot set, else goes
// to the sync.Pool where GC can reclaim it.
func RecycleVersionMap(vm *VersionMap) {
	if vm == nil {
		return
	}
	vm.Reset(nil)
	select {
	case versionMapHot <- vm:
	default:
		versionMapPool.Put(vm)
	}
}

// Reset returns vm to the empty state NewVersionMap produces for changes, reusing
// its maps so a pooled version map can serve the next block.
func (vm *VersionMap) Reset(changes types.BlockAccessList) {
	if m := vm.s.Load(); m != nil {
		size := m.Size()
		reclaim := size > 0 && int64(size) > mapReclaimFactor*accountSizePctl.observe(size)
		if vm.entryFreeList != nil {
			m.RangeRelaxed(func(addr accounts.Address, e *AccountEntry) bool {
				resetEntry(e)
				vm.releaseEntry(e)
				if !reclaim {
					m.Delete(addr)
				}
				return true
			})
		}
		switch {
		case reclaim:
			m.Clear()
		case vm.entryFreeList == nil:
			clearMap(m)
		}
	}
	if m := vm.originAccounts.Load(); m != nil {
		recycleMap(m, &originAcctPctl)
	}
	if m := vm.originStorage.Load(); m != nil {
		recycleMap(m, &originStorPctl)
	}
	vm.nonEmpty.Store(false)
	vm.sealed.Store(0)
	vm.sealedArmed.Store(false)
	vm.baseTxNum.Store(0)
	vm.writeSeq.Store(0)
	vm.derivedRemovals = nil
	vm.stamps = nil
	vm.fieldMissHook = nil
	vm.absentAccountHook = nil
	vm.HasBAL = len(changes) > 0
	vm.bal = changes
	vm.WriteChanges(changes)
}

// balAccount returns the access list's changes of addr. The access list is validated, so its
// accounts, slots and changes are in increasing order.
func (vm *VersionMap) balAccount(addr accounts.Address) *types.AccountChanges {
	address := addr.Value()
	i := sort.Search(len(vm.bal), func(i int) bool { return bytes.Compare(vm.bal[i].Address[:], address[:]) >= 0 })
	if i == len(vm.bal) || vm.bal[i].Address != address {
		return nil
	}
	return &vm.bal[i]
}

// balChangeAt returns the change in changes that the access list seeds at txIdx.
func balChangeAt[C any](changes []*C, index func(*C) uint32, txIdx int) (*C, bool) {
	want := uint32(txIdx + 1)
	k := sort.Search(len(changes), func(k int) bool { return index(changes[k]) >= want })
	if k == len(changes) || index(changes[k]) != want {
		return nil, false
	}
	return changes[k], true
}

// seededStorage returns the value the access list seeds for addr's slot key at txIdx.
func (vm *VersionMap) seededStorage(addr accounts.Address, key accounts.StorageKey, txIdx int) (uint256.Int, bool) {
	ac := vm.balAccount(addr)
	if ac == nil {
		return uint256.Int{}, false
	}
	slots := ac.StorageChanges
	j := sort.Search(len(slots), func(j int) bool { return slots[j].Slot.Cmp(key) >= 0 })
	if j == len(slots) || slots[j].Slot.Cmp(key) != 0 {
		return uint256.Int{}, false
	}
	c, ok := balChangeAt(slots[j].Changes, func(c *types.StorageChange) uint32 { return c.Index }, txIdx)
	if !ok {
		return uint256.Int{}, false
	}
	return c.Value, true
}

// hasNoCells reports whether no tx wrote a cell of path, a lifecycle cell or an address cell of addr.
func (vm *VersionMap) hasNoCells(addr accounts.Address, path AccountPath) bool {
	e := vm.load(addr)
	if e == nil {
		return true
	}
	if hasLifecycleCells(e) || e.AccountValues.Len() > 0 {
		return false
	}
	switch path {
	case StoragePath:
		return e.Storage.Size() == 0
	case BalancePath:
		return e.Balance.Len() == 0
	case NoncePath:
		return e.Nonce.Len() == 0
	case CodePath:
		return e.Code.Len() == 0
	case CodeHashPath:
		return e.CodeHash.Len() == 0
	case CodeSizePath:
		return e.CodeSize.Len() == 0
	case ValuesPath, SelfDestructPath, CreateContractPath:
		return true
	}
	return false
}

// load returns the AccountEntry for addr, or nil when absent. Lock-free.
func (vm *VersionMap) load(addr accounts.Address) *AccountEntry {
	if !vm.nonEmpty.Load() {
		return nil
	}
	m := vm.s.Load()
	if m == nil {
		return nil
	}
	e, _ := m.Load(addr)
	return e
}

// StorageKeys returns every storage slot key recorded for addr.
func (vm *VersionMap) StorageKeys(addr accounts.Address) []accounts.StorageKey {
	e := vm.load(addr)
	if e == nil {
		return nil
	}
	if e.Storage.Size() == 0 {
		return nil
	}
	keys := make([]accounts.StorageKey, 0, e.Storage.Size())
	e.Storage.Range(func(k accounts.StorageKey, _ *cellStore[uint256.Int]) bool {
		keys = append(keys, k)
		return true
	})
	return keys
}

// WriteChanges seeds the version map with values carried in the block access list.
// SeedAdoptedCode fills in adopted bytecode once a pre-block state reader is available.
func (vm *VersionMap) WriteChanges(changes types.BlockAccessList) {
	for i := range changes {
		accountChanges := &changes[i]
		if dbg.TraceBALFeed {
			fmt.Printf(
				"BAL-ACCT %x storage=%d balance=%d nonce=%d code=%d reads=%d\n",
				accountChanges.Address,
				len(accountChanges.StorageChanges),
				len(accountChanges.BalanceChanges),
				len(accountChanges.NonceChanges),
				len(accountChanges.CodeChanges),
				len(accountChanges.StorageReads),
			)
		}
		if len(accountChanges.StorageChanges) == 0 && len(accountChanges.BalanceChanges) == 0 &&
			len(accountChanges.NonceChanges) == 0 && len(accountChanges.CodeChanges) == 0 {
			continue
		}
		addr := accounts.InternAddress(accountChanges.Address)
		e := vm.entryOrCreate(addr)
		for _, storageChanges := range accountChanges.StorageChanges {
			for _, change := range storageChanges.Changes {
				if dbg.TraceBALFeed {
					fmt.Printf(
						"BAL-CELL %x storage[%x] balIdx=%d cell=%d val=%s\n",
						accountChanges.Address,
						storageChanges.Slot,
						change.Index,
						int(change.Index)-1,
						change.Value.Hex(),
					)
				}
				vm.WriteStorage(addr, storageChanges.Slot, Version{TxIndex: int(change.Index) - 1}, change.Value, true)
				slot, _ := e.Storage.Load(storageChanges.Slot)
				seed(slot, int(change.Index)-1)
			}
		}
		for _, balanceChange := range accountChanges.BalanceChanges {
			if dbg.TraceBALFeed {
				fmt.Printf(
					"BAL-CELL %x balance balIdx=%d cell=%d val=%v\n",
					accountChanges.Address,
					balanceChange.Index,
					int(balanceChange.Index)-1,
					&balanceChange.Value,
				)
			}
			vm.WriteBalance(addr, Version{TxIndex: int(balanceChange.Index) - 1}, balanceChange.Value, true)
			seed(&e.Balance, int(balanceChange.Index)-1)
		}
		for _, nonceChange := range accountChanges.NonceChanges {
			if dbg.TraceBALFeed {
				fmt.Printf(
					"BAL-CELL %x nonce balIdx=%d cell=%d val=%d\n",
					accountChanges.Address,
					nonceChange.Index,
					int(nonceChange.Index)-1,
					nonceChange.Value,
				)
			}
			vm.WriteNonce(addr, Version{TxIndex: int(nonceChange.Index) - 1}, nonceChange.Value, true)
			seed(&e.Nonce, int(nonceChange.Index)-1)
		}
		for _, codeChange := range accountChanges.CodeChanges {
			v := Version{TxIndex: int(codeChange.Index) - 1}
			hash := codeChange.CodeHash
			if !codeChange.IsAdoption() {
				code := accounts.NewCode(codeChange.Bytecode)
				vm.seedCodeBytes(addr, v, e, code)
				hash = code.Hash
			} else {
				if vm.adoptedCode == nil {
					vm.adoptedCode = make(map[accounts.CodeHash]*balAdoption)
				}
				ref := vm.adoptedCode[hash]
				if ref == nil {
					vm.adoptedCode[hash] = &balAdoption{firstAdoptionIndex: codeChange.Index}
				} else {
					ref.firstAdoptionIndex = min(ref.firstAdoptionIndex, codeChange.Index)
				}
			}
			vm.WriteCodeHash(addr, v, hash, true)
			seed(&e.CodeHash, v.TxIndex)
		}
	}
}

type balAdoption struct {
	firstAdoptionIndex uint32
	code               accounts.Code
}

func (vm *VersionMap) seedCodeBytes(addr accounts.Address, v Version, e *AccountEntry, code accounts.Code) {
	vm.WriteCode(addr, v, code, true)
	vm.WriteCodeSize(addr, v, code.Len(), true)
	seed(&e.Code, v.TxIndex)
	seed(&e.CodeSize, v.TxIndex)
}

// SeedAdoptedCode fills in bytecode and size so parallel workers can read the
// new code before the adopting transaction executes. An adoption entry gives
// only the hash. The bytes must come from an inline change at a lower block
// access index than the first adoption of that hash, or from pre-block code at
// an address listed in the BAL.
func (vm *VersionMap) SeedAdoptedCode(base StateReader) error {
	missing := 0
	for _, ref := range vm.adoptedCode {
		if ref.code.IsEmpty() {
			missing++
		}
	}
	if missing == 0 {
		return nil
	}
inlineSources:
	for i := range vm.bal {
		account := &vm.bal[i]
		for _, change := range account.CodeChanges {
			if change.IsAdoption() || len(change.Bytecode) == 0 {
				continue
			}
			addr := accounts.InternAddress(account.Address)
			balIndex := int(change.Index)
			// ReadCode can return an older write at the same address if this deposit's cell is missing.
			code, read, ok := vm.ReadCode(addr, balIndex)
			if !ok || read.DepIdx() != balIndex-1 {
				return fmt.Errorf("missing inline code seed for %s at block access index %d", addr, balIndex)
			}
			if ref := vm.adoptedCode[code.Hash]; ref != nil && ref.code.IsEmpty() && change.Index < ref.firstAdoptionIndex {
				ref.code = code
				missing--
				if missing == 0 {
					break inlineSources
				}
			}
		}
	}
	for i := range vm.bal {
		if missing == 0 {
			break
		}
		addr := accounts.InternAddress(vm.bal[i].Address)
		acc, err := base.ReadAccountData(addr)
		if err != nil {
			return fmt.Errorf("read pre-block account %s: %w", addr, err)
		}
		if acc == nil || acc.IsEmptyCodeHash() {
			continue
		}
		if ref := vm.adoptedCode[acc.CodeHash]; ref != nil && ref.code.IsEmpty() {
			raw, err := base.ReadAccountCode(addr)
			if err != nil {
				return fmt.Errorf("read pre-block code at %s: %w", addr, err)
			}
			// The version map can outlive the transaction that owns the reader's bytes.
			code := accounts.NewCode(bytes.Clone(raw))
			if code.IsEmpty() || code.Hash != acc.CodeHash {
				return fmt.Errorf("pre-block code does not match %s at %s", acc.CodeHash, addr)
			}
			ref.code = code
			missing--
		}
	}
	if missing != 0 {
		return fmt.Errorf("%w: %d adopted code hashes have no source", types.ErrInvalidBlockAccessList, missing)
	}
	for i := range vm.bal {
		account := &vm.bal[i]
		for _, change := range account.CodeChanges {
			if change.IsAdoption() {
				addr := accounts.InternAddress(account.Address)
				vm.seedCodeBytes(addr, Version{TxIndex: int(change.Index) - 1}, vm.load(addr), vm.adoptedCode[change.CodeHash].code)
			}
		}
	}
	return nil
}

func seed[T any](cells *cellStore[T], txIdx int) {
	c, _ := cells.Get(txIdx)
	c.state.Or(seededCell)
}

// Typed Write primitives. Each takes the AccountPath-contracted value type directly so
// wrong-type writes are caught at compile time.

func (vm *VersionMap) WriteAccountValues(addr accounts.Address, v Version, value *accounts.Account, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	// Preserve any selfDestruct/createContract facts already on the cell: a same-tx
	// metamorphic recreate writes the record over a destruct marker at the same version.
	av := accountValues{}
	if value != nil {
		av.setAccount(addr, value)
	}
	if c, ok := e.AccountValues.Get(v.TxIndex); ok {
		av = c.Value
		if value != nil {
			av.setAccount(addr, value)
		}
	}
	putCell(vm, &e.AccountValues, addr, ValuesPath, v.TxIndex, v.Incarnation, flagFor(complete), av, ValueChanged)
}

// WriteAddressExists stamps a ValuesPath cell that records only that the account
// exists at v — its value is not authoritative (AccountFromBAL), so field reads fall
// back to the committed base. Used to seed existence for a BAL-created account
// (whose field cells, not a ValuesPath, are the real record) without a base lookup.
func (vm *VersionMap) WriteAddressExists(addr accounts.Address, v Version, value *accounts.Account) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	av := accountValues{}
	if value != nil {
		av.setAccount(addr, value)
	}
	cell := putCell(vm, &e.AccountValues, addr, ValuesPath, v.TxIndex, v.Incarnation, flagFor(true), av, ValueChanged)
	cell.accSource = AccountFromBAL
}

func (vm *VersionMap) WriteSelfDestruct(addr accounts.Address, v Version, value bool, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	av := accountValues{selfDestruct: value}
	if c, ok := e.AccountValues.Get(v.TxIndex); ok {
		av = c.Value
		av.selfDestruct = value
	}
	putCell(vm, &e.AccountValues, addr, ValuesPath, v.TxIndex, v.Incarnation, flagFor(complete), av, ValueChanged)
	if value {
		e.destructed.Store(true)
	}
}

func (vm *VersionMap) WriteBalance(addr accounts.Address, v Version, value uint256.Int, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, &e.Balance, addr, BalancePath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

func (vm *VersionMap) WriteNonce(addr accounts.Address, v Version, value uint64, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, &e.Nonce, addr, NoncePath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

func (vm *VersionMap) WriteCode(addr accounts.Address, v Version, value accounts.Code, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, &e.Code, addr, CodePath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

func (vm *VersionMap) WriteCodeHash(addr accounts.Address, v Version, value accounts.CodeHash, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, &e.CodeHash, addr, CodeHashPath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

func (vm *VersionMap) WriteCodeSize(addr accounts.Address, v Version, value int, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, &e.CodeSize, addr, CodeSizePath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

func (vm *VersionMap) WriteCreateContract(addr accounts.Address, v Version, value bool, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	av := accountValues{createContract: value}
	if c, ok := e.AccountValues.Get(v.TxIndex); ok {
		av = c.Value
		av.createContract = value
	}
	putCell(vm, &e.AccountValues, addr, ValuesPath, v.TxIndex, v.Incarnation, flagFor(complete), av, ValueChanged)
}

func (vm *VersionMap) WriteStorage(addr accounts.Address, key accounts.StorageKey, v Version, value uint256.Int, complete bool) {
	vm.mutBegin(v.TxIndex)
	defer vm.mutEnd(v.TxIndex)
	e := vm.entryOrCreate(addr)
	e.mu.Lock()
	defer e.mu.Unlock()
	putCell(vm, e.storageSlot(key), addr, StoragePath, v.TxIndex, v.Incarnation, flagFor(complete), value, ValueChanged)
}

// newAccountEntry builds an entry with its concurrent Storage map ready. Storage is an
// xsync.Map so a lock-free reader may probe a slot while a writer adds another.
func newAccountEntry() *AccountEntry {
	return &AccountEntry{Storage: xsync.NewMap[accounts.StorageKey, *cellStore[uint256.Int]](xsync.WithGrowOnly())}
}

// storageSlot returns the cell store for addr's slot key, creating it on first write.
// Caller holds e.mu.Lock().
func (e *AccountEntry) storageSlot(key accounts.StorageKey) *cellStore[uint256.Int] {
	if cs, ok := e.Storage.Load(key); ok {
		return cs
	}
	cs, _ := e.Storage.LoadOrStore(key, &cellStore[uint256.Int]{})
	return cs
}

// entryOrCreate returns the AccountEntry for addr, creating it if absent. The returned
// pointer is stable for the map's lifetime; the caller locks e.mu for the cell mutation.
func (vm *VersionMap) entryOrCreate(addr accounts.Address) *AccountEntry {
	// Latch before taking the entry, not after publishing it: a creator
	// descheduled in between would otherwise let this writer finish a cell
	// while load still answers from the empty fast path.
	if !vm.nonEmpty.Load() {
		vm.nonEmpty.Store(true)
	}
	m := lazyMap(&vm.s)
	if e, ok := m.Load(addr); ok {
		return e
	}
	e := vm.acquireEntry()
	actual, loaded := m.LoadOrStore(addr, e)
	if loaded {
		vm.releaseEntry(e)
		return actual
	}
	return e
}

const entryFreeListCap = 4096

func (vm *VersionMap) acquireEntry() *AccountEntry {
	if vm.entryFreeList != nil {
		select {
		case e := <-vm.entryFreeList:
			return e
		default:
		}
	}
	return newAccountEntry()
}

func (vm *VersionMap) releaseEntry(e *AccountEntry) {
	if vm.entryFreeList == nil {
		return
	}
	select {
	case vm.entryFreeList <- e:
	default:
	}
}

// resetEntry returns an entry to the empty state so it can back a different address.
// Its cell btrees are dropped (GC); the Storage map is kept cleared for reuse. The
// entry's mutex is unlocked at the recycle point, so it is reused as-is.
func resetEntry(e *AccountEntry) {
	e.AccountValues.reset()
	e.Balance.reset()
	e.Nonce.reset()
	e.Code.reset()
	e.CodeHash.reset()
	e.CodeSize.reset()
	recycleMap(e.Storage, &storageSizePctl)
	e.destructed.Store(false)
}

func flagFor(complete bool) statusFlag {
	if complete {
		return FlagDone
	}
	return FlagEstimate
}

// Typed Read primitives. Each returns the typed value, a ReadResult holding the
// conflict-detection metadata (depIdx, incarnation), and ok=true when a cell exists.

// readFloor is the floor read shared by every typed ReadX: it descends sel(e)'s btree
// for the highest write strictly below txIdx and returns its value plus the depIdx and
// (for a Done/Validated floor) incarnation. sel returns nil when the path is unset.
func readFloor[T any](vm *VersionMap, addr accounts.Address, txIdx int, sel func(*AccountEntry) *cellStore[T]) (val T, res ReadResult, ok bool) {
	res.depIdx = UnknownDep
	res.incarnation = -1
	if vm == nil {
		return val, res, false
	}
	e := vm.load(addr)
	if e == nil {
		return val, res, false
	}
	cells := sel(e)
	if cells == nil {
		return val, res, false
	}
	fk := UnknownDep
	var fv *WriteCell[T]
	cells.Descend(txIdx-1, func(k int, v *WriteCell[T]) bool {
		if v.deleted() {
			return true
		}
		fk, fv = k, v
		return false
	})
	if fk == UnknownDep || fv == nil {
		return val, res, false
	}
	res.depIdx = fk
	res.valStatus = fv.valStatus
	if fv.accSource == AccountFromBAL {
		res.flags |= readFromBAL
	}
	inc, flag := fv.loadState()
	switch flag {
	case FlagDone:
		res.incarnation = inc
	case FlagValidated:
		res.incarnation = inc
		res.flags |= readValidated
	case FlagEstimate:
	default:
		panic("unknown flag value")
	}
	return fv.Value, res, true
}

// floorCell returns the highest write strictly below txIdx and its index, or
// (UnknownDep, nil) when none. Caller must hold the address entry's read lock.
func floorCell[T any](cells *cellStore[T], txIdx int) (int, *WriteCell[T]) {
	if cells == nil {
		return UnknownDep, nil
	}
	fk := UnknownDep
	var fv *WriteCell[T]
	cells.Descend(txIdx-1, func(k int, v *WriteCell[T]) bool {
		if v.deleted() {
			return true
		}
		fk, fv = k, v
		return false
	})
	return fk, fv
}

// floorRecordCell is floorCell over the account-values cells, skipping relative balance records (a
// blind-credit delta carrier is not an account record): the base the commitment/view composes
// nonce/incarnation/code-hash from must be the real floor (marker, absolute record or committed
// origin), never a relative record's synthetic account. The balance is read from the balance cell.
func floorRecordCell(cells *cellStore[accountValues], txIdx int) (int, *WriteCell[accountValues]) {
	if cells == nil {
		return UnknownDep, nil
	}
	fk := UnknownDep
	var fv *WriteCell[accountValues]
	cells.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if !v.Value.IsNil() && v.Value.balanceType != BalanceAbsolute {
			return true
		}
		fk, fv = k, v
		return false
	})
	return fk, fv
}

// accountFloors is addr's raw field and address floor cells at txIdx.
type accountFloors struct {
	balance                                                       uint256.Int
	nonce, incarnation                                            uint64
	codeHash                                                      accounts.CodeHash
	address                                                       *accounts.Account
	hasBalance, hasNonce, hasIncarnation, hasCodeHash, hasAddress bool
	// wasDeleted: a self-destruct or removal in effect at or below txIdx (Revived or
	// Absent) — the commitment's signal to drop the storage subtree. absent: destroyed
	// with no revival (Absent) — the existence verdict keys on it (a self-destructed
	// account that composes empty is gone).
	balanceDeleted, addressFromBAL, wasDeleted, absent bool
}

// accountFloorsAt reads addr's floor cells under one entry lock instead of one lock per field.
func (vm *VersionMap) accountFloorsAt(addr accounts.Address, txIdx int) (f accountFloors) {
	if vm == nil {
		return f
	}
	e := vm.load(addr)
	if e == nil {
		return f
	}

	// Resolve the self-destruct/revival lifecycle once: it is the single authority
	// for how the field cells and the committed base are interpreted below.
	state, _, destroyedAt, _ := accountLifecycleLocked(e, txIdx, false)
	destructed := state != LifecycleLive
	absent := state == LifecycleAbsent
	f.wasDeleted = destructed
	f.absent = absent

	if k, c := floorCell(&e.Balance, txIdx); c != nil {
		switch {
		case !destructed || k > destroyedAt:
			f.balance, f.hasBalance, f.balanceDeleted = c.Value, true, c.valStatus == ValueDeleted
		case c.valStatus == ValueDeleted:
			// A burn at/below the destruct deletes the account only if it was not revived;
			// a recreate above restarts from a fresh zero balance.
			f.balance, f.hasBalance, f.balanceDeleted = uint256.Int{}, true, absent
		default:
			// A balance-preserving SELFDESTRUCT (EIP-8246) keeps its balance.
			f.balance, f.hasBalance = c.Value, true
		}
	} else if absent {
		// A self-destruct with no balance cell and no revival is a full wipe: the
		// account is gone, not preserved at its committed balance.
		f.balance, f.hasBalance = uint256.Int{}, true
	}
	// Nonce and code hash follow one rule: the value is the highest write ABOVE the
	// destruct (a revival overrides). With nothing above it, a destruct that stays gone
	// (Absent) reads empty — overriding a stale cell below it and the committed base; a
	// revival that only credited balance (Revived) restores the committed base, so a
	// stale lower cell and the base both fall through (hasX stays false). No destruct
	// (Live) is a plain cell-over-base read.
	if k, c := floorCell(&e.Nonce, txIdx); c != nil && (!destructed || k > destroyedAt) {
		f.nonce, f.hasNonce = c.Value, true
	} else if absent {
		f.nonce, f.hasNonce = 0, true
	}
	if k, c := floorCell(&e.CodeHash, txIdx); c != nil && (!destructed || k > destroyedAt) {
		f.codeHash, f.hasCodeHash = c.Value, true
	} else if absent {
		f.codeHash, f.hasCodeHash = accounts.EmptyCodeHash, true
	}
	if k, c := floorRecordCell(&e.AccountValues, txIdx); c != nil {
		f.address, f.hasAddress, f.addressFromBAL = c.Value.toAccount(), true, c.accSource == AccountFromBAL
		// Incarnation is carried on the account record, not a separate cell. A real record
		// (not a BAL existence marker, whose fields are meaningless) at or above the destruct
		// — a live account or a recreate, including a same-tx metamorphic one at the destruct's
		// own txIdx — gives its value.
		if !c.Value.IsNil() && c.accSource != AccountFromBAL && (!destructed || k >= destroyedAt) {
			f.incarnation, f.hasIncarnation = c.Value.incarnation, true
		}
	}
	// A destruct with no later record resets incarnation to 0 (burn or balance-preserving
	// alike), matching core self-destruct's explicit incarnation reset.
	if !f.hasIncarnation && destructed {
		f.incarnation, f.hasIncarnation = 0, true
	}
	return f
}

// applySubFieldWrites overlays the version-map account fields for addr at txIdx onto
// account through the single interpreter (accountFloorsAt), so the self-destruct /
// revival semantics — a destruct wipes nonce and code hash — are decided in one place.
func (vm *VersionMap) applySubFieldWrites(addr accounts.Address, txIdx int, account *accounts.Account) {
	f := vm.accountFloorsAt(addr, txIdx)
	if f.hasBalance {
		account.Balance = f.balance
	}
	if f.hasNonce {
		account.Nonce = f.nonce
	}
	if f.hasIncarnation {
		account.Incarnation = f.incarnation
	}
	if f.hasCodeHash {
		account.CodeHash = f.codeHash
	}
}

// lifecycleVerdict is accountLifecycleAt's result folded into a floor read so the
// read path resolves both in one lock-free pass.
type lifecycleVerdict struct {
	state        AccountLifecycleState
	canonicalVer Version
	destroyedAt  int
	wipeInc      Incarnation
	// createdAt is the latest contract creation below the read, or UnknownDep. A creation
	// replaces the account's storage without writing the old slots. createInc is -1 while
	// the creation is in flight.
	createdAt int
	createInc Incarnation
}

// readFloorLife is readFloor that also returns the account lifecycle verdict,
// computed in the SAME lock-free pass. A storage/code read that needs the wipe verdict
// (post-SELFDESTRUCT staleness) takes one lock instead of two. A never-written
// account (no entry) reports LifecycleLive without locking.
func readFloorLife[T any](vm *VersionMap, addr accounts.Address, txIdx int, sel func(*AccountEntry) *cellStore[T]) (val T, res ReadResult, ok bool, life lifecycleVerdict) {
	res.depIdx = UnknownDep
	res.incarnation = -1
	life.state = LifecycleLive
	life.createdAt = UnknownDep
	if vm == nil {
		return val, res, false, life
	}
	e := vm.load(addr)
	if e == nil {
		return val, res, false, life
	}
	life.state, life.canonicalVer, life.destroyedAt, life.wipeInc = accountLifecycleLocked(e, txIdx, false)
	if e.AccountValues.Len() > 0 {
		e.AccountValues.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
			if v.deleted() {
				return true
			}
			if !v.Value.createContract {
				return true
			}
			life.createdAt, life.createInc = k, -1
			if v.settled() {
				life.createInc = v.loadInc()
			}
			return false
		})
	}
	cells := sel(e)
	if cells == nil {
		return val, res, false, life
	}
	fk := UnknownDep
	var fv *WriteCell[T]
	cells.Descend(txIdx-1, func(k int, v *WriteCell[T]) bool {
		if v.deleted() {
			return true
		}
		fk, fv = k, v
		return false
	})
	if fk == UnknownDep || fv == nil {
		return val, res, false, life
	}
	res.depIdx = fk
	res.valStatus = fv.valStatus
	if fv.accSource == AccountFromBAL {
		res.flags |= readFromBAL
	}
	inc, flag := fv.loadState()
	switch flag {
	case FlagDone:
		res.incarnation = inc
	case FlagValidated:
		res.incarnation = inc
		res.flags |= readValidated
	case FlagEstimate:
	default:
		panic("unknown flag value")
	}
	return fv.Value, res, true, life
}

// ReadStorageLife is ReadStorage folded with the lifecycle verdict (one lock-free pass).
func (vm *VersionMap) ReadStorageLife(addr accounts.Address, key accounts.StorageKey, txIdx int) (uint256.Int, ReadResult, bool, lifecycleVerdict) {
	val, res, ok, life := readFloorLife(vm, addr, txIdx, func(e *AccountEntry) *cellStore[uint256.Int] {
		cs, _ := e.Storage.Load(key)
		return cs
	})
	if ok {
		return val, res, true, life
	}
	if ov, seeded := vm.LoadOriginStorage(addr, key); seeded {
		return ov, ReadResult{depIdx: originIndex}, true, life
	}
	return val, res, false, life
}

// ReadNonceLife is ReadNonce folded with the lifecycle verdict (one lock-free pass).
func (vm *VersionMap) ReadNonceLife(addr accounts.Address, txIdx int) (uint64, ReadResult, bool, lifecycleVerdict) {
	return readFloorLife(vm, addr, txIdx, func(e *AccountEntry) *cellStore[uint64] { return &e.Nonce })
}

// ReadCodeLife is ReadCode folded with the lifecycle verdict (one lock-free pass).
func (vm *VersionMap) ReadCodeLife(addr accounts.Address, txIdx int) (accounts.Code, ReadResult, bool, lifecycleVerdict) {
	return readFloorLife(vm, addr, txIdx, func(e *AccountEntry) *cellStore[accounts.Code] { return &e.Code })
}

// ReadCodeSizeLife is ReadCodeSize folded with the lifecycle verdict (one lock-free pass).
func (vm *VersionMap) ReadCodeSizeLife(addr accounts.Address, txIdx int) (int, ReadResult, bool, lifecycleVerdict) {
	return readFloorLife(vm, addr, txIdx, func(e *AccountEntry) *cellStore[int] { return &e.CodeSize })
}

func (vm *VersionMap) ReadAccountValues(addr accounts.Address, txIdx int) (*accounts.Account, ReadResult, bool) {
	// Only RECORD cells (account != nil) are ValuesPath reads: a destruct writes an
	// account==nil marker to carry the selfDestruct fact, which the ValuesPath read and
	// its validation must not treat as a concrete record write (it reads as "no record,
	// destroyed", resolved via the lifecycle rather than a checkVersion against the marker).
	val, res, ok := readFloorRecord(vm, addr, txIdx)
	if ok {
		return val.toAccount(), res, true
	}
	// Origin fallback: the pre-block committed account lives in the lock-free origin layer at
	// originIndex (immutable), not as a cell. Resolving it here keeps reads and ValidateVersion
	// (which calls this via ReadStatus) consistent without taking the account's e.mu.
	if oacc, seeded := vm.LoadOriginAccount(addr); seeded {
		return oacc, ReadResult{depIdx: originIndex}, true
	}
	return val.toAccount(), res, false
}

// readFloorRecord is readFloor over e.AccountValues restricted to record cells
// (account != nil); account==nil destruct/lifecycle markers are skipped.
func readFloorRecord(vm *VersionMap, addr accounts.Address, txIdx int) (val accountValues, res ReadResult, ok bool) {
	res.depIdx = UnknownDep
	res.incarnation = -1
	if vm == nil {
		return val, res, false
	}
	e := vm.load(addr)
	if e == nil {
		return val, res, false
	}
	if e.AccountValues.Len() == 0 {
		return val, res, false
	}
	fk := UnknownDep
	var fv *WriteCell[accountValues]
	e.AccountValues.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		// Skip a pure lifecycle marker (a destruct / create-contract fact with no record),
		// but not an in-flight record whose account value has not arrived yet (account nil,
		// no lifecycle fact): that one is a real ValuesPath write to version-check against.
		if v.Value.IsNil() && (v.Value.selfDestruct || v.Value.createContract) {
			return true
		}
		// Skip a relative balance delta: it is a credit/debit on the balance, not an account
		// record. The record read resolves existence/nonce/codehash from the real floor below it;
		// the balance read adds the delta (RelativeBalanceDelta) onto that floor's balance.
		if v.Value.balanceType != BalanceAbsolute {
			return true
		}
		fk, fv = k, v
		return false
	})
	if fk == UnknownDep || fv == nil {
		return val, res, false
	}
	res.depIdx = fk
	res.valStatus = fv.valStatus
	if fv.accSource == AccountFromBAL {
		res.flags |= readFromBAL
	}
	inc, flag := fv.loadState()
	switch flag {
	case FlagDone:
		res.incarnation = inc
	case FlagValidated:
		res.incarnation = inc
		res.flags |= readValidated
	case FlagEstimate:
	default:
		panic("unknown flag value")
	}
	return fv.Value, res, true
}

func (vm *VersionMap) ReadSelfDestruct(addr accounts.Address, txIdx int) (bool, ReadResult, bool) {
	val, res, ok := readFloorLifecycle(vm, addr, txIdx)
	return val.selfDestruct, res, ok
}

// readFloorLifecycle descends the account-values cells like readFloor but skips a relative balance
// record (account != nil, balanceType != absolute): a blind-credit delta carrier is not a lifecycle
// cell, so a self-destruct read must resolve against the real lifecycle floor (marker, absolute
// record or committed origin) below it rather than mistaking the delta for an in-flight destruct.
func readFloorLifecycle(vm *VersionMap, addr accounts.Address, txIdx int) (val accountValues, res ReadResult, ok bool) {
	res.depIdx = UnknownDep
	res.incarnation = -1
	if vm == nil {
		return val, res, false
	}
	e := vm.load(addr)
	if e == nil {
		return val, res, false
	}
	fk := UnknownDep
	var fv *WriteCell[accountValues]
	e.AccountValues.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if !v.Value.IsNil() && v.Value.balanceType != BalanceAbsolute {
			return true
		}
		fk, fv = k, v
		return false
	})
	if fk == UnknownDep || fv == nil {
		return val, res, false
	}
	res.depIdx = fk
	res.valStatus = fv.valStatus
	if fv.accSource == AccountFromBAL {
		res.flags |= readFromBAL
	}
	inc, flag := fv.loadState()
	switch flag {
	case FlagDone:
		res.incarnation = inc
	case FlagValidated:
		res.incarnation = inc
		res.flags |= readValidated
	case FlagEstimate:
	default:
		panic("unknown flag value")
	}
	return fv.Value, res, true
}

func (vm *VersionMap) ReadBalance(addr accounts.Address, txIdx int) (uint256.Int, ReadResult, bool) {
	return readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[uint256.Int] { return &e.Balance })
}

// RelativeBalanceDelta sums the relative balance deltas recorded on addr's account records below
// txIdx. An account is relative XOR absolute (a value read latches it absolute), so when ok the
// caller resolves original balance + credit − debit; when !ok the balance is the normal absolute
// cell. Only account.Balance of a relative record is the delta (the other fields are not a record).
// dep is the highest contributing record's txIndex, the ordinary read dependency the caller records;
// inFlight is true when a contributing record is still an Estimate, so the caller pauses on it like
// any in-flight read. Delta vs absolute is irrelevant to validation — this is a balance dependency.
func (vm *VersionMap) RelativeBalanceDelta(addr accounts.Address, txIdx, lowerBound int) (credit, debit uint256.Int, dep int, inFlight, ok bool) {
	dep = UnknownDep
	if vm == nil {
		return credit, debit, dep, false, false
	}
	e := vm.load(addr)
	if e == nil {
		return credit, debit, dep, false, false
	}
	e.AccountValues.Descend(txIdx-1, func(k int, c *WriteCell[accountValues]) bool {
		// Stop at the resolved base floor: records at or below it are already folded into base
		// (an in-block absolute balance write read-modified-wrote them in; committed base uses a
		// negative sentinel floor, so all relative records are above it).
		if k <= lowerBound {
			return false
		}
		if c.deleted() || c.Value.IsNil() {
			return true
		}
		switch c.Value.balanceType {
		case BalanceCredit:
			credit.Add(&credit, &c.Value.balance)
		case BalanceDebit:
			debit.Add(&debit, &c.Value.balance)
		default:
			// An absolute account record is the resolved tx-origin barrier: it already folded in
			// every delta below it, so the matching e.Balance cell at this tx is the resolve base.
			// Stop — summing past it would double-count.
			return false
		}
		if !ok {
			dep = k
		}
		ok = true
		if _, flag := c.loadState(); flag == FlagEstimate {
			inFlight = true
		}
		return true
	})
	return credit, debit, dep, inFlight, ok
}

func (vm *VersionMap) ReadNonce(addr accounts.Address, txIdx int) (uint64, ReadResult, bool) {
	return readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[uint64] { return &e.Nonce })
}

func (vm *VersionMap) ReadCode(addr accounts.Address, txIdx int) (accounts.Code, ReadResult, bool) {
	return readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[accounts.Code] { return &e.Code })
}

func (vm *VersionMap) ReadCodeHash(addr accounts.Address, txIdx int) (accounts.CodeHash, ReadResult, bool) {
	return readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[accounts.CodeHash] { return &e.CodeHash })
}

// ReadCodeHashLife is ReadCodeHash folded with the lifecycle verdict (one lock-free pass), so a
// stale code-hash cell below an in-block destruct is recognised as wiped even when a later
// revival record hides the destruct from the latest-only ReadSelfDestruct floor.
func (vm *VersionMap) ReadCodeHashLife(addr accounts.Address, txIdx int) (accounts.CodeHash, ReadResult, bool, lifecycleVerdict) {
	return readFloorLife(vm, addr, txIdx, func(e *AccountEntry) *cellStore[accounts.CodeHash] { return &e.CodeHash })
}

func (vm *VersionMap) ReadCodeSize(addr accounts.Address, txIdx int) (int, ReadResult, bool) {
	return readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[int] { return &e.CodeSize })
}

// ReadCreateContract reports whether addr was created at or below txIdx. createContract is
// sticky: a later destruct marker (createContract false) must not shadow an earlier create,
// which the block access list and fee finalization still need — so this scans for the highest
// createContract cell rather than reading the floor.
func (vm *VersionMap) ReadCreateContract(addr accounts.Address, txIdx int) (bool, ReadResult, bool) {
	var res ReadResult
	if vm == nil {
		return false, res, false
	}
	e := vm.load(addr)
	if e == nil {
		return false, res, false
	}
	if e.AccountValues.Len() == 0 {
		return false, res, false
	}
	fk := UnknownDep
	var fv *WriteCell[accountValues]
	e.AccountValues.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if !v.Value.createContract {
			return true
		}
		fk, fv = k, v
		return false
	})
	if fk == UnknownDep || fv == nil {
		return false, res, false
	}
	res.depIdx = fk
	res.valStatus = fv.valStatus
	if fv.accSource == AccountFromBAL {
		res.flags |= readFromBAL
	}
	inc, flag := fv.loadState()
	switch flag {
	case FlagDone:
		res.incarnation = inc
	case FlagValidated:
		res.incarnation = inc
		res.flags |= readValidated
	}
	return true, res, true
}

func (vm *VersionMap) ReadStorage(addr accounts.Address, key accounts.StorageKey, txIdx int) (uint256.Int, ReadResult, bool) {
	val, res, ok := readFloor(vm, addr, txIdx, func(e *AccountEntry) *cellStore[uint256.Int] {
		cs, _ := e.Storage.Load(key)
		return cs
	})
	if ok {
		return val, res, true
	}
	// Origin fallback: pre-block committed slot value at originIndex (immutable), lock-free.
	if ov, seeded := vm.LoadOriginStorage(addr, key); seeded {
		return ov, ReadResult{depIdx: originIndex}, true
	}
	return val, res, false
}

// ReadStatus returns a path's read outcome for callers that need only version/status
// (the validator, revival checks), dispatching to the typed ReadX and discarding the value.
func (vm *VersionMap) ReadStatus(addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int) ReadResult {
	var res ReadResult
	switch path {
	case ValuesPath:
		_, res, _ = vm.ReadAccountValues(addr, txIdx)
	case BalancePath:
		_, res, _ = vm.ReadBalance(addr, txIdx)
	case NoncePath:
		_, res, _ = vm.ReadNonce(addr, txIdx)
	case CodePath:
		_, res, _ = vm.ReadCode(addr, txIdx)
	case CodeHashPath:
		_, res, _ = vm.ReadCodeHash(addr, txIdx)
	case CodeSizePath:
		_, res, _ = vm.ReadCodeSize(addr, txIdx)
	case SelfDestructPath:
		_, res, _ = vm.ReadSelfDestruct(addr, txIdx)
	case CreateContractPath:
		_, res, _ = vm.ReadCreateContract(addr, txIdx)
	case StoragePath:
		_, res, _ = vm.ReadStorage(addr, key, txIdx)
	default:
		panic(fmt.Errorf("ReadStatus: unknown path %v", path))
	}
	return res
}

// LatestTxIndex returns the largest TxIndex (≤ txIdxLimit) with a write for (addr, path,
// key), ok=false when none. Used to detect account revival after a SelfDestruct.
func (vm *VersionMap) LatestTxIndex(addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdxLimit int) (int, bool) {
	if vm == nil {
		return 0, false
	}
	e := vm.load(addr)
	if e == nil {
		return 0, false
	}

	fk := UnknownDep
	switch path {
	case ValuesPath:
		if e.AccountValues.Len() > 0 {
			e.AccountValues.Descend(txIdxLimit, func(k int, v *WriteCell[accountValues]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case SelfDestructPath:
		if e.AccountValues.Len() > 0 {
			e.AccountValues.Descend(txIdxLimit, func(k int, v *WriteCell[accountValues]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case BalancePath:
		if e.Balance.Len() > 0 {
			e.Balance.Descend(txIdxLimit, func(k int, v *WriteCell[uint256.Int]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case NoncePath:
		if e.Nonce.Len() > 0 {
			e.Nonce.Descend(txIdxLimit, func(k int, v *WriteCell[uint64]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case CodePath:
		if e.Code.Len() > 0 {
			e.Code.Descend(txIdxLimit, func(k int, v *WriteCell[accounts.Code]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case CodeHashPath:
		if e.CodeHash.Len() > 0 {
			e.CodeHash.Descend(txIdxLimit, func(k int, v *WriteCell[accounts.CodeHash]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case CodeSizePath:
		if e.CodeSize.Len() > 0 {
			e.CodeSize.Descend(txIdxLimit, func(k int, v *WriteCell[int]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	case CreateContractPath:
		if e.AccountValues.Len() > 0 {
			e.AccountValues.Descend(txIdxLimit, func(k int, v *WriteCell[accountValues]) bool {
				if v.deleted() {
					return true
				}
				if !v.Value.createContract {
					return true
				}
				fk = k
				return false
			})
		}
	case StoragePath:
		if cells, ok := e.Storage.Load(key); ok {
			cells.Descend(txIdxLimit, func(k int, v *WriteCell[uint256.Int]) bool {
				if v.deleted() {
					return true
				}
				fk = k
				return false
			})
		}
	default:
		return 0, false
	}
	if fk == UnknownDep {
		return 0, false
	}
	return fk, true
}

// AccountLifecycleState enumerates an account's existence at a txIdx, resolved once so
// readers, validation and the create decision branch on the same verdict.
type AccountLifecycleState uint8

const (
	// LifecycleLive: no Done SelfDestruct=true in effect at txIdx.
	LifecycleLive AccountLifecycleState = iota
	// LifecycleAbsent: destroyed with no revival above it; a pre-block base read is not stale.
	LifecycleAbsent
	// LifecycleRevived: destroyed but re-created above the destruct; storage on/before the
	// destruct is wiped and stale base reads are invalidated. EIP-8246 balance-preserve is
	// not resolved here — only a fork-aware caller can decide whether the account still exists.
	LifecycleRevived
)

// AccountLifecycleAt resolves an account's lifecycle in one pass: the state, the canonical version dependent reads must anchor on, and the destruct (wipe) TxIndex.
func (vm *VersionMap) AccountLifecycleAt(addr accounts.Address, txIdx int) (state AccountLifecycleState, canonicalVer Version, destroyedAt int, wipeInc Incarnation) {
	return vm.accountLifecycleAt(addr, txIdx, false)
}

// ResolvedAccountLifecycleAt counts only sealed (Done) revival writes. Anything
// above a destruct that is still revertible may be withdrawn, so validation must
// not take it as proof the account came back; the read path wants the opposite
// and uses AccountLifecycleAt.
func (vm *VersionMap) ResolvedAccountLifecycleAt(addr accounts.Address, txIdx int) (state AccountLifecycleState, canonicalVer Version, destroyedAt int, wipeInc Incarnation) {
	return vm.accountLifecycleAt(addr, txIdx, true)
}

func (vm *VersionMap) accountLifecycleAt(addr accounts.Address, txIdx int, resolvedRevivalsOnly bool) (state AccountLifecycleState, canonicalVer Version, destroyedAt int, wipeInc Incarnation) {
	if vm == nil {
		return LifecycleLive, Version{}, 0, 0
	}
	e := vm.load(addr)
	if e == nil {
		return LifecycleLive, Version{}, 0, 0
	}
	// One lock-free pass for the whole verdict; a mid-flush torn view only costs an OCC re-exec.
	return accountLifecycleLocked(e, txIdx, resolvedRevivalsOnly)
}

// accountLifecycleLocked computes the lifecycle verdict for an already-loaded
// entry; reads it lock-free via the published cell snapshots. Lets a floor read fold the lifecycle
// check into its own lock instead of taking e.mu a second time.
func accountLifecycleLocked(e *AccountEntry, txIdx int, resolvedRevivalsOnly bool) (state AccountLifecycleState, canonicalVer Version, destroyedAt int, wipeInc Incarnation) {
	if e.AccountValues.Len() == 0 {
		return LifecycleLive, Version{}, 0, 0
	}

	// The ValuesPath cell carries the whole-account lifecycle: a create writes a record
	// (account != nil, selfDestruct false); a destruct writes a marker (selfDestruct true);
	// same-tx create+destruct writes one cell that is both. So the latest lifecycle event is
	// the latest ValuesPath cell, the destruct is selfDestruct true, and a revival is a record
	// (account != nil) above the destruct — highestBelowRecord, so a destruct marker is not
	// itself read as a revival.
	var latest *WriteCell[accountValues]
	var latestIdx int
	haveLatest := false
	wiped := false
	e.AccountValues.Descend(txIdx-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if !haveLatest {
			latest, latestIdx, haveLatest = v, k, true
		}
		// A validated (pre-seal) self-destruct is as authoritative as a Done one:
		// the read side (readSelfDestructMemo→resolved) already treats it as a
		// destruct, so this single lifecycle authority must too, or the two disagree
		// on a validated destruct and a wiped-slot read never settles.
		if v.settled() && v.Value.selfDestruct {
			destroyedAt, wipeInc, wiped = k, v.loadInc(), true
			return false
		}
		return true
	})
	if !wiped {
		return LifecycleLive, Version{}, 0, 0
	}
	if latest.settled() {
		canonicalVer = Version{TxIndex: latestIdx, Incarnation: latest.loadInc()}
	} else {
		canonicalVer = Version{TxIndex: destroyedAt, Incarnation: wipeInc}
	}

	revivalLimit := txIdx - 1
	if hi, ok := highestBelowRecord(&e.AccountValues, revivalLimit, resolvedRevivalsOnly); ok && hi >= destroyedAt {
		if c, _ := e.AccountValues.Get(hi); hi > destroyedAt || c.accSource != AccountFromBAL {
			return LifecycleRevived, canonicalVer, destroyedAt, wipeInc
		}
	}
	if hi, ok := highestBelow(&e.Balance, revivalLimit, resolvedRevivalsOnly); ok && hi > destroyedAt {
		return LifecycleRevived, canonicalVer, destroyedAt, wipeInc
	}
	if hi, ok := highestBelow(&e.Nonce, revivalLimit, resolvedRevivalsOnly); ok && hi > destroyedAt {
		return LifecycleRevived, canonicalVer, destroyedAt, wipeInc
	}
	if hi, ok := highestBelow(&e.CodeHash, revivalLimit, resolvedRevivalsOnly); ok && hi > destroyedAt {
		return LifecycleRevived, canonicalVer, destroyedAt, wipeInc
	}
	return LifecycleAbsent, canonicalVer, destroyedAt, wipeInc
}

// highestBelow returns the largest TxIndex ≤ limit present in cells, if any. The
// caller must hold the owning AccountEntry's lock.
func highestBelow[T any](cells *cellStore[T], limit int, resolvedOnly bool) (int, bool) {
	if cells == nil {
		return 0, false
	}
	hi, ok := 0, false
	cells.Descend(limit, func(k int, v *WriteCell[T]) bool {
		if v.deleted() {
			return true
		}
		// Only Done proves a lasting revival: a Validated cell is still revertible
		// until the in-order seal, and withdrawing it re-validates its own readers,
		// not the ValuesPath reader this verdict serves.
		if resolvedOnly && v.loadFlag() != FlagDone {
			return true
		}
		hi, ok = k, true
		return false
	})
	return hi, ok
}

// highestBelowRecord is highestBelow restricted to ValuesPath cells that hold an actual
// account record (account != nil). A destruct marker (account == nil) is skipped, so a
// revival check is not fooled by the destruct's own marker cell.
func highestBelowRecord(cells *cellStore[accountValues], limit int, resolvedOnly bool) (int, bool) {
	if cells == nil {
		return 0, false
	}
	hi, ok := 0, false
	cells.Descend(limit, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if v.Value.IsNil() {
			return true
		}
		if resolvedOnly && v.loadFlag() != FlagDone {
			return true
		}
		hi, ok = k, true
		return false
	})
	return hi, ok
}

// FindDoneSelfDestructInRange returns the version of the highest Done
// SelfDestruct write with lo <= TxIdx < hi whose value == target, if any. It
// finds an in-block SELFDESTRUCT even when a later revival (SelfDestruct=false)
// hides it from latest-only ReadSelfDestruct.
func (vm *VersionMap) FindDoneSelfDestructInRange(addr accounts.Address, lo, hi int, target bool) (Version, bool) {
	if vm == nil || hi <= lo {
		return Version{}, false
	}
	e := vm.load(addr)
	if e == nil {
		return Version{}, false
	}
	return findDoneSelfDestructLocked(e, lo, hi, target)
}

// selfDestructInRange is FindDoneSelfDestructInRange but also counts a Validated
// (pre-seal) destruct as authoritative, matching accountLifecycleLocked. wipedCommitted
// uses it so a code / code-size read is invalidated by an in-flight destruct that wiped
// it before this tx — a Done-only scan misses the pre-seal destruct and the stale read
// commits. The validator's wiped-code check and the BAL cold-storage exemption both rely
// on this wider authority.
func (vm *VersionMap) selfDestructInRange(addr accounts.Address, lo, hi int, target bool) (Version, bool) {
	if vm == nil || hi <= lo {
		return Version{}, false
	}
	e := vm.load(addr)
	if e == nil {
		return Version{}, false
	}
	if e.AccountValues.Len() == 0 {
		return Version{}, false
	}
	var ver Version
	found := false
	e.AccountValues.Descend(hi-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if k < lo {
			return false
		}
		if v.settled() && v.Value.selfDestruct == target {
			ver = Version{TxIndex: k, Incarnation: v.loadInc()}
			found = true
			return false
		}
		return true
	})
	return ver, found
}

// findDoneSelfDestructLocked is the destruct scan every consumer shares, for
// callers already holding e.mu. Estimate cells do not count: a verdict drawn from
// one is published before the round that retracts it, and the reconstruction
// readers consume it there without recording a read.
func findDoneSelfDestructLocked(e *AccountEntry, lo, hi int, target bool) (Version, bool) {
	if e.AccountValues.Len() == 0 || hi <= lo {
		return Version{}, false
	}
	var ver Version
	found := false
	e.AccountValues.Descend(hi-1, func(k int, v *WriteCell[accountValues]) bool {
		if v.deleted() {
			return true
		}
		if k < lo {
			return false
		}
		if v.loadFlag() == FlagDone && v.Value.selfDestruct == target {
			ver = Version{TxIndex: k, Incarnation: v.loadInc()}
			found = true
			return false
		}
		return true
	})
	return ver, found
}

// IsNetAbsent reports whether the account reads as gone at txIdx (LifecycleAbsent; see AccountLifecycleAt).
func (vm *VersionMap) IsNetAbsent(addr accounts.Address, txIdx int) bool {
	state, _, _, _ := vm.AccountLifecycleAt(addr, txIdx)
	return state == LifecycleAbsent
}

// AccountLifecycleWithDestructDep is AccountLifecycleAt plus, unless the account is absent, the index
// of a destruct below txIdx that the verdict did not count as settled, or UnknownDep. Both come from
// one lock and one flag load per cell: a mark can move the destruct's flag between two separate probes.
func (vm *VersionMap) AccountLifecycleWithDestructDep(addr accounts.Address, txIdx int) (state AccountLifecycleState, dep int) {
	if vm == nil {
		return LifecycleLive, UnknownDep
	}
	e := vm.load(addr)
	if e == nil {
		return LifecycleLive, UnknownDep
	}
	state, _, _, _ = accountLifecycleLocked(e, txIdx, false)
	if state == LifecycleAbsent {
		return state, UnknownDep
	}
	fk, fv := floorCell(&e.AccountValues, txIdx)
	// A settled destruct that a live verdict did not count was still in flight when the verdict ran.
	if fv != nil && (!fv.settled() || state == LifecycleLive && fv.Value.selfDestruct) {
		return state, fk
	}
	return state, UnknownDep
}

// destructKeptBalance reports whether the destruct at destructTxIndex kept a non-zero balance
// (EIP-8246), so that the account survived it although the destruct dropped its record. A balance
// that is still an estimate is not a verdict yet, so it counts as kept.
func (vm *VersionMap) destructKeptBalance(addr accounts.Address, destructTxIndex int) bool {
	bal, res, ok := vm.ReadBalance(addr, destructTxIndex+1)
	return ok && (!res.resolved() || res.ValStatus() != ValueDeleted && !bal.IsZero())
}

// netAbsentDestruct reports whether a lower tx left addr net-absent via create+self-destruct with no revival above it, so a base read of it is not stale (see IsNetAbsent).
func (vm *VersionMap) netAbsentDestruct(addr accounts.Address, txIndex int) bool {
	destructed, sdRR, ok := vm.ReadSelfDestruct(addr, txIndex)
	if !ok || !destructed || (!sdRR.resolved() && sdRR.Status() != MVReadResultDependency) {
		return false
	}
	destructTxIndex := sdRR.DepIdx()
	revivalLimit := txIndex - 1
	if hi, ok := vm.LatestTxIndex(addr, ValuesPath, accounts.NilKey, revivalLimit); ok && hi > destructTxIndex {
		return false
	}
	for _, p := range [...]AccountPath{BalancePath, NoncePath, CodeHashPath} {
		if hi, ok := vm.LatestTxIndex(addr, p, accounts.NilKey, revivalLimit); ok && hi > destructTxIndex {
			return false
		}
	}
	// EIP-8246: a self-destruct may preserve a non-zero balance/nonce, keeping the account
	// alive as balance-only. That preserve is written in the destruct tx itself, so the
	// strictly-above revival checks miss it — the account is not net-absent.
	if bal, _, ok := vm.ReadBalance(addr, txIndex); ok && !bal.IsZero() {
		return false
	}
	if nonce, _, ok := vm.ReadNonce(addr, txIndex); ok && nonce != 0 {
		return false
	}
	return true
}

// flushCell keeps the cell's incarnation when a re-execution flushes an equal value at
// the same txIndex, so readers bound to it stay valid. A reincarnated account always
// re-versions: across a removal an equal value does not mean an unchanged state.
// ResolveRelativeBalance resolves a relative balance write to its absolute version-map value: the
// floor balance (resolved just below the write) plus the delta on a credit, minus it on a debit.
// The version-map cell is always absolute (R9); this is the single fold the apply path records.
// ok is false only when a debit underflows the settled floor — the deferred sufficiency check
// failing — which the apply path turns into a re-execution of the tx against the settled balance.
func ResolveRelativeBalance(floor, delta uint256.Int, increase bool) (out uint256.Int, ok bool) {
	if increase {
		out.Add(&floor, &delta)
		return out, true
	}
	_, underflow := out.SubOverflow(&floor, &delta)
	return out, !underflow
}

func flushCell[T any](vm *VersionMap, e *AccountEntry, cells *cellStore[T], addr accounts.Address, path AccountPath, vw *VersionedWrite[T], flag statusFlag, eq func(a, b T) bool, destructed bool) {
	if !destructed {
		if ci, ok := cells.Get(vw.Version.TxIndex); ok && eq(ci.Value, vw.Val) {
			// Equal-value re-execution: keep the value and incarnation (version-identical, so
			// readers bound to it stay valid), update only status/source and apply the flag.
			// Publish a fresh cell rather than mutate the live one so a lock-free reader never
			// observes a torn payload.
			nc := cells.newCell()
			nc.Value, nc.valStatus, nc.accSource = ci.Value, vw.valStatus, AccountFromBase
			nc.state.Store(ci.state.Load())
			nc.setFlagUnlessDone(flag)
			cells.Set(vw.Version.TxIndex, nc)
			vw.bind(e, nc)
			return
		}
	}
	cell := putCell(vm, cells, addr, path, vw.Version.TxIndex, vw.Version.Incarnation, flag, vw.Val, vw.valStatus)
	vw.bind(e, cell)
}

// doneDestruct reports whether cells hold a Done destruct at txIdx.
func doneDestruct(cells *cellStore[accountValues], txIdx int) bool {
	if cells == nil {
		return false
	}
	c, ok := cells.Get(txIdx)
	return ok && c.Value.selfDestruct && c.loadFlag() == FlagDone
}

// noOpBind reports whether flushing vw would leave its cell unchanged — flushCell would take
// its no-bump branch and the in-place flag/valStatus update would itself be a no-op — and binds
// vw to that cell. Caller holds the entry's read lock. Mirrors flushCell so skipping the flush
// is behavior-identical to performing it.
func noOpBind[T any](e *AccountEntry, cells *cellStore[T], vw *VersionedWrite[T], flag statusFlag, eq func(a, b T) bool) bool {
	if cells == nil {
		return false
	}
	ci, ok := cells.Get(vw.Version.TxIndex)
	if !ok || !eq(ci.Value, vw.Val) || ci.valStatus != vw.valStatus || ci.accSource != AccountFromBase {
		return false
	}
	if flag == flagSeeded {
		if !ci.seeded() {
			return false
		}
	} else if f := ci.loadFlag(); f != flag && !(f == FlagDone && flag == FlagEstimate) {
		return false
	}
	vw.bind(e, ci)
	return true
}

// flushAllNoOp reports whether every write this tx made to addr is already present, so the
// per-tx flush can be skipped without taking the write lock (and thus without parking the
// concurrent readers on a hot pre-seeded account). A net-zero storage write (ValueUnchanged)
// is omitted from the BAL and folded away by StorageChanges, so it is never materialized and
// counts as already-present, unless an earlier run of the tx left a cell the flush resets or removes.
// Only createContract and selfDestruct force the slow path.
// Caller holds e's read lock; only used on the BAL fast path.
func flushAllNoOp(e *AccountEntry, writes *WriteSet, addr accounts.Address, flag statusFlag) bool {
	if vw, ok := writes.accountValues[addr]; ok && (vw.Val.selfDestruct || vw.Val.createContract) {
		return false
	}
	if vw, ok := writes.code[addr]; ok && !noOpBind(e, &e.Code, vw, flag, eqCode) {
		return false
	}
	if vw, ok := writes.codeSize[addr]; ok && !noOpBind(e, &e.CodeSize, vw, flag, eqInt) {
		return false
	}
	if vw, ok := writes.accountValues[addr]; ok && !noOpBind(e, &e.AccountValues, vw, flag, eqAccountValues) {
		return false
	}
	if vw, ok := writes.balance[addr]; ok && !noOpBind(e, &e.Balance, vw, flag, eqUint256) {
		return false
	}
	if vw, ok := writes.nonce[addr]; ok && !noOpBind(e, &e.Nonce, vw, flag, eqUint64) {
		return false
	}
	if vw, ok := writes.codeHash[addr]; ok && !noOpBind(e, &e.CodeHash, vw, flag, eqCodeHash) {
		return false
	}
	if inner, ok := writes.storage[addr]; ok {
		for key, vw := range inner {
			cells, _ := e.Storage.Load(key)
			if vw.valStatus == ValueUnchanged {
				if cells != nil {
					if c, ok := cells.Get(vw.Version.TxIndex); ok && c.loadFlag() != FlagDone {
						return false
					}
				}
				continue
			}
			if !noOpBind(e, cells, vw, flag, eqUint256) {
				return false
			}
		}
	}
	return true
}

// FlushWrites routes a tx's typed write collections into the version map. Each
// cell is positioned by the write's (txIndex, incarnation), so the loop order is irrelevant.
func (vm *VersionMap) FlushWrites(writes *WriteSet, complete bool) {
	if writes == nil {
		return
	}
	flag := flagFor(complete)
	// Flush per account under that account's lock so all of a tx's writes to one account
	// become visible atomically. Cross-account partial visibility is resolved by
	// commit-time ValidateVersion.
	seen := make(map[accounts.Address]struct{})
	wtx, stamped := 0, false
	defer func() {
		if stamped {
			vm.mutEnd(wtx)
		}
	}()
	writes.forEachAddr(func(addr accounts.Address) {
		if _, dup := seen[addr]; dup {
			return
		}
		seen[addr] = struct{}{}
		// Check-under-RLock: on a BAL block the cells are pre-seeded, so a tx's writes are
		// usually already present. Verify that under the read lock and skip the write lock
		// entirely when nothing changes, so a flush never parks the concurrent readers on a
		// hot account. Promotes to the write lock below only when a cell actually changes.
		if vm.HasBAL && !complete {
			if e := vm.load(addr); e != nil && flushAllNoOpUnderRLock(e, writes, addr, flag) {
				return
			}
		}
		if !stamped && vm.stamps != nil {
			wtx, stamped = writes.txIndex(), true
			vm.mutBegin(wtx)
		}
		e := vm.entryOrCreate(addr)
		e.mu.Lock()
		defer e.mu.Unlock()
		// CreateAccount also writes SelfDestruct=false for a fresh address, which is no removal.
		// On a BAL block the access list seeds a removal as a Done destruct. A flush of the same
		// removal does not cross a removal, so the equal cells keep their version and stay Done.
		// The ValuesPath cell carries the whole-account lifecycle: a selfDestruct marker,
		// a create record, or a same-tx both. Derive destructed from it and publish the one
		// merged cell; there is no separate SelfDestruct/CreateContract cell to flush.
		destructed := false
		if vw, ok := writes.accountValues[addr]; ok {
			if vw.Val.selfDestruct {
				reseeded := vm.HasBAL && doneDestruct(&e.AccountValues, vw.Version.TxIndex)
				destructed = !reseeded
			} else {
				state, _, _, _ := accountLifecycleLocked(e, vw.Version.TxIndex, false)
				destructed = state != LifecycleLive
			}
			flushCell(vm, e, &e.AccountValues, addr, ValuesPath, vw, flag, eqAccountValues, destructed)
			if vw.Val.selfDestruct {
				e.destructed.Store(true)
			}
		}
		if vw, ok := writes.balance[addr]; ok {
			flushCell(vm, e, &e.Balance, addr, BalancePath, vw, flag, eqUint256, destructed)
		}
		if vw, ok := writes.nonce[addr]; ok {
			flushCell(vm, e, &e.Nonce, addr, NoncePath, vw, flag, eqUint64, destructed)
		}
		if vw, ok := writes.code[addr]; ok {
			flushCell(vm, e, &e.Code, addr, CodePath, vw, flag, eqCode, destructed)
		}
		if vw, ok := writes.codeHash[addr]; ok {
			flushCell(vm, e, &e.CodeHash, addr, CodeHashPath, vw, flag, eqCodeHash, destructed)
		}
		if vw, ok := writes.codeSize[addr]; ok {
			flushCell(vm, e, &e.CodeSize, addr, CodeSizePath, vw, flag, eqInt, destructed)
		}
		if inner, ok := writes.storage[addr]; ok {
			for key, vw := range inner {
				// On a BAL block a net-zero write is omitted from the BAL and folded away by
				// StorageChanges, so it is never materialized here (nor sealed below). The slot
				// must read as the access list seeds it, so a cell an earlier run of the tx left
				// goes back to the seed or away. Before the seal a Done cell holds the seed.
				if vm.HasBAL && vw.valStatus == ValueUnchanged {
					if cells, ok := e.Storage.Load(key); ok {
						if c, ok := cells.Get(vw.Version.TxIndex); ok && c.loadFlag() != FlagDone {
							if seed, seeded := vm.seededStorage(addr, key, vw.Version.TxIndex); seeded {
								stamped := true // the flush is stamped already
								resetCell(vm, cells, vw.Version, seed, eqUint256, &stamped)
							} else if c.setFlagUnlessDone(flagDeleted) {
								cells.Delete(vw.Version.TxIndex)
							}
						}
					}
					continue
				}
				flushCell(vm, e, e.storageSlot(key), addr, StoragePath, vw, flag, eqUint256, destructed)
			}
		}
	})
}

// flushAllNoOpUnderRLock is flushAllNoOp under the account's read lock, released before the flush takes the write lock.
func flushAllNoOpUnderRLock(e *AccountEntry, writes *WriteSet, addr accounts.Address, flag statusFlag) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return flushAllNoOp(e, writes, addr, flag)
}

// WritesAlreadySeeded reports whether ws's writes to addr match BAL seed cells no value store
// has replaced, so publishing them changed nothing a reader saw.
func (vm *VersionMap) WritesAlreadySeeded(addr accounts.Address, ws *WriteSet) bool {
	if !vm.HasBAL {
		return false
	}
	// A net-zero write has no BAL cell, and a re-run may have dropped the cell a reader saw.
	for _, vw := range ws.storage[addr] {
		if vw.valStatus == ValueUnchanged {
			return false
		}
	}
	e := vm.load(addr)
	return e != nil && flushAllNoOpUnderRLock(e, ws, addr, flagSeeded)
}

// MarkWritesComplete advances every cell named by writes from Estimate to Done, writing
// no values (each cell must already hold the write's value at its incarnation). It is the
// commit-boundary check enforcing one-value-per-version — a mismatch panics.
func (vm *VersionMap) MarkWritesComplete(writes *WriteSet) {
	vm.markWrites(writes, FlagDone, nil)
}

// MarkWritesValidated flips every cell named by writes Estimate->Validated: the tx
// validated its read-set out-of-order but is not yet sealed, so a reader continues on it
// (early break) while it stays revertible until the in-order seal. A fee recipient's cells
// are left Estimate, so readers keep pausing until the seal. calcFees credits its fee, and
// may undo its EIP-161 removal, at the same version; while its SelfDestruct cell is Estimate,
// a reader cannot tell that the destruct wipes the tx's other writes.
func (vm *VersionMap) MarkWritesValidated(writes *WriteSet, isFeeRecipient func(accounts.Address) bool) {
	vm.markWrites(writes, FlagValidated, isFeeRecipient)
}

type cellMarks struct {
	vm     *VersionMap
	flag   statusFlag
	fee    func(accounts.Address) bool
	locked map[accounts.Address]struct{}
}

func (vm *VersionMap) markWrites(writes *WriteSet, flag statusFlag, isFeeRecipient func(accounts.Address) bool) {
	if writes == nil {
		return
	}
	m := cellMarks{vm: vm, flag: flag, fee: isFeeRecipient}
	for addr, vw := range writes.accountValues {
		markCell(&m, addr, vw)
	}
	for addr, vw := range writes.balance {
		markCell(&m, addr, vw)
	}
	for addr, vw := range writes.nonce {
		markCell(&m, addr, vw)
	}
	for addr, vw := range writes.code {
		markCell(&m, addr, vw)
	}
	for addr, vw := range writes.codeHash {
		markCell(&m, addr, vw)
	}
	for addr, vw := range writes.codeSize {
		markCell(&m, addr, vw)
	}
	for addr, inner := range writes.storage {
		for _, vw := range inner {
			// Net-zero writes are never materialized on a BAL block (see FlushWrites),
			// so there is no cell to mark.
			if vm.HasBAL && vw.valStatus == ValueUnchanged {
				continue
			}
			markCell(&m, addr, vw)
		}
	}
	for addr := range m.locked {
		vm.markAccountLocked(addr, writes, flag)
	}
}

func markCell[T any](m *cellMarks, addr accounts.Address, vw *VersionedWrite[T]) {
	if m.fee != nil && m.fee(addr) {
		return
	}
	c, e := vw.cell, vw.entry
	if c == nil || e.destructed.Load() || m.vm.stamps != nil || (m.flag == FlagDone && dbg.AssertEnabled) {
		m.lock(addr)
		return
	}
	want := vw.Version.Incarnation
	if m.flag == FlagDone {
		want = -1
	}
	switch have, outcome := c.mark(want, m.flag); outcome {
	case markStale:
		panic(staleMarkMsg(have, want, addr, vw.Path, vw.Key, vw.Version.TxIndex))
	case markDeleted:
		m.lock(addr)
	}
}

func (m *cellMarks) lock(addr accounts.Address) {
	if m.locked == nil {
		m.locked = make(map[accounts.Address]struct{})
	}
	m.locked[addr] = struct{}{}
}

func (vm *VersionMap) markAccountLocked(addr accounts.Address, writes *WriteSet, flag statusFlag) {
	e := vm.load(addr)
	if e == nil {
		panic(fmt.Sprintf("mark: no entry addr=%x", addr.Value()))
	}
	e.mu.RLock()
	if e.destructed.Load() || vm.stamps != nil {
		e.mu.RUnlock()
		e.mu.Lock()
		defer e.mu.Unlock()
	} else {
		defer e.mu.RUnlock()
	}
	if vm.stamps != nil && hasLifecycleCells(e) {
		wtx := writes.txIndex()
		vm.mutBegin(wtx)
		defer vm.mutEnd(wtx)
	}
	if vw, ok := writes.accountValues[addr]; ok {
		markLocked(&e.AccountValues, addr, ValuesPath, accounts.NilKey, vw, flag)
	}
	if vw, ok := writes.balance[addr]; ok {
		markLocked(&e.Balance, addr, BalancePath, accounts.NilKey, vw, flag)
	}
	if vw, ok := writes.nonce[addr]; ok {
		markLocked(&e.Nonce, addr, NoncePath, accounts.NilKey, vw, flag)
	}
	if vw, ok := writes.code[addr]; ok {
		markLocked(&e.Code, addr, CodePath, accounts.NilKey, vw, flag)
	}
	if vw, ok := writes.codeHash[addr]; ok {
		markLocked(&e.CodeHash, addr, CodeHashPath, accounts.NilKey, vw, flag)
	}
	if vw, ok := writes.codeSize[addr]; ok {
		markLocked(&e.CodeSize, addr, CodeSizePath, accounts.NilKey, vw, flag)
	}
	if inner, ok := writes.storage[addr]; ok {
		for key, vw := range inner {
			if vm.HasBAL && vw.valStatus == ValueUnchanged {
				continue
			}
			slot, _ := e.Storage.Load(key)
			markLocked(slot, addr, StoragePath, key, vw, flag)
		}
	}
}

func markLocked[T any](cells *cellStore[T], addr accounts.Address, path AccountPath, key accounts.StorageKey, vw *VersionedWrite[T], flag statusFlag) {
	if flag == FlagDone {
		markCellComplete(cells, addr, path, key, vw.Version.TxIndex, vw.Version.Incarnation, vw.Val)
		return
	}
	markCellFlag(cells, addr, path, key, vw.Version.TxIndex, vw.Version.Incarnation, flag)
}

func deleteCell[T any](vm *VersionMap, m *cellStore[T], txIdx int, stamped *bool) {
	c, ok := m.Get(txIdx)
	if !ok {
		return
	}
	if !*stamped {
		vm.mutBegin(txIdx)
		*stamped = true
	}
	m.Delete(txIdx)
	c.mark(-1, flagDeleted)
}

func (vm *VersionMap) endDeleteStamp(txIdx int, stamped *bool) {
	if *stamped {
		vm.mutEnd(txIdx)
	}
}

// clearLifecycleCell drops a self-destruct / create-contract fact from the merged
// ValuesPath cell at txIdx (the per-path Delete of a folded lifecycle fact). When the
// cell is left a bare marker (no record and no remaining lifecycle fact) the whole cell
// is deleted; otherwise the fact is cleared in place. Reports whether a cell was present.
func (vm *VersionMap) clearLifecycleCell(e *AccountEntry, txIdx int, clear func(*accountValues), stamped *bool) bool {
	if e.AccountValues.Len() == 0 {
		return false
	}
	c, ok := e.AccountValues.Get(txIdx)
	if !ok {
		return false
	}
	v := c.Value
	clear(&v)
	if v.IsNil() && !v.selfDestruct && !v.createContract {
		deleteCell(vm, &e.AccountValues, txIdx, stamped)
		return true
	}
	if !*stamped {
		vm.mutBegin(txIdx)
		*stamped = true
	}
	// Publish a fresh cell rather than mutate the live one so a lock-free reader never tears.
	nc := e.AccountValues.newCell()
	nc.Value, nc.valStatus, nc.accSource = v, c.valStatus, c.accSource
	nc.state.Store(c.state.Load())
	e.AccountValues.Set(txIdx, nc)
	return true
}

func (vm *VersionMap) Delete(addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int, checkExists bool) {
	vm.assertUnsealed(txIdx, addr, path, key)
	e := vm.load(addr)
	if e == nil {
		if !checkExists {
			return
		}
		panic(errors.New("path must already exist"))
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	var stamped bool
	defer vm.endDeleteStamp(txIdx, &stamped)
	var hasField bool
	switch path {
	case ValuesPath:
		if e.AccountValues.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.AccountValues, txIdx, &stamped)
		}
	case SelfDestructPath:
		hasField = vm.clearLifecycleCell(e, txIdx, func(av *accountValues) { av.selfDestruct = false }, &stamped)
	case BalancePath:
		if e.Balance.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.Balance, txIdx, &stamped)
		}
	case NoncePath:
		if e.Nonce.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.Nonce, txIdx, &stamped)
		}
	case CodePath:
		if e.Code.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.Code, txIdx, &stamped)
		}
	case CodeHashPath:
		if e.CodeHash.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.CodeHash, txIdx, &stamped)
		}
	case CodeSizePath:
		if e.CodeSize.Len() > 0 {
			hasField = true
			deleteCell(vm, &e.CodeSize, txIdx, &stamped)
		}
	case CreateContractPath:
		hasField = vm.clearLifecycleCell(e, txIdx, func(av *accountValues) { av.createContract = false }, &stamped)
	case StoragePath:
		if cells, ok := e.Storage.Load(key); ok {
			hasField = true
			deleteCell(vm, cells, txIdx, &stamped)
		}
	default:
		panic(fmt.Errorf("Delete: unknown path %v", path))
	}
	if !hasField && checkExists {
		panic(errors.New("path must already exist"))
	}
}

// DropWrite removes the cell of a write that an earlier run of the tx at v.TxIndex made and its run at v
// does not make. A value the access list seeds there, or the deleted balance of a removal that seeding
// derives from it, is put back as Done instead: before the seal, a reader takes a seeded cell as the
// tx's final write and validation trusts it.
func (vm *VersionMap) DropWrite(addr accounts.Address, path AccountPath, key accounts.StorageKey, v Version) {
	if vm.HasBAL && vm.resetToSeed(addr, path, key, v) {
		return
	}
	vm.Delete(addr, path, key, v.TxIndex, false)
}

// resetToSeed restores the BAL value for this path and transaction index and
// reports whether it found one. This includes balances marked deleted by
// account removals inferred from the BAL.
func (vm *VersionMap) resetToSeed(addr accounts.Address, path AccountPath, key accounts.StorageKey, v Version) bool {
	ac := vm.balAccount(addr)
	e := vm.load(addr)
	if ac == nil || e == nil {
		return false
	}
	vm.assertUnsealed(v.TxIndex, addr, path, key)
	e.mu.Lock()
	defer e.mu.Unlock()
	var stamped bool
	defer vm.endDeleteStamp(v.TxIndex, &stamped)
	switch path {
	case BalancePath:
		if _, ok := vm.derivedRemovals[derivedRemovalKey{addr, v.TxIndex}]; ok {
			resetBalance(vm, &e.Balance, v, uint256.Int{}, ValueDeleted, &stamped)
			break
		}
		c, ok := balChangeAt(ac.BalanceChanges, func(c *types.BalanceChange) uint32 { return c.Index }, v.TxIndex)
		if !ok {
			return false
		}
		resetBalance(vm, &e.Balance, v, c.Value, ValueChanged, &stamped)
	case NoncePath:
		c, ok := balChangeAt(ac.NonceChanges, func(c *types.NonceChange) uint32 { return c.Index }, v.TxIndex)
		if !ok {
			return false
		}
		resetCell(vm, &e.Nonce, v, c.Value, eqUint64, &stamped)
	case CodePath, CodeHashPath, CodeSizePath:
		c, ok := balChangeAt(ac.CodeChanges, func(c *types.CodeChange) uint32 { return c.Index }, v.TxIndex)
		if !ok {
			return false
		}
		code := accounts.NewCode(c.Bytecode)
		if c.IsAdoption() {
			code = vm.adoptedCode[c.CodeHash].code
		}
		switch path {
		case CodePath:
			resetCell(vm, &e.Code, v, code, eqCode, &stamped)
		case CodeHashPath:
			resetCell(vm, &e.CodeHash, v, code.Hash, eqCodeHash, &stamped)
		default:
			resetCell(vm, &e.CodeSize, v, code.Len(), eqInt, &stamped)
		}
	case StoragePath:
		seed, ok := vm.seededStorage(addr, key, v.TxIndex)
		if !ok {
			return false
		}
		slot, _ := e.Storage.Load(key)
		resetCell(vm, slot, v, seed, eqUint256, &stamped)
	default:
		return false
	}
	return true
}

// resetCell sets the cell at v.TxIndex back to seed as Done. Before the seal, a Done cell already
// holds the seed. As in flushCell, a changed value takes v's incarnation, so that a reader of the
// earlier value is invalid.
func resetCell[T any](vm *VersionMap, cells *cellStore[T], v Version, seed T, eq func(a, b T) bool, stamped *bool) {
	if cells == nil {
		return
	}
	c, ok := cells.Get(v.TxIndex)
	if !ok || c.loadFlag() == FlagDone {
		return
	}
	if !*stamped {
		vm.mutBegin(v.TxIndex)
		*stamped = true
	}
	inc := c.loadInc()
	if !eq(c.Value, seed) {
		inc = v.Incarnation
	}
	nc := cells.newCell()
	nc.Value, nc.valStatus = seed, ValueChanged
	nc.setState(inc, FlagDone)
	cells.Set(v.TxIndex, nc)
}

// resetBalance is resetCell for a balance seeded with status. Readers take a deleted balance as a
// removed account, so the status counts as a change too: a flush of an equal value keeps the cell
// Done but rewrites its status.
func resetBalance(vm *VersionMap, cells *cellStore[uint256.Int], v Version, seed uint256.Int, status valueStatus, stamped *bool) {
	if cells == nil {
		return
	}
	c, ok := cells.Get(v.TxIndex)
	if !ok || c.loadFlag() == FlagDone && c.valStatus == status {
		return
	}
	if !*stamped {
		vm.mutBegin(v.TxIndex)
		*stamped = true
	}
	inc := c.loadInc()
	if !eqUint256(c.Value, seed) || c.valStatus != status {
		inc = v.Incarnation
	}
	nc := cells.newCell()
	nc.Value, nc.valStatus = seed, status
	nc.setState(inc, FlagDone)
	cells.Set(v.TxIndex, nc)
}

type VersionValidity int

func (v VersionValidity) String() string {
	switch v {
	case VersionValid:
		return "valid"
	case VersionInvalid:
		return "invalid"
	case VersionTooEarly:
		return "too early"
	case VersionStale:
		return "stale"
	default:
		return "unknown"
	}
}

const (
	VersionValid VersionValidity = iota
	VersionInvalid
	VersionTooEarly
	// VersionStale is an invalid read that does not stop ValidateReadSet. Only a checkVersion that
	// collects every stale writer returns it; an unresolved Estimate is stale only for such a callback.
	VersionStale
)

func wipedByDestruct(path AccountPath) bool {
	return path == ValuesPath || path == BalancePath || path == NoncePath || path == CodeSizePath || path == StoragePath
}

// recordOverride reports whether a field read can be served by the account record
// (ValuesPath) when the field has no cell of its own — the balance/nonce/code-hash fields the
// read path composes from the record (read_paths.go). Storage and code read straight from the
// state reader, so they are never record-served.
func recordOverride(path AccountPath) bool {
	return path == BalancePath || path == NoncePath || path == CodeHashPath
}

// liveStorageValue is the validator's storage reader. Storage is the one path that needs a
// dedicated live reader: a slot's wipe after a destruct or a creation is a lifecycle verdict
// ReadStorage alone does not carry. wipe reports whether a destruct or a creation below the
// read replaced the slot's value. Every other path validates on the plain ReadStatus result.
func liveStorageValue(vm *VersionMap, a accounts.Address, k accounts.StorageKey, tx int) (val uint256.Int, res ReadResult, ok bool, wipe slotWipe) {
	val, res, ok, life := vm.ReadStorageLife(a, k, tx)
	// Wipe-aware: a slot of a destructed account reads zero unless a post-destruct write
	// revived it, anchored on the destruct ({destroyedAt, wipeInc}) so it validates by
	// version alone — a later store above the destruct resolves here and version-mismatches.
	if life.state != LifecycleLive && !(ok && res.resolved() && res.DepIdx() > life.destroyedAt) {
		return uint256.Int{}, ReadResult{depIdx: life.destroyedAt, incarnation: life.wipeInc}, true, wipeDestruct
	}
	if storageClearedByCreate(life, ok, res.DepIdx()) {
		return uint256.Int{}, ReadResult{depIdx: life.createdAt, incarnation: life.createInc}, true, wipeCreate
	}
	return val, res, ok, wipeNone
}

type slotWipe uint8

const (
	wipeNone slotWipe = iota
	wipeDestruct
	wipeCreate
)

// storageClearedByCreate reports whether a contract creation replaced the slot after its floor
// value: the slot has no value below the read, or its value is older than the creation.
func storageClearedByCreate(life lifecycleVerdict, ok bool, slotIdx int) bool {
	return life.createdAt != UnknownDep && (!ok || slotIdx < life.createdAt)
}

func eqUint256(a, b uint256.Int) bool { return a.Eq(&b) }
func eqUint64(a, b uint64) bool       { return a == b }
func eqCodeHash(a, b accounts.CodeHash) bool {
	return a == b
}
func eqCode(a, b accounts.Code) bool { return a.Hash == b.Hash && bytes.Equal(a.Bytes, b.Bytes) }
func eqInt(a, b int) bool            { return a == b }

func eqAccount(a, b *accounts.Account) bool {
	return a != nil && b != nil && a.Equals(b)
}

// eqAccountValues is the no-op/flush comparison on the ValuesPath cell: the lifecycle
// bools must match, and the account records compare by value — two markers (both nil)
// are equal, as the old bool SelfDestruct cell compared two equal destructs.
func eqAccountValues(a, b accountValues) bool {
	return a.selfDestruct == b.selfDestruct && a.createContract == b.createContract &&
		a.balanceType == b.balanceType &&
		a.IsNil() == b.IsNil() && (a.IsNil() || (a.balance == b.balance && a.nonce == b.nonce && a.incarnation == b.incarnation && a.codeHash == b.codeHash))
}

// validateReadImpl is the recursive validation core. Cross-validate probes pass
// recursive=true: a synthetic probe carries no recorded value of its own and must not
// invalidate on a bare Done entry.
func (vm *VersionMap) validateReadImpl(txIndex int, addr accounts.Address, path AccountPath, key accounts.StorageKey, source ReadSource, version Version,
	rr ReadResult,
	checkVersion func(readVersion, writeVersion Version) VersionValidity,
	traceInvalid bool, tracePrefix string, recursive bool,
) VersionValidity {
	if !recursive && source == MapRead && wipedByDestruct(path) {
		// A field read wiped by a destruct is recorded at the destruct's version. It
		// stays valid while that destruct holds and no later write revives the field.
		if destructed, sdRR, ok := vm.ReadSelfDestruct(addr, txIndex); ok && sdRR.resolved() && destructed &&
			version.TxIndex == sdRR.DepIdx() && version.Incarnation == sdRR.Incarnation() {
			if hi, ok := vm.LatestTxIndex(addr, path, key, txIndex-1); ok && hi > version.TxIndex {
				return VersionInvalid
			}
			return VersionValid
		}
	}
	if !recursive && source == MapRead && (path == CodePath || path == CodeSizePath) {
		// A wiped code read is recorded at an in-block destruct, which a later revival
		// may hide from the latest SelfDestruct cell; only a code write above it ends it.
		if sdVer, ok := vm.selfDestructInRange(addr, version.TxIndex, version.TxIndex+1, true); ok && sdVer == version {
			if hi, ok := vm.LatestTxIndex(addr, path, key, txIndex-1); ok && hi > version.TxIndex {
				return VersionInvalid
			}
			return VersionValid
		}
	}
	valid := VersionValid
	switch rr.Status() {
	case MVReadResultDone, MVReadResultValidated:
		switch {
		case source != MapRead && recursive:
			// Synthetic cross-validate probe: the outer entry's validation covers it.
		case source != MapRead && (path != StoragePath || version == UnknownVersion):
			// No concrete version to compare (only storage carries a seeded origin). A
			// BAL-seeded Done cell is a no-op, so stays valid — unless an in-range removal
			// wiped the slot (EIP-7928 has no removal field); otherwise invalidate
			// conservatively. Concrete-version storage reads fall to checkVersion below.
			balTrusted := vm.HasBAL && path.BALSeeded()
			if balTrusted && path == StoragePath {
				if _, removed := vm.selfDestructInRange(addr, version.TxIndex+1, txIndex, true); removed {
					balTrusted = false
				}
			}
			if !balTrusted {
				valid = VersionInvalid
			}
		default:
			valid = checkVersion(version, rr.Version())
			// An origin ValuesPath read is the committed baseline; re-run the create/
			// destruct cross-checks so a concurrent lower-tx create or SELFDESTRUCT invalidates it.
			if valid == VersionValid && path == ValuesPath && rr.Version().TxIndex == originIndex {
				valid = vm.validateReadImpl(txIndex, addr, SelfDestructPath, accounts.StorageKey{}, StorageRead,
					version, vm.ReadStatus(addr, SelfDestructPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true)
			}
			// A lower tx that re-creates the account (createContract) over a seeded
			// empty-removal keeps it present: the floor record advances past the origin
			// baseline but existence is preserved, so an origin existence read stays valid
			// (the net-absent check below still rejects a destruct with no revival).
			if valid != VersionValid && path == ValuesPath && version.TxIndex == originIndex {
				if created, ccRR, ok := vm.ReadCreateContract(addr, txIndex); ok && created && ccRR.resolved() {
					valid = VersionValid
				}
			}
		}
		// An ValuesPath read predating a later self-destruct that nothing revived is
		// stale. checkVersion misses it — the destruct writes no ValuesPath cell — so
		// resolve the lifecycle and invalidate the stale baseline read.
		if valid == VersionValid && path == ValuesPath {
			if st, _, destroyedAt, _ := vm.ResolvedAccountLifecycleAt(addr, txIndex); st == LifecycleAbsent &&
				destroyedAt > rr.Version().TxIndex {
				valid = VersionInvalid
			}
		}
		// A later tx self-destructed the account (no revival), so a read predating the
		// destruct is stale; checkVersion misses it because the SD doesn't write the read's path.
		if valid == VersionValid && path != SelfDestructPath && path != ValuesPath &&
			path != CreateContractPath {
			if destructed, sdRR, ok := vm.ReadSelfDestruct(addr, txIndex); ok && sdRR.resolved() && destructed {
				destructTxIndex := sdRR.DepIdx()
				if destructTxIndex > rr.Version().TxIndex {
					revivalLimit := txIndex - 1
					revived := false
					for _, p := range [...]AccountPath{BalancePath, NoncePath, CodeHashPath} {
						if hi, ok := vm.LatestTxIndex(addr, p, accounts.NilKey, revivalLimit); ok && hi > destructTxIndex {
							revived = true
							break
						}
					}
					// EIP-8246: a self-destruct that preserves a non-zero balance writes it
					// at the SD tx itself (index == destructTxIndex, which the strict > scan
					// above misses), leaving the account alive. A pre-EIP-8246 burn or an
					// Amsterdam move-out writes zero there, so a resolved non-zero balance at
					// or after the destruct is the signal the account survived.
					if !revived {
						if bal, balRR, ok := vm.ReadBalance(addr, txIndex); ok && balRR.resolved() &&
							balRR.DepIdx() >= destructTxIndex && !bal.IsZero() {
							revived = true
						}
					}
					if !revived {
						valid = VersionInvalid
					}
				}
			}
		}
		// A revival writes SelfDestruct=false above the wipe, so the latest cell hides it.
		// A nonce written at or before an in-block destruct reads as zero, like the read path.
		if valid == VersionValid && path == NoncePath {
			if _, ok := vm.FindDoneSelfDestructInRange(addr, rr.Version().TxIndex, txIndex, true); ok {
				valid = VersionInvalid
			}
		}
	case MVReadResultDependency:
		valid = VersionInvalid
		if version != rr.Version() && checkVersion(version, rr.Version()) == VersionStale {
			valid = VersionStale
		}
	case MVReadResultNone:
		switch {
		case source == MapRead && recordOverride(path):
			// A balance/nonce/code-hash field with no cell of its own: validate it against the
			// account record (ValuesPath) at the read's recorded version. One value per version
			// (R8) makes the field value a function of that version regardless of which carrier
			// served the read, so no "served by the record" flag is needed; the field-path guard
			// is the one-level recursion terminator (ValuesPath is not a record-servable field).
			// If ValuesPath does not resolve to the recorded version — a since-dropped field cell
			// — the recursive call returns invalid.
			valid = vm.validateReadImpl(txIndex, addr, ValuesPath, accounts.StorageKey{}, source,
				version, vm.ReadStatus(addr, ValuesPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true)
		case source != StorageRead:
			valid = VersionInvalid
		default:
			if valid = checkVersion(version, version); valid == VersionValid &&
				path != SelfDestructPath && !vm.netAbsentDestruct(addr, txIndex) {
				// Cross-validate any account-property read against ValuesPath and
				// SelfDestructPath: a prior tx may have created or self-destructed the account.
				// Skipped for a net-absent create+self-destruct (the account was absent both
				// at base and after, so the base read is not stale — invalidating it livelocked).
				if path != ValuesPath {
					if valid = vm.validateReadImpl(txIndex, addr, ValuesPath, accounts.StorageKey{}, source,
						version, vm.ReadStatus(addr, ValuesPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true); valid == VersionValid {
						valid = vm.validateReadImpl(txIndex, addr, SelfDestructPath, accounts.StorageKey{}, source,
							version, vm.ReadStatus(addr, SelfDestructPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true)
					} else {
						vm.validateReadImpl(txIndex, addr, SelfDestructPath, accounts.StorageKey{}, source,
							version, vm.ReadStatus(addr, SelfDestructPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true)
					}
				} else {
					valid = vm.validateReadImpl(txIndex, addr, SelfDestructPath, accounts.StorageKey{}, source,
						version, vm.ReadStatus(addr, SelfDestructPath, accounts.StorageKey{}, txIndex), checkVersion, traceInvalid, tracePrefix, true)
				}
			}
		}
	default:
		panic(fmt.Errorf("undefined vm read status: %v", rr.Status()))
	}

	if traceInvalid && valid == VersionInvalid {
		if len(tracePrefix) > 0 {
			tracePrefix += "  RD"
		} else {
			tracePrefix = "RD"
		}
		fmt.Printf("%s %x %s, %d %s, %s (%d.%d)!=(%d.%d) %s\n", tracePrefix, addr,
			AccountKey{path, key}.String(), txIndex, func() string {
				switch rr.Status() {
				case MVReadResultDone:
					return "done"
				case MVReadResultValidated:
					return "validated"
				case MVReadResultDependency:
					return "dependency"
				case MVReadResultNone:
					return "none"
				default:
					return "unknown"
				}
			}(),
			source, version.TxIndex, version.Incarnation, rr.depIdx, rr.incarnation, valid)
	}

	return valid
}

// validateBalanceAtDestruct rejects a stale balance read at a destruct's version. A non-zero balance
// read at a destruct's version came from the balance cell. A re-run can move that cell to a new
// incarnation while the seeded destruct keeps its version.
func (vm *VersionMap) validateBalanceAtDestruct(addr accounts.Address, tr VersionedRead[uint256.Int], txIdx int) VersionValidity {
	if tr.Val.IsZero() {
		return VersionValid
	}
	if e := vm.load(addr); e == nil || !e.destructed.Load() {
		return VersionValid
	}
	if rr := vm.ReadStatus(addr, BalancePath, accounts.NilKey, txIdx); rr.DepIdx() == tr.Version.TxIndex && rr.Incarnation() != tr.Version.Incarnation {
		return VersionInvalid
	}
	return VersionValid
}

// validateAccountAtSeed rejects an account read that matches the version of a destruct the BAL
// seeds but not the account's existence. Two account cells can have that version too:
//   - The BAL existence marker records an account that exists. An absent read is valid only while
//     its destruct holds, and a present read from the marker only while no destruct removes the
//     account. Only a sealed write revives the account here: a withdrawn credit does not
//     re-validate a tx that read only the account's existence.
//   - A run of the destruct's tx can write an account cell there. A present read of an account
//     cell is valid only while the tx that wrote it has an account cell.
func (vm *VersionMap) validateAccountAtSeed(addr accounts.Address, tr VersionedRead[AccountView], txIdx int) VersionValidity {
	if tr.Val != nil && !tr.Val.IsNil() {
		if e := vm.load(addr); e == nil || !e.destructed.Load() {
			return VersionValid
		}
		if tr.accSource != AccountFromBAL {
			if tr.Version.TxIndex < 0 {
				return VersionValid
			}
			if _, res, _ := vm.ReadAccountValues(addr, tr.Version.TxIndex+1); res.DepIdx() != tr.Version.TxIndex {
				return VersionInvalid
			}
			return VersionValid
		}
		if st, _, destroyedAt, _ := vm.ResolvedAccountLifecycleAt(addr, txIdx); st == LifecycleAbsent && !vm.destructKeptBalance(addr, destroyedAt) {
			return VersionInvalid
		}
		return VersionValid
	}
	e := vm.load(addr)
	if e == nil {
		return VersionValid
	}
	if e.destructed.Load() {
		if destructed, sdRR, ok := vm.ReadSelfDestruct(addr, txIdx); ok && sdRR.resolved() && destructed && sdRR.Version() == tr.Version {
			return VersionValid
		}
	}
	if rr := vm.ReadStatus(addr, ValuesPath, accounts.NilKey, txIdx); rr.accSource() == AccountFromBAL {
		return VersionInvalid
	}
	return VersionValid
}

// ValidateReadSet validates rs (a tx's read-set) against the current versionMap at
// txIdx. Split out of ValidateVersion so a worker can validate its own freshly-produced
// read-set in parallel, before the exec loop commits.
func (vm *VersionMap) ValidateReadSet(txIdx int, rs ReadSet, checkVersion func(readVersion, writeVersion Version) VersionValidity, traceInvalid bool, tracePrefix string) (valid VersionValidity) {
	valid = VersionValid
	// ok keeps the last non-valid result and stops the scan unless that result is only stale.
	ok := func(v VersionValidity) bool {
		if v != VersionValid {
			valid = v
		}
		return v == VersionValid || v == VersionStale
	}
	// validatePath validates any non-storage path on the plain ReadStatus result:
	// validation never compares the recorded value, so version + status is the
	// authoritative basis for every path except storage, which needs the wipe-aware
	// liveStorageValue reader.
	validatePath := func(addr accounts.Address, path AccountPath, hdr ReadHeader) VersionValidity {
		if (hdr.Version.TxIndex == originIndex || hdr.Source == StorageRead && hdr.Version == UnknownVersion) && vm.hasNoCells(addr, path) {
			return VersionValid
		}
		return vm.validateReadImpl(txIdx, addr, path, accounts.NilKey, hdr.Source, hdr.Version,
			vm.ReadStatus(addr, path, accounts.NilKey, txIdx), checkVersion, traceInvalid, tracePrefix, false)
	}

	for a, tr := range rs.accountValues {
		if !ok(validatePath(a, ValuesPath, tr.ReadHeader)) {
			return
		}
		if vm.HasBAL && !ok(vm.validateAccountAtSeed(a, tr, txIdx)) {
			return
		}
	}
	for a, tr := range rs.balance {
		if vm.HasBAL && !ok(vm.validateBalanceAtDestruct(a, tr, txIdx)) {
			return
		}
		if !ok(validatePath(a, BalancePath, tr.ReadHeader)) {
			return
		}
	}
	for a, tr := range rs.nonce {
		if !ok(validatePath(a, NoncePath, tr.ReadHeader)) {
			return
		}
	}
	for a, tr := range rs.codeHash {
		if !ok(validatePath(a, CodeHashPath, tr.ReadHeader)) {
			return
		}
	}
	for a, inner := range rs.storage {
		quiet := vm.hasNoCells(a, StoragePath)
		for k, tr := range inner {
			if quiet && tr.Version.TxIndex == originIndex {
				continue
			}
			_, rr, _, wipe := liveStorageValue(vm, a, k, txIdx)
			// A pre-block zero stays right once a creation clears the slot. Not so after a destruct:
			// its anchor holds also while a write above it is in flight.
			if wipe == wipeCreate && rr.resolved() && tr.Version.TxIndex == originIndex && tr.Val.IsZero() {
				continue
			}
			if !ok(vm.validateReadImpl(txIdx, a, StoragePath, k, tr.Source, tr.Version, rr, checkVersion, traceInvalid, tracePrefix, false)) {
				return
			}
		}
	}
	for a, tr := range rs.selfDestruct {
		if !ok(validatePath(a, SelfDestructPath, tr.ReadHeader)) {
			return
		}
	}
	for a, tr := range rs.createContract {
		if !ok(validatePath(a, CreateContractPath, tr.ReadHeader)) {
			return
		}
	}
	// A balance-only revival writes no code cell for a committed code read to
	// version-mismatch against, but the destruct below it wiped the code.
	wipedCommitted := func(addr accounts.Address, hdr ReadHeader) VersionValidity {
		if hdr.Source == StorageRead || hdr.Source == MapRead {
			if _, ok := vm.selfDestructInRange(addr, hdr.Version.TxIndex+1, txIdx, true); ok {
				return VersionInvalid
			}
		}
		return VersionValid
	}
	for a, tr := range rs.code {
		if !ok(validatePath(a, CodePath, tr.ReadHeader)) {
			return
		}
		if (len(tr.Val.Bytes) != 0 || codeBytesDropped(tr.Val)) && !ok(wipedCommitted(a, tr.ReadHeader)) {
			return
		}
	}
	for a, tr := range rs.codeSize {
		if !ok(validatePath(a, CodeSizePath, tr.ReadHeader)) {
			return
		}
		if tr.Val != 0 && !ok(wipedCommitted(a, tr.ReadHeader)) {
			return
		}
	}
	return
}

// WriteCell holds one version of a typed value on a (path, key) cell. T matches the
// AccountPath's value-type contract, so a wrong-T write is a compile-time error, and
// typed Read primitives consume Value directly without crossing the any boundary.
type WriteCell[T any] struct {
	// state is atomic so the exec loop can mark a cell without the entry lock: readers
	// of the same address do not wait for the commit.
	state     atomic.Uint32
	valStatus valueStatus
	accSource AccountSource
	Value     T
}

// seededCell marks a cell WriteChanges seeded from the BAL. A value store or a delete drops it and a
// status mark keeps it, so a set bit means every reader of the cell saw the seed.
const seededCell uint32 = 1 << 24

// supersededCell marks a cell a higher-incarnation write replaced at the same txIdx. The replaced
// cell is orphaned — readers holding an earlier published snapshot keep seeing it — so mark()
// rejects a stale mark against it, the check an in-place incarnation bump used to carry.
const supersededCell uint32 = 1 << 25

func (c *WriteCell[T]) superseded() bool { return c.state.Load()&supersededCell != 0 }

// deleted reports a cell a writer removed from the store and marked flagDeleted on the orphan.
// It no longer exists in the live published snapshot, but a lock-free reader holding an earlier
// snapshot still sees it and must treat it as absent.
func (c *WriteCell[T]) deleted() bool { return c.loadFlag() == flagDeleted }

func packCellState(inc Incarnation, flag statusFlag) uint32 {
	return uint32(uint16(inc))<<8 | uint32(flag)
}

func unpackCellState(w uint32) (Incarnation, statusFlag) {
	return Incarnation(int16(uint16(w >> 8))), statusFlag(w & 0xff)
}

func (c *WriteCell[T]) loadState() (Incarnation, statusFlag) { return unpackCellState(c.state.Load()) }

func (c *WriteCell[T]) seeded() bool { return c.state.Load()&seededCell != 0 }

func (c *WriteCell[T]) loadFlag() statusFlag {
	_, f := c.loadState()
	return f
}

func (c *WriteCell[T]) loadInc() Incarnation {
	inc, _ := c.loadState()
	return inc
}

func (c *WriteCell[T]) setState(inc Incarnation, flag statusFlag) {
	c.state.Store(packCellState(inc, flag))
}

func markedState(old uint32, inc Incarnation, flag statusFlag) uint32 {
	return packCellState(inc, flag) | old&seededCell
}

func (c *WriteCell[T]) setFlagUnlessDone(flag statusFlag) bool {
	for {
		old := c.state.Load()
		inc, have := unpackCellState(old)
		if have == FlagDone && flag != FlagDone {
			return false
		}
		if c.state.CompareAndSwap(old, markedState(old, inc, flag)) {
			return true
		}
	}
}

type markOutcome uint8

const (
	marked markOutcome = iota
	markStale
	markDeleted
)

func (c *WriteCell[T]) mark(want Incarnation, flag statusFlag) (Incarnation, markOutcome) {
	for {
		old := c.state.Load()
		inc, f := unpackCellState(old)
		if f == flagDeleted {
			return inc, markDeleted
		}
		// A mark targeting a specific incarnation (want >= 0) is stale if the cell moved past it
		// OR was superseded: a higher-incarnation write at the same txIdx orphaned this cell
		// (readers holding an earlier snapshot keep seeing it), the check an in-place incarnation
		// bump used to carry.
		if want >= 0 && (inc > want || old&supersededCell != 0) {
			return inc, markStale
		}
		// Done covers Validated, as it covers an Estimate flush (setFlagUnlessDone): a BAL-seeded
		// cell that the tx's flush matched stays Done.
		if f == FlagDone && flag == FlagValidated {
			return inc, marked
		}
		if c.state.CompareAndSwap(old, markedState(old, inc, flag)) {
			return inc, marked
		}
	}
}

// settled reports Done or Validated from one load: a mark can move the flag between two loads.
func (c *WriteCell[T]) settled() bool {
	f := c.loadFlag()
	return f == FlagDone || f == FlagValidated
}

// Incarnation is the Block-STM re-execution counter for a tx version. It is small
// (a handful even under heavy contention); int16 lets WriteCell pack it with the flag in one word.
// Distinct from accounts.Account.Incarnation (the uint64 storage incarnation).
type Incarnation int16

type Version struct {
	BlockNum    uint64
	TxNum       uint64
	TxIndex     int
	Incarnation Incarnation
}

var UnknownVersion = Version{TxIndex: UnknownDep, Incarnation: -1}

// BlockStartTxNum is the global transaction number of this block's initialization task (index -1).
func (v Version) BlockStartTxNum() uint64 {
	return v.TxNum - uint64(v.TxIndex+1)
}

func (v Version) blockAccessIndex() uint32 {
	return uint32(v.TxIndex + 1)
}

const (
	MVReadResultDone       = 0
	MVReadResultDependency = 1
	MVReadResultNone       = 2
	MVReadResultValidated  = 3
)

type ReadResult struct {
	depIdx      int
	incarnation Incarnation
	valStatus   valueStatus
	flags       readFlags
}

// readFlags packs a read's boolean facts into one field: ReadResult stays at 4 fields, so the compiler keeps it in
// registers.
type readFlags uint8

const (
	// readValidated: the floor cell was Validated (pre-seal, revertible); the reader
	// continues on it like Done but the dep is not yet final.
	readValidated readFlags = 1 << iota
	readFromBAL             // the cell's record is an AccountFromBAL existence marker
)

func (res ReadResult) accSource() AccountSource {
	if res.flags&readFromBAL != 0 {
		return AccountFromBAL
	}
	return AccountFromBase
}

func (res *ReadResult) DepString() string {
	if res.depIdx == UnknownDep {
		return "unknown"
	}
	return fmt.Sprintf("%d.%d", res.depIdx, res.incarnation)
}

func (res *ReadResult) DepIdx() int {
	return res.depIdx
}

func (res *ReadResult) Incarnation() Incarnation {
	return res.incarnation
}

func (res *ReadResult) Version() Version {
	return Version{
		TxIndex:     res.depIdx,
		Incarnation: res.incarnation,
	}
}

// ValStatus reports the floor cell's write transition (ValueUnchanged for a no-op).
func (res *ReadResult) ValStatus() valueStatus {
	return res.valStatus
}

func (res ReadResult) Status() int {
	if res.depIdx != UnknownDep {
		if res.flags&readValidated != 0 {
			return MVReadResultValidated
		}
		if res.incarnation == -1 {
			return MVReadResultDependency
		} else {
			return MVReadResultDone
		}
	}

	return MVReadResultNone
}

// accountLiveAt reports whether any field cell below txIdx makes the account
// EIP-161-non-empty. Unresolved cells cannot prove death and count as live.
func (vm *VersionMap) accountLiveAt(addr accounts.Address, txIdx int) bool {
	if bal, rr, ok := vm.ReadBalance(addr, txIdx); ok && (!rr.resolved() || !bal.IsZero()) {
		return true
	}
	if nonce, rr, ok := vm.ReadNonce(addr, txIdx); ok && (!rr.resolved() || nonce != 0) {
		return true
	}
	if ch, rr, ok := vm.ReadCodeHash(addr, txIdx); ok && (!rr.resolved() || !(ch.IsEmpty() || ch.IsZero())) {
		return true
	}
	if c, rr, ok := vm.ReadCode(addr, txIdx); ok && (!rr.resolved() || len(c.Bytes) > 0) {
		return true
	}
	return false
}

// resolved reports whether the floor holds a value at a known version: Done (sealed) or
// Validated (pre-seal early-break). Consumers of the value treat both alike; only sealing
// logic requires Done specifically.
func (res ReadResult) resolved() bool {
	s := res.Status()
	return s == MVReadResultDone || s == MVReadResultValidated
}
