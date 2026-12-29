package state

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"iter"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	g "github.com/anacrolix/generics"
	"github.com/heimdalr/dag"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type ReadSource int

func (s ReadSource) String() string {
	switch s {
	case MapRead:
		return "version-map"
	case StorageRead:
		return "storage"
	case WriteSetRead:
		return "tx-writes"
	case ReadSetRead:
		return "tx-reads"
	default:
		return "unknown"
	}
}

func (s ReadSource) VersionedString(version Version) string {
	switch s {
	case MapRead:
		return fmt.Sprintf("version-map:%d.%d", version.TxIndex, version.Incarnation)
	case StorageRead:
		return "storage"
	case WriteSetRead:
		return "tx-writes"
	case ReadSetRead:
		return "tx-reads"
	default:
		return "unknown"
	}
}

const (
	UnknownSource ReadSource = iota
	MapRead
	StorageRead
	WriteSetRead
	ReadSetRead
)

// ReadHeader is the type-agnostic part of a versioned read: the tx-version
// that produced the value and the tier it came from.  Shared by every
// per-path read via embedding in VersionedRead.
type ReadHeader struct {
	Source       ReadSource
	Version      Version
	internal     bool // conflict-detection only; excluded from the block access list
	wiped        bool // the field was cleared by the self-destruct at Version
	recordServed bool // a balance/nonce/code-hash field composed from the ValuesPath record, with no field cell of its own
	accSource    AccountSource
}

// VersionedRead is a single versioned read.  The per-path map it lives in fixes
// the address (map key) and path — and, for storage, the slot key — so the
// struct carries only the header and the path-typed value.
type VersionedRead[T any] struct {
	ReadHeader
	Val T
}

// AccountView abstracts the ValuesPath read's account payload so the read
// can be backed by an already-materialised account today and, later, by a
// versionMap cell without changing consumers.  Scoped to the read path —
// deliberately not the package-wide accounts.Account.
type AccountView interface {
	Account() *accounts.Account
	IsNil() bool
}

// concreteAccountView is the AccountView backed by an already-materialised
// account.  It is pointer-shaped, so it costs no extra allocation when held
// in an AccountView interface value.
type concreteAccountView struct{ acc *accounts.Account }

func (c concreteAccountView) Account() *accounts.Account { return c.acc }
func (c concreteAccountView) IsNil() bool                { return c.acc == nil }

// NewAccountView wraps a materialised account as an AccountView.
func NewAccountView(acc *accounts.Account) AccountView { return concreteAccountView{acc} }

// ReadSet holds per-task versioned reads in per-path maps keyed by address
// (and by storage slot for the storage path).  Each read is held by value;
// the per-path split keeps the record path off the heap and collapses
// non-storage probes to a single map lookup.  All maps are lazily allocated
// on first write.
type ReadSet struct {
	accountValues  map[accounts.Address]VersionedRead[AccountView]
	balance        map[accounts.Address]VersionedRead[uint256.Int]
	nonce          map[accounts.Address]VersionedRead[uint64]
	selfDestruct   map[accounts.Address]VersionedRead[bool]
	createContract map[accounts.Address]VersionedRead[bool]
	code           map[accounts.Address]VersionedRead[accounts.Code]
	codeHash       map[accounts.Address]VersionedRead[accounts.CodeHash]
	codeSize       map[accounts.Address]VersionedRead[int]
	storage        map[accounts.Address]map[accounts.StorageKey]VersionedRead[uint256.Int]
	// spareSlotMaps holds cleared per-address slot maps harvested on reuse, so a new
	// address reuses one instead of allocating. Address-decoupled: the keyed keep only
	// helped a recurring address, but the executor churns through fresh addresses.
	spareSlotMaps []map[accounts.StorageKey]VersionedRead[uint256.Int]

	// access carries EIP-7928 "address was accessed" marks (with the
	// non-revertable "real EVM access" bit) on the read side, so the access set
	// travels with the read-set rather than as a separate TransactionState cache.
	access AccessSet
}

func (s *ReadSet) entries() int {
	n := len(s.accountValues) + len(s.balance) + len(s.nonce) + len(s.selfDestruct) +
		len(s.createContract) + len(s.code) + len(s.codeHash) + len(s.codeSize)
	for _, inner := range s.storage {
		n += len(inner)
	}
	return n
}

// The executor holds one read-set per transaction in its task slots until the block is applied.
// A read-set keeps a per-path map set and a spare-slot-map free-list, so GC draining a plain
// sync.Pool rebuilds those; a plain channel free-list pins its high-water forever. As with the
// version map: a small hot set survives GC for the low-concurrency reuse gap, and overflow spills
// to a sync.Pool whose GC reclamation amortizes bursts (many RPC/exec instances) across time.
var (
	readSetHot  = make(chan *ReadSet, readSetHotCap)
	readSetPool = sync.Pool{New: func() any { return &ReadSet{} }}
)

const readSetHotCap = 64

// AcquireReadSet borrows a cleared read-set from the hot set, else the sync.Pool.
func AcquireReadSet() *ReadSet {
	select {
	case rs := <-readSetHot:
		return rs
	default:
		return readSetPool.Get().(*ReadSet)
	}
}

// RecycleReadSet returns a read-set once the executor is done with it: to the hot set, else the
// sync.Pool where GC can reclaim it.
func RecycleReadSet(rs *ReadSet) {
	if rs == nil {
		return
	}
	// A read-set that grew huge keeps its per-path maps' backing capacity through
	// clearForReuse (clear keeps the buckets), so pinning it in the hot channel leaks
	// that memory. Drop oversized sets, matching resetForPool's cap.
	if rs.entries() > maxPooledEntries {
		return
	}
	rs.clearForReuse()
	select {
	case readSetHot <- rs:
	default:
		readSetPool.Put(rs)
	}
}

// writeSetPool backs the executor's write-set component. FinalizedWrites detaches a
// committable write-set that escapes into the task result (result.TxOut / slot.writes)
// and is returned once the block is applied, so the set and its per-path VWs cycle
// through the pools rather than being reallocated per tx.
var writeSetPool = sync.Pool{New: func() any { return &WriteSet{} }}

// AcquireWriteSet borrows a cleared write-set from the pool.
func AcquireWriteSet() *WriteSet { return writeSetPool.Get().(*WriteSet) }

// RecycleWriteSet returns a write-set to the pool once the executor is done with it,
// releasing its VWs and per-path maps back to their pools first.
func RecycleWriteSet(ws *WriteSet) {
	if ws == nil {
		return
	}
	ws.ReleaseAndReset()
	writeSetPool.Put(ws)
}

func (s *ReadSet) clearForReuse() {
	clear(s.accountValues)
	clear(s.balance)
	clear(s.nonce)
	clear(s.selfDestruct)
	clear(s.createContract)
	clear(s.code)
	clear(s.codeHash)
	clear(s.codeSize)
	// Harvest the per-address slot maps into the free-list so the next tx's fresh
	// addresses reuse them instead of allocating. The outer map is kept (emptied)
	// unless it grew large enough that its buckets are worth dropping.
	preAddrs := len(s.storage)
	for _, inner := range s.storage {
		s.recycleSlotMap(inner)
	}
	if preAddrs > maxReusedStorageAddrs {
		s.storage = nil
	} else {
		clear(s.storage)
	}
	s.access = nil
}

// maxReusedStorageAddrs bounds how large the outer storage map may grow before a
// reuse drops its buckets.
const maxReusedStorageAddrs = 64

// maxSpareSlotMaps caps the free-list length; maxReusedSlotMapSlots drops a map
// that grew past it rather than pinning its buckets.
const (
	maxSpareSlotMaps      = 64
	maxReusedSlotMapSlots = 256
)

// recycleSlotMap clears inner and returns it to the free-list, dropping it when
// it grew too large or the list is full.
func (s *ReadSet) recycleSlotMap(inner map[accounts.StorageKey]VersionedRead[uint256.Int]) {
	if len(inner) > maxReusedSlotMapSlots || len(s.spareSlotMaps) >= maxSpareSlotMaps {
		return
	}
	clear(inner)
	s.spareSlotMaps = append(s.spareSlotMaps, inner)
}

// takeSlotMap returns a cleared slot map from the free-list or a fresh one.
func (s *ReadSet) takeSlotMap() map[accounts.StorageKey]VersionedRead[uint256.Int] {
	if n := len(s.spareSlotMaps); n > 0 {
		m := s.spareSlotMaps[n-1]
		s.spareSlotMaps[n-1] = nil
		s.spareSlotMaps = s.spareSlotMaps[:n-1]
		return m
	}
	return make(map[accounts.StorageKey]VersionedRead[uint256.Int])
}

func readSetPut[T any](m *map[accounts.Address]VersionedRead[T], addr accounts.Address, tr VersionedRead[T]) {
	if *m == nil {
		*m = make(map[accounts.Address]VersionedRead[T])
	}
	(*m)[addr] = tr
}

func (s *ReadSet) SetAccountValues(addr accounts.Address, tr VersionedRead[AccountView]) {
	readSetPut(&s.accountValues, addr, tr)
}

func (s *ReadSet) SetBalance(addr accounts.Address, tr VersionedRead[uint256.Int]) {
	readSetPut(&s.balance, addr, tr)
}

func (s *ReadSet) SetNonce(addr accounts.Address, tr VersionedRead[uint64]) {
	readSetPut(&s.nonce, addr, tr)
}

func (s *ReadSet) SetSelfDestruct(addr accounts.Address, tr VersionedRead[bool]) {
	readSetPut(&s.selfDestruct, addr, tr)
}

func (s *ReadSet) SetCreateContract(addr accounts.Address, tr VersionedRead[bool]) {
	readSetPut(&s.createContract, addr, tr)
}

func (s *ReadSet) SetCode(addr accounts.Address, tr VersionedRead[accounts.Code]) {
	readSetPut(&s.code, addr, tr)
}

func (s *ReadSet) SetCodeHash(addr accounts.Address, tr VersionedRead[accounts.CodeHash]) {
	readSetPut(&s.codeHash, addr, tr)
}

func (s *ReadSet) SetCodeSize(addr accounts.Address, tr VersionedRead[int]) {
	readSetPut(&s.codeSize, addr, tr)
}

func (s *ReadSet) SetStorage(addr accounts.Address, key accounts.StorageKey, tr VersionedRead[uint256.Int]) {
	if s.storage == nil {
		s.storage = make(map[accounts.Address]map[accounts.StorageKey]VersionedRead[uint256.Int])
	}
	inner := s.storage[addr]
	if inner == nil {
		inner = s.takeSlotMap()
		s.storage[addr] = inner
	}
	inner[key] = tr
}

func (s *ReadSet) GetAccountValues(addr accounts.Address) (VersionedRead[AccountView], bool) {
	tr, ok := s.accountValues[addr]
	return tr, ok
}

func (s *ReadSet) GetBalance(addr accounts.Address) (VersionedRead[uint256.Int], bool) {
	tr, ok := s.balance[addr]
	return tr, ok
}

func (s *ReadSet) GetNonce(addr accounts.Address) (VersionedRead[uint64], bool) {
	tr, ok := s.nonce[addr]
	return tr, ok
}

func (s *ReadSet) GetSelfDestruct(addr accounts.Address) (VersionedRead[bool], bool) {
	tr, ok := s.selfDestruct[addr]
	return tr, ok
}

func (s *ReadSet) GetCreateContract(addr accounts.Address) (VersionedRead[bool], bool) {
	tr, ok := s.createContract[addr]
	return tr, ok
}

func (s *ReadSet) GetCode(addr accounts.Address) (VersionedRead[accounts.Code], bool) {
	tr, ok := s.code[addr]
	return tr, ok
}

func (s *ReadSet) GetCodeHash(addr accounts.Address) (VersionedRead[accounts.CodeHash], bool) {
	tr, ok := s.codeHash[addr]
	return tr, ok
}

func (s *ReadSet) GetCodeSize(addr accounts.Address) (VersionedRead[int], bool) {
	tr, ok := s.codeSize[addr]
	return tr, ok
}

func (s *ReadSet) GetStorage(addr accounts.Address, key accounts.StorageKey) (VersionedRead[uint256.Int], bool) {
	inner := s.storage[addr]
	if inner == nil {
		return VersionedRead[uint256.Int]{}, false
	}
	tr, ok := inner[key]
	return tr, ok
}

// getHeader probes the read set for path and returns the type-agnostic
// header only.  This is the single read-set probe readCore uses —
// uniform return type, so the runtime path switch works without the value
// type leaking into the probe.
func (s *ReadSet) getHeader(addr accounts.Address, path AccountPath, key accounts.StorageKey) (ReadHeader, bool) {
	switch path {
	case ValuesPath:
		tr, ok := s.accountValues[addr]
		return tr.ReadHeader, ok
	case BalancePath:
		tr, ok := s.balance[addr]
		return tr.ReadHeader, ok
	case NoncePath:
		tr, ok := s.nonce[addr]
		return tr.ReadHeader, ok
	case SelfDestructPath:
		tr, ok := s.selfDestruct[addr]
		return tr.ReadHeader, ok
	case CreateContractPath:
		tr, ok := s.createContract[addr]
		return tr.ReadHeader, ok
	case CodePath:
		tr, ok := s.code[addr]
		return tr.ReadHeader, ok
	case CodeHashPath:
		tr, ok := s.codeHash[addr]
		return tr.ReadHeader, ok
	case CodeSizePath:
		tr, ok := s.codeSize[addr]
		return tr.ReadHeader, ok
	case StoragePath:
		inner := s.storage[addr]
		if inner == nil {
			return ReadHeader{}, false
		}
		tr, ok := inner[key]
		return tr.ReadHeader, ok
	}
	return ReadHeader{}, false
}

// hasAnyReadAt reports whether the read set contains a read of any field of addr.
// A whole-account lifecycle write depends on such a reader regardless of which field
// it read (see HasReadDep / AffectsAccountLifecycle).
func (s *ReadSet) hasAnyReadAt(addr accounts.Address) bool {
	if _, ok := s.accountValues[addr]; ok {
		return true
	}
	if _, ok := s.balance[addr]; ok {
		return true
	}
	if _, ok := s.nonce[addr]; ok {
		return true
	}
	if _, ok := s.selfDestruct[addr]; ok {
		return true
	}
	if _, ok := s.createContract[addr]; ok {
		return true
	}
	if _, ok := s.code[addr]; ok {
		return true
	}
	if _, ok := s.codeHash[addr]; ok {
		return true
	}
	if _, ok := s.codeSize[addr]; ok {
		return true
	}
	if _, ok := s.storage[addr]; ok {
		return true
	}
	return false
}

// SetHeader records the path's zero value with the given dependency.
func (s *ReadSet) SetHeader(addr accounts.Address, path AccountPath, key accounts.StorageKey, hdr ReadHeader) {
	switch path {
	case ValuesPath:
		s.SetAccountValues(addr, VersionedRead[AccountView]{hdr, nil})
	case BalancePath:
		s.SetBalance(addr, VersionedRead[uint256.Int]{ReadHeader: hdr})
	case NoncePath:
		s.SetNonce(addr, VersionedRead[uint64]{ReadHeader: hdr})
	case SelfDestructPath:
		s.SetSelfDestruct(addr, VersionedRead[bool]{ReadHeader: hdr})
	case CreateContractPath:
		s.SetCreateContract(addr, VersionedRead[bool]{ReadHeader: hdr})
	case CodePath:
		s.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: hdr})
	case CodeHashPath:
		s.SetCodeHash(addr, VersionedRead[accounts.CodeHash]{ReadHeader: hdr})
	case CodeSizePath:
		s.SetCodeSize(addr, VersionedRead[int]{ReadHeader: hdr})
	case StoragePath:
		s.SetStorage(addr, key, VersionedRead[uint256.Int]{ReadHeader: hdr})
	}
}

// scanAddrPath visits the addr entry of one non-storage path map, writing
// any header mutation back.  Helper for ScanAddr.
func scanAddrPath[T any](m map[accounts.Address]VersionedRead[T], addr accounts.Address, path AccountPath, fn func(AccountPath, accounts.StorageKey, *ReadHeader)) int {
	if tr, ok := m[addr]; ok {
		fn(path, accounts.NilKey, &tr.ReadHeader)
		m[addr] = tr
		return 1
	}
	return 0
}

// ScanAddr visits every entry under addr (all paths), passing the path, key
// and a pointer to the mutable header.  Any header mutation is written back
// into the map.  Returns the number of entries visited.
func (s *ReadSet) ScanAddr(addr accounts.Address, fn func(path AccountPath, key accounts.StorageKey, hdr *ReadHeader)) int {
	n := scanAddrPath(s.accountValues, addr, ValuesPath, fn) +
		scanAddrPath(s.balance, addr, BalancePath, fn) +
		scanAddrPath(s.nonce, addr, NoncePath, fn) +
		scanAddrPath(s.selfDestruct, addr, SelfDestructPath, fn) +
		scanAddrPath(s.createContract, addr, CreateContractPath, fn) +
		scanAddrPath(s.code, addr, CodePath, fn) +
		scanAddrPath(s.codeHash, addr, CodeHashPath, fn) +
		scanAddrPath(s.codeSize, addr, CodeSizePath, fn)
	if inner, ok := s.storage[addr]; ok {
		for k, tr := range inner {
			fn(StoragePath, k, &tr.ReadHeader)
			inner[k] = tr
			n++
		}
	}
	return n
}

// hasAddr reports whether any path has an entry for addr.
func (s *ReadSet) hasAddr(addr accounts.Address) bool {
	if _, ok := s.accountValues[addr]; ok {
		return true
	}
	if _, ok := s.balance[addr]; ok {
		return true
	}
	if _, ok := s.nonce[addr]; ok {
		return true
	}
	if _, ok := s.selfDestruct[addr]; ok {
		return true
	}
	if _, ok := s.createContract[addr]; ok {
		return true
	}
	if _, ok := s.code[addr]; ok {
		return true
	}
	if _, ok := s.codeHash[addr]; ok {
		return true
	}
	if _, ok := s.codeSize[addr]; ok {
		return true
	}
	_, ok := s.storage[addr]
	return ok
}

// Delete removes every path entry for addr.
func (s *ReadSet) Delete(addr accounts.Address) {
	delete(s.accountValues, addr)
	delete(s.balance, addr)
	delete(s.nonce, addr)
	delete(s.selfDestruct, addr)
	delete(s.createContract, addr)
	delete(s.code, addr)
	delete(s.codeHash, addr)
	delete(s.codeSize, addr)
	delete(s.storage, addr)
}

// Len returns the total entry count across all paths.  Value receiver so it
// can be called on a function-returned read set directly.
func (s ReadSet) Len() int {
	n := len(s.accountValues) + len(s.balance) + len(s.nonce) +
		len(s.selfDestruct) + len(s.createContract) +
		len(s.code) + len(s.codeHash) + len(s.codeSize)
	for _, inner := range s.storage {
		n += len(inner)
	}
	return n
}

// mergeFrom copies every entry of src into s, overwriting on collision.
func (s *ReadSet) mergeFrom(src ReadSet) {
	for a, tr := range src.accountValues {
		readSetPut(&s.accountValues, a, tr)
	}
	for a, tr := range src.balance {
		readSetPut(&s.balance, a, tr)
	}
	for a, tr := range src.nonce {
		readSetPut(&s.nonce, a, tr)
	}
	for a, tr := range src.selfDestruct {
		readSetPut(&s.selfDestruct, a, tr)
	}
	for a, tr := range src.createContract {
		readSetPut(&s.createContract, a, tr)
	}
	for a, tr := range src.code {
		readSetPut(&s.code, a, tr)
	}
	for a, tr := range src.codeHash {
		readSetPut(&s.codeHash, a, tr)
	}
	for a, tr := range src.codeSize {
		readSetPut(&s.codeSize, a, tr)
	}
	for a, inner := range src.storage {
		for k, tr := range inner {
			s.SetStorage(a, k, tr)
		}
	}
	if len(src.access) > 0 {
		if s.access == nil {
			s.access = make(AccessSet, len(src.access))
		}
		maps.Copy(s.access, src.access)
	}
}

// Merge returns a new read set containing every entry of s then o.  On a
// collision o's entry wins.
func (s ReadSet) Merge(o ReadSet) ReadSet {
	var out ReadSet
	out.mergeFrom(s)
	out.mergeFrom(o)
	return out
}

// MergeFrom merges o into s in place, without allocating a new ReadSet.
func (s *ReadSet) MergeFrom(o ReadSet) {
	s.mergeFrom(o)
}

// TraceReads prints every read in path-major order, prefixed.  Debug only —
// keeps the per-path iteration inside this package.
func (s ReadSet) TraceReads(prefix string) {
	for addr, tr := range s.accountValues {
		fmt.Println(prefix, "RD", traceReadStr(addr, ValuesPath, accounts.NilKey, tr.ReadHeader, accountViewString(tr.Val)))
	}
	for addr, tr := range s.balance {
		fmt.Println(prefix, "RD", traceReadStr(addr, BalancePath, accounts.NilKey, tr.ReadHeader, valueString(BalancePath, tr.Val)))
	}
	for addr, tr := range s.nonce {
		fmt.Println(prefix, "RD", traceReadStr(addr, NoncePath, accounts.NilKey, tr.ReadHeader, valueString(NoncePath, tr.Val)))
	}
	for addr, tr := range s.selfDestruct {
		fmt.Println(prefix, "RD", traceReadStr(addr, SelfDestructPath, accounts.NilKey, tr.ReadHeader, valueString(SelfDestructPath, tr.Val)))
	}
	for addr, tr := range s.createContract {
		fmt.Println(prefix, "RD", traceReadStr(addr, CreateContractPath, accounts.NilKey, tr.ReadHeader, valueString(CreateContractPath, tr.Val)))
	}
	for addr, tr := range s.code {
		fmt.Println(prefix, "RD", traceReadStr(addr, CodePath, accounts.NilKey, tr.ReadHeader, valueString(CodePath, tr.Val)))
	}
	for addr, tr := range s.codeHash {
		fmt.Println(prefix, "RD", traceReadStr(addr, CodeHashPath, accounts.NilKey, tr.ReadHeader, valueString(CodeHashPath, tr.Val)))
	}
	for addr, tr := range s.codeSize {
		fmt.Println(prefix, "RD", traceReadStr(addr, CodeSizePath, accounts.NilKey, tr.ReadHeader, valueString(CodeSizePath, tr.Val)))
	}
	for addr, inner := range s.storage {
		for key, tr := range inner {
			fmt.Println(prefix, "RD", traceReadStr(addr, StoragePath, key, tr.ReadHeader, valueString(StoragePath, tr.Val)))
		}
	}
}

func traceReadStr(addr accounts.Address, path AccountPath, key accounts.StorageKey, hdr ReadHeader, valStr string) string {
	return fmt.Sprintf("(%s) %x %s: %s", hdr.Source.VersionedString(hdr.Version), addr, AccountKey{Path: path, Key: key}, valStr)
}

func accountViewString(v AccountView) string {
	if v == nil || v.IsNil() {
		return "<nil>"
	}
	return fmt.Sprintf("%+v", v.Account())
}

func eachHeaderOf[T any](m map[accounts.Address]VersionedRead[T], yield func(ReadHeader) bool) bool {
	for _, tr := range m {
		if !yield(tr.ReadHeader) {
			return false
		}
	}
	return true
}

// EachHeader visits the type-agnostic header of every read; the callback
// returns false to stop early.
func (s ReadSet) EachHeader(yield func(ReadHeader) bool) {
	if !eachHeaderOf(s.accountValues, yield) ||
		!eachHeaderOf(s.balance, yield) ||
		!eachHeaderOf(s.nonce, yield) ||
		!eachHeaderOf(s.selfDestruct, yield) ||
		!eachHeaderOf(s.createContract, yield) ||
		!eachHeaderOf(s.code, yield) ||
		!eachHeaderOf(s.codeHash, yield) ||
		!eachHeaderOf(s.codeSize, yield) {
		return
	}
	for _, inner := range s.storage {
		for _, tr := range inner {
			if !yield(tr.ReadHeader) {
				return
			}
		}
	}
}

// RangeFullHeaders visits every read as (address, path, key, header) — like
// EachHeader but with the address/key the internal maps are keyed by, so a
// caller can build a reverse (key -> readers) index. Callback returns false to
// stop early.
func (s ReadSet) RangeFullHeaders(yield func(accounts.Address, AccountPath, accounts.StorageKey, ReadHeader) bool) {
	for a, tr := range s.accountValues {
		if !yield(a, ValuesPath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.balance {
		if !yield(a, BalancePath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.nonce {
		if !yield(a, NoncePath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.selfDestruct {
		if !yield(a, SelfDestructPath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.createContract {
		if !yield(a, CreateContractPath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.code {
		if !yield(a, CodePath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.codeHash {
		if !yield(a, CodeHashPath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, tr := range s.codeSize {
		if !yield(a, CodeSizePath, accounts.StorageKey{}, tr.ReadHeader) {
			return
		}
	}
	for a, inner := range s.storage {
		for k, tr := range inner {
			if !yield(a, StoragePath, k, tr.ReadHeader) {
				return
			}
		}
	}
}

// WriteHeader is the type-agnostic part of a versioned write: address,
// path, optional storage key and tx-version.
// Shared across every per-path write via embedding in VersionedWrite[T].
type WriteHeader struct {
	Address   accounts.Address
	Key       accounts.StorageKey
	Version   Version
	Path      AccountPath
	valStatus valueStatus
}

// BalanceType is how a balance write applies: a signed delta (credit +1 / debit -1) or an
// absolute set (0). It is the single "how it's applied" flag that replaces a separate
// deferred-credit structure — a relative balance is just a balance whose write is folded,
// not set.
type BalanceType int8

const (
	BalanceDebit    BalanceType = -1
	BalanceAbsolute BalanceType = 0
	BalanceCredit   BalanceType = 1
)

func (h WriteHeader) String() string {
	return fmt.Sprintf("%x %s (%d.%d)", h.Address, AccountKey{Path: h.Path, Key: h.Key}, h.Version.TxIndex, h.Version.Incarnation)
}

// Deletes reports whether this write instructs the reader/projection to delete the
// leaf (nil), rather than write its value. It is the branch-agnostic signal the
// writer stamps so a consumer need not re-derive the outcome from the value (or the
// fork). Used by the commitment projection in another package.
func (h WriteHeader) Deletes() bool { return h.valStatus == ValueDeleted }

// VersionedWrite is a single versioned write.  The per-path map it lives
// in fixes the address (map key), path — and, for storage, the slot key.
// The struct carries the header and the path-typed value. orig is the committed
// value the tx first read for this key, captured on the first write and held across
// re-writes so valStatus reflects the net transition (origin -> final), not the last
// step of an intra-tx oscillation.
type VersionedWrite[T any] struct {
	WriteHeader
	Val       T
	orig      T
	cell      *WriteCell[T]
	entry     *AccountEntry
	journaled uint64 // storage: journal.slotEpoch of the slot's latest journal entry
}

// prevFromRecord returns the slot's value before this write, empty if it had none, or nil when
// the write recorded no origin, which makes DomainPut and DomainDel read the value themselves.
// A recorded change from zero is ValueCreated, so ValueChanged with a zero origin is a write
// that was never stamped.
func prevFromRecord(w *VersionedWrite[uint256.Int]) []byte {
	if w.valStatus == ValueChanged && w.orig.IsZero() {
		return nil
	}
	return w.orig.Bytes()
}

func (w *VersionedWrite[T]) bind(e *AccountEntry, c *WriteCell[T]) { w.cell, w.entry = c, e }

func cloneVW[T any](w *VersionedWrite[T]) *VersionedWrite[T] {
	c := *w
	return &c
}

// clonePooled is cloneVW drawing the copy from a typed pool, so a Snapshot that
// escapes into the task result and is later recycled returns its VWs to the pools
// rather than being GC'd.
func clonePooled[T any](w *VersionedWrite[T], get func() *VersionedWrite[T]) *VersionedWrite[T] {
	c := get()
	*c = *w
	return c
}

func (w *VersionedWrite[T]) String() string {
	return fmt.Sprintf("%s: %v", w.WriteHeader, w.Val)
}

// Per-path *VersionedWrite[T] pools. Lifetime is per-tx — WriteSet.ReleaseAndReset
// returns every VW to its pool at tx-finalize. Slice-valued payloads (CodePath)
// have their Val cleared on release to avoid pinning external memory.
var (
	vwPoolAddress  = sync.Pool{New: func() any { return &VersionedWrite[accountValues]{} }}
	vwPoolBalance  = sync.Pool{New: func() any { return &VersionedWrite[uint256.Int]{} }}
	vwPoolNonce    = sync.Pool{New: func() any { return &VersionedWrite[uint64]{} }}
	vwPoolCode     = sync.Pool{New: func() any { return &VersionedWrite[accounts.Code]{} }}
	vwPoolCodeHash = sync.Pool{New: func() any { return &VersionedWrite[accounts.CodeHash]{} }}
	vwPoolCodeSize = sync.Pool{New: func() any { return &VersionedWrite[int]{} }}
	vwPoolStorage  = sync.Pool{New: func() any { return &VersionedWrite[uint256.Int]{} }}
)

func getVWAccountValues() *VersionedWrite[accountValues] {
	return vwPoolAddress.Get().(*VersionedWrite[accountValues])
}

func getVWBalance() *VersionedWrite[uint256.Int] {
	return vwPoolBalance.Get().(*VersionedWrite[uint256.Int])
}
func getVWNonce() *VersionedWrite[uint64] { return vwPoolNonce.Get().(*VersionedWrite[uint64]) }

func getVWCode() *VersionedWrite[accounts.Code] {
	return vwPoolCode.Get().(*VersionedWrite[accounts.Code])
}

func getVWCodeHash() *VersionedWrite[accounts.CodeHash] {
	return vwPoolCodeHash.Get().(*VersionedWrite[accounts.CodeHash])
}
func getVWCodeSize() *VersionedWrite[int] { return vwPoolCodeSize.Get().(*VersionedWrite[int]) }
func getVWStorage() *VersionedWrite[uint256.Int] {
	return vwPoolStorage.Get().(*VersionedWrite[uint256.Int])
}

func putVW[T any](pool *sync.Pool, vw *VersionedWrite[T]) {
	vw.cell, vw.entry = nil, nil
	pool.Put(vw)
}

func releaseVWAccountValues(vw *VersionedWrite[accountValues]) {
	vw.Val = accountValues{} // unpin
	putVW(&vwPoolAddress, vw)
}
func releaseVWBalance(vw *VersionedWrite[uint256.Int]) { putVW(&vwPoolBalance, vw) }
func releaseVWNonce(vw *VersionedWrite[uint64])        { putVW(&vwPoolNonce, vw) }
func releaseVWCode(vw *VersionedWrite[accounts.Code]) {
	vw.Val = accounts.Code{} // unpin bytecode
	putVW(&vwPoolCode, vw)
}
func releaseVWCodeHash(vw *VersionedWrite[accounts.CodeHash]) { putVW(&vwPoolCodeHash, vw) }
func releaseVWCodeSize(vw *VersionedWrite[int])               { putVW(&vwPoolCodeSize, vw) }
func releaseVWStorage(vw *VersionedWrite[uint256.Int])        { putVW(&vwPoolStorage, vw) }

// Slabs double from a small first one, so a path that writes a handful of cells
// buys a handful and a path that writes thousands still amortizes. A reusing set
// keeps its slabs, so the cap is what one outlier may pin on it; past the cap
// the shared pools serve the cells, as they did before the arena, and the set
// keeps its list of those cells only up to vwMaxOverflow.
const (
	vwFirstSlab   = 4
	vwMaxCells    = 1024
	vwMaxOverflow = 4 * vwMaxCells
)

// vwArena hands out VersionedWrite cells from append-only slabs and recycles
// them on reset, which costs no atomics and no per-cell Put. A cell stays valid
// only until that reset, so nothing outside the owning set may hold one. Every
// cell it hands out is zero: a new slab starts zeroed, reset clears what it
// rewinds, and alloc clears a pooled cell.
type vwArena[T any] struct {
	slabs    [][]VersionedWrite[T]
	slab     int
	idx      int
	cap      int
	overflow []*VersionedWrite[T]
}

func (a *vwArena[T]) alloc(get func() *VersionedWrite[T]) *VersionedWrite[T] {
	if a.slab == len(a.slabs) {
		if a.cap == vwMaxCells {
			vw := get()
			*vw = VersionedWrite[T]{} // the pools clear only what pins memory
			a.overflow = append(a.overflow, vw)
			return vw
		}
		a.slabs = append(a.slabs, make([]VersionedWrite[T], a.nextSlab()))
		a.cap += len(a.slabs[a.slab])
	}
	vw := &a.slabs[a.slab][a.idx]
	a.idx++
	if a.idx == len(a.slabs[a.slab]) {
		a.slab++
		a.idx = 0
	}
	return vw
}

func (a *vwArena[T]) nextSlab() int {
	return min(max(a.cap, vwFirstSlab), vwMaxCells-a.cap)
}

func (a *vwArena[T]) reset(release func(*VersionedWrite[T])) {
	for s := 0; s <= a.slab && s < len(a.slabs); s++ {
		used := a.slabs[s]
		if s == a.slab {
			used = used[:a.idx]
		}
		clear(used)
	}
	a.slab, a.idx = 0, 0
	for _, vw := range a.overflow {
		release(vw)
	}
	clear(a.overflow)
	a.overflow = a.overflow[:0]
	if cap(a.overflow) > vwMaxOverflow {
		a.overflow = nil
	}
}

func (ws *WriteSet) newVWAccountValues() *VersionedWrite[accountValues] {
	if ws.cells != nil {
		return ws.cells.accountValues.alloc(getVWAccountValues)
	}
	return getVWAccountValues()
}

// accountValuesVW returns the tx's single ValuesPath write for addr, creating a
// marker (account=nil) write if none exists yet so a selfDestruct/createContract
// write can ride the account cell without a surviving record.
func (ws *WriteSet) accountValuesVW(addr accounts.Address, version Version) *VersionedWrite[accountValues] {
	if vw, ok := ws.GetAccountValues(addr); ok {
		return vw
	}
	vw := ws.newVWAccountValues()
	vw.WriteHeader = WriteHeader{Address: addr, Path: ValuesPath, Version: version}
	vw.Val = accountValues{}
	ws.SetAccountValues(addr, vw)
	return vw
}

// ClearSelfDestruct records a selfDestruct=false marker on addr's single ValuesPath
// write, retracting an earlier removal (EIP-161 revival) without adding a surviving
// record.
func (ws *WriteSet) ClearSelfDestruct(addr accounts.Address, version Version) {
	ws.accountValuesVW(addr, version).Val.selfDestruct = false
}

func (ws *WriteSet) newVWBalance() *VersionedWrite[uint256.Int] {
	if ws.cells != nil {
		return ws.cells.balance.alloc(getVWBalance)
	}
	return getVWBalance()
}

func (ws *WriteSet) newVWNonce() *VersionedWrite[uint64] {
	if ws.cells != nil {
		return ws.cells.nonce.alloc(getVWNonce)
	}
	return getVWNonce()
}

func (ws *WriteSet) newVWCode() *VersionedWrite[accounts.Code] {
	if ws.cells != nil {
		return ws.cells.code.alloc(getVWCode)
	}
	return getVWCode()
}

func (ws *WriteSet) newVWCodeHash() *VersionedWrite[accounts.CodeHash] {
	if ws.cells != nil {
		return ws.cells.codeHash.alloc(getVWCodeHash)
	}
	return getVWCodeHash()
}

func (ws *WriteSet) newVWCodeSize() *VersionedWrite[int] {
	if ws.cells != nil {
		return ws.cells.codeSize.alloc(getVWCodeSize)
	}
	return getVWCodeSize()
}

func (ws *WriteSet) newVWStorage() *VersionedWrite[uint256.Int] {
	if ws.cells != nil {
		return ws.cells.storage.alloc(getVWStorage)
	}
	return getVWStorage()
}

// WriteSet is the cell-pipeline target shape for writes.
// Symmetric with ReadSet — see that type for rationale.
type WriteSet struct {
	accountValues map[accounts.Address]*VersionedWrite[accountValues]
	balance       map[accounts.Address]*VersionedWrite[uint256.Int]
	nonce         map[accounts.Address]*VersionedWrite[uint64]
	code          map[accounts.Address]*VersionedWrite[accounts.Code]
	codeHash      map[accounts.Address]*VersionedWrite[accounts.CodeHash]
	codeSize      map[accounts.Address]*VersionedWrite[int]
	storage       map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int]

	cells *vwArenas // nil until UseArena
}

type vwArenas struct {
	accountValues vwArena[accountValues]
	balance       vwArena[uint256.Int]
	nonce         vwArena[uint64]
	code          vwArena[accounts.Code]
	codeHash      vwArena[accounts.CodeHash]
	codeSize      vwArena[int]
	storage       vwArena[uint256.Int]
}

func (a *vwArenas) reset() {
	a.accountValues.reset(releaseVWAccountValues)
	a.balance.reset(releaseVWBalance)
	a.nonce.reset(releaseVWNonce)
	a.code.reset(releaseVWCode)
	a.codeHash.reset(releaseVWCodeHash)
	a.codeSize.reset(releaseVWCodeSize)
	a.storage.reset(releaseVWStorage)
}

func (ws *WriteSet) ArenaBacked() bool { return ws != nil && ws.cells != nil }

// assertNotArena trips when a set that recycles its cells would hand one out.
// Unreachable while every consumer takes a Snapshot clone; it is here so a
// future caller that passes the live set fails loudly instead of silently.
func (ws *WriteSet) assertNotArena(op string) {
	if dbg.AssertEnabled && ws.ArenaBacked() {
		panic("writeset: " + op + " of an arena-backed set")
	}
}

// UseArena routes this set's cells to its own slabs. Only a set the state keeps
// across txs may do it, and a set that shares its cells out must not (see
// assertNotArena and recycle).
func (ws *WriteSet) UseArena() {
	if ws.cells == nil {
		ws.cells = &vwArenas{}
	}
}

// recycle resets the set and takes its cells from its own slabs from here on.
// Slabs only pay off once the state outlives a tx: a one-shot state would buy
// a slab per path it touches and throw it away.
func (ws *WriteSet) recycle() {
	ws.ReleaseAndReset()
	ws.UseArena()
}

// vwMapPool[T] pools the per-path map[Address]*VersionedWrite[T] containers themselves (values live in vwPool*).
// put() calls clear() rather than freeing, so the map keeps its bucket capacity across txs; callers must release every VW to its vwPool first.
type vwMapPool[T any] struct{ p sync.Pool }

func newVWMapPool[T any]() *vwMapPool[T] {
	return &vwMapPool[T]{p: sync.Pool{New: func() any {
		return make(map[accounts.Address]*VersionedWrite[T])
	}}}
}

func (mp *vwMapPool[T]) get() map[accounts.Address]*VersionedWrite[T] {
	return mp.p.Get().(map[accounts.Address]*VersionedWrite[T])
}

func (mp *vwMapPool[T]) put(m map[accounts.Address]*VersionedWrite[T]) {
	if m == nil {
		return
	}
	clear(m)
	mp.p.Put(m)
}

var (
	wsMapPoolAddress      = newVWMapPool[accountValues]()
	wsMapPoolBalance      = newVWMapPool[uint256.Int]()
	wsMapPoolNonce        = newVWMapPool[uint64]()
	wsMapPoolCode         = newVWMapPool[accounts.Code]()
	wsMapPoolCodeHash     = newVWMapPool[accounts.CodeHash]()
	wsMapPoolCodeSize     = newVWMapPool[int]()
	wsMapPoolStorageInner = sync.Pool{New: func() any {
		return make(map[accounts.StorageKey]*VersionedWrite[uint256.Int])
	}}
	wsMapPoolStorageOuter = sync.Pool{New: func() any {
		return make(map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int])
	}}
)

func wsGetStorageInner() map[accounts.StorageKey]*VersionedWrite[uint256.Int] {
	return wsMapPoolStorageInner.Get().(map[accounts.StorageKey]*VersionedWrite[uint256.Int])
}

func wsPutStorageInner(m map[accounts.StorageKey]*VersionedWrite[uint256.Int]) {
	if m == nil {
		return
	}
	clear(m)
	wsMapPoolStorageInner.Put(m)
}

func wsGetStorageOuter() map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int] {
	return wsMapPoolStorageOuter.Get().(map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int])
}

func wsPutStorageOuter(m map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int]) {
	if m == nil {
		return
	}
	clear(m)
	wsMapPoolStorageOuter.Put(m)
}

// writeSetPut lazily checks out a pooled map and inserts vw at addr.
// First write per tx pays vwMapPool.Get (cheap); subsequent writes are
// direct map insert.  ReleaseAndReset puts the map back on tx-finalize.
func writeSetPut[T any](m *map[accounts.Address]*VersionedWrite[T], addr accounts.Address, vw *VersionedWrite[T], pool *vwMapPool[T]) {
	if *m == nil {
		*m = pool.get()
	}
	(*m)[addr] = vw
}

func (ws *WriteSet) SetAccountValues(addr accounts.Address, vw *VersionedWrite[accountValues]) {
	writeSetPut(&ws.accountValues, addr, vw, wsMapPoolAddress)
}

// AccountValuesRecord returns the account record on addr's single ValuesPath write and
// whether one is present. A bare lifecycle marker (a destruct / create-contract fact with
// no surviving record) reports (nil, false), for callers outside this package that cannot
// name the folded cell value.
func (ws *WriteSet) AccountValuesRecord(addr accounts.Address) (*accounts.Account, bool) {
	vw, ok := ws.accountValues[addr]
	if !ok || vw.Val.IsNil() {
		return nil, false
	}
	return vw.Val.toAccount(), true
}

// NewAccountValuesWrite builds a ValuesPath write carrying the account record, for
// callers outside this package that cannot name the folded cell value. The lifecycle
// facts carried alongside the record default off.
func NewAccountValuesWrite(addr accounts.Address, version Version, acc *accounts.Account) *VersionedWrite[accountValues] {
	vw := &VersionedWrite[accountValues]{
		WriteHeader: WriteHeader{Address: addr, Path: ValuesPath, Version: version},
	}
	vw.Val.setAccount(addr, acc)
	return vw
}

func (ws *WriteSet) SetBalance(addr accounts.Address, vw *VersionedWrite[uint256.Int]) {
	writeSetPut(&ws.balance, addr, vw, wsMapPoolBalance)
}

func (ws *WriteSet) SetNonce(addr accounts.Address, vw *VersionedWrite[uint64]) {
	writeSetPut(&ws.nonce, addr, vw, wsMapPoolNonce)
}

// SetSelfDestruct records the self-destruct fact on addr's single ValuesPath write.
// A nil account record is kept as a marker so the fact rides the cell without a
// surviving record.
func (ws *WriteSet) SetSelfDestruct(addr accounts.Address, vw *VersionedWrite[bool]) {
	av := ws.accountValuesVW(addr, vw.Version)
	av.Val.selfDestruct = vw.Val
}

// SetCreateContract records the create-contract fact on addr's single ValuesPath write.
func (ws *WriteSet) SetCreateContract(addr accounts.Address, vw *VersionedWrite[bool]) {
	av := ws.accountValuesVW(addr, vw.Version)
	av.Val.createContract = vw.Val
}

func (ws *WriteSet) SetCode(addr accounts.Address, vw *VersionedWrite[accounts.Code]) {
	writeSetPut(&ws.code, addr, vw, wsMapPoolCode)
}

func (ws *WriteSet) SetCodeHash(addr accounts.Address, vw *VersionedWrite[accounts.CodeHash]) {
	writeSetPut(&ws.codeHash, addr, vw, wsMapPoolCodeHash)
}

func (ws *WriteSet) SetCodeSize(addr accounts.Address, vw *VersionedWrite[int]) {
	writeSetPut(&ws.codeSize, addr, vw, wsMapPoolCodeSize)
}

func (ws *WriteSet) SetStorage(addr accounts.Address, key accounts.StorageKey, vw *VersionedWrite[uint256.Int]) {
	if ws.storage == nil {
		ws.storage = wsGetStorageOuter()
	}
	inner := ws.storage[addr]
	if inner == nil {
		inner = wsGetStorageInner()
		ws.storage[addr] = inner
	}
	inner[key] = vw
}

func (ws *WriteSet) IsEmpty() bool {
	if ws == nil {
		return true
	}
	return len(ws.accountValues) == 0 && len(ws.balance) == 0 && len(ws.nonce) == 0 &&
		len(ws.code) == 0 && len(ws.codeHash) == 0 && len(ws.codeSize) == 0 && len(ws.storage) == 0
}

// Has reports whether a write exists at h's (Address, Path, Key).
func (ws *WriteSet) Has(h WriteHeader) bool {
	return ws.hasHeader(h)
}

// Filter returns a new WriteSet holding only the writes whose header satisfies
// keep. The kept writes are shared (not cloned) with the receiver.
func (ws *WriteSet) Filter(keep func(WriteHeader) bool) *WriteSet {
	if ws == nil {
		return nil
	}
	ws.assertNotArena("filter")
	out := &WriteSet{}
	for a, vw := range ws.accountValues {
		if keep(vw.WriteHeader) {
			out.SetAccountValues(a, vw)
		}
	}
	for a, vw := range ws.balance {
		if keep(vw.WriteHeader) {
			out.SetBalance(a, vw)
		}
	}
	for a, vw := range ws.nonce {
		if keep(vw.WriteHeader) {
			out.SetNonce(a, vw)
		}
	}
	for a, vw := range ws.code {
		if keep(vw.WriteHeader) {
			out.SetCode(a, vw)
		}
	}
	for a, vw := range ws.codeHash {
		if keep(vw.WriteHeader) {
			out.SetCodeHash(a, vw)
		}
	}
	for a, vw := range ws.codeSize {
		if keep(vw.WriteHeader) {
			out.SetCodeSize(a, vw)
		}
	}
	for a, inner := range ws.storage {
		for k, vw := range inner {
			if keep(vw.WriteHeader) {
				out.SetStorage(a, k, vw)
			}
		}
	}
	return out
}

// Finalize produces the committable write-set for a tx from the raw recorded
// writes: it applies the EIP-6780 net-zero storage wipe, then returns the
// filtered Snapshot. It operates on the write-set alone — no TransactionState —
// so the parallel finalize can be driven straight from the recorded IO.
func (ws *WriteSet) Finalize() *WriteSet {
	ws.zeroSameTxCreateDestructStorage()
	return ws.Snapshot()
}

// zeroSameTxCreateDestructStorage implements EIP-6780 + EIP-7928: when a
// contract is created and self-destructed in the same tx, its storage is wiped
// at end-of-tx, so the BAL records dirty slots as reads (net-zero). Zero the
// storage write values so AsBlockAccessList folds them away.
func (ws *WriteSet) zeroSameTxCreateDestructStorage() {
	for addr, vw := range ws.accountValues {
		if !vw.Val.createContract || !vw.Val.selfDestruct {
			continue
		}
		if inner, ok := ws.storage[addr]; ok {
			for _, s := range inner {
				s.Val = uint256.Int{}
			}
		}
	}
}

// Snapshot returns a frozen typed copy of the recorded writes. Under self-destruct
// only SelfDestruct/Balance/Storage/CreateContract are kept (the BAL needs residual
// balance, the calculator the per-slot deletes, and fee finalization the creation
// marker); the rest drop.
func (ws *WriteSet) Snapshot() *WriteSet {
	out := AcquireWriteSet()

	// The single accountValues VW carries the record plus the selfDestruct and
	// createContract markers. Under self-destruct, drop the surviving record but keep
	// the markers (account = nil): fee finalization and the BAL need the creation
	// marker, and the destruct marker records the wipe.
	for addr, vw := range ws.accountValues {
		c := clonePooled(vw, getVWAccountValues)
		if vw.Val.selfDestruct {
			c.Val.address = accounts.NilAddress
		}
		out.SetAccountValues(addr, c)
	}
	for addr, vw := range ws.balance {
		out.SetBalance(addr, clonePooled(vw, getVWBalance))
	}
	for addr, inner := range ws.storage {
		for k, vw := range inner {
			out.SetStorage(addr, k, clonePooled(vw, getVWStorage))
		}
	}
	// Self-destructed addresses drop their nonce/code/codeHash/codeSize below; the
	// selfDestruct marker lives on the address's accountValues write.
	isSelfDestructed := func(addr accounts.Address) bool {
		vw, ok := ws.accountValues[addr]
		return ok && vw.Val.selfDestruct
	}
	for addr, vw := range ws.nonce {
		if !isSelfDestructed(addr) {
			out.SetNonce(addr, clonePooled(vw, getVWNonce))
		}
	}
	for addr, vw := range ws.code {
		if !isSelfDestructed(addr) {
			out.SetCode(addr, clonePooled(vw, getVWCode))
		}
	}
	for addr, vw := range ws.codeHash {
		if !isSelfDestructed(addr) {
			out.SetCodeHash(addr, clonePooled(vw, getVWCodeHash))
		}
	}
	for addr, vw := range ws.codeSize {
		if !isSelfDestructed(addr) {
			out.SetCodeSize(addr, clonePooled(vw, getVWCodeSize))
		}
	}
	return out
}

func (ws *WriteSet) SetEmptyRemoval(addr accounts.Address, version Version) {
	ws.deleteAddr(addr)
	vw := ws.accountValuesVW(addr, version)
	vw.Val.selfDestruct = true
	ws.SetBalance(addr, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: version, valStatus: ValueDeleted},
	})
}

// SetContractRemoval is SetEmptyRemoval for a destroyed contract rather than a
// touched-empty EOA. It additionally stamps the CodeHash ValueDeleted — the "code now
// removed" signal that survives the footprint clear, letting the fee calc tell a
// destroyed contract (burn the delayed fee, stay removed) from an EIP-161 empty EOA
// (credit the fee, revive).
func (ws *WriteSet) SetContractRemoval(addr accounts.Address, version Version) {
	ws.SetEmptyRemoval(addr, version)
	ws.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{
		WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: version, valStatus: ValueDeleted},
		Val:         accounts.EmptyCodeHash,
	})
}

func (ws *WriteSet) deleteAddr(addr accounts.Address) {
	delete(ws.accountValues, addr)
	delete(ws.balance, addr)
	delete(ws.nonce, addr)
	delete(ws.code, addr)
	delete(ws.codeHash, addr)
	delete(ws.codeSize, addr)
	delete(ws.storage, addr)
}

// createWriteSnapshot holds a deep copy of the account-record writes that
// createObject/createAccount overwrite when (re)creating an account, so a
// reverted recreation can restore the prior writes.
type createWriteSnapshot struct {
	address  *VersionedWrite[accountValues]
	balance  *VersionedWrite[uint256.Int]
	nonce    *VersionedWrite[uint64]
	codeHash *VersionedWrite[accounts.CodeHash]
}

// snapshotCreateFields clones the account-record writes that a subsequent
// createObject/createAccount will overwrite, so a reverted recreation can
// restore them. code/codeSize/storage are excluded: they carry their own
// field-level journal entries that self-revert.
func (ws *WriteSet) snapshotCreateFields(addr accounts.Address) *createWriteSnapshot {
	snap := &createWriteSnapshot{}
	if vw, ok := ws.accountValues[addr]; ok {
		snap.address = cloneVW(vw)
	}
	if vw, ok := ws.balance[addr]; ok {
		snap.balance = cloneVW(vw)
	}
	if vw, ok := ws.nonce[addr]; ok {
		snap.nonce = cloneVW(vw)
	}
	if vw, ok := ws.codeHash[addr]; ok {
		snap.codeHash = cloneVW(vw)
	}
	return snap
}

// restoreCreateFields reverts the account-record writes overwritten by a
// recreation back to snap (nil entries in snap become deletions). Only the
// fields creation writes are touched.
func (ws *WriteSet) restoreCreateFields(addr accounts.Address, snap *createWriteSnapshot) {
	delete(ws.accountValues, addr)
	delete(ws.balance, addr)
	delete(ws.nonce, addr)
	delete(ws.codeHash, addr)
	if snap == nil {
		return
	}
	if snap.address != nil {
		ws.SetAccountValues(addr, snap.address)
	}
	if snap.balance != nil {
		ws.SetBalance(addr, snap.balance)
	}
	if snap.nonce != nil {
		ws.SetNonce(addr, snap.nonce)
	}
	if snap.codeHash != nil {
		ws.SetCodeHash(addr, snap.codeHash)
	}
}

// Count is the total number of writes across all paths.
func (ws *WriteSet) Count() int {
	if ws == nil {
		return 0
	}
	n := len(ws.accountValues) + len(ws.balance) + len(ws.nonce) +
		len(ws.code) + len(ws.codeHash) + len(ws.codeSize)
	for _, inner := range ws.storage {
		n += len(inner)
	}
	return n
}

func (ws *WriteSet) GetAccountValues(addr accounts.Address) (*VersionedWrite[accountValues], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.accountValues[addr]
	return vw, ok
}

func (ws *WriteSet) GetBalance(addr accounts.Address) (*VersionedWrite[uint256.Int], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.balance[addr]
	return vw, ok
}

func (ws *WriteSet) GetNonce(addr accounts.Address) (*VersionedWrite[uint64], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.nonce[addr]
	return vw, ok
}

func (ws *WriteSet) GetSelfDestruct(addr accounts.Address) (*VersionedWrite[bool], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.accountValues[addr]
	if !ok || !vw.Val.selfDestruct {
		return nil, false
	}
	return &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: vw.Version, valStatus: vw.valStatus}, Val: true}, true
}

func (ws *WriteSet) GetCreateContract(addr accounts.Address) (*VersionedWrite[bool], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.accountValues[addr]
	if !ok || !vw.Val.createContract {
		return nil, false
	}
	return &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: CreateContractPath, Version: vw.Version, valStatus: vw.valStatus}, Val: true}, true
}

func (ws *WriteSet) GetCode(addr accounts.Address) (*VersionedWrite[accounts.Code], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.code[addr]
	return vw, ok
}

func (ws *WriteSet) GetCodeHash(addr accounts.Address) (*VersionedWrite[accounts.CodeHash], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.codeHash[addr]
	return vw, ok
}

func (ws *WriteSet) GetCodeSize(addr accounts.Address) (*VersionedWrite[int], bool) {
	if ws == nil {
		return nil, false
	}
	vw, ok := ws.codeSize[addr]
	return vw, ok
}

func (ws *WriteSet) GetStorage(addr accounts.Address, key accounts.StorageKey) (*VersionedWrite[uint256.Int], bool) {
	if ws == nil {
		return nil, false
	}
	inner := ws.storage[addr]
	if inner == nil {
		return nil, false
	}
	vw, ok := inner[key]
	return vw, ok
}

// forEachAddr calls f for every address with at least one entry, allocating
// nothing. An address present in several paths is visited once per path, so
// callers must tolerate repeats (use addrs() when a deduped set is required).
func (ws *WriteSet) forEachAddr(f func(accounts.Address)) {
	if ws == nil {
		return
	}
	for a := range ws.accountValues {
		f(a)
	}
	for a := range ws.balance {
		f(a)
	}
	for a := range ws.nonce {
		f(a)
	}
	for a := range ws.code {
		f(a)
	}
	for a := range ws.codeHash {
		f(a)
	}
	for a := range ws.codeSize {
		f(a)
	}
	for a := range ws.storage {
		f(a)
	}
}

// addrs returns the union of all addresses that have at least one entry.
// Iteration order across the union is non-deterministic — caller sorts
// before use if determinism matters.
func (ws *WriteSet) addrs() map[accounts.Address]struct{} {
	out := map[accounts.Address]struct{}{}
	for a := range ws.accountValues {
		out[a] = struct{}{}
	}
	for a := range ws.balance {
		out[a] = struct{}{}
	}
	for a := range ws.nonce {
		out[a] = struct{}{}
	}
	for a := range ws.code {
		out[a] = struct{}{}
	}
	for a := range ws.codeHash {
		out[a] = struct{}{}
	}
	for a := range ws.codeSize {
		out[a] = struct{}{}
	}
	for a := range ws.storage {
		out[a] = struct{}{}
	}
	return out
}

// Per-path typed iterators over the write collections. Consumers that depend on
// the self-destruct-vs-field priority iterate these in explicit order (e.g.
// SelfDestructs before the reviving field writes) rather than relying on a flat
// stream's element order.
// hasPath reports whether the set holds a write of path, so a caller can skip
// ranging that iterator (a range-over-func loop allocates even when nothing is
// yielded). Incarnation, self-destruct and create-contract are folded into the
// accountValues cell, so they share its presence.
func (ws *WriteSet) hasPath(path AccountPath) bool {
	if ws == nil {
		return false
	}
	switch path {
	case BalancePath:
		return len(ws.balance) > 0
	case NoncePath:
		return len(ws.nonce) > 0
	case ValuesPath, SelfDestructPath, CreateContractPath:
		return len(ws.accountValues) > 0
	case CodeHashPath:
		return len(ws.codeHash) > 0
	case CodePath:
		return len(ws.code) > 0
	case CodeSizePath:
		return len(ws.codeSize) > 0
	case StoragePath:
		return len(ws.storage) > 0
	}
	return true
}

func (ws *WriteSet) Balances() iter.Seq2[accounts.Address, *VersionedWrite[uint256.Int]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[uint256.Int](nil))
	}
	return maps.All(ws.balance)
}

func (ws *WriteSet) Nonces() iter.Seq2[accounts.Address, *VersionedWrite[uint64]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[uint64](nil))
	}
	return maps.All(ws.nonce)
}

func (ws *WriteSet) AccountValues() iter.Seq2[accounts.Address, *VersionedWrite[accountValues]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[accountValues](nil))
	}
	return maps.All(ws.accountValues)
}

// RelativeBalanceCredits returns the net credit each address accumulated as an unresolved relative
// balance record (a blind credit never observed in this tx), for the in-order apply to resolve at
// the settled floor. A record collapsed to absolute (the tx read or wrote the balance) is excluded:
// its value already rode the normal balance write. Returns nil when there are none.
func (ws *WriteSet) RelativeBalanceCredits() map[accounts.Address]uint256.Int {
	if ws == nil {
		return nil
	}
	var out map[accounts.Address]uint256.Int
	for addr, vw := range ws.accountValues {
		if vw.Val.IsNil() || vw.Val.balanceType != BalanceCredit {
			continue
		}
		if out == nil {
			out = make(map[accounts.Address]uint256.Int)
		}
		out[addr] = vw.Val.balance
	}
	return out
}

// AddRelativeBalanceCredit records a blind credit delta on addr's relative balance record,
// creating it if absent and accumulating into an existing relative one. The non-journaled
// counterpart of recordWriteBalanceDelta, used to inject a relative credit outside execution.
func (ws *WriteSet) AddRelativeBalanceCredit(addr accounts.Address, amount uint256.Int, version Version) {
	vw := ws.accountValuesVW(addr, version)
	if vw.Val.IsNil() {
		vw.Val.address = addr
	}
	if vw.Val.balanceType == BalanceAbsolute {
		vw.Val.balanceType, vw.Val.balance = BalanceCredit, amount
	} else {
		vw.Val.balanceType, vw.Val.balance = combineBalanceDelta(vw.Val.balanceType, vw.Val.balance, BalanceCredit, amount)
	}
	vw.Version = version
}

// RelativeBalanceRecord returns addr's balance record delta magnitude, its type, and whether a
// record exists, for the apply-side resolver to fold onto the settled floor.
func (ws *WriteSet) RelativeBalanceRecord(addr accounts.Address) (balance uint256.Int, bt BalanceType, ok bool) {
	vw, found := ws.GetAccountValues(addr)
	if !found || vw.Val.IsNil() {
		return uint256.Int{}, BalanceAbsolute, false
	}
	return vw.Val.balance, vw.Val.balanceType, true
}

func (ws *WriteSet) SelfDestructs() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return func(yield func(accounts.Address, *VersionedWrite[bool]) bool) {
		if ws == nil {
			return
		}
		var scratch VersionedWrite[bool]
		for addr, vw := range ws.accountValues {
			if !vw.Val.selfDestruct {
				continue
			}
			scratch = VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: vw.Version, valStatus: vw.valStatus}, Val: true}
			if !yield(addr, &scratch) {
				return
			}
		}
	}
}

func (ws *WriteSet) CreateContracts() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return func(yield func(accounts.Address, *VersionedWrite[bool]) bool) {
		if ws == nil {
			return
		}
		var scratch VersionedWrite[bool]
		for addr, vw := range ws.accountValues {
			if !vw.Val.createContract {
				continue
			}
			scratch = VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: CreateContractPath, Version: vw.Version, valStatus: vw.valStatus}, Val: true}
			if !yield(addr, &scratch) {
				return
			}
		}
	}
}

func (ws *WriteSet) Codes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.Code]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[accounts.Code](nil))
	}
	return maps.All(ws.code)
}

func (ws *WriteSet) CodeHashes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.CodeHash]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[accounts.CodeHash](nil))
	}
	return maps.All(ws.codeHash)
}

func (ws *WriteSet) CodeSizes() iter.Seq2[accounts.Address, *VersionedWrite[int]] {
	if ws == nil {
		return maps.All(map[accounts.Address]*VersionedWrite[int](nil))
	}
	return maps.All(ws.codeSize)
}

// StorageChanges has nothing to filter: a plain WriteSet carries no version map
// to compare a write against, so its writes are already the changed ones.
func (ws *WriteSet) StorageChanges() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	return ws.Storages()
}

func (ws *WriteSet) AccountChanges() iter.Seq[accounts.Address] { return accountChangeAddrs(ws) }

func (ws *WriteSet) Storages() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	if ws == nil {
		return maps.All(map[accounts.Address]map[accounts.StorageKey]*VersionedWrite[uint256.Int](nil))
	}
	return maps.All(ws.storage)
}

func eachWriteHeaderOf[T any](m map[accounts.Address]*VersionedWrite[T], yield func(WriteHeader) bool) bool {
	if len(m) == 0 {
		return true
	}
	for _, vw := range m {
		if !yield(vw.WriteHeader) {
			return false
		}
	}
	return true
}

// version returns the tx index and incarnation this write set was produced at; every write in a set
// shares the one run's version.
func (ws *WriteSet) version() (int, Incarnation) {
	for h := range ws.AllHeaders() {
		return h.Version.TxIndex, h.Version.Incarnation
	}
	panic("write stamp: empty write set")
}

// AllHeaders visits the type-agnostic header of every write; the value is read
// typed-by-path from the per-path maps, so nothing is erased to an interface.
func (ws *WriteSet) AllHeaders() iter.Seq[WriteHeader] {
	return func(yield func(WriteHeader) bool) {
		if ws == nil {
			return
		}
		for h := range ws.accountHeaders() {
			if !yield(h) {
				return
			}
		}
		for _, inner := range ws.storage {
			for _, vw := range inner {
				if !yield(vw.WriteHeader) {
					return
				}
			}
		}
	}
}

// accountHeaders is AllHeaders without the storage writes.
func (ws *WriteSet) accountHeaders() iter.Seq[WriteHeader] {
	return func(yield func(WriteHeader) bool) {
		if ws == nil {
			return
		}
		_ = eachWriteHeaderOf(ws.accountValues, yield) &&
			eachWriteHeaderOf(ws.balance, yield) &&
			eachWriteHeaderOf(ws.nonce, yield) &&
			eachWriteHeaderOf(ws.code, yield) &&
			eachWriteHeaderOf(ws.codeHash, yield) &&
			eachWriteHeaderOf(ws.codeSize, yield)
	}
}

// ReleaseAndReset returns every *VersionedWrite[T] to its typed pool, or rewinds the set's arena, then the per-path maps to their map-pools (see vwMapPool). Called at tx-finalize.
func (ws *WriteSet) ReleaseAndReset() {
	if ws.cells != nil {
		ws.ReleaseMaps()
		ws.cells.reset()
		return
	}
	for _, vw := range ws.accountValues {
		releaseVWAccountValues(vw)
	}
	for _, vw := range ws.balance {
		releaseVWBalance(vw)
	}
	for _, vw := range ws.nonce {
		releaseVWNonce(vw)
	}
	for _, vw := range ws.code {
		releaseVWCode(vw)
	}
	for _, vw := range ws.codeHash {
		releaseVWCodeHash(vw)
	}
	for _, vw := range ws.codeSize {
		releaseVWCodeSize(vw)
	}
	for _, inner := range ws.storage {
		for _, vw := range inner {
			releaseVWStorage(vw)
		}
	}
	ws.ReleaseMaps()
}

// ReleaseMaps returns the map containers to their pools without releasing the
// VersionedWrite values. Use ReleaseAndReset only for sets whose VWs came from
// the vwPools and are exclusively owned.
func (ws *WriteSet) ReleaseMaps() {
	wsMapPoolAddress.put(ws.accountValues)
	wsMapPoolBalance.put(ws.balance)
	wsMapPoolNonce.put(ws.nonce)
	wsMapPoolCode.put(ws.code)
	wsMapPoolCodeHash.put(ws.codeHash)
	wsMapPoolCodeSize.put(ws.codeSize)
	for _, inner := range ws.storage {
		wsPutStorageInner(inner)
	}
	wsPutStorageOuter(ws.storage)
	cells := ws.cells
	*ws = WriteSet{}
	ws.cells = cells
}

// delCell drops addr's cell, returning it to its pool unless the set recycles
// its own cells.
func delCell[K comparable, T any](ws *WriteSet, m map[K]*VersionedWrite[T], k K, release func(*VersionedWrite[T])) {
	vw, ok := m[k]
	if !ok {
		return
	}
	if ws.cells == nil {
		release(vw)
	}
	delete(m, k)
}

func (ws *WriteSet) DelBalance(addr accounts.Address) {
	delCell(ws, ws.balance, addr, releaseVWBalance)
}

func (ws *WriteSet) DelNonce(addr accounts.Address) {
	delCell(ws, ws.nonce, addr, releaseVWNonce)
}

// restoreSelfDestruct sets addr's selfDestruct marker back to its pre-destruct value prev on
// revert, and drops the ValuesPath cell when that leaves it contentless. A self-destruct that
// allocated the cell only to carry its marker (prev=false) is dropped so the account reads its
// committed base again; a lingering bare marker (nil address, no record) otherwise reads as a
// removal, leaving the reverted account absent. A destruct over an already-destructed account
// (prev=true) keeps the marker — the cell is not contentless — so it is never dropped. One path,
// so the drop does not depend on how the revert routed here (R10).
func (ws *WriteSet) restoreSelfDestruct(addr accounts.Address, prev bool) {
	vw, ok := ws.accountValues[addr]
	if !ok {
		return
	}
	vw.Val.selfDestruct = prev
	if vw.Val.contentless() {
		ws.DelAccountValues(addr)
	}
}

// DelAccountValues drops addr's ValuesPath write. Used to revert a relative balance delta that
// created the write (no record existed before it).
func (ws *WriteSet) DelAccountValues(addr accounts.Address) {
	delCell(ws, ws.accountValues, addr, releaseVWAccountValues)
}

// restoreBalanceDelta restores the balance and kind a relative delta overwrote on an existing
// ValuesPath write.
func (ws *WriteSet) restoreBalanceDelta(addr accounts.Address, prevBalance uint256.Int, prevType BalanceType) {
	if vw, ok := ws.accountValues[addr]; ok && !vw.Val.IsNil() {
		vw.Val.balance = prevBalance
		vw.Val.balanceType = prevType
	}
}

func (ws *WriteSet) DelCode(addr accounts.Address) {
	delCell(ws, ws.code, addr, releaseVWCode)
}

func (ws *WriteSet) DelCodeHash(addr accounts.Address) {
	delCell(ws, ws.codeHash, addr, releaseVWCodeHash)
}

func (ws *WriteSet) DelCodeSize(addr accounts.Address) {
	delCell(ws, ws.codeSize, addr, releaseVWCodeSize)
}

func (ws *WriteSet) DelStorage(addr accounts.Address, key accounts.StorageKey) {
	inner := ws.storage[addr]
	if inner == nil {
		return
	}
	delCell(ws, inner, key, releaseVWStorage)
	if len(inner) == 0 {
		delete(ws.storage, addr)
	}
}

// updateBalance, updateNonce etc. are typed in-place mutations on the
// existing per-path entry.  No-op when no entry exists for addr.
func (ws *WriteSet) updateBalance(addr accounts.Address, val uint256.Int, deleted bool) {
	if vw, ok := ws.balance[addr]; ok {
		vw.Val = val
		vw.valStatus = ValueChanged
		if deleted {
			vw.valStatus = ValueDeleted
		}
	}
}

func (ws *WriteSet) balanceDeleted(addr accounts.Address) bool {
	vw, ok := ws.GetBalance(addr)
	return ok && vw.Deletes()
}

func (ws *WriteSet) updateStorage(addr accounts.Address, key accounts.StorageKey, val uint256.Int) {
	if inner := ws.storage[addr]; inner != nil {
		if vw, ok := inner[key]; ok {
			vw.Val = val
			// A journal revert restores an earlier value; re-stamp against the
			// captured origin so valStatus tracks the restored value, not the
			// reverted write it replaced.
			vw.valStatus = storageValueStatus(vw.orig, val)
		}
	}
}

func (ws *WriteSet) updateNonce(addr accounts.Address, val uint64) {
	if vw, ok := ws.nonce[addr]; ok {
		vw.Val = val
	}
}

func valueString(path AccountPath, value any) string {
	if value == nil {
		return "<nil>"
	}
	switch path {
	case ValuesPath:
		return fmt.Sprintf("%+v", value)
	case BalancePath:
		num := value.(uint256.Int)
		return (&num).String()
	case StoragePath:
		num := value.(uint256.Int)
		return num.Hex()[2:]
	case NoncePath:
		return strconv.FormatUint(value.(uint64), 10)
	case CodePath:
		if v, ok := value.(accounts.Code); ok {
			l := min(v.Len(), 40)
			return hex.EncodeToString(v.Bytes[0:l])
		}
		return "<unknown-code>"
	}

	return fmt.Sprint(value)
}

type versionedStateReader struct {
	txIndex     int
	reads       ReadSet
	versionMap  *VersionMap
	stateReader StateReader
}

func NewVersionedStateReader(txIndex int, reads ReadSet, versionMap *VersionMap, stateReader StateReader) *versionedStateReader {
	return &versionedStateReader{txIndex: txIndex, reads: reads, versionMap: versionMap, stateReader: stateReader}
}

func (vr *versionedStateReader) SetTrace(trace bool, tracePrefix string) {
	vr.stateReader.SetTrace(trace, tracePrefix)
}

func (vr *versionedStateReader) Trace() bool {
	return vr.stateReader.Trace()
}

func (vr *versionedStateReader) TracePrefix() string {
	return vr.stateReader.TracePrefix()
}

func (vr *versionedStateReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	if r, ok := vr.reads.GetAccountValues(address); ok && r.Val != nil && !r.Val.IsNil() && r.accSource != AccountFromBAL {
		account := r.Val.Account()
		updated := vr.applyVersionedUpdates(address, *account)
		return &updated, nil
	}

	if vr.versionMap == nil {
		if vr.stateReader == nil {
			return nil, nil
		}
		return vr.stateReader.ReadAccountData(address)
	}
	return vr.versionMap.ApplyView(vr.txIndex, vr.stateReader).ReadAccountData(address)
}

func (vr *versionedStateReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return vr.ReadAccountData(accounts.InternAddress(address))
}

func (vr *versionedStateReader) HasAccount(address common.Address) (bool, error) {
	acc, err := vr.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

// Per-path versionedUpdate helpers return the cell value if a Done or Dependency
// (Estimate) write exists at txIndex — a Dependency cell holds the same latest
// in-block write a Done cell does, and finalize reconstruction must consume it
// rather than fall back to the pre-block DB value — else zero value and ok=false.

func versionedUpdateBalance(vm *VersionMap, addr accounts.Address, txIndex int) (uint256.Int, bool) {
	val, res, ok := vm.ReadBalance(addr, txIndex)
	if ok && res.Status() != MVReadResultNone {
		return val, true
	}
	return uint256.Int{}, false
}

// destroyedAbove reports whether a Done destruct below txIndex sits at or above
// the cell res read. A destruct erases nonce and code hash without a cell of its
// own, so such a cell is stale.
func (vm *VersionMap) destroyedAbove(addr accounts.Address, res ReadResult, txIndex int) bool {
	_, ok := vm.FindDoneSelfDestructInRange(addr, res.DepIdx(), txIndex, true)
	return ok
}

func versionedUpdateNonce(vm *VersionMap, addr accounts.Address, txIndex int) (uint64, bool) {
	val, res, ok := vm.ReadNonce(addr, txIndex)
	if ok && res.Status() != MVReadResultNone {
		if vm.destroyedAbove(addr, res, txIndex) {
			return 0, true
		}
		return val, true
	}
	return 0, false
}

func versionedUpdateCode(vm *VersionMap, addr accounts.Address, txIndex int) (accounts.Code, bool) {
	val, res, ok := vm.ReadCode(addr, txIndex)
	if ok && res.Status() != MVReadResultNone {
		return val, true
	}
	return accounts.Code{}, false
}

func versionedUpdateCodeHash(vm *VersionMap, addr accounts.Address, txIndex int) (accounts.CodeHash, bool) {
	val, res, ok := vm.ReadCodeHash(addr, txIndex)
	if ok && res.Status() != MVReadResultNone {
		if vm.destroyedAbove(addr, res, txIndex) {
			return accounts.EmptyCodeHash, true
		}
		return val, true
	}
	return accounts.CodeHash{}, false
}

// applyVersionedUpdates overlays versionMap field cells onto account, so field-only updates from prior txs are not missed when only a subset of fields was read.
func (vr versionedStateReader) applyVersionedUpdates(address accounts.Address, account accounts.Account) accounts.Account {
	vr.versionMap.applySubFieldWrites(address, vr.txIndex, &account)
	return account
}

func (vr versionedStateReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	if r, ok := vr.reads.GetAccountValues(address); ok && r.Val != nil && !r.Val.IsNil() && r.accSource != AccountFromBAL {
		account := r.Val.Account()
		updated := vr.applyVersionedUpdates(address, *account)
		return &updated, nil
	}

	if vr.stateReader != nil {
		account, err := vr.stateReader.ReadAccountDataForDebug(address)
		if err != nil {
			return nil, err
		}

		if account != nil {
			updated := vr.applyVersionedUpdates(address, *account)
			return &updated, nil
		}
	}

	return nil, nil
}

func (vr versionedStateReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	if r, ok := vr.reads.GetStorage(address, key); ok {
		return r.Val, true, nil
	}

	// Check version map for storage written by prior transactions.
	if vr.versionMap != nil {
		if val, res, ok, wipe := liveStorageValue(vr.versionMap, address, key, vr.txIndex); ok && res.Status() != MVReadResultNone {
			return val, wipe == wipeNone, nil
		}
	}

	if vr.stateReader != nil {
		return vr.stateReader.ReadAccountStorage(address, key)
	}

	return uint256.Int{}, false, nil
}

func (vr versionedStateReader) ReadAccountCode(address accounts.Address) ([]byte, error) {
	if r, ok := vr.reads.GetCode(address); ok && r.Val.Bytes != nil {
		return r.Val.Bytes, nil
	} else if ok && codeBytesDropped(r.Val) && vr.stateReader != nil {
		return vr.stateReader.ReadAccountCode(address)
	}

	// Check version map for CodePath entries written by prior transactions
	// (e.g. EIP-7702 delegation set by an earlier tx in the same block).
	if vr.versionMap != nil {
		if state, _, destroyedAt, _ := vr.versionMap.AccountLifecycleAt(address, vr.txIndex); state != LifecycleLive {
			if code, res, ok := vr.versionMap.ReadCode(address, vr.txIndex); ok &&
				res.resolved() && res.DepIdx() > destroyedAt {
				return code.Bytes, nil
			}
			return nil, nil
		}
		if code, ok := versionedUpdateCode(vr.versionMap, address, vr.txIndex); ok {
			return code.Bytes, nil
		}
	}

	if vr.stateReader != nil {
		return vr.stateReader.ReadAccountCode(address)
	}

	return nil, nil
}

func (vr versionedStateReader) ReadAccountCodeSize(address accounts.Address) (int, error) {
	if r, ok := vr.reads.GetCode(address); ok && r.Val.Bytes != nil {
		return len(r.Val.Bytes), nil
	} else if ok && codeBytesDropped(r.Val) && vr.stateReader != nil {
		return vr.stateReader.ReadAccountCodeSize(address)
	}

	if vr.versionMap != nil {
		if state, _, destroyedAt, _ := vr.versionMap.AccountLifecycleAt(address, vr.txIndex); state != LifecycleLive {
			if code, res, ok := vr.versionMap.ReadCode(address, vr.txIndex); ok &&
				res.resolved() && res.DepIdx() > destroyedAt {
				return len(code.Bytes), nil
			}
			return 0, nil
		}
		if code, ok := versionedUpdateCode(vr.versionMap, address, vr.txIndex); ok {
			return len(code.Bytes), nil
		}
	}

	if vr.stateReader != nil {
		return vr.stateReader.ReadAccountCodeSize(address)
	}

	return 0, nil
}

func (vr versionedStateReader) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	if r, ok := vr.reads.GetAccountValues(address); ok && r.Val != nil && !r.Val.IsNil() && r.accSource != AccountFromBAL {
		return r.Val.Account().Incarnation, nil
	}

	if vr.stateReader != nil {
		return vr.stateReader.ReadAccountIncarnation(address)
	}

	return 0, nil
}

// SetAccountFieldFromMap resolves an account field from the version map and
// sets it into out, returning whether a Done value was found.
func SetAccountFieldFromMap(out *WriteSet, vm *VersionMap, addr accounts.Address, path AccountPath, ver Version, txIdx int) bool {
	switch path {
	case BalancePath:
		v, rr, found := vm.ReadBalance(addr, txIdx)
		if found && rr.resolved() {
			out.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: ver}, Val: v})
			return true
		}
	case NoncePath:
		v, rr, found := vm.ReadNonce(addr, txIdx)
		if found && rr.resolved() {
			out.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: ver}, Val: v})
			return true
		}
	case CodeHashPath:
		v, rr, found := vm.ReadCodeHash(addr, txIdx)
		if found && rr.resolved() {
			out.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: ver}, Val: v})
			return true
		}
	}
	return false
}

// SetAccountFieldZero sets the post-destruction zero value for path into out. Path must be Balance/Nonce/CodeHash.
func SetAccountFieldZero(out *WriteSet, addr accounts.Address, path AccountPath, ver Version) {
	switch path {
	case BalancePath:
		out.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: ver}})
	case NoncePath:
		out.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: ver}})
	case CodeHashPath:
		out.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: ver}, Val: accounts.EmptyCodeHash})
	}
}

// SetAccountFieldFromAccount sets path's value from acc into out (acc may be nil — falls back to zero, except CodeHash becomes EmptyCodeHash).
func SetAccountFieldFromAccount(out *WriteSet, addr accounts.Address, path AccountPath, ver Version, acc *accounts.Account) {
	switch path {
	case BalancePath:
		var v uint256.Int
		if acc != nil {
			v = acc.Balance
		}
		out.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: ver}, Val: v})
	case NoncePath:
		var v uint64
		if acc != nil {
			v = acc.Nonce
		}
		out.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: ver}, Val: v})
	case CodeHashPath:
		v := accounts.EmptyCodeHash
		if acc != nil {
			v = acc.CodeHash
		}
		out.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: ver}, Val: v})
	}
}

// TouchUpdates feeds the write set directly to a commitment.Updates buffer
// via TouchPlainKeyDirect, one partial Update per write. The buffer merges
// per key (ModeUpdate and ModeParallel both accumulate flags additively).
func (ws *WriteSet) TouchUpdates(updates *commitment.Updates) {
	if ws == nil {
		return
	}
	for addr, w := range ws.balance {
		addrVal := addr.Value()
		updates.TouchPlainKeyDirect(string(addrVal[:]), &commitment.Update{
			Flags:   commitment.BalanceUpdate,
			Balance: w.Val,
		})
	}
	for addr, w := range ws.nonce {
		addrVal := addr.Value()
		updates.TouchPlainKeyDirect(string(addrVal[:]), &commitment.Update{
			Flags: commitment.NonceUpdate,
			Nonce: w.Val,
		})
	}
	for addr, w := range ws.codeHash {
		addrVal := addr.Value()
		updates.TouchPlainKeyDirect(string(addrVal[:]), &commitment.Update{
			Flags:    commitment.CodeUpdate,
			CodeHash: w.Val.Value(),
		})
	}
	for addr, w := range ws.code {
		addrVal := addr.Value()
		updates.TouchPlainKeyDirect(string(addrVal[:]), &commitment.Update{
			Flags:    commitment.CodeUpdate,
			CodeHash: w.Val.Hash.Value(),
		})
	}
	for addr, w := range ws.accountValues {
		if w.Val.selfDestruct {
			addrVal := addr.Value()
			updates.TouchPlainKeyDirect(string(addrVal[:]), &commitment.Update{
				Flags: commitment.DeleteUpdate,
			})
		}
	}
	for addr, inner := range ws.storage {
		addrVal := addr.Value()
		for key, w := range inner {
			vBytes := w.Val.Bytes()
			keyVal := key.Value()
			composite := make([]byte, 20+32)
			copy(composite, addrVal[:])
			copy(composite[20:], keyVal[:])
			var u commitment.Update
			u.StorageLen = int8(len(vBytes))
			if len(vBytes) == 0 {
				u.Flags = commitment.DeleteUpdate
			} else {
				u.Flags = commitment.StorageUpdate
				copy(u.Storage[:], vBytes)
			}
			updates.TouchPlainKeyDirect(string(composite), &u)
		}
	}
}

// hasHeader reports whether a write exists at h's (Address, Path, Key).
func (ws *WriteSet) hasHeader(h WriteHeader) bool {
	if ws == nil {
		return false
	}
	switch h.Path {
	case ValuesPath:
		_, ok := ws.accountValues[h.Address]
		return ok
	case BalancePath:
		_, ok := ws.balance[h.Address]
		return ok
	case NoncePath:
		_, ok := ws.nonce[h.Address]
		return ok
	case SelfDestructPath:
		vw, ok := ws.accountValues[h.Address]
		return ok && vw.Val.selfDestruct
	case CreateContractPath:
		vw, ok := ws.accountValues[h.Address]
		return ok && vw.Val.createContract
	case CodePath:
		_, ok := ws.code[h.Address]
		return ok
	case CodeHashPath:
		_, ok := ws.codeHash[h.Address]
		return ok
	case CodeSizePath:
		_, ok := ws.codeSize[h.Address]
		return ok
	case StoragePath:
		if inner, ok := ws.storage[h.Address]; ok {
			_, ok := inner[h.Key]
			return ok
		}
	}
	return false
}

// MergeFrom merges src into ws in place, with src winning on (addr,path,key). It value-copies
// each VersionedWrite, so neither set sees the other's later in-place recordWrite edits.
func (ws *WriteSet) MergeFrom(src *WriteSet) {
	if src == nil {
		return
	}
	ws.assertNotArena("merge")
	src.assertNotArena("merge")
	for a, vw := range src.accountValues {
		ws.SetAccountValues(a, cloneVW(vw))
	}
	for a, vw := range src.balance {
		ws.SetBalance(a, cloneVW(vw))
	}
	for a, vw := range src.nonce {
		ws.SetNonce(a, cloneVW(vw))
	}
	for a, vw := range src.code {
		ws.SetCode(a, cloneVW(vw))
	}
	for a, vw := range src.codeHash {
		ws.SetCodeHash(a, cloneVW(vw))
	}
	for a, vw := range src.codeSize {
		ws.SetCodeSize(a, cloneVW(vw))
	}
	for a, inner := range src.storage {
		for key, vw := range inner {
			ws.SetStorage(a, key, cloneVW(vw))
		}
	}
}

// Merge returns the union of prev and next, with next winning on (addr,path,key).
func (ws *WriteSet) Merge(next *WriteSet) *WriteSet {
	ws.assertNotArena("merge")
	next.assertNotArena("merge")
	if ws.IsEmpty() {
		return next
	}
	if next.IsEmpty() {
		return ws
	}
	out := &WriteSet{}
	out.MergeFrom(ws)
	out.MergeFrom(next)
	return out
}

// hasNewWrite: returns true if the current set has a new write compared to the input
func (ws *WriteSet) HasNewWrite(cmpSet *WriteSet) bool {
	if ws.IsEmpty() {
		return false
	}
	if cmpSet.IsEmpty() || ws.Count() > cmpSet.Count() {
		return true
	}
	for h := range ws.AllHeaders() {
		if !cmpSet.hasHeader(h) {
			return true
		}
	}
	return false
}

// StripBalanceWrite removes the BalancePath write for addr and returns the tx's
// net balance delta (write minus read). Finalize applies the delta on top of the
// correct base balance from the VersionedStateReader instead of applying the
// stale speculative write directly. increase reports the delta's sign; found is
// true only when a stale read and write yielded a non-zero delta.
func (ws *WriteSet) StripBalanceWrite(addr accounts.Address, readSet ReadSet) (stripped *WriteSet, delta uint256.Int, increase bool, found bool) {
	stripped = ws
	if ws == nil || addr.IsNil() {
		return
	}
	bw, hasWrite := ws.balance[addr]
	if !readSet.hasAddr(addr) {
		// TX didn't read this address — no delta to compute. Still strip the
		// write to prevent stale cache pollution.
		if hasWrite {
			delete(ws.balance, addr)
		}
		return
	}
	balRead, ok := readSet.GetBalance(addr)
	if !ok || !hasWrite {
		return
	}
	staleRead := balRead.Val
	staleWrite := bw.Val
	delete(ws.balance, addr)
	if staleWrite.Gt(&staleRead) {
		delta.Sub(&staleWrite, &staleRead)
		increase = true
		found = true
	} else if staleRead.Gt(&staleWrite) {
		delta.Sub(&staleRead, &staleWrite)
		found = true
	}
	return
}

// TxIO is a block's per-transaction reads and writes, addressed by block-TxIndex
// (starting at -1 for the begin system tx). The parallel executor's task-backed view
// implements it, so consumers (BAL, parent-state, dep graph) iterate the tasks without
// the executor exporting its internals.
type TxIO interface {
	Len() int
	ReadSet(txIndex int) ReadSet
	WriteSet(txIndex int) *WriteSet
	// VersionMap returns the block's value store, or nil when there is none (the
	// serial path). When present, a tx's write values can be read from it via the
	// write key-set instead of the WriteSet's own copies.
	VersionMap() *VersionMap
}

// TxIOEntry is one transaction's reads yielded by AllTxIO.
type TxIOEntry struct {
	TxIndex int
	Reads   ReadSet
}

// AllTxIO ranges over every transaction's reads in block order (TxIndex -1..Len()-2),
// for `for e := range state.AllTxIO(io)`.
func AllTxIO(io TxIO) iter.Seq[TxIOEntry] {
	return func(yield func(TxIOEntry) bool) {
		for tx := -1; tx < io.Len()-1; tx++ {
			if !yield(TxIOEntry{tx, io.ReadSet(tx)}) {
				return
			}
		}
	}
}

// BlockAccessListBuilder assembles the block access list one tx index at a time,
// so a block's list can be built while its txs are published.
type BlockAccessListBuilder struct {
	ac    map[accounts.Address]*accountState
	next  int
	slots int

	reserved      map[accounts.Address][]slotRange
	reservedItems uint64
}

func NewBlockAccessListBuilder() *BlockAccessListBuilder {
	return &BlockAccessListBuilder{ac: make(map[accounts.Address]*accountState), next: -1}
}

// Next is the tx index Add expects; indexes start at -1, the pre-block system calls.
func (b *BlockAccessListBuilder) Next() int { return b.next }

// ItemCount counts distinct addresses and (address, storage key) pairs under EIP-7928.
func (b *BlockAccessListBuilder) ItemCount() uint64 { return uint64(len(b.ac) + b.slots) }

type slotRange struct {
	first uint256.Int
	count uint64
}

// Reserve sets aside an address and count consecutive slots starting at first.
// A zero count reserves just the address. Only actual accesses appear in the built list.
func (b *BlockAccessListBuilder) Reserve(addr accounts.Address, first uint256.Int, count uint64) {
	if b.reserved == nil {
		b.reserved = make(map[accounts.Address][]slotRange)
	}
	ranges, exists := b.reserved[addr]
	if !exists {
		b.reserved[addr] = nil
		b.reservedItems++
	}
	if count == 0 {
		return
	}

	// Keep ranges disjoint. Slot arithmetic wraps at 256 bits, as in the EVM.
	keep := ranges[:0]
	for _, r := range ranges {
		var offset uint256.Int
		switch {
		case offset.Sub(&first, &r.first).LtUint64(r.count):
			count = max(r.count, offset.Uint64()+count)
			first = r.first
		case offset.Sub(&r.first, &first).LtUint64(count):
			count = max(count, offset.Uint64()+r.count)
		default:
			keep = append(keep, r)
			continue
		}
		b.reservedItems -= r.count
	}
	b.reserved[addr] = append(keep, slotRange{first, count})
	b.reservedItems += count
}

// ReservedItems counts the distinct addresses and slots reserved for finalization.
func (b *BlockAccessListBuilder) ReservedItems() uint64 { return b.reservedItems }

// CanAdd reports whether the next transaction and finalization fit without changing the list.
func (b *BlockAccessListBuilder) CanAdd(rs ReadSet, writes *WriteSet, maxItems uint64) bool {
	// Each path can add one item, plus the address for each group of storage keys.
	items := b.ItemCount()
	upper := rs.Len() + len(rs.storage) + len(rs.access)
	if writes != nil {
		upper += writes.Count() + len(writes.storage)
	}
	if items+uint64(upper)+b.reservedItems <= maxItems {
		return true
	}

	// Near the limit, use Add's inclusion rules to deduplicate just this candidate.
	candidate := NewBlockAccessListBuilder()
	candidate.Add(candidate.Next(), rs, writes)
	for addr, incoming := range candidate.ac {
		accepted := b.ac[addr]
		if accepted == nil {
			items += uint64(1 + incoming.slotCount())
		} else {
			for key := range incoming.slots {
				if !accepted.hasSlot(key) {
					items++
				}
			}
		}
		if items > maxItems {
			return false
		}
	}
	items += b.reservedItems
	if items <= maxItems {
		return true
	}

	// Count shared entries once. Checking the slots already touched against
	// the reserved ranges avoids enumerating every slot in a long queue.
	for addr, ranges := range b.reserved {
		accepted, incoming := b.ac[addr], candidate.ac[addr]
		if accepted == nil && incoming == nil {
			continue
		}
		items--
		if len(ranges) != 0 {
			items -= accepted.reservedSlots(ranges, nil)
			items -= incoming.reservedSlots(ranges, accepted)
		}
		if items <= maxItems {
			return true
		}
	}
	return false
}

// AddRemaining adds every index of io from Next on.
// WriteView returns the tx's writes as a WriteSetView. When the block has a
// version map, the values come from it via the write key-set
// (NewVersionMapWriteView); otherwise (serial path) the WriteSet's own copies
// are used.
func WriteView(io TxIO, txIndex int) WriteSetView {
	if vm := io.VersionMap(); vm != nil {
		return NewVersionMapWriteView(io.WriteSet(txIndex), vm, txIndex)
	}
	return io.WriteSet(txIndex)
}

func (b *BlockAccessListBuilder) AddRemaining(io TxIO) {
	if io == nil {
		return
	}
	for txIndex := b.next; txIndex <= io.Len()-1; txIndex++ {
		b.Add(txIndex, io.ReadSet(txIndex), WriteView(io, txIndex))
	}
}

// AddAt adds the reads and writes recorded at txIndex, filling any gap since the
// last Add with empty entries so a sparse set of indices still forms the
// contiguous sequence Add requires. For assembling an access list from explicit
// per-index reads and writes.
func (b *BlockAccessListBuilder) AddAt(txIndex int, rs ReadSet, writes WriteSetView) {
	for b.next < txIndex {
		b.Add(b.next, ReadSet{}, nil)
	}
	b.Add(txIndex, rs, writes)
}

// Add folds the reads and writes recorded for txIndex, which must be Next.
func (b *BlockAccessListBuilder) Add(txIndex int, rs ReadSet, writes WriteSetView) {
	if txIndex != b.next {
		panic(fmt.Sprintf("block access list: added tx %d, expected %d", txIndex, b.next))
	}
	b.next++
	ac := b.ac
	// EIP-7928 requires every accessed address to appear in the BAL, so each per-path read map must register its address.
	for addr, tr := range rs.balance {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr).updateReadBalance(tr.Val)
	}
	for addr, inner := range rs.storage {
		if addr.IsNil() {
			continue
		}
		account := ac[addr]
		before := account.slotCount()
		for key, tr := range inner {
			if tr.internal {
				continue
			}
			if account == nil {
				account = ensureAccountState(ac, addr)
			}
			account.updateReadStorage(key, tr.Val)
		}
		b.slots += account.slotCount() - before
	}
	for addr, tr := range rs.accountValues {
		if addr.IsNil() || tr.internal {
			continue
		}
		// Skip validation-only reads for non-existent accounts.
		// These are recorded when the version map has no entry
		// (MVReadResultNone) so that conflict detection works across
		// transactions, but they should not appear in the block access list.
		if tr.Val == nil || tr.Val.IsNil() {
			continue
		}
		ensureAccountState(ac, addr)
	}
	for addr, tr := range rs.nonce {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr)
	}
	for addr, tr := range rs.selfDestruct {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr)
	}
	for addr, tr := range rs.createContract {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr)
	}
	for addr, tr := range rs.code {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr)
	}
	for addr, tr := range rs.codeHash {
		if addr.IsNil() || tr.internal {
			continue
		}
		account := ensureAccountState(ac, addr)
		// A pre-block-empty code hash marks the baseline empty so applyToCode
		// drops a net-zero same-tx set-then-clear. Only an empty read seen
		// before any code change is the pre-block value.
		if tr.Val.IsEmpty() && len(account.code.changes.entries) == 0 {
			account.initialCodeEmpty = true
		}
	}
	for addr, tr := range rs.codeSize {
		if addr.IsNil() || tr.internal {
			continue
		}
		ensureAccountState(ac, addr)
	}

	if writes != nil {
		// Self-destruct is applied before the balance writes so the EIP-7928
		// burn (zeroing a non-zero balance written by the destroying tx) fires.
		for addr, w := range writes.SelfDestructs() {
			if addr.IsNil() || !w.Val {
				continue
			}
			ensureAccountState(ac, addr)
		}
		for addr, w := range writes.Balances() {
			if addr.IsNil() {
				continue
			}
			ensureAccountState(ac, addr).applyWriteBalance(w.Val, w.Version.blockAccessIndex())
		}
		for addr, w := range writes.Nonces() {
			if addr.IsNil() {
				continue
			}
			ensureAccountState(ac, addr).applyWriteNonce(w.Val, w.Version.blockAccessIndex())
		}
		for addr, w := range writes.Codes() {
			if addr.IsNil() {
				continue
			}
			account := ensureAccountState(ac, addr)
			// An account absent or destroyed at the tx start had no code before the block: an account
			// that had code before the block is never removed within it (EIP-161, EIP-6780).
			if tr, ok := rs.accountValues[addr]; ok && (tr.Val == nil || tr.Val.IsNil()) || rs.selfDestruct[addr].Val {
				account.initialCodeEmpty = true
			}
			account.applyWriteCode(w.Val, w.Version.blockAccessIndex())
		}
		for addr, byKey := range writes.Storages() {
			if addr.IsNil() {
				continue
			}
			account := ensureAccountState(ac, addr)
			before := account.slotCount()
			for key, w := range byKey {
				account.applyWriteStorage(key, w.Val, w.Version.blockAccessIndex())
			}
			b.slots += account.slotCount() - before
		}
		// EIP-7928 requires every touched address to appear; these paths carry
		// no value the loops above record.
		registerAddrs(ac, writes.AccountValues())
		registerAddrs(ac, writes.CodeHashes())
		registerAddrs(ac, writes.CodeSizes())
		for addr, w := range writes.AccountValues() {
			if addr.IsNil() || !w.Val.createContract {
				continue
			}
			account := ensureAccountState(ac, addr)
			// A contract created this block has empty pre-block code; applyToCode
			// uses this to drop a net-zero empty code change.
			account.initialCodeEmpty = true
		}
	}

	for addr := range rs.access {
		if addr.IsNil() {
			continue
		}
		ensureAccountState(ac, addr)
	}
}

// Build finalizes the list; the builder must not be used after it.
func (b *BlockAccessListBuilder) Build() types.BlockAccessList {
	// Sorting AccountChanges by value moves 144-byte structs and calls
	// bytes.Compare per step; sort small integer keys instead.
	type sortKey struct {
		hi, mid uint64
		lo      uint32
		account *accountState
	}
	keys := make([]sortKey, 0, len(b.ac))
	for _, account := range b.ac {
		a := &account.changes.Address
		keys = append(keys, sortKey{binary.BigEndian.Uint64(a[:8]), binary.BigEndian.Uint64(a[8:16]), binary.BigEndian.Uint32(a[16:]), account})
	}
	slices.SortFunc(keys, func(a, b sortKey) int {
		if c := cmp.Compare(a.hi, b.hi); c != 0 {
			return c
		}
		if c := cmp.Compare(a.mid, b.mid); c != 0 {
			return c
		}
		return cmp.Compare(a.lo, b.lo)
	})

	bal := make(types.BlockAccessList, 0, len(keys))
	for _, k := range keys {
		k.account.finalize()
		bal = append(bal, k.account.changes)
	}
	return bal
}

const matchesPerWorker = 4096

func (b *BlockAccessListBuilder) Matches(bal types.BlockAccessList) bool {
	if len(bal) != len(b.ac) {
		return false
	}
	for i := 1; i < len(bal); i++ {
		if bytes.Compare(bal[i-1].Address[:], bal[i].Address[:]) >= 0 {
			return false
		}
	}
	match := func(from, to int) bool {
		for i := from; i < to; i++ {
			account, ok := b.ac[accounts.InternAddress(bal[i].Address)]
			if !ok {
				return false
			}
			if !account.matches(&bal[i]) {
				return false
			}
		}
		return true
	}
	workers := min(runtime.GOMAXPROCS(0), len(bal)/matchesPerWorker)
	if workers < 2 {
		return match(0, len(bal))
	}
	var mismatch atomic.Bool
	var wg sync.WaitGroup
	step := (len(bal) + workers - 1) / workers
	for from := 0; from < len(bal); from += step {
		wg.Go(func() {
			if !match(from, min(from+step, len(bal))) {
				mismatch.Store(true)
			}
		})
	}
	wg.Wait()
	return !mismatch.Load()
}

type accountState struct {
	changes             types.AccountChanges
	balance             fieldTracker[uint256.Int]
	nonce               fieldTracker[uint64]
	code                fieldTracker[accounts.Code]
	balanceValue        g.Option[uint256.Int]               // tracks latest seen balance
	initialBalanceValue g.Option[uint256.Int]               // tracks pre-block balance for net-zero detection
	storageReadValues   map[accounts.StorageKey]uint256.Int // original read values for net-zero detection
	slotWrites          map[accounts.StorageKey]int         // slot -> index into changes.StorageChanges, built past slotIndexMin
	storageReads        []accounts.StorageKey               // copied into changes.StorageReads by finalize
	slotReads           map[accounts.StorageKey]int         // slot -> index into storageReads, built with slotWrites
	initialCodeEmpty    bool                                // pre-block code was empty (created contract, empty code-hash read, or the account read absent or destroyed)
}

// matches compares the account with a sidecar entry without building and sorting its lists.
func (account *accountState) matches(want *types.AccountChanges) bool {
	if !account.matchesStorage(want) {
		return false
	}
	var got types.AccountChanges
	applyToBalance(&account.balance, &got, account.initialBalanceValue)
	applyToNonce(&account.nonce, &got)
	applyToCode(&account.code, &got, account.initialCodeEmpty)
	fields := types.AccountChanges{BalanceChanges: want.BalanceChanges, NonceChanges: want.NonceChanges, CodeChanges: want.CodeChanges}
	return got.Equal(&fields)
}

// matchesStorage checks that want lists every slot once: only then do equal
// lengths and membership prove that the sets are equal.
func (account *accountState) matchesStorage(want *types.AccountChanges) bool {
	if len(want.StorageReads) != len(account.storageReads) || len(want.StorageChanges) != len(account.changes.StorageChanges) {
		return false
	}
	for i, read := range want.StorageReads {
		if i > 0 && want.StorageReads[i-1].Cmp(read) >= 0 {
			return false
		}
		key := accounts.InternKey(read)
		if _, wasRead := account.storageReadValues[key]; !wasRead || account.hasStorageWrite(key) {
			return false
		}
	}
	for i := range want.StorageChanges {
		slot := &want.StorageChanges[i]
		if i > 0 && want.StorageChanges[i-1].Slot.Cmp(slot.Slot) >= 0 {
			return false
		}
		at := account.storageWriteIndex(slot.Slot)
		if at < 0 || !slices.EqualFunc(account.changes.StorageChanges[at].Changes, slot.Changes, func(x, y *types.StorageChange) bool { return *x == *y }) {
			return false
		}
	}
	return true
}

// check pre- and post-values, add to BAL if different
func (account *accountState) finalize() {
	if len(account.storageReads) > 0 {
		account.changes.StorageReads = make([]common.Hash, len(account.storageReads))
		for i, slot := range account.storageReads {
			account.changes.StorageReads[i] = slot.Value()
		}
	}
	applyToBalance(&account.balance, &account.changes, account.initialBalanceValue)
	applyToNonce(&account.nonce, &account.changes)
	applyToCode(&account.code, &account.changes, account.initialCodeEmpty)
	account.changes.Normalize()
}

type fieldTracker[T any] struct {
	changes changeTracker[T]
}

func (ft *fieldTracker[T]) recordWrite(idx uint32, value T) {
	ft.changes.recordWrite(idx, value)
}

func applyToBalance(bt *fieldTracker[uint256.Int], ac *types.AccountChanges, initialBalance g.Option[uint256.Int]) {
	// Get the sorted indices to identify the first (lowest-index) entry.
	// If the first entry equals the pre-block balance, it's a net-zero
	// change from a reverted tx (e.g. CALL with value then revert) and
	// must be excluded. Geth's scope-based BAL builder handles this via
	// ExitScope which converts reverted writes to reads.
	firstFiltered := false
	bt.changes.apply(func(idx uint32, value uint256.Int) {
		if !firstFiltered {
			firstFiltered = true
			if initialBalance.Ok && value.Eq(&initialBalance.Value) {
				return
			}
		}
		ac.BalanceChanges = append(ac.BalanceChanges, &types.BalanceChange{
			Index: idx,
			Value: value,
		})
	})
}

func applyToNonce(nt *fieldTracker[uint64], ac *types.AccountChanges) {
	nt.changes.apply(func(idx uint32, value uint64) {
		ac.NonceChanges = append(ac.NonceChanges, &types.NonceChange{
			Index: idx,
			Value: value,
		})
	})
}

func applyToCode(ct *fieldTracker[accounts.Code], ac *types.AccountChanges, initialCodeEmpty bool) {
	// A first code change back to empty when pre-block code was already empty
	// (e.g. an EIP-7702 delegation set then cleared in the same tx) is a net-zero
	// change and is omitted, matching EELS's post-vs-pre code-hash diff.
	firstFiltered := false
	ct.changes.apply(func(idx uint32, value accounts.Code) {
		if !firstFiltered {
			firstFiltered = true
			if initialCodeEmpty && len(value.Bytes) == 0 {
				return
			}
		}
		ac.CodeChanges = append(ac.CodeChanges, &types.CodeChange{
			Index:    idx,
			Bytecode: bytes.Clone(value.Bytes),
		})
	})
}

// changeTracker stores the latest written value per access index. For CodePath
// the entry borrows the canonical bytecode owned by cache.StateCache; applyToCode
// clones it into the BAL CodeChange so the consensus-visible output owns its bytes.
type changeTracker[T any] struct {
	entries map[uint32]T
}

func (ct *changeTracker[T]) recordWrite(idx uint32, value T) {
	if ct.entries == nil {
		ct.entries = make(map[uint32]T)
	}
	ct.entries[idx] = value
}

func (ct *changeTracker[T]) apply(applyFn func(uint32, T)) {
	if len(ct.entries) == 0 {
		return
	}

	indices := make([]uint32, 0, len(ct.entries))
	for idx := range ct.entries {
		indices = append(indices, idx)
	}
	slices.Sort(indices)

	for _, idx := range indices {
		applyFn(idx, ct.entries[idx])
	}
}

func registerAddrs[V any](ac map[accounts.Address]*accountState, writes iter.Seq2[accounts.Address, *VersionedWrite[V]]) {
	for addr := range writes {
		if !addr.IsNil() {
			ensureAccountState(ac, addr)
		}
	}
}

func newAccountState(addr accounts.Address) *accountState {
	return &accountState{changes: types.AccountChanges{Address: addr.Value()}}
}

func ensureAccountState(accounts map[accounts.Address]*accountState, addr accounts.Address) *accountState {
	if account, ok := accounts[addr]; ok {
		return account
	}
	account := newAccountState(addr)
	accounts[addr] = account
	return account
}

func (account *accountState) slotCount() int {
	if account == nil {
		return 0
	}
	return len(account.storageReads) + len(account.changes.StorageChanges)
}

func (account *accountState) slots(yield func(accounts.StorageKey) bool) {
	if account == nil {
		return
	}
	for _, key := range account.storageReads {
		if !yield(key) {
			return
		}
	}
	for _, change := range account.changes.StorageChanges {
		if !yield(change.Slot) {
			return
		}
	}
}

func (account *accountState) reservedSlots(ranges []slotRange, alreadyCounted *accountState) uint64 {
	var count uint64
	for key := range account.slots {
		if alreadyCounted != nil && alreadyCounted.hasSlot(key) {
			continue
		}
		slot := key.Value().U256()
		for _, r := range ranges {
			var offset uint256.Int
			if offset.Sub(&slot, &r.first).LtUint64(r.count) {
				count++
				break
			}
		}
	}
	return count
}

func (account *accountState) hasSlot(key accounts.StorageKey) bool {
	_, read := account.storageReadValues[key]
	return read || account.hasStorageWrite(key)
}

func (account *accountState) applyWriteStorage(key accounts.StorageKey, val uint256.Int, accessIndex uint32) {
	// Skip intra-tx net-zero storage writes: if this is the first write
	// to the slot (no prior tx wrote to it) and the written value equals
	// the original read value, it's a no-op that should remain as a read.
	at := account.storageWriteIndex(key)
	if at < 0 {
		if origVal, wasRead := account.storageReadValues[key]; wasRead && val.Eq(&origVal) {
			return
		}
	}
	account.addStorageUpdate(at, key, val, accessIndex)
}

func (account *accountState) applyWriteNonce(val uint64, accessIndex uint32) {
	account.nonce.recordWrite(accessIndex, val)
}

func (account *accountState) applyWriteCode(val accounts.Code, accessIndex uint32) {
	account.code.recordWrite(accessIndex, val)
}

func (account *accountState) applyWriteBalance(val uint256.Int, accessIndex uint32) {
	{
		// A first zero write is a no-op touch only when the pre-block balance is
		// (or is implicitly) zero. A zero write over a non-zero pre-block balance
		// is a genuine depletion and must be recorded.
		if !account.balanceValue.Ok && val.IsZero() &&
			(!account.initialBalanceValue.Ok || account.initialBalanceValue.Value.IsZero()) {
			if !account.initialBalanceValue.Ok {
				account.initialBalanceValue.Set(val)
			}
			account.balanceValue.Set(val)
			return
		}
		// Skip no-op writes.
		if account.balanceValue.Ok && val.Eq(&account.balanceValue.Value) {
			account.balanceValue.Set(val)
			return
		}
		// Skip balance writes that match the pre-block (initial) balance,
		// but ONLY when no intermediate balance changes have been recorded.
		// If intermediate changes exist, a write restoring the initial value
		// MUST still be recorded so parallel executors see the correct value.
		if account.initialBalanceValue.Ok && val.Eq(&account.initialBalanceValue.Value) && len(account.balance.changes.entries) == 0 {
			account.balanceValue.Set(val)
			return
		}
		account.balanceValue.Set(val)
		account.balance.recordWrite(accessIndex, val)
	}
}

func (account *accountState) updateReadStorage(key accounts.StorageKey, val uint256.Int) {
	// Record the original read value for net-zero detection.
	// Only the first read for each slot is recorded (the original value).
	if account.storageReadValues == nil {
		account.storageReadValues = make(map[accounts.StorageKey]uint256.Int)
	}
	if _, seen := account.storageReadValues[key]; seen {
		return
	}
	account.storageReadValues[key] = val
	if account.hasStorageWrite(key) {
		return
	}
	if account.slotReads != nil {
		account.slotReads[key] = len(account.storageReads)
	}
	account.storageReads = append(account.storageReads, key)
}

func (account *accountState) updateReadBalance(val uint256.Int) {
	// Record the pre-block balance for net-zero detection from the first read
	// only, and only before any write: a read arriving after a write reflects
	// post-write state, not the pre-block balance.
	if !account.initialBalanceValue.Ok && !account.balanceValue.Ok {
		account.initialBalanceValue.Set(val)
	}
	// After a write, balanceValue tracks the written state; a stale DB read must
	// not override it or the no-op check would skip a real write.
	if len(account.balance.changes.entries) == 0 {
		account.balanceValue.Set(val)
	}
}

// slotIndexMin is where scanning the slot lists stops being cheaper than a map
// probe. A storage-bloated block puts thousands of slots on one account and
// looks every one of them up.
const slotIndexMin = 16

// storageWriteIndex returns the position of slot in changes.StorageChanges, or -1.
func (account *accountState) storageWriteIndex(slot accounts.StorageKey) int {
	if account.slotWrites != nil {
		if i, ok := account.slotWrites[slot]; ok {
			return i
		}
		return -1
	}
	for i := range account.changes.StorageChanges {
		if account.changes.StorageChanges[i].Slot == slot {
			return i
		}
	}
	return -1
}

func (account *accountState) hasStorageWrite(slot accounts.StorageKey) bool {
	return account.storageWriteIndex(slot) >= 0
}

// addStorageUpdate records a write at slot, which storageWriteIndex already
// located as at (-1 when the slot is new). It is the only writer of
// changes.StorageChanges, so the index cannot drift from it.
func (account *accountState) addStorageUpdate(at int, slot accounts.StorageKey, val uint256.Int, txIndex uint32) {
	// If we already recorded a read for this slot, drop it because a write takes precedence.
	account.removeStorageRead(slot)

	ac := &account.changes
	if at >= 0 {
		sc := &ac.StorageChanges[at]
		// EIP-7928 no-op filter: skip if value equals the slot's last recorded write.
		if n := len(sc.Changes); n > 0 && val.Eq(&sc.Changes[n-1].Value) {
			return
		}
		sc.Changes = append(sc.Changes, &types.StorageChange{Index: txIndex, Value: val})
		return
	}

	if account.slotWrites != nil {
		account.slotWrites[slot] = len(ac.StorageChanges)
	}
	ac.StorageChanges = append(ac.StorageChanges, types.SlotChanges{
		Slot:    slot,
		Changes: []*types.StorageChange{{Index: txIndex, Value: val}},
	})
	if account.slotWrites == nil && len(ac.StorageChanges) >= slotIndexMin {
		account.slotWrites = make(map[accounts.StorageKey]int, len(ac.StorageChanges))
		for i := range ac.StorageChanges {
			account.slotWrites[ac.StorageChanges[i].Slot] = i
		}
		account.slotReads = make(map[accounts.StorageKey]int, len(account.storageReads))
		for i, slot := range account.storageReads {
			account.slotReads[slot] = i
		}
	}
}

// removeStorageRead drops slot from StorageReads, because a write to it takes
// precedence. Past slotIndexMin the position is indexed and the last entry is
// swapped in; order does not survive Normalize's sort anyway.
func (account *accountState) removeStorageRead(slot accounts.StorageKey) {
	reads := account.storageReads
	if len(reads) == 0 {
		return
	}
	if account.slotReads == nil {
		out := reads[:0]
		for _, s := range reads {
			if s != slot {
				out = append(out, s)
			}
		}
		account.storageReads = out
		return
	}
	i, ok := account.slotReads[slot]
	if !ok {
		return
	}
	delete(account.slotReads, slot)
	last := len(reads) - 1
	if i != last {
		reads[i] = reads[last]
		account.slotReads[reads[i]] = i
	}
	account.storageReads = reads[:last]
}

type DAG struct {
	*dag.DAG
}

type TxDep struct {
	Reads         ReadSet
	FullWriteList []*WriteSet
	Index         int
}

func HasReadDep(txFrom *WriteSet, txTo ReadSet) bool {
	if txFrom == nil {
		return false
	}
	for addr, writes := range txFrom.storage {
		if anyCommonKey(writes, txTo.storage[addr]) {
			return true
		}
	}
	for h := range txFrom.accountHeaders() {
		if txTo.DependsOn(h) {
			return true
		}
	}
	return false
}

// anyCommonKey probes the smaller map's keys in the larger one.
func anyCommonKey[K comparable, A, B any](a map[K]A, b map[K]B) bool {
	if len(a) > len(b) {
		return anyCommonKey(b, a)
	}
	for k := range a {
		if _, ok := b[k]; ok {
			return true
		}
	}
	return false
}

// A balance or nonce write can revive an account without writing its code hash.
// A wiped hash then changes from NilCodeHash to EmptyCodeHash.
const codeHashRevivalPaths uint16 = 1<<BalancePath | 1<<NoncePath

// DependencyMask includes the paths to index for this read. Whole-account
// writes already match every path at the address.
func (h ReadHeader) DependencyMask(path AccountPath) uint16 {
	mask := uint16(1) << path
	if h.wiped && path == CodeHashPath {
		mask |= codeHashRevivalPaths
	}
	return mask
}

// DependsOn reports whether a write of h can invalidate a read in s.
func (s ReadSet) DependsOn(h WriteHeader) bool {
	if _, ok := s.getHeader(h.Address, h.Path, h.Key); ok {
		return true
	}
	if codeHashRevivalPaths&(1<<h.Path) != 0 && s.codeHash[h.Address].wiped {
		return true
	}
	return h.Path.AffectsAccountLifecycle() && s.hasAnyReadAt(h.Address)
}

func BuildDAG(deps TxIO, logger log.Logger) (d DAG) {
	d = DAG{dag.NewDAG()}
	ids := make(map[int]string)

	for i := deps.Len() - 1; i > 0; i-- {
		txToReads := deps.ReadSet(i - 1)

		var txToId string

		if _, ok := ids[i]; ok {
			txToId = ids[i]
		} else {
			txToId, _ = d.AddVertex(i)
			ids[i] = txToId
		}

		for j := i - 1; j >= 0; j-- {
			txFrom := deps.WriteSet(j - 1)

			if HasReadDep(txFrom, txToReads) {
				var txFromId string
				if _, ok := ids[j]; ok {
					txFromId = ids[j]
				} else {
					txFromId, _ = d.AddVertex(j)
					ids[j] = txFromId
				}

				err := d.AddEdge(txFromId, txToId)
				if err != nil {
					logger.Warn("Failed to add edge", "from", txFromId, "to", txToId, "err", err)
				}
			}
		}
	}

	return
}

func depsHelper(dependencies map[int]map[int]bool, txFrom *WriteSet, txTo ReadSet, i int, j int) map[int]map[int]bool {
	if HasReadDep(txFrom, txTo) {
		dependencies[i][j] = true

		for k := range dependencies[i] {
			_, foundDep := dependencies[j][k]

			if foundDep {
				delete(dependencies[i], k)
			}
		}
	}

	return dependencies
}

func UpdateDeps(deps map[int]map[int]bool, t TxDep) map[int]map[int]bool {
	txTo := t.Reads

	deps[t.Index] = map[int]bool{}

	for j := 0; j <= t.Index-1; j++ {
		txFrom := t.FullWriteList[j]

		deps = depsHelper(deps, txFrom, txTo, t.Index, j)
	}

	return deps
}

func GetDep(deps TxIO) map[int]map[int]bool {
	newDependencies := map[int]map[int]bool{}

	for i := 1; i < deps.Len(); i++ {
		txToReads := deps.ReadSet(i - 1)

		newDependencies[i] = map[int]bool{}

		for j := 0; j <= i-1; j++ {
			txFrom := deps.WriteSet(j - 1)

			newDependencies = depsHelper(newDependencies, txFrom, txToReads, i, j)
		}
	}

	return newDependencies
}

func (ws *WriteSet) createdEmpty(addr accounts.Address) bool {
	created, ok := ws.accountValues[addr]
	if !ok || created.Val.IsNil() {
		return false
	}
	account := *created.Val.toAccount()
	if written, ok := ws.balance[addr]; ok {
		account.Balance = written.Val
	}
	if written, ok := ws.nonce[addr]; ok {
		account.Nonce = written.Val
	}
	if written, ok := ws.codeHash[addr]; ok {
		account.CodeHash = written.Val
	}
	if !account.Empty() {
		return false
	}
	_, hasCode := ws.code[addr]
	destroyed := created.Val.selfDestruct
	createdContract := created.Val.createContract
	_, hasCodeSize := ws.codeSize[addr]
	return !hasCode && !destroyed && !createdContract && !hasCodeSize && len(ws.storage[addr]) == 0
}
