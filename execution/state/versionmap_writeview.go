package state

import (
	"iter"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// NewVersionMapWriteView returns a copy of keys whose iterators take values from vm
// instead of keys. Storage values come from keys: a storage cell at txIndex holds the
// key-set's value for every write the flush materializes, and a net-zero write on a
// BAL block has no cell. Reads use floor at txIdx+1 so they include the tx's OWN write
// at txIdx (the reader convention at txIdx would yield the pre-tx state; this
// publication view wants the tx's produced values). Yielded VersionedWrite values are
// reused per element, never pointers into the map, so a consumer cannot mutate the map
// through the view.
func NewVersionMapWriteView(keys *WriteSet, vm *VersionMap, txIdx int) *WriteSet {
	view := WriteSet{}
	if keys != nil {
		view = *keys
	}
	view.vm, view.txIdx, view.cells, view.view = vm, txIdx, nil, true
	return &view
}

// Per-path typed iterators over the write collections. Consumers that depend on
// the self-destruct-vs-field priority iterate these in explicit order (e.g.
// SelfDestructs before the reviving field writes) rather than relying on a flat
// stream's element order. Each stays small enough to inline, so ranging an empty
// collection costs no allocation.
func (ws *WriteSet) Balances() iter.Seq2[accounts.Address, *VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, *VersionedWrite[uint256.Int]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[uint256.Int]
		for addr, kw := range ws.balance {
			if !yield(addr, ws.balanceAt(addr, kw, &vw)) {
				return
			}
		}
	}
}

func (ws *WriteSet) balanceAt(addr accounts.Address, kw, vw *VersionedWrite[uint256.Int]) *VersionedWrite[uint256.Int] {
	if ws.vm == nil {
		return kw
	}
	*vw = VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, valStatus: kw.valStatus}, Val: kw.Val}
	if val, res, ok := ws.vm.ReadBalance(addr, ws.txIdx+1); ok && res.Status() != MVReadResultNone {
		vw.Val, vw.valStatus = val, res.ValStatus()
	}
	return vw
}

func (ws *WriteSet) Nonces() iter.Seq2[accounts.Address, *VersionedWrite[uint64]] {
	return func(yield func(accounts.Address, *VersionedWrite[uint64]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[uint64]
		for addr, kw := range ws.nonce {
			if !yield(addr, ws.uint64At(addr, kw, &vw, NoncePath, versionedUpdateNonce)) {
				return
			}
		}
	}
}

func (ws *WriteSet) Incarnations() iter.Seq2[accounts.Address, *VersionedWrite[uint64]] {
	return func(yield func(accounts.Address, *VersionedWrite[uint64]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[uint64]
		for addr, kw := range ws.incarnation {
			if !yield(addr, ws.uint64At(addr, kw, &vw, IncarnationPath, versionedUpdateIncarnation)) {
				return
			}
		}
	}
}

func (ws *WriteSet) uint64At(addr accounts.Address, kw, vw *VersionedWrite[uint64], path AccountPath, read func(*VersionMap, accounts.Address, int) (uint64, bool)) *VersionedWrite[uint64] {
	if ws.vm == nil {
		return kw
	}
	val, ok := read(ws.vm, addr, ws.txIdx+1)
	if !ok {
		val = kw.Val
	}
	*vw = VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: path}, Val: val}
	return vw
}

func (ws *WriteSet) CodeHashes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.CodeHash]] {
	return func(yield func(accounts.Address, *VersionedWrite[accounts.CodeHash]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[accounts.CodeHash]
		for addr, kw := range ws.codeHash {
			if !yield(addr, ws.codeHashAt(addr, kw, &vw)) {
				return
			}
		}
	}
}

func (ws *WriteSet) codeHashAt(addr accounts.Address, kw, vw *VersionedWrite[accounts.CodeHash]) *VersionedWrite[accounts.CodeHash] {
	if ws.vm == nil {
		return kw
	}
	val, ok := versionedUpdateCodeHash(ws.vm, addr, ws.txIdx+1)
	if !ok {
		val = kw.Val
	}
	*vw = VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath}, Val: val}
	return vw
}

func (ws *WriteSet) Codes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.Code]] {
	return func(yield func(accounts.Address, *VersionedWrite[accounts.Code]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[accounts.Code]
		for addr, kw := range ws.code {
			if !yield(addr, ws.codeAt(addr, kw, &vw)) {
				return
			}
		}
	}
}

func (ws *WriteSet) codeAt(addr accounts.Address, kw, vw *VersionedWrite[accounts.Code]) *VersionedWrite[accounts.Code] {
	if ws.vm == nil {
		return kw
	}
	code := kw.Val
	if val, ok := versionedUpdateCode(ws.vm, addr, ws.txIdx+1); ok {
		code = val
	}
	*vw = VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: addr, Path: CodePath}, Val: code}
	return vw
}

func (ws *WriteSet) SelfDestructs() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return func(yield func(accounts.Address, *VersionedWrite[bool]) bool) {
		if ws == nil {
			return
		}
		var vw VersionedWrite[bool]
		for addr, kw := range ws.selfDestruct {
			if !yield(addr, ws.selfDestructAt(addr, kw, &vw)) {
				return
			}
		}
	}
}

func (ws *WriteSet) selfDestructAt(addr accounts.Address, kw, vw *VersionedWrite[bool]) *VersionedWrite[bool] {
	if ws.vm == nil {
		return kw
	}
	val := kw.Val
	if sd, res, ok := ws.vm.ReadSelfDestruct(addr, ws.txIdx+1); ok && res.resolved() {
		val = sd
	}
	*vw = VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath}, Val: val}
	return vw
}

func (ws *WriteSet) CreateContracts() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return func(yield func(accounts.Address, *VersionedWrite[bool]) bool) {
		if ws == nil {
			return
		}
		for addr, kw := range ws.createContract {
			if !yield(addr, kw) {
				return
			}
		}
	}
}

// Storages yields every storage write. Through a view, the map and the writes it points
// at are scratch, reused for every address: a consumer must read what it needs inside
// the loop body and retain neither.
func (ws *WriteSet) Storages() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]) bool) {
		if ws == nil {
			return
		}
		var scratch storageScratch
		for addr, inner := range ws.storage {
			if !yield(addr, ws.storageAt(addr, inner, false, &scratch)) {
				return
			}
		}
	}
}

// StorageChanges is Storages without the no-op writes — those the writing tx stamped
// ValueUnchanged because their value equalled what the tx read, so they leave the
// domain/commitment leaf untouched. The status is decided at write time from the tx's
// own (lifecycle-aware) prior read, so there is no baseline to re-derive here and a
// destruct needs no special case. A plain WriteSet carries no version map to compare a
// write against, so its writes are already the changed ones. Only the domain and
// commitment paths may use it — the access list and notification accumulator must see
// every write.
func (ws *WriteSet) StorageChanges() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]) bool) {
		if ws == nil {
			return
		}
		var scratch storageScratch
		for addr, inner := range ws.storage {
			out := ws.storageAt(addr, inner, true, &scratch)
			if ws.vm != nil && len(out) == 0 {
				continue
			}
			if !yield(addr, out) {
				return
			}
		}
	}
}

type storageScratch struct {
	out    map[accounts.StorageKey]*VersionedWrite[uint256.Int]
	writes []VersionedWrite[uint256.Int]
}

func (ws *WriteSet) storageAt(addr accounts.Address, inner map[accounts.StorageKey]*VersionedWrite[uint256.Int], changesOnly bool, s *storageScratch) map[accounts.StorageKey]*VersionedWrite[uint256.Int] {
	if ws.vm == nil {
		return inner
	}
	if s.out == nil {
		s.out = map[accounts.StorageKey]*VersionedWrite[uint256.Int]{}
	}
	clear(s.out)
	// A creation earlier in the block clears storage without writing its slots, so a
	// later tx's read can predate the clear and its origin is not the slot's prev value.
	createdEarlier := false
	if changesOnly {
		created, res, ok := ws.vm.ReadCreateContract(addr, ws.txIdx)
		createdEarlier = ok && created && res.resolved()
	}
	if cap(s.writes) < len(inner) {
		s.writes = make([]VersionedWrite[uint256.Int], len(inner))
	}
	s.writes = s.writes[:len(inner)]
	i := 0
	for key, kw := range inner {
		if changesOnly && kw.valStatus == ValueUnchanged {
			continue
		}
		s.writes[i] = VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key}, Val: kw.Val}
		if changesOnly && !createdEarlier {
			s.writes[i].valStatus, s.writes[i].orig = kw.valStatus, kw.orig
		}
		s.out[key] = &s.writes[i]
		i++
	}
	return s.out
}

// AccountChanges yields each address whose account leaf this write set changes.
func (ws *WriteSet) AccountChanges() iter.Seq[accounts.Address] {
	return func(yield func(accounts.Address) bool) {
		_ = ws != nil && yieldKeys(ws.balance, yield) && yieldKeys(ws.nonce, yield) && yieldKeys(ws.codeHash, yield) &&
			yieldKeys(ws.incarnation, yield) && yieldKeys(ws.code, yield) && yieldKeys(ws.createContract, yield) &&
			yieldKeys(ws.selfDestruct, yield)
	}
}

func yieldKeys[T any](m map[accounts.Address]*VersionedWrite[T], yield func(accounts.Address) bool) bool {
	for a := range m {
		if !yield(a) {
			return false
		}
	}
	return true
}

func WithoutVanished(ws *WriteSet, vm *VersionMap, txIdx int, eip8246 bool, preBlock StateReader) (*WriteSet, error) {
	var vanished map[accounts.Address]bool
	for addr := range ws.SelfDestructs() {
		gone, err := vanishedInTx(ws, vm, addr, txIdx, eip8246, preBlock)
		if err != nil {
			return nil, err
		}
		if gone {
			if vanished == nil {
				vanished = map[accounts.Address]bool{}
			}
			vanished[addr] = true
		}
	}
	if vanished == nil {
		return ws, nil
	}
	return ws.Filter(func(h WriteHeader) bool { return !vanished[h.Address] }), nil
}

func vanishedInTx(ws *WriteSet, vm *VersionMap, addr accounts.Address, txIdx int, eip8246 bool, preBlock StateReader) (bool, error) {
	if sd, res, ok := vm.ReadSelfDestruct(addr, txIdx+1); !ok || !res.resolved() || !sd {
		return false, nil
	}
	if bal, ok := ws.GetBalance(addr); !ok || !bal.Deletes() {
		if cc, ok := ws.GetCreateContract(addr); !ok || !cc.Val {
			return false, nil
		}
	}
	if bal, res, ok := vm.ReadBalance(addr, txIdx+1); eip8246 && ok && (!res.resolved() || !bal.IsZero()) {
		return false, nil
	}
	// An earlier tx of the block may have funded addr, or before EIP-161 left it empty,
	// where preBlock cannot see it.
	if vm.accountLiveAt(addr, txIdx) {
		return false, nil
	}
	if acc, res, ok := vm.ReadAddress(addr, txIdx); ok && (!res.resolved() || acc != nil) {
		return false, nil
	}
	acc, err := preBlock.ReadAccountData(addr)
	return acc == nil, err
}
