package state

import (
	"iter"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// versionMapWriteView is a read-only WriteSetView over a tx's writes. The set of
// cells the tx wrote comes from writeSet; the published value for each is resolved
// from the versionMap floor at txIdx+1 — the in-order finalized value, authoritative
// because a speculative writeSet entry can be stale — falling back to the writeSet
// value only when the map has no resolved cell. Storage and createContract come
// straight from the writeSet (a net-zero storage write on a BAL block has no cell).
// The versionMap reads descend the cellStore's immutable snapshot and never take the
// address-entry mutex: lock-free for a path up to cellLinearMax versions, and only a
// short cellStore read lock above that, so they do not block the workers' writes. Values
// resolved from the map are yielded in a reused VersionedWrite, never as pointers into
// it, so a consumer cannot mutate it.
type versionMapWriteView struct {
	writeSet WriteSetView
	vm       *VersionMap
	txIdx    int
}

// NewVersionMapWriteView wraps the tx's key-set + versionMap as a read-only
// WriteSetView. Reads use floor at txIdx+1 so they
// include the tx's OWN write at txIdx (the reader convention at txIdx would yield
// the pre-tx state; this publication view wants the tx's produced values).
func NewVersionMapWriteView(writeSet WriteSetView, vm *VersionMap, txIdx int) WriteSetView {
	return &versionMapWriteView{writeSet: writeSet, vm: vm, txIdx: txIdx}
}

// Balance and nonce are resolved from the versionMap at publish, not taken from the
// write-set: the write-set entry was produced during speculative execution and its
// value can be stale, so the versionMap floor at txIdx+1 (the in-order finalized value)
// is authoritative. The read descends the cellStore's immutable snapshot and never takes
// the address-entry mutex — lock-free up to cellLinearMax versions, a short cellStore
// read lock above that — so it does not block the workers' writes.
func (v *versionMapWriteView) Balances() iter.Seq2[accounts.Address, *VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, *VersionedWrite[uint256.Int]) bool) {
		var vw VersionedWrite[uint256.Int]
		for addr, kw := range v.writeSet.Balances() {
			vw = VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: kw.Version, valStatus: kw.valStatus}, Val: kw.Val}
			if val, res, ok := v.vm.ReadBalance(addr, v.txIdx+1); ok && res.Status() != MVReadResultNone {
				vw.Val, vw.valStatus = val, res.ValStatus()
			}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) Nonces() iter.Seq2[accounts.Address, *VersionedWrite[uint64]] {
	return func(yield func(accounts.Address, *VersionedWrite[uint64]) bool) {
		var vw VersionedWrite[uint64]
		for addr, kw := range v.writeSet.Nonces() {
			val, ok := versionedUpdateNonce(v.vm, addr, v.txIdx+1)
			if !ok {
				val = kw.Val
			}
			vw = VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: kw.Version}, Val: val}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) AccountValues() iter.Seq2[accounts.Address, *VersionedWrite[accountValues]] {
	return func(yield func(accounts.Address, *VersionedWrite[accountValues]) bool) {
		var vw VersionedWrite[accountValues]
		for addr, kw := range v.writeSet.AccountValues() {
			val := kw.Val
			if acc, res, ok := v.vm.ReadAccountValues(addr, v.txIdx+1); ok && res.resolved() {
				if acc != nil {
					val.setAccount(addr, acc)
				}
			}
			vw = VersionedWrite[accountValues]{WriteHeader: WriteHeader{Address: addr, Path: ValuesPath, Version: kw.Version}, Val: val}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) CodeHashes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.CodeHash]] {
	return func(yield func(accounts.Address, *VersionedWrite[accounts.CodeHash]) bool) {
		var vw VersionedWrite[accounts.CodeHash]
		for addr, kw := range v.writeSet.CodeHashes() {
			val, ok := versionedUpdateCodeHash(v.vm, addr, v.txIdx+1)
			if !ok {
				val = kw.Val
			}
			vw = VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath, Version: kw.Version}, Val: val}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) CodeSizes() iter.Seq2[accounts.Address, *VersionedWrite[int]] {
	return func(yield func(accounts.Address, *VersionedWrite[int]) bool) {
		var vw VersionedWrite[int]
		for addr, kw := range v.writeSet.CodeSizes() {
			val := kw.Val
			if sz, res, ok := v.vm.ReadCodeSize(addr, v.txIdx+1); ok && res.resolved() {
				val = sz
			}
			vw = VersionedWrite[int]{WriteHeader: WriteHeader{Address: addr, Path: CodeSizePath, Version: kw.Version}, Val: val}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) Codes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.Code]] {
	return func(yield func(accounts.Address, *VersionedWrite[accounts.Code]) bool) {
		var vw VersionedWrite[accounts.Code]
		for addr, kw := range v.writeSet.Codes() {
			code := kw.Val
			if val, ok := versionedUpdateCode(v.vm, addr, v.txIdx+1); ok {
				code = val
			}
			vw = VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: addr, Path: CodePath, Version: kw.Version}, Val: code}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) SelfDestructs() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return func(yield func(accounts.Address, *VersionedWrite[bool]) bool) {
		var vw VersionedWrite[bool]
		for addr, kw := range v.writeSet.SelfDestructs() {
			val := kw.Val
			if sd, res, ok := v.vm.ReadSelfDestruct(addr, v.txIdx+1); ok && res.resolved() {
				val = sd
			}
			vw = VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: kw.Version}, Val: val}
			if !yield(addr, &vw) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) CreateContracts() iter.Seq2[accounts.Address, *VersionedWrite[bool]] {
	return v.writeSet.CreateContracts()
}

func (v *versionMapWriteView) IsEmpty() bool {
	return v.writeSet.IsEmpty()
}

func (v *versionMapWriteView) Count() int {
	return v.writeSet.Count()
}

func (v *versionMapWriteView) hasPath(path AccountPath) bool {
	return v.writeSet.hasPath(path)
}

func (v *versionMapWriteView) Storages() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]) bool) {
		// The map and the writes it points at are scratch, reused for every address:
		// a consumer must read what it needs inside the loop body and retain neither.
		// Allocating per address made this the hot path of storage-heavy blocks.
		out := map[accounts.StorageKey]*VersionedWrite[uint256.Int]{}
		var scratch []VersionedWrite[uint256.Int]
		for addr, inner := range v.writeSet.Storages() {
			clear(out)
			if cap(scratch) < len(inner) {
				scratch = make([]VersionedWrite[uint256.Int], len(inner))
			}
			scratch = scratch[:len(inner)]
			i := 0
			for key, kw := range inner {
				scratch[i] = VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: kw.Version}, Val: kw.Val}
				out[key] = &scratch[i]
				i++
			}
			if !yield(addr, out) {
				return
			}
		}
	}
}

// StorageChanges drops the no-op writes — those the writing tx stamped
// ValueUnchanged because their value equalled what the tx read, so they leave the
// domain/commitment leaf untouched. The status is decided at write time from the
// tx's own (lifecycle-aware) prior read, so there is no baseline to re-derive here
// and a destruct needs no special case. Only the domain and commitment paths may
// use it — the access list and notification accumulator must see every write.
func (v *versionMapWriteView) StorageChanges() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]] {
	return func(yield func(accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]) bool) {
		out := map[accounts.StorageKey]*VersionedWrite[uint256.Int]{}
		var scratch []VersionedWrite[uint256.Int]
		for addr, inner := range v.writeSet.Storages() {
			clear(out)
			// A creation earlier in the block clears storage without writing its slots, so a
			// later tx's read can predate the clear and its origin is not the slot's prev value.
			created, res, ok := v.vm.ReadCreateContract(addr, v.txIdx)
			createdEarlier := ok && created && res.resolved()
			if cap(scratch) < len(inner) {
				scratch = make([]VersionedWrite[uint256.Int], len(inner))
			}
			scratch = scratch[:len(inner)]
			i := 0
			for key, kw := range inner {
				if kw.valStatus == ValueUnchanged {
					continue
				}
				scratch[i] = VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: kw.Version}, Val: kw.Val}
				if !createdEarlier {
					scratch[i].valStatus, scratch[i].orig = kw.valStatus, kw.orig
				}
				out[key] = &scratch[i]
				i++
			}
			if len(out) == 0 {
				continue
			}
			if !yield(addr, out) {
				return
			}
		}
	}
}

func (v *versionMapWriteView) AccountChanges() iter.Seq[accounts.Address] {
	return v.writeSet.AccountChanges()
}

var _ WriteSetView = (*versionMapWriteView)(nil)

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
	if acc, res, ok := vm.ReadAccountValues(addr, txIdx); ok && (!res.resolved() || acc != nil) {
		return false, nil
	}
	acc, err := preBlock.ReadAccountData(addr)
	return acc == nil, err
}
