package state

import (
	"iter"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// WriteSetView is the read-only view of a tx's writes handed to publication
// consumers (the commitment calculator, apply, indexing), constraining access to
// reads so a consumer cannot perturb the backing map. The mutable *WriteSet
// satisfies it today.
type WriteSetView interface {
	Balances() iter.Seq2[accounts.Address, *VersionedWrite[uint256.Int]]
	Nonces() iter.Seq2[accounts.Address, *VersionedWrite[uint64]]
	Incarnations() iter.Seq2[accounts.Address, *VersionedWrite[uint64]]
	CodeHashes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.CodeHash]]
	Codes() iter.Seq2[accounts.Address, *VersionedWrite[accounts.Code]]
	SelfDestructs() iter.Seq2[accounts.Address, *VersionedWrite[bool]]
	CreateContracts() iter.Seq2[accounts.Address, *VersionedWrite[bool]]
	Storages() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]]
	// StorageChanges is Storages without the writes that leave the stored value
	// as it was. Only the domain and commitment paths may use it.
	StorageChanges() iter.Seq2[accounts.Address, map[accounts.StorageKey]*VersionedWrite[uint256.Int]]
	// AccountChanges yields each address whose account leaf this write set changes.
	AccountChanges() iter.Seq[accounts.Address]
	IsEmpty() bool
	Count() int
	// hasPath is false only when the set holds no write of path, so a caller can skip
	// ranging that iterator: a range-over-func loop allocates even when nothing is yielded.
	hasPath(path AccountPath) bool
}

var _ WriteSetView = (*WriteSet)(nil)

// CodeBytes is the total length of the code writes in ws.
func CodeBytes(ws WriteSetView) int {
	if !ws.hasPath(CodePath) {
		return 0
	}
	n := 0
	for _, vw := range ws.Codes() {
		n += vw.Val.Len()
	}
	return n
}

func accountChangeAddrs(ws WriteSetView) iter.Seq[accounts.Address] {
	return func(yield func(accounts.Address) bool) {
		for a := range ws.Balances() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.Nonces() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.CodeHashes() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.Incarnations() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.Codes() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.CreateContracts() {
			if !yield(a) {
				return
			}
		}
		for a := range ws.SelfDestructs() {
			if !yield(a) {
				return
			}
		}
	}
}
