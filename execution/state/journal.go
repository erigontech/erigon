// Copyright 2016 The go-ethereum Authors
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

package state

import (
	"fmt"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var journalPool = sync.Pool{
	New: func() any {
		return &journal{
			dirties:   make(map[accounts.Address]int),
			slotEpoch: 1,
		}
	},
}

// entryKind discriminates the compact journal entry union below.
type entryKind uint8

const (
	kindCreateObject entryKind = iota
	kindResetObject
	kindSelfdestruct
	kindBalance
	kindBalanceDelta
	kindNonce
	kindStorage
	kindCode
	kindPendingDelegation
	kindRefund
	kindTouch
	kindAccessListAddAccount
	kindAccessListAddSlot
	kindTransientStorage
	kindTransientSlotsAdded
	kindFrameApproval
	kindFrameStateGas
	kindFrameStorageOwner
	kindFrameTransient
	kindEnd // not a kind; bounds the range TestJournalDirtySymmetry must cover
)

const (
	flagCommitted              uint8 = 1 << 0 // the reverted value was already committed to state
	flagSelfdestructPrev       uint8 = 1 << 1 // kindSelfdestruct: account had already selfdestructed
	flagRelativeRecordExisted  uint8 = 1 << 2 // kindBalanceDelta: an accountValues write existed before the delta
	flagSelfdestructHadBalance uint8 = 1 << 3 // kindSelfdestruct: a versioned balance write predated the destruct
	flagBalanceDeleted         uint8 = 1 << 4
)

// journalExtra holds the fields needed only by the infrequent entry kinds,
// kept out of line so the common entry stays small (see TestJournalEntrySize).
type journalExtra struct {
	frame          *FrameContext
	prevTransient  transientStorage
	prevWrites     *createWriteSnapshot // kindResetObject
	prevCode       accounts.Code        // kindCode
	prevDelegate   accounts.Address     // kindPendingDelegation
	undoCodeChange func()
}

// journalEntry is a compact tagged union stored inline in journal.entries.
// Fields are reused across kinds: value holds the reverted uint256, aux the
// reverted scalar (nonce/refund/log index/incarnation), flags the booleans,
// extra only what the infrequent kinds need.
type journalEntry struct {
	account accounts.Address
	key     accounts.StorageKey
	extra   *journalExtra
	value   uint256.Int
	aux     uint64
	kind    entryKind
	flags   uint8
}

// journal contains the list of state modifications applied since the last state
// commit. These are tracked to be able to be reverted in case of an execution
// exception or revertal request.
type journal struct {
	dirties map[accounts.Address]int // Dirty accounts and the number of changes
	entries []journalEntry           // Current changes tracked by the journal
	epoch   uint64                   // Moves on every revert, reset and unjournalled state change
	cuts    uint64                   // Moves on every revert and reset, which can reuse an entry index

	// slotEpoch moves on every snapshot, revert and reset. A storage or transient slot already
	// journalled in the current epoch has an entry newer than the latest snapshot, so it needs no
	// other entry until then.
	slotEpoch uint64

	pendingDelegations map[accounts.Address]accounts.Address
}

// newJournal gets a journal from the pool.
func newJournal() *journal {
	return journalPool.Get().(*journal)
}

// release returns the journal to the pool after resetting it.
func (j *journal) release() {
	j.Reset()
	journalPool.Put(j)
}

func (j *journal) Reset() {
	j.epoch++
	j.cuts++
	j.slotEpoch++
	clear(j.entries)
	j.entries = j.entries[:0]
	clear(j.dirties)
	j.pendingDelegations = nil
}

// push appends e, doubling the capacity when it is full: append grows a large slice by
// about 1.25x, so a long journal (an SSTORE loop over distinct slots) would copy its entries several times over.
// make + copy rather than slices.Grow: it doubles exactly and keeps push cheap enough that
// the entry constructors still inline.
func (j *journal) push(e journalEntry) {
	if len(j.entries) == cap(j.entries) {
		grown := make([]journalEntry, len(j.entries), max(2*len(j.entries), 64))
		copy(grown, j.entries)
		j.entries = grown
	}
	j.entries = append(j.entries, e)
}

// revert undoes a batch of journalled modifications along with any reverted
// dirty handling too.
func (j *journal) revert(statedb *TransactionState, snapshot int) {
	// A revert can restore ripemd's balance without going through recordWriteBalance,
	// so drop the memoized emptiness verdict (see TouchAccount).
	statedb.ripemdEmptiness = ripemdEmptinessUnknown
	for i := len(j.entries) - 1; i >= snapshot; i-- {
		// Undo the changes made by the operation. A revert error means a
		// journalled account can no longer be loaded — the state would be left
		// half-reverted, so fail loudly rather than continue corrupt.
		if err := j.entries[i].revert(statedb); err != nil {
			panic(fmt.Sprintf("journal: revert of kind %d failed: %v", j.entries[i].kind, err))
		}

		// Drop any dirty tracking induced by the change
		if addr, isdirty := j.entries[i].dirtied(); isdirty {
			if j.dirties[addr]--; j.dirties[addr] == 0 {
				delete(j.dirties, addr)
			}
		}
	}
	clear(j.entries[snapshot:])
	j.entries = j.entries[:snapshot]
	j.epoch++
	j.cuts++
	j.slotEpoch++
}

// dirty explicitly sets an address to dirty, even if the change entries would
// otherwise suggest it as clean. CreateAccount uses it to keep a resurrected
// address dirty across an intra-tx revert.
func (j *journal) dirty(addr accounts.Address) {
	j.dirties[addr]++
}

// length returns the current number of entries in the journal.
func (j *journal) length() int {
	return len(j.entries)
}

func commitFlag(wasCommitted bool) uint8 {
	if wasCommitted {
		return flagCommitted
	}
	return 0
}

func (je *journalEntry) committed() bool { return je.flags&flagCommitted != 0 }

// --- entry constructors: one per modification kind ---
//
// Each updates dirties itself rather than deriving it from the entry: the kind
// is fixed at the call site, and a shared helper that rediscovers it via
// dirtied() measured materially slower. revert undoes the accounting through
// dirtied(), so the two must agree on every kind.

func (j *journal) createObjectChange(account accounts.Address) {
	j.push(journalEntry{kind: kindCreateObject, account: account})
	j.dirties[account]++
}

func (j *journal) resetObjectChange(account accounts.Address, prevWrites *createWriteSnapshot) {
	j.push(journalEntry{kind: kindResetObject, account: account, extra: &journalExtra{prevWrites: prevWrites}})
	j.dirties[account]++
}

// selfdestructChange records a self-destruct, capturing the balance write it
// overwrites so a revert can restore it (see the kindSelfdestruct revert).
func (j *journal) selfdestructChange(account accounts.Address, prev bool, prevBalance uint256.Int, wasCommitted, hadBalance, prevBalanceDeleted bool) {
	flags := commitFlag(wasCommitted)
	if prev {
		flags |= flagSelfdestructPrev
	}
	e := journalEntry{kind: kindSelfdestruct, account: account, value: prevBalance, flags: flags}
	if hadBalance {
		e.flags |= flagSelfdestructHadBalance
		if prevBalanceDeleted {
			e.flags |= flagBalanceDeleted
		}
	}
	j.push(e)
	j.dirties[account]++
}

func (j *journal) balanceChange(account accounts.Address, prev uint256.Int, wasCommitted, prevDeleted bool) {
	flags := commitFlag(wasCommitted)
	if prevDeleted {
		flags |= flagBalanceDeleted
	}
	j.push(journalEntry{kind: kindBalance, account: account, value: prev, flags: flags})
	j.dirties[account]++
}

// balanceDelta records the accountValues balance state a relative credit/debit overwrote, so a
// revert restores the record's prior delta (or removes the write the delta created).
func (j *journal) balanceDelta(account accounts.Address, prevBalance uint256.Int, prevType BalanceType, existed bool) {
	flags := uint8(0)
	if existed {
		flags |= flagRelativeRecordExisted
	}
	j.push(journalEntry{kind: kindBalanceDelta, account: account, value: prevBalance, aux: uint64(int64(prevType)), flags: flags})
	j.dirties[account]++
}

func (j *journal) nonceChange(account accounts.Address, prev uint64, wasCommitted bool) {
	j.push(journalEntry{kind: kindNonce, account: account, aux: prev, flags: commitFlag(wasCommitted)})
	j.dirties[account]++
}

func (j *journal) storageChange(account accounts.Address, key accounts.StorageKey, prevalue uint256.Int, wasCommitted bool) {
	j.push(journalEntry{kind: kindStorage, account: account, key: key, value: prevalue, flags: commitFlag(wasCommitted)})
	j.dirties[account]++
}

func (j *journal) codeChange(account accounts.Address, prevCode accounts.Code, wasCommitted bool) *journalEntry {
	var extra *journalExtra // nil means the previous code was accounts.EmptyCode
	if !prevCode.IsEmpty() || prevCode.Hash != accounts.EmptyCodeHash {
		extra = &journalExtra{prevCode: prevCode}
	}
	j.push(journalEntry{kind: kindCode, account: account, flags: commitFlag(wasCommitted), extra: extra})
	j.dirties[account]++
	return &j.entries[len(j.entries)-1]
}

func (j *journal) pendingDelegationChange(authority, previous accounts.Address) {
	entry := journalEntry{kind: kindPendingDelegation, account: authority}
	if !previous.IsNil() {
		entry.extra = &journalExtra{prevDelegate: previous}
	}
	j.push(entry)
}

func (j *journal) refundChange(prev uint64) {
	j.push(journalEntry{kind: kindRefund, aux: prev})
}

func (j *journal) touchAccount(account accounts.Address, wasCommitted bool, prev uint256.Int) {
	j.push(journalEntry{kind: kindTouch, account: account, value: prev, flags: commitFlag(wasCommitted)})
	j.dirties[account]++
}

func (j *journal) accessListAddAccountChange(address accounts.Address) {
	j.push(journalEntry{kind: kindAccessListAddAccount, account: address})
}

func (j *journal) accessListAddSlotChange(address accounts.Address, slot accounts.StorageKey) {
	j.push(journalEntry{kind: kindAccessListAddSlot, account: address, key: slot})
}

func (j *journal) transientStorageChange(account accounts.Address, slot int, prevalue uint256.Int) {
	j.push(journalEntry{kind: kindTransientStorage, account: account, value: prevalue, aux: uint64(slot)})
}

// transientSlotsAdded journals the slots [aux, value[0]) of account as added; Set grows value[0].
func (j *journal) transientSlotsAdded(account accounts.Address, firstSlot int) {
	j.push(journalEntry{kind: kindTransientSlotsAdded, account: account, value: uint256.Int{uint64(firstSlot + 1)}, aux: uint64(firstSlot)})
}

// dirtied returns the address modified by this entry, or (NilAddress, false) for
// entries that don't imply a dirty account. kindCreateObject and kindResetObject
// must both stay dirty: they place a stateObject at the same address, and
// dropping either loses a recreated account from dirties, diverging the state root.
func (je *journalEntry) dirtied() (accounts.Address, bool) {
	switch je.kind {
	case kindPendingDelegation, kindTransientStorage, kindTransientSlotsAdded, kindRefund, kindAccessListAddAccount, kindAccessListAddSlot:
		return accounts.NilAddress, false
	case kindFrameApproval, kindFrameStateGas, kindFrameStorageOwner, kindFrameTransient:
		return accounts.NilAddress, false
	case kindCreateObject, kindResetObject, kindSelfdestruct, kindBalance, kindBalanceDelta, kindNonce, kindStorage, kindCode, kindTouch:
		return je.account, true
	}
	panic("dirtied: unknown journal entry kind")
}

var ripemd = accounts.InternAddress(common.HexToAddress("0000000000000000000000000000000000000003"))

// revert undoes the change recorded by this entry.
func (je *journalEntry) revert(s *TransactionState) error {
	switch je.kind {
	case kindPendingDelegation:
		if je.extra == nil {
			delete(s.journal.pendingDelegations, je.account)
		} else {
			s.journal.pendingDelegations[je.account] = je.extra.prevDelegate
		}
		return nil
	case kindBalanceDelta:
		// Restore the record the flip collapsed, so the account is relative again — but, as with
		// kindTouch, do NOT drop the balance read that triggered the flip. The one-way latch
		// (relative->absolute, never back) is enforced by tryRelativeCredit gating on that read, so
		// keeping it upholds the latch across revert: a later credit still sees it and stays
		// absolute. Proven in spec/cellstore/CellStore.lean, revert_flip_keeps_latch.
		if je.flags&flagRelativeRecordExisted != 0 {
			s.writes.restoreBalanceDelta(je.account, je.value, BalanceType(int64(je.aux)))
		} else {
			s.writes.DelAccountValues(je.account)
		}
		return nil
	case kindFrameTransient:
		s.transientStorage = je.extra.prevTransient
		return nil
	case kindFrameApproval:
		je.extra.frame.Payer = je.account
		je.extra.frame.SenderApproved = je.flags != 0
		return nil
	case kindFrameStateGas:
		je.extra.frame.Receipts[je.flags].GasUsed.State = je.aux
		return nil
	case kindFrameStorageOwner:
		slot := frameStorageSlot{je.account, je.key}
		if je.flags == 0 {
			delete(je.extra.frame.storageOwners, slot)
		} else {
			je.extra.frame.storageOwners[slot] = je.flags
		}
		return nil
	case kindCreateObject:
		// The account did not exist before this create, so all of its versioned
		// writes originate from the creation being reverted. Field-level entries
		// (balance/nonce/…) prune themselves on revert; the account-record writes
		// createObject emits (address/codeHash/…) have no field-level journal entry,
		// so drop them here to keep writes in step with the journal.
		s.writes.deleteAddr(je.account)
		return nil

	case kindResetObject:
		// Restore the account-record writes the recreation overwrote back to the
		// snapshot taken before it ran, so writes reflects prev's state
		// again (the field-level entries handle the fields creation doesn't write).
		s.writes.restoreCreateFields(je.account, je.extra.prevWrites)
		return nil

	case kindSelfdestruct:
		prev := je.flags&flagSelfdestructPrev != 0
		s.writes.restoreSelfDestruct(je.account, prev)
		// The self-destruct records BalancePath=0; restore the pre-destruct
		// versioned balance write, or drop the cell if the self-destruct created
		// it. Gating this on committed (which describes SelfDestructPath, not
		// BalancePath) deleted balance writes that predated the snapshot.
		if je.flags&flagSelfdestructHadBalance != 0 {
			s.writes.updateBalance(je.account, je.value, je.flags&flagBalanceDeleted != 0)
		} else {
			s.writes.DelBalance(je.account)
		}
		return nil

	case kindBalance:
		if je.committed() {
			s.writes.DelBalance(je.account)
		} else if _, ok := s.writes.GetBalance(je.account); ok {
			s.writes.updateBalance(je.account, je.value, je.flags&flagBalanceDeleted != 0)
		}
		return nil

	case kindNonce:
		if je.committed() {
			s.writes.DelNonce(je.account)
		} else if _, ok := s.writes.GetNonce(je.account); ok {
			s.writes.updateNonce(je.account, je.aux)
		}
		return nil

	case kindCode:
		prev := accounts.EmptyCode
		if je.extra != nil {
			prev = je.extra.prevCode
		}
		// Restoring the transaction's original code can remove its pending code writes.
		// Undoing that change must recreate the earlier writes, so re-record the cells
		// (writeCodeCells drops them again when the code is unchanged).
		s.writeCodeCells(je.account, prev, je.committed())
		if je.extra != nil && je.extra.undoCodeChange != nil {
			je.extra.undoCodeChange()
		}
		return nil

	case kindStorage:
		if je.committed() {
			s.writes.DelStorage(je.account, je.key)
		} else if _, ok := s.writes.GetStorage(je.account, je.key); ok {
			s.writes.updateStorage(je.account, je.key, je.value)
		}
		return nil

	case kindTransientStorage:
		s.transientStorage.restore(je.account, int(je.aux), je.value)
		return nil

	case kindTransientSlotsAdded:
		s.transientStorage.clearRange(je.account, int(je.aux), int(je.value[0]))
		return nil

	case kindRefund:
		s.refund = je.aux
		return nil

	case kindTouch:
		// Do NOT delete reads here.  Even though the touch is being
		// reverted (e.g. a CREATE that ran out of gas), the read that triggered
		// the touch already happened — the tx observed the account's state and
		// branched on it (e.g. Empty() returning true vs false).  Removing the
		// read-set entry causes ValidateVersion to miss the dependency, allowing
		// stale reads to pass validation and produce incorrect results.
		//
		// The touch's BalancePath=0 write must be undone, though: leaving it orphaned
		// lets the EIP-161 removal in FinalizedWrites delete an account whose touch was
		// rolled back.
		// Mirror kindBalance — drop the write if the touch created it, else restore
		// the prior value.
		//
		// RIPEMD-160 is the consensus exception: its touch outlives the revert, so
		// the zero-balance write stays and EIP-161 still sweeps the account.
		if je.account != ripemd {
			if je.committed() {
				s.writes.DelBalance(je.account)
			} else if _, ok := s.writes.GetBalance(je.account); ok {
				s.writes.updateBalance(je.account, je.value, false)
			}
		}
		return nil

	case kindAccessListAddAccount:
		/*
			One important invariant here, is that whenever a (addr, slot) is added, if the
			addr is not already present, the add causes two journal entries:
			- one for the address,
			- one for the (address,slot)
			Therefore, when unrolling the change, we can always blindly delete the
			(addr) at this point, since no storage adds can remain when come upon
			a single (addr) change.
		*/
		s.accessList.DeleteAddress(je.account)
		return nil

	case kindAccessListAddSlot:
		s.accessList.DeleteSlot(je.account, je.key)
		return nil
	}
	panic(fmt.Sprintf("revert: unknown journal entry kind %d", je.kind))
}
