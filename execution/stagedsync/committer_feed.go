// Copyright 2026 The Erigon Authors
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

package stagedsync

import (
	"slices"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func (cc *commitmentCalculator) emit(view *state.VersionMapView, updates *commitment.Updates) error {
	if cc.branchPrefetch != nil {
		return cc.emitTouchedFeed(view)
	}
	return cc.emitTouched(view, updates)
}

// balKeys holds the keccak of every BAL account and slot in BAL order, so the branch prefetch and the
// compute-ahead folds of a block hash each key once.
type balKeys struct {
	accounts  [][32]byte // zero for an account the BAL only reads
	changed   int
	slots     [][32]byte // every account's StorageChanges, concatenated
	slotStart []int      // account i's slots are slots[slotStart[i]:slotStart[i+1]]
}

func hashBALKeys(list types.BlockAccessList) *balKeys {
	k := &balKeys{accounts: make([][32]byte, len(list)), slotStart: make([]int, len(list)+1)}
	changed := make([]int, 0, len(list))
	msgs := make([][]byte, 0, len(list))
	for i := range list {
		ac := &list[i]
		if writesAccount(ac) {
			changed = append(changed, i)
			msgs = append(msgs, ac.Address[:])
		}
		k.slotStart[i+1] = k.slotStart[i] + len(ac.StorageChanges)
	}
	k.changed = len(msgs)
	hashed := make([][32]byte, len(msgs))
	keccak.SumMany256(msgs, hashed)
	for n, i := range changed {
		k.accounts[i] = hashed[n]
	}
	slots := make([]common.Hash, k.slotStart[len(list)])
	msgs = make([][]byte, len(slots))
	for i := range list {
		for j := range list[i].StorageChanges {
			n := k.slotStart[i] + j
			slots[n] = list[i].StorageChanges[j].Slot.Value()
			msgs[n] = slots[n][:]
		}
	}
	k.slots = make([][32]byte, len(slots))
	keccak.SumMany256(msgs, k.slots)
	return k
}

func writesAccount(ac *types.AccountChanges) bool {
	return len(ac.BalanceChanges)+len(ac.NonceChanges)+len(ac.CodeChanges)+len(ac.StorageChanges) > 0
}

// prefetchBAL queues the branch walk of every account and slot the BAL changes.
func (cc *commitmentCalculator) prefetchBAL(list types.BlockAccessList, keys *balKeys) {
	for i := range list {
		if !writesAccount(&list[i]) {
			continue
		}
		account := keys.accounts[i][:]
		cc.queueBranch(account, nil)
		for j := keys.slotStart[i]; j < keys.slotStart[i+1]; j++ {
			cc.queueBranch(account, keys.slots[j][:])
		}
	}
}

type feedBuffer struct {
	commitment.Feed
	updates  []commitment.Update
	slots    []commitment.FeedSlot
	binSlots []commitment.PBinFeedSlot
	values   []byte
}

func (f *feedBuffer) appendSlot(view *state.VersionMapView, addr accounts.Address, slot accounts.StorageKey, hash [32]byte) {
	value := f.appendSlotValue(view, addr, slot)
	f.slots = append(f.slots, commitment.FeedSlot{Hash: hash, Value: value})
}

func (f *feedBuffer) appendSlotValue(view *state.VersionMapView, addr accounts.Address, slot accounts.StorageKey) []byte {
	at := len(f.values)
	if val, ok := view.GetStorage(addr, slot); ok && !val.IsZero() {
		n := val.ByteLen()
		f.values = f.values[:at+n]
		val.WriteToSlice(f.values[at:])
	}
	end := len(f.values)
	return f.values[at:end:end]
}

// emitBALFeed is accumulateBAL(list, afterTxIndex, maxTxIndex) followed by
// emitTouchedFeed, walking the BAL once with its keys hashed beforehand.
func (cc *commitmentCalculator) emitBALFeed(view *state.VersionMapView, list types.BlockAccessList, keys *balKeys, afterTxIndex int64, maxTxIndex uint32) error {
	cc.initTouched()
	f := &cc.feed
	// The feed points into updates, slots and values, so none of them may grow while it is built.
	f.Accounts = slices.Grow(f.Accounts[:0], keys.changed)
	f.updates = slices.Grow(f.updates[:0], keys.changed)
	f.slots = slices.Grow(f.slots[:0], len(keys.slots))
	f.values = slices.Grow(f.values[:0], length.Hash*len(keys.slots))
	for i := range list {
		ac := &list[i]
		addr := accounts.NilAddress
		start := len(f.slots)
		for j := range ac.StorageChanges {
			sc := &ac.StorageChanges[j]
			if !bal.Changed(sc.Changes, afterTxIndex, maxTxIndex) {
				continue
			}
			if addr.IsNil() {
				addr = accounts.InternAddress(ac.Address)
			}
			f.appendSlot(view, addr, sc.Slot, keys.slots[keys.slotStart[i]+j])
		}
		if len(f.slots) == start && !bal.Changed(ac.BalanceChanges, afterTxIndex, maxTxIndex) &&
			!bal.Changed(ac.NonceChanges, afterTxIndex, maxTxIndex) && !bal.Changed(ac.CodeChanges, afterTxIndex, maxTxIndex) {
			continue
		}
		if addr.IsNil() {
			addr = accounts.InternAddress(ac.Address)
		}
		f.updates = append(f.updates, cc.accountUpdate(view, addr))
		end := len(f.slots)
		f.Accounts = append(f.Accounts, commitment.FeedAccount{Hash: keys.accounts[i], Update: &f.updates[len(f.updates)-1], Slots: f.slots[start:end:end]})
	}
	f.Keys = len(f.Accounts) + len(f.slots)
	return view.Err()
}

func (cc *commitmentCalculator) emitTouchedFeed(view *state.VersionMapView) error {
	if cc.baseErr != nil {
		return cc.baseErr
	}
	f := &cc.feed
	slots := 0
	for _, m := range cc.touchedStorage {
		slots += len(m)
	}
	f.Keys = len(cc.touchedAccounts) + slots
	if !cc.binOnly {
		f.Accounts = slices.Grow(f.Accounts[:0], len(cc.touchedAccounts))
		f.updates = slices.Grow(f.updates[:0], len(cc.touchedAccounts))
		f.slots = slices.Grow(f.slots[:0], slots)
	}
	if bin := cc.binFeed; bin != nil {
		clear(bin.Accounts)
		bin.Accounts = slices.Grow(bin.Accounts[:0], len(cc.touchedAccounts))
		clear(f.binSlots)
		f.binSlots = slices.Grow(f.binSlots[:0], slots)
	}
	f.values = slices.Grow(f.values[:0], length.Hash*slots)
	for addr, hashed := range cc.touchedAccounts {
		u := cc.accountUpdate(view, addr)
		start, binStart := len(f.slots), len(f.binSlots)
		for slot, slotHash := range cc.touchedStorage[addr] {
			value := f.appendSlotValue(view, addr, slot)
			if !cc.binOnly {
				f.slots = append(f.slots, commitment.FeedSlot{Hash: [32]byte(slotHash), Value: value})
			}
			if cc.binFeed != nil {
				key := slot.Value()
				f.binSlots = append(f.binSlots, commitment.PBinFeedSlot{Key: key[:], Value: value})
			}
		}
		if !cc.binOnly {
			f.updates = append(f.updates, u)
			end := len(f.slots)
			f.Accounts = append(f.Accounts, commitment.FeedAccount{Hash: [32]byte(hashed), Update: &f.updates[len(f.updates)-1], Slots: f.slots[start:end:end]})
		}
		if bin := cc.binFeed; bin != nil {
			a := view.BinFeedAccount(addr, &u)
			end := len(f.binSlots)
			a.Slots = f.binSlots[binStart:end:end]
			bin.Accounts = append(bin.Accounts, a)
		}
	}
	return view.Err()
}
