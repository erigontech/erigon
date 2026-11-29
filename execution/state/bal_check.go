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

package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"

	g "github.com/anacrolix/generics"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// BlockAccessListCheck compares a block's reads and writes, one tx index at a
// time, with a decoded block access list, without building the list. It applies
// the BlockAccessListBuilder rules, so its verdict is the builder's Matches.
type BlockAccessListCheck struct {
	bal      types.BlockAccessList
	buckets  []int32 // bal entries whose address starts with the top bits b are bal[buckets[b]:buckets[b+1]]
	shift    uint
	accounts []accountCheck
	touched  int
	next     int
	ok       bool
}

type accountCheck struct {
	touched             bool
	initialCodeEmpty    bool
	balancePos          int
	noncePos            int
	balanceValue        g.Option[uint256.Int]
	initialBalanceValue g.Option[uint256.Int]
	code                []codeWrite
	slots               []slotCheck // the entry's StorageReads, then its StorageChanges
	slotIndex           map[accounts.StorageKey]int32
}

type codeWrite struct {
	index uint32
	code  accounts.Code
}

type slotCheck struct {
	readValue g.Option[uint256.Int] // first read in the block
	written   int                   // recorded writes, each equal to the entry's change at that position
}

func NewBlockAccessListCheck(bal types.BlockAccessList) *BlockAccessListCheck {
	bits := uint(max(1, bits.Len(uint(len(bal)))))
	c := &BlockAccessListCheck{bal: bal, buckets: make([]int32, 1<<bits+1), shift: 64 - bits, accounts: make([]accountCheck, len(bal)), next: -1, ok: true}
	slots := 0
	for i := range bal {
		ac := &bal[i]
		if i > 0 && bytes.Compare(bal[i-1].Address[:], ac.Address[:]) >= 0 || !storageListsSorted(ac) {
			c.ok = false
			return c
		}
		c.buckets[c.bucket(ac.Address)+1]++
		slots += len(ac.StorageReads) + len(ac.StorageChanges)
	}
	for b := 1; b < len(c.buckets); b++ {
		c.buckets[b] += c.buckets[b-1]
	}
	slab := make([]slotCheck, slots)
	for i := range bal {
		n := len(bal[i].StorageReads) + len(bal[i].StorageChanges)
		c.accounts[i].slots, slab = slab[:n:n], slab[n:]
	}
	return c
}

// storageListsSorted also rejects a slot listed both as read and as changed.
func storageListsSorted(ac *types.AccountChanges) bool {
	reads, changes := ac.StorageReads, ac.StorageChanges
	for i := 1; i < len(reads); i++ {
		if reads[i-1].Cmp(reads[i]) >= 0 {
			return false
		}
	}
	for i := 1; i < len(changes); i++ {
		if changes[i-1].Slot.Cmp(changes[i].Slot) >= 0 {
			return false
		}
	}
	for i, j := 0, 0; i < len(reads) && j < len(changes); {
		switch c := reads[i].Cmp(changes[j].Slot.Value()); {
		case c == 0:
			return false
		case c < 0:
			i++
		default:
			j++
		}
	}
	return true
}

// Next is the tx index Add expects; indexes start at -1, the pre-block system calls.
func (c *BlockAccessListCheck) Next() int { return c.next }

// AddRemaining adds every index of io from Next on.
func (c *BlockAccessListCheck) AddRemaining(io *VersionedIO) {
	for txIndex := c.next; txIndex <= io.Len()-1; txIndex++ {
		c.Add(txIndex, io.ReadSet(txIndex), io.WriteSet(txIndex))
	}
}

// Add checks the reads and writes recorded for txIndex, which must be Next.
// The order of the steps is the order of BlockAccessListBuilder.Add.
func (c *BlockAccessListCheck) Add(txIndex int, rs ReadSet, writes *WriteSet) {
	if txIndex != c.next {
		panic(fmt.Sprintf("block access list check: added tx %d, expected %d", txIndex, c.next))
	}
	c.next++
	if c.ok && !c.add(rs, writes) {
		c.ok = false
	}
}

func (c *BlockAccessListCheck) add(rs ReadSet, writes *WriteSet) bool {
	for addr, tr := range rs.balance {
		if addr.IsNil() || tr.internal {
			continue
		}
		_, a := c.touch(addr)
		if a == nil {
			return false
		}
		if !a.initialBalanceValue.Ok && !a.balanceValue.Ok {
			a.initialBalanceValue.Set(tr.Val)
		}
		if a.balancePos == 0 {
			a.balanceValue.Set(tr.Val)
		}
	}
	for addr, inner := range rs.storage {
		if addr.IsNil() {
			continue
		}
		i, a := -1, (*accountCheck)(nil)
		for key, tr := range inner {
			if tr.internal {
				continue
			}
			if a == nil {
				if i, a = c.touch(addr); a == nil {
					return false
				}
			}
			s := c.slot(i, a, key)
			if s < 0 {
				return false
			}
			if !a.slots[s].readValue.Ok {
				a.slots[s].readValue.Set(tr.Val)
			}
		}
	}
	for addr, tr := range rs.address {
		if addr.IsNil() || tr.internal || tr.Val == nil || tr.Val.IsNil() {
			continue
		}
		if !c.touchOK(addr) {
			return false
		}
	}
	if !touchReads(c, rs.nonce) || !touchReads(c, rs.incarnation) || !touchReads(c, rs.selfDestruct) ||
		!touchReads(c, rs.createContract) || !touchReads(c, rs.code) || !touchReads(c, rs.codeSize) {
		return false
	}
	for addr, tr := range rs.codeHash {
		if addr.IsNil() || tr.internal {
			continue
		}
		_, a := c.touch(addr)
		if a == nil {
			return false
		}
		if tr.Val.IsEmpty() && len(a.code) == 0 {
			a.initialCodeEmpty = true
		}
	}

	if writes != nil {
		for addr, w := range writes.selfDestruct {
			if !addr.IsNil() && w.Val && !c.touchOK(addr) {
				return false
			}
		}
		for addr, w := range writes.balance {
			if addr.IsNil() {
				continue
			}
			i, a := c.touch(addr)
			if a == nil || !c.writeBalance(i, a, w.Val, w.Version.blockAccessIndex()) {
				return false
			}
		}
		for addr, w := range writes.nonce {
			if addr.IsNil() {
				continue
			}
			i, a := c.touch(addr)
			if a == nil {
				return false
			}
			want := c.bal[i].NonceChanges
			if a.noncePos == len(want) || want[a.noncePos].Index != w.Version.blockAccessIndex() || want[a.noncePos].Value != w.Val {
				return false
			}
			a.noncePos++
		}
		for addr, w := range writes.code {
			if addr.IsNil() {
				continue
			}
			_, a := c.touch(addr)
			if a == nil {
				return false
			}
			if tr, ok := rs.address[addr]; ok && (tr.Val == nil || tr.Val.IsNil()) || rs.selfDestruct[addr].Val {
				a.initialCodeEmpty = true
			}
			idx := w.Version.blockAccessIndex()
			if n := len(a.code); n > 0 && a.code[n-1].index == idx {
				a.code[n-1].code = w.Val
			} else {
				a.code = append(a.code, codeWrite{idx, w.Val})
			}
		}
		for addr, byKey := range writes.storage {
			if addr.IsNil() {
				continue
			}
			i, a := c.touch(addr)
			if a == nil {
				return false
			}
			for key, w := range byKey {
				if !c.writeStorage(i, a, key, w.Val, w.Version.blockAccessIndex()) {
					return false
				}
			}
		}
		if !touchWrites(c, writes.address) || !touchWrites(c, writes.incarnation) || !touchWrites(c, writes.selfDestruct) ||
			!touchWrites(c, writes.codeHash) || !touchWrites(c, writes.codeSize) {
			return false
		}
		for addr, w := range writes.createContract {
			if addr.IsNil() {
				continue
			}
			_, a := c.touch(addr)
			if a == nil {
				return false
			}
			if w.Val {
				a.initialCodeEmpty = true
			}
		}
	}

	for addr := range rs.access {
		if !addr.IsNil() && !c.touchOK(addr) {
			return false
		}
	}
	return true
}

func touchReads[T any](c *BlockAccessListCheck, reads map[accounts.Address]VersionedRead[T]) bool {
	for addr, tr := range reads {
		if !addr.IsNil() && !tr.internal && !c.touchOK(addr) {
			return false
		}
	}
	return true
}

func touchWrites[T any](c *BlockAccessListCheck, writes map[accounts.Address]*VersionedWrite[T]) bool {
	for addr := range writes {
		if !addr.IsNil() && !c.touchOK(addr) {
			return false
		}
	}
	return true
}

func (c *BlockAccessListCheck) touchOK(addr accounts.Address) bool {
	_, a := c.touch(addr)
	return a != nil
}

func (c *BlockAccessListCheck) bucket(a common.Address) uint64 {
	return binary.BigEndian.Uint64(a[:8]) >> c.shift
}

// touch returns the entry of addr, or nil when the list has none.
func (c *BlockAccessListCheck) touch(addr accounts.Address) (int, *accountCheck) {
	a := addr.Value()
	b := c.bucket(a)
	lo, hi := int(c.buckets[b]), int(c.buckets[b+1])
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if bytes.Compare(c.bal[m].Address[:], a[:]) < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == int(c.buckets[b+1]) || c.bal[lo].Address != a {
		return -1, nil
	}
	account := &c.accounts[lo]
	if !account.touched {
		account.touched = true
		c.touched++
	}
	return lo, account
}

// slot returns the position of key in the slots of entry i, or -1 when the entry lists no such slot.
func (c *BlockAccessListCheck) slot(i int, a *accountCheck, key accounts.StorageKey) int {
	ac := &c.bal[i]
	reads := len(ac.StorageReads)
	if len(a.slots) >= slotIndexMin {
		if a.slotIndex == nil {
			a.slotIndex = make(map[accounts.StorageKey]int32, len(a.slots))
			for s, h := range ac.StorageReads {
				a.slotIndex[accounts.InternKey(h)] = int32(s)
			}
			for s := range ac.StorageChanges {
				a.slotIndex[ac.StorageChanges[s].Slot] = int32(reads + s)
			}
		}
		if s, ok := a.slotIndex[key]; ok {
			return int(s)
		}
		return -1
	}
	h := key.Value()
	for s := range ac.StorageReads {
		if ac.StorageReads[s] == h {
			return s
		}
	}
	for s := range ac.StorageChanges {
		if ac.StorageChanges[s].Slot == key {
			return reads + s
		}
	}
	return -1
}

// writeBalance follows accountState.applyWriteBalance; a recorded write must be the entry's next balance change.
func (c *BlockAccessListCheck) writeBalance(i int, a *accountCheck, val uint256.Int, idx uint32) bool {
	if !a.balanceValue.Ok && val.IsZero() && (!a.initialBalanceValue.Ok || a.initialBalanceValue.Value.IsZero()) {
		if !a.initialBalanceValue.Ok {
			a.initialBalanceValue.Set(val)
		}
		a.balanceValue.Set(val)
		return true
	}
	if a.balanceValue.Ok && val.Eq(&a.balanceValue.Value) {
		return true
	}
	a.balanceValue.Set(val)
	if a.initialBalanceValue.Ok && val.Eq(&a.initialBalanceValue.Value) && a.balancePos == 0 {
		return true
	}
	want := c.bal[i].BalanceChanges
	if a.balancePos == len(want) || want[a.balancePos].Index != idx || !want[a.balancePos].Value.Eq(&val) {
		return false
	}
	a.balancePos++
	return true
}

// writeStorage follows accountState.applyWriteStorage; a recorded write must be the slot's next change.
func (c *BlockAccessListCheck) writeStorage(i int, a *accountCheck, key accounts.StorageKey, val uint256.Int, idx uint32) bool {
	p := c.slot(i, a, key)
	if p < 0 {
		return false
	}
	s := &a.slots[p]
	reads := len(c.bal[i].StorageReads)
	if s.written == 0 {
		if s.readValue.Ok && val.Eq(&s.readValue.Value) {
			return true
		}
		if p < reads {
			return false
		}
	}
	want := c.bal[i].StorageChanges[p-reads].Changes
	if s.written > 0 && val.Eq(&want[s.written-1].Value) {
		return true
	}
	if s.written == len(want) || want[s.written].Index != idx || !want[s.written].Value.Eq(&val) {
		return false
	}
	s.written++
	return true
}

// Matches reports whether every entry of the list was matched by the added txs.
func (c *BlockAccessListCheck) Matches() bool {
	if !c.ok || c.touched != len(c.bal) {
		return false
	}
	for i := range c.bal {
		ac, a := &c.bal[i], &c.accounts[i]
		if a.balancePos != len(ac.BalanceChanges) || a.noncePos != len(ac.NonceChanges) || !a.codeMatches(ac.CodeChanges) {
			return false
		}
		reads := len(ac.StorageReads)
		for s := range reads {
			if !a.slots[s].readValue.Ok {
				return false
			}
		}
		for s, sc := range ac.StorageChanges {
			if n := a.slots[reads+s].written; n == 0 || n != len(sc.Changes) {
				return false
			}
		}
	}
	return true
}

// codeMatches follows applyToCode: a first change back to empty code over empty pre-block code is dropped.
func (a *accountCheck) codeMatches(want []*types.CodeChange) bool {
	got := a.code
	if len(got) > 0 && a.initialCodeEmpty && len(got[0].code.Bytes) == 0 {
		got = got[1:]
	}
	return slices.EqualFunc(got, want, func(x codeWrite, y *types.CodeChange) bool {
		return x.index == y.Index && bytes.Equal(x.code.Bytes, y.Bytecode)
	})
}
