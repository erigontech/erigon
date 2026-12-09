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
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type BalanceChange struct {
	Address       accounts.Address
	Before, After uint256.Int
}

// TransactionTrace exposes net changes from transaction prestate to ASSERT,
// including payment escrow and nonce consumption, before final fee settlement.
// Nonces contains account nonce changes. Consuming a keyed nonce writes to the
// nonce manager's storage, so the change appears in Slots.
// State tables are sorted by address (then key for storage); events keep emission order.
type TransactionTrace struct {
	Balances []BalanceChange
	Slots    []StorageChange
	Codes    []CodeChange
	Nonces   []NonceChange
	Events   []*types.Log
}

type StorageChange struct {
	Address       accounts.Address
	Key           accounts.StorageKey
	Before, After uint256.Int
}

type CodeChange struct {
	Address       accounts.Address
	Before, After accounts.CodeHash
}

type NonceChange struct {
	Address       accounts.Address
	Before, After uint64
}

// TransactionTrace builds the view once for the read-only ASSERT suffix. It borrows
// the transaction's logs. A failed assertion ends the suffix, so the cache is never
// reused after body rollback.
//
// A slot's Before value comes from its first journaled write. Contract creation
// can clear storage without journaling individual slots, so the clear alone adds
// no entry to Slots. If a slot's first write follows the clear and its value is
// nonzero at ASSERT, its entry has a Before value of zero.
func (ctx *FrameContext) TransactionTrace(ts *TransactionState) (*TransactionTrace, error) {
	if ctx.trace != nil {
		return ctx.trace, nil
	}
	trace := &TransactionTrace{}
	balances := make(map[accounts.Address]uint256.Int)
	nonces := make(map[accounts.Address]struct{})
	slots := make(map[frameStorageSlot]uint256.Int)
	codes := make(map[accounts.Address]accounts.CodeHash)
	for _, entry := range ts.journal.entries[ctx.journalStart:] {
		switch entry.kind {
		case kindBalance, kindSelfdestruct:
			if _, ok := balances[entry.account]; !ok {
				balances[entry.account] = entry.value
			}
		case kindNonce:
			nonces[entry.account] = struct{}{}
		case kindStorage:
			slot := frameStorageSlot{entry.account, entry.key}
			if _, ok := slots[slot]; !ok {
				slots[slot] = entry.value
			}
		case kindCode:
			if _, ok := codes[entry.account]; !ok {
				hash := accounts.EmptyCodeHash
				if entry.extra != nil && !entry.extra.prevCode.Hash.IsEmpty() {
					hash = entry.extra.prevCode.Hash
				}
				codes[entry.account] = hash
			}
		}
	}
	for address, before := range balances {
		after, err := ts.GetBalance(address)
		if err != nil {
			return nil, err
		}
		if before != after {
			trace.Balances = append(trace.Balances, BalanceChange{address, before, after})
		}
	}
	for address := range nonces {
		// Parallel nonce writes can journal an older base-account value. Resolve
		// the transaction prestate through the versioned reader and retain its dependency.
		before, _, _, err := readNonce(ts, address, true)
		if err != nil {
			return nil, err
		}
		after, err := ts.GetNonce(address)
		if err != nil {
			return nil, err
		}
		if before != after {
			trace.Nonces = append(trace.Nonces, NonceChange{address, before, after})
		}
	}
	for slot, before := range slots {
		after, err := ts.GetState(slot.address, slot.key)
		if err != nil {
			return nil, err
		}
		if before != after {
			trace.Slots = append(trace.Slots, StorageChange{slot.address, slot.key, before, after})
		}
	}
	for address, before := range codes {
		after, err := ts.GetCodeHash(address)
		if err != nil {
			return nil, err
		}
		if after.IsEmpty() {
			after = accounts.EmptyCodeHash
		}
		if before != after {
			trace.Codes = append(trace.Codes, CodeChange{address, before, after})
		}
	}
	slices.SortFunc(trace.Balances, func(a, b BalanceChange) int { return a.Address.Cmp(b.Address) })
	slices.SortFunc(trace.Slots, func(a, b StorageChange) int {
		if order := a.Address.Cmp(b.Address); order != 0 {
			return order
		}
		return a.Key.Cmp(b.Key)
	})
	slices.SortFunc(trace.Codes, func(a, b CodeChange) int { return a.Address.Cmp(b.Address) })
	slices.SortFunc(trace.Nonces, func(a, b NonceChange) int { return a.Address.Cmp(b.Address) })
	trace.Events = ts.logs.entries[ctx.logStart:]
	ctx.trace = trace
	return trace, nil
}
