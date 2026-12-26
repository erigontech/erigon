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

package ethapi

import (
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// OverrideReader presents a base state with a request's StateOverrides applied, as a
// read layer: an overridden account is answered from the override spec, every other
// account from the base. Overrides are a property of the base view, not a transaction —
// so execution reads through this reader with no knowledge that overrides exist, and
// nothing is written to a version map or a synthetic state.
type OverrideReader struct {
	state.StateReader
	accounts map[accounts.Address]*accountOverride
}

// accountOverride holds one account's resolved overrides. A nil field is not overridden;
// fullState (the complete storage the account should have) and diff (slots layered over
// the base storage) are mutually exclusive. removed marks an account the overrides leave
// empty where EIP-161 is active: it does not exist and has no storage.
type accountOverride struct {
	nonce     *uint64
	balance   *uint256.Int
	code      *accounts.Code
	fullState map[accounts.StorageKey]uint256.Int
	diff      map[accounts.StorageKey]uint256.Int
	removed   bool
}

var _ state.StateReader = (*OverrideReader)(nil)

// NewOverrideReader resolves overrides against base once, returning a reader that applies
// them to each read. A precompile-only entry (movePrecompileToAddress with no state
// fields) leaves the account's reads untouched; precompile moves are applied to the EVM's
// precompile set, not here.
func NewOverrideReader(base state.StateReader, overrides *StateOverrides, rules *chain.Rules) (*OverrideReader, error) {
	r := &OverrideReader{StateReader: base, accounts: make(map[accounts.Address]*accountOverride, len(*overrides))}
	for addr, account := range *overrides {
		if account.State != nil && account.StateDiff != nil {
			return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("account %s has both 'state' and 'stateDiff'", addr)}
		}
		o := &accountOverride{}
		if account.Nonce != nil {
			n := uint64(*account.Nonce)
			o.nonce = &n
		}
		if account.Balance != nil {
			b := uint256.Int(**account.Balance)
			o.balance = &b
		}
		if account.Code != nil {
			c := accounts.NewCode(*account.Code)
			o.code = &c
		}
		if account.State != nil {
			o.fullState = internStorageOverride(*account.State)
		}
		if account.StateDiff != nil && len(*account.StateDiff) > 0 {
			o.diff = internStorageOverride(*account.StateDiff)
		}
		if !account.writesAccount() {
			continue
		}
		r.accounts[addr] = o
		if account.removedIfEmpty(rules, addr) {
			overridden, err := r.ReadAccountData(addr)
			if err != nil {
				return nil, err
			}
			o.removed = overridden.Empty()
		}
	}
	return r, nil
}

func internStorageOverride(src map[common.Hash]common.Hash) map[accounts.StorageKey]uint256.Int {
	out := make(map[accounts.StorageKey]uint256.Int, len(src))
	for key, value := range src {
		var v uint256.Int
		v.SetBytes32(value[:])
		out[accounts.InternKey(key)] = v
	}
	return out
}

func (r *OverrideReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	base, err := r.StateReader.ReadAccountData(address)
	if err != nil {
		return nil, err
	}
	o, ok := r.accounts[address]
	if !ok {
		return base, nil
	}
	if o.removed {
		return nil, nil
	}
	var account accounts.Account
	if base != nil {
		account = *base
	} else {
		account = accounts.NewAccount()
	}
	if o.nonce != nil {
		account.Nonce = *o.nonce
	}
	if o.balance != nil {
		account.Balance = *o.balance
	}
	if o.code != nil {
		account.CodeHash = o.code.Hash
	}
	return &account, nil
}

func (r *OverrideReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return r.ReadAccountData(accounts.InternAddress(address))
}

func (r *OverrideReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(address)
}

func (r *OverrideReader) HasAccount(address common.Address) (bool, error) {
	if o, ok := r.accounts[accounts.InternAddress(address)]; ok {
		return !o.removed, nil
	}
	return r.StateReader.HasAccount(address)
}

func (r *OverrideReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	o, ok := r.accounts[address]
	if !ok {
		return r.StateReader.ReadAccountStorage(address, key)
	}
	if o.removed {
		return uint256.Int{}, false, nil
	}
	if o.fullState != nil {
		// A full-state override declares the account's complete storage: a slot it does
		// not list reads as empty, not as the base value.
		v := o.fullState[key]
		return v, !v.IsZero(), nil
	}
	if o.diff != nil {
		if v, listed := o.diff[key]; listed {
			return v, !v.IsZero(), nil
		}
	}
	return r.StateReader.ReadAccountStorage(address, key)
}

func (r *OverrideReader) ReadAccountCode(address accounts.Address) ([]byte, error) {
	if o, ok := r.accounts[address]; ok && o.code != nil {
		return o.code.Bytes, nil
	}
	return r.StateReader.ReadAccountCode(address)
}

func (r *OverrideReader) ReadAccountCodeSize(address accounts.Address) (int, error) {
	if o, ok := r.accounts[address]; ok && o.code != nil {
		return o.code.Len(), nil
	}
	return r.StateReader.ReadAccountCodeSize(address)
}
