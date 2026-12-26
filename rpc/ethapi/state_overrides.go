// Copyright 2024 The Erigon Authors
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
	"bytes"
	"fmt"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
)

type StateOverrides map[accounts.Address]Account

func (so *StateOverrides) override(ts *state.TransactionState, addrs []accounts.Address) error {
	for _, addr := range addrs {
		account := (*so)[addr]
		// Override account nonce.
		if account.Nonce != nil {
			if err := ts.SetNonce(addr, uint64(*account.Nonce), tracing.NonceChangeUnspecified); err != nil {
				return err
			}
		}
		// Override account (contract) code.
		if account.Code != nil {
			if err := ts.SetCode(addr, *account.Code, tracing.CodeChangeUnspecified); err != nil {
				return err
			}
		}
		// Override account balance.
		if account.Balance != nil {
			if err := ts.SetBalance(addr, uint256.Int(**account.Balance), tracing.BalanceChangeUnspecified); err != nil {
				return err
			}
		}
		if account.State != nil && account.StateDiff != nil {
			return &rpc.InvalidParamsError{Message: fmt.Sprintf("account %s has both 'state' and 'stateDiff'", addr)}
		}
		// Replace entire state if caller requires.
		if account.State != nil {
			intState := map[accounts.StorageKey]uint256.Int{}
			for key, value := range *account.State {
				intValue := *new(uint256.Int).SetBytes32(value[:])
				intState[accounts.InternKey(key)] = intValue
			}
			if err := ts.SetStorage(addr, intState); err != nil {
				return err
			}
		}
		// Apply state diff into specified accounts.
		if account.StateDiff != nil {
			// SetState does not create an absent account.
			if len(*account.StateDiff) > 0 {
				exists, err := ts.Exist(addr)
				if err != nil {
					return err
				}
				if !exists {
					if err := ts.CreateAccount(addr, false); err != nil {
						return err
					}
				}
			}
			for key, value := range *account.StateDiff {
				intValue := *new(uint256.Int).SetBytes32(value[:])
				if err := ts.SetState(addr, accounts.InternKey(key), intValue); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// sortedAddrs gives a deterministic iteration order (map iteration is random in Go).
func (so *StateOverrides) sortedAddrs() []accounts.Address {
	addrs := make([]accounts.Address, 0, len(*so))
	for addr := range *so {
		addrs = append(addrs, addr)
	}
	slices.SortFunc(addrs, func(a, b accounts.Address) int {
		av, bv := a.Value(), b.Value()
		return bytes.Compare(av[:], bv[:])
	})
	return addrs
}

func (so *StateOverrides) Override(ts *state.TransactionState, precompiles vm.PrecompiledContracts, rules *chain.Rules) error {
	return so.OverrideTo(ts, precompiles, rules, nil)
}

// OverrideTo is Override that also hands the overridden accounts to stateWriter.
func (so *StateOverrides) OverrideTo(ts *state.TransactionState, precompiles vm.PrecompiledContracts, rules *chain.Rules, stateWriter state.StateWriter) error {
	if precompiles == nil {
		precompiles = make(vm.PrecompiledContracts)
	}
	addrs := so.sortedAddrs()
	err := so.override(ts, addrs)
	if err != nil {
		return err
	}
	if err := so.overridePrecompiles(precompiles, addrs); err != nil {
		return err
	}
	// Where EIP-161 is active, an account the overrides write and leave empty does not exist
	// after them (EIP-7523), unless the override sets a non-zero slot.
	for _, addr := range addrs {
		if !(*so)[addr].removedIfEmpty(rules, addr) {
			continue
		}
		empty, err := ts.Empty(addr)
		if err != nil {
			return err
		}
		if empty {
			if _, err := ts.Selfdestruct(addr, false); err != nil {
				return err
			}
		}
	}

	// EIP-161 removal ignores storage, so it would also remove the empty accounts kept above.
	overrideRules := *rules
	overrideRules.DisabledEIPs = append(slices.Clone(rules.DisabledEIPs), 161)
	return EndCallTx(ts, &overrideRules, stateWriter)
}

// removedIfEmpty reports whether the account at addr does not exist after the overrides when
// they leave it with nonce 0, balance 0 and no code.
func (account Account) removedIfEmpty(rules *chain.Rules, addr accounts.Address) bool {
	return state.EIP161EmptyRemoval(rules.IsEIP161Enabled(), rules.IsAura, addr) && account.writesAccount() && !account.hasStorage()
}

// writesAccount reports whether the override sets a field or a storage slot of the account.
// An override that only moves a precompile leaves the account unchanged.
func (account Account) writesAccount() bool {
	return account.Nonce != nil || account.Code != nil || account.Balance != nil || account.State != nil ||
		(account.StateDiff != nil && len(*account.StateDiff) > 0)
}

// hasStorage reports whether the override sets a non-zero storage slot.
func (account Account) hasStorage() bool {
	for _, slots := range []*map[common.Hash]common.Hash{account.State, account.StateDiff} {
		if slots == nil {
			continue
		}
		for _, value := range *slots {
			if value != (common.Hash{}) {
				return true
			}
		}
	}
	return false
}

// ActivePrecompiles returns the precompile set of rules with the code overrides and precompile
// moves applied, for a call that runs under other rules than the ones Override saw. It returns
// nil, the chain's own set, when there are no overrides.
func (so *StateOverrides) ActivePrecompiles(rules *chain.Rules) (vm.PrecompiledContracts, error) {
	if so == nil {
		return nil, nil
	}
	precompiles := vm.ActivePrecompiledContracts(rules)
	if err := so.overridePrecompiles(precompiles, so.sortedAddrs()); err != nil {
		return nil, err
	}
	return precompiles, nil
}

func (so *StateOverrides) overridePrecompiles(precompiles vm.PrecompiledContracts, addrs []accounts.Address) error {
	// Tracks destinations of precompiles that were moved.
	dirtyAddresses := make(map[accounts.Address]struct{})
	for _, addr := range addrs {
		account := (*so)[addr]
		// If a precompile was moved to this address already, it can't be overridden.
		if _, ok := dirtyAddresses[addr]; ok {
			return fmt.Errorf("account %s has already been overridden by a precompile", addr)
		}
		p, isPrecompile := precompiles[addr]
		// The MovePrecompileTo feature makes it possible to move a precompile code to another address. If the target address
		// is another precompile, the code for the latter is lost for this session. Note the destination account is not cleared upon move.
		if account.MovePrecompileTo != nil {
			if !isPrecompile {
				return fmt.Errorf("account %s is not a precompile", addr)
			}
			// Refuse to move a precompile to an address that has been or will be overridden.
			precompileMoveTo := accounts.InternAddress(*account.MovePrecompileTo)
			if _, ok := (*so)[precompileMoveTo]; ok {
				return fmt.Errorf("account %s is already overridden", account.MovePrecompileTo)
			}
			precompiles[precompileMoveTo] = p
			dirtyAddresses[precompileMoveTo] = struct{}{}
		}
		if isPrecompile {
			delete(precompiles, addr)
		}
	}
	return nil
}

// FinalizeCallTx ends one transaction of a request that runs several on the same state.
// The writes go to the version map, where the next transaction index reads them.
func FinalizeCallTx(ts *state.TransactionState, rules *chain.Rules) error {
	return FinalizeCallTxTo(ts, rules, nil)
}

// FinalizeCallTxTo is FinalizeCallTx that also hands the tx's state changes to stateWriter;
// a nil stateWriter takes none.
func FinalizeCallTxTo(ts *state.TransactionState, rules *chain.Rules, stateWriter state.StateWriter) error {
	writes, err := ts.FinalizedWrites(rules)
	if err != nil {
		return err
	}
	ts.FlushWritesToVersionMap(writes)
	if stateWriter != nil {
		if err := ts.WriteFlushedTo(writes, stateWriter); err != nil {
			return err
		}
	}
	ts.EndTransaction()
	ts.ResetCallIO()
	return nil
}

// EndCallTx is FinalizeCallTxTo that also moves the state to the next tx index,
// where the finished tx's writes read back.
func EndCallTx(ts *state.TransactionState, rules *chain.Rules, stateWriter state.StateWriter) error {
	if err := FinalizeCallTxTo(ts, rules, stateWriter); err != nil {
		return err
	}
	ts.WithTxContext(ts.BlockNumber(), ts.TxnIndex()+1)
	return nil
}
