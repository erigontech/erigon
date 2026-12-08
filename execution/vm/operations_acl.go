// Copyright 2020 The go-ethereum Authors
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

package vm

import (
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// gasSetCodeFrom checks each account access charge before reading that account (EIP-8298).
// It saves a valid source for opSetCodeFrom, which records its code as pending.
func gasSetCodeFrom(evm *EVM, scope *CallContext, available mdgas.MdGas, _ uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	config := evm.chainConfig
	switch scope.Address() {
	case params.BeaconRootsAddress, params.HistoryStorageAddress,
		config.GetWithdrawalRequestContract(), config.GetConsolidationRequestContract(),
		config.GetBuilderDepositContract(), config.GetBuilderExitContract():
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	ts := evm.TransactionState()
	// Check the executing code before charging for or warming the source.
	current, err := ts.GetCodeHash(scope.Address())
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	own, err := runsOwnCode(ts, scope, current)
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	if !own {
		return mdgas.MdGasCost{}, ErrCodeChangeInDelegatedContext
	}
	source := scope.peekAddress(evm)
	tracer := evm.Config().Tracer
	cost := mdgas.MdGasCost{Execution: codeAccessGas(ts, source, tracer)}
	if available.Execution < cost.Execution {
		return cost, ErrOutOfGas
	}
	recordCodeAccess(ts, source, tracer)
	scope.adoption = accounts.Code{}
	code, err := ts.ResolveCode(source, false)
	if err != nil {
		return cost, err
	}
	if code.IsEmpty() || code.Bytes[0] == 0xef || ts.ContractCreatedInTx(source) {
		return cost, nil
	}
	cost.Execution += params.WarmStorageReadCostEIP2929
	if available.Execution < cost.Execution {
		return cost, ErrOutOfGas
	}
	scope.adoption = code
	// A second adoption pays for a write only if it changes the pending hash.
	replaced := current
	if pending, ok := ts.PendingCode(scope.Address()); ok {
		replaced = pending.Hash
	}
	if replaced != code.Hash {
		cost.Execution += params.AccountWriteCostEIP8038
	}
	return cost, nil
}

// EIP-8298 permits SETCODEFROM in the account's creation frame, its deployed code,
// or the code named by its EIP-7702 delegation. Deployed code is identified by hash,
// so a call through a different address that holds the same code also qualifies.
func runsOwnCode(ts *state.TransactionState, scope *CallContext, current accounts.CodeHash) (bool, error) {
	if current.IsEmpty() {
		return scope.Contract.creation, nil
	}
	expected := current
	code, err := ts.GetCode(scope.Address())
	if err != nil {
		return false, err
	}
	if delegate, ok := types.ParseDelegation(code); ok {
		if expected, err = ts.GetCodeHash(delegate); err != nil {
			return false, err
		}
	}
	return scope.Contract.CodeHash == expected, nil
}

func makeGasSStoreFunc(clearingRefund uint64) gasFunc {
	return func(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		rules := evm.chainRules
		if evm.readOnly {
			return mdgas.MdGasCost{}, ErrWriteProtection
		}
		// If we fail the minimum gas availability invariant, fail (0)
		if scopeGas.Execution <= params.SstoreSentryGasEIP2200 {
			return mdgas.MdGasCost{}, errors.New("not enough gas for reentrancy sentry")
		}
		var coldAccess, writeCreate, writeExisting, clearRefund, stateCreate uint64
		if rules.IsAmsterdam {
			coldAccess = params.ColdStorageAccessCostEIP8038
			writeCreate = params.StorageWriteCostEIP8038
			writeExisting = params.StorageWriteCostEIP8038
			clearRefund = params.SstoreClearsScheduleRefundEIP8038
			stateCreate = params.StateGasPerStorageSet
		} else {
			coldAccess = params.SstoreColdAccessEIP2929
			writeCreate = params.SstoreWriteCreateEIP2929
			writeExisting = params.SstoreWriteExistingEIP2929
			clearRefund = clearingRefund
			stateCreate = 0
		}

		ts := evm.TransactionState()
		cached := -1
		if callContext.slots.on {
			cached = callContext.lookupSlot(evm)
		}
		var slot accounts.StorageKey
		access := params.WarmStorageReadCostEIP2929
		slotPresent := cached >= 0
		if slotPresent {
			slot = callContext.slots.key[cached]
		} else {
			slot = callContext.peekStorageKey(evm)
			slotPresent = ts.SlotKnownWarm(callContext.Address(), slot)
			if !slotPresent {
				_, slotPresent = ts.SlotInAccessList(callContext.Address(), slot)
			}
		}
		if !slotPresent {
			access = coldAccess
		}
		if scopeGas.Execution < access {
			return mdgas.MdGasCost{}, ErrOutOfGas
		}
		if !slotPresent {
			ts.AddSlotToAccessList(callContext.Address(), slot)
		}
		var value uint256.Int
		value.Set(callContext.Stack.back(1))
		var current uint256.Int
		if cached >= 0 {
			current = callContext.slots.val[cached]
		} else {
			word := *callContext.Stack.peek()
			current, _ = ts.GetState(callContext.Address(), slot)
			if callContext.slots.on {
				stamp, _ := ts.ReadStamp()
				callContext.slots.put(stamp, word, slot, current)
			}
		}

		if current.Eq(&value) { // noop (1)
			return mdgas.MdGasCost{Execution: access}, nil
		}
		original, _ := evm.TransactionState().GetCommittedState(callContext.Address(), slot)
		if original.Eq(&current) {
			if original.IsZero() { // create slot (2.1.1)
				if evm.FrameContext != nil {
					// EIP-8141 attributes later refills to the frame that paid for the slot.
					// The journal restores ownership if the subsequent gas charge fails.
					// https://eips.ethereum.org/EIPS/eip-8141#state-gas-attribution-and-refills
					evm.FrameContext.RecordStorageCharge(callContext.Address(), slot)
				}
				return mdgas.MdGasCost{Execution: access + writeCreate, State: int64(stateCreate)}, nil
			}
			if value.IsZero() { // delete slot (2.1.2b)
				evm.TransactionState().AddRefund(clearRefund)
			}
			return mdgas.MdGasCost{Execution: access + writeExisting}, nil // write existing slot (2.1.2)
		}
		if !original.IsZero() {
			if current.IsZero() { // recreate slot (2.2.1.1)
				if err := evm.TransactionState().SubRefund(clearRefund); err != nil {
					return mdgas.MdGasCost{}, err
				}
			} else if value.IsZero() { // delete slot (2.2.1.2)
				evm.TransactionState().AddRefund(clearRefund)
			}
		}
		if original.Eq(&value) {
			if original.IsZero() { // reset to original inexistent slot (2.2.2.1)
				evm.TransactionState().AddRefund(writeCreate)
				if evm.FrameContext != nil {
					evm.FrameContext.RefillStorageGas(callContext.Address(), slot, stateCreate)
				}
				return mdgas.MdGasCost{Execution: access, State: -int64(stateCreate)}, nil
			} else { // reset to original existing slot (2.2.2.2)
				evm.TransactionState().AddRefund(writeExisting)
			}
		}
		return mdgas.MdGasCost{Execution: access}, nil // dirty update (2.2)
	}
}

// gasSLoadEIP2929 calculates dynamic gas for SLOAD according to EIP-2929
// For SLOAD, if the (address, storage_key) pair (where address is the address of the contract
// whose storage is being read) is not yet in accessed_storage_keys,
// charge 2100 gas and add the pair to accessed_storage_keys.
// If the pair is already in accessed_storage_keys, charge 100 gas.
func gasSLoadEIP2929(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	// If the caller cannot afford the cost, this change will be rolled back
	// If he does afford it, we can skip checking the same thing later on, during execution
	if callContext.slots.on && callContext.lookupSlot(evm) >= 0 {
		return mdgas.MdGasCost{Execution: params.WarmStorageReadCostEIP2929}, nil
	}
	addr, slot := callContext.Address(), callContext.peekStorageKey(evm)
	if evm.TransactionState().SlotKnownWarm(addr, slot) {
		return mdgas.MdGasCost{Execution: params.WarmStorageReadCostEIP2929}, nil
	}
	if _, slotMod := evm.TransactionState().AddSlotToAccessList(addr, slot); slotMod {
		return mdgas.MdGasCost{Execution: coldStorageAccessCost(evm.chainRules)}, nil
	}
	return mdgas.MdGasCost{Execution: params.WarmStorageReadCostEIP2929}, nil
}

// gasExtCodeCopyEIP2929 implements extcodecopy according to EIP-2929
// EIP spec:
// > If the target is not in accessed_addresses,
// > charge COLD_ACCOUNT_ACCESS_COST gas, and add the address to accessed_addresses.
// > Otherwise, charge WARM_STORAGE_READ_COST gas.
func gasExtCodeCopyEIP2929(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	// memory expansion first (dynamic part of pre-2929 implementation)
	gas, err := gasExtCodeCopy(evm, callContext, scopeGas, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	addr := callContext.peekAddress(evm)
	// Check slot presence in the access list
	if evm.TransactionState().AddAddressToAccessList(addr) {
		var overflow bool
		// We charge (cold-warm), since 'warm' is already charged as constantGas
		if gas.Execution, overflow = math.SafeAdd(gas.Execution, coldAccountAccessCost(evm.chainRules)-params.WarmStorageReadCostEIP2929); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		return gas, nil
	}
	return gas, nil
}

// gasEip2929AccountCheck checks whether the first stack item (as address) is present in the access list.
// If it is, this method returns '0', otherwise 'cold-warm' gas, presuming that the opcode using it
// is also using 'warm' as constant factor.
// This method is used by:
// - extcodehash,
// - extcodesize,
// - (ext) balance
func gasEip2929AccountCheck(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	addr := callContext.peekAddress(evm)
	// If the caller cannot afford the cost, this change will be rolled back
	if evm.TransactionState().AddAddressToAccessList(addr) {
		// The warm storage read cost is already charged as constantGas
		return mdgas.MdGasCost{Execution: coldAccountAccessCost(evm.chainRules) - params.WarmStorageReadCostEIP2929}, nil
	}
	return mdgas.MdGasCost{}, nil
}

func makeCallVariantGasCallEIP2929(oldCalculator gasFunc) gasFunc {
	return func(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		addr := evm.intraBlockState.InternAddress(callContext.Stack.back(1))
		// The WarmStorageReadCostEIP2929 (100) is already deducted in the form of a constant cost, so
		// the cost to charge for cold access, if any, is Cold - Warm
		coldCost := params.ColdAccountAccessCostEIP2929 - params.WarmStorageReadCostEIP2929
		warmAccess := evm.TransactionState().AddressInAccessList(addr)
		if !warmAccess {
			// Charge the remaining difference here already, to correctly calculate available
			// gas for call
			if scopeGas.Execution < coldCost {
				return mdgas.MdGasCost{}, ErrOutOfGas
			}
			evm.TransactionState().AddAddressToAccessList(addr)
			scopeGas.Execution -= coldCost
		}

		// Now call the old calculator, which takes into account
		// - create new account
		// - transfer value
		// - memory expansion
		// - 63/64ths rule
		gas, err := oldCalculator(evm, callContext, scopeGas, memorySize)
		if warmAccess || err != nil {
			return gas, err
		}
		// In case of a cold access, we temporarily add the cold charge back, and also
		// add it to the returned gas. By adding it to the return, it will be charged
		// outside of this function, as part of the dynamic gas, and that will make it
		// also become correctly reported to tracers.
		gas.Execution += coldCost
		return gas, nil
	}
}

var (
	gasCallEIP2929         = makeCallVariantGasCallEIP2929(gasCall)
	gasDelegateCallEIP2929 = makeCallVariantGasCallEIP2929(gasDelegateCall)
	gasStaticCallEIP2929   = makeCallVariantGasCallEIP2929(gasStaticCall)
	gasCallCodeEIP2929     = makeCallVariantGasCallEIP2929(gasCallCode)
	gasSelfdestructEIP2929 = makeSelfdestructGasFn(true)
	// gasSelfdestructEIP3529 implements the changes in EIP-2539 (no refunds)
	gasSelfdestructEIP3529 = makeSelfdestructGasFn(false)

	// gasSStoreEIP2929 implements gas cost for SSTORE according to EIP-2929
	//
	// When calling SSTORE, check if the (address, storage_key) pair is in accessed_storage_keys.
	// If it is not, charge an additional COLD_SLOAD_COST gas, and add the pair to accessed_storage_keys.
	// Additionally, modify the parameters defined in EIP 2200 as follows:
	//
	// Parameter 	Old value 	New value
	// SLOAD_GAS 	800 	= WARM_STORAGE_READ_COST
	// SSTORE_RESET_GAS 	5000 	5000 - COLD_SLOAD_COST
	//
	//The other parameters defined in EIP 2200 are unchanged.
	// see gasSStoreEIP2200(...) in core/vm/gas_table.go for more info about how EIP 2200 is specified
	gasSStoreEIP2929 = makeGasSStoreFunc(params.SstoreClearsScheduleRefundEIP2200)

	// gasSStoreEIP2539 implements gas cost for SSTORE according to EPI-2539
	// Replace `SSTORE_CLEARS_SCHEDULE` with `SSTORE_RESET_GAS + ACCESS_LIST_STORAGE_KEY_COST` (4,800)
	gasSStoreEIP3529 = makeGasSStoreFunc(params.SstoreClearsScheduleRefundEIP3529)
)

// makeSelfdestructGasFn can create the selfdestruct dynamic gas function for EIP-2929 and EIP-2539
func makeSelfdestructGasFn(refundsEnabled bool) gasFunc {
	gasFunc := func(evm *EVM, callContext *CallContext, scopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		var (
			gas     mdgas.MdGasCost
			address = callContext.peekAddress(evm)
		)
		if evm.readOnly {
			return mdgas.MdGasCost{}, ErrWriteProtection
		}
		// If the caller cannot afford the cost, this change will be rolled back
		if !evm.TransactionState().AddressInAccessList(address) {
			gas.Execution = coldAccountAccessCost(evm.chainRules)
			if scopeGas.Execution < gas.Execution {
				return mdgas.MdGasCost{}, ErrOutOfGas
			}
			evm.TransactionState().AddAddressToAccessList(address)
		}

		// if empty and transfers value
		empty, err := evm.TransactionState().Empty(address)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}
		balance, err := evm.TransactionState().GetBalance(callContext.Address())
		if err != nil {
			return mdgas.MdGasCost{}, err
		}
		// Per EIP-7928, SELFDESTRUCT is a state access on the beneficiary
		// independently of any value transfer, so record it unconditionally.
		evm.TransactionState().MarkAddressAccess(address, false)
		if empty && !balance.IsZero() {
			if evm.chainRules.IsAmsterdam {
				gas.Execution += params.AccountWriteCostEIP8038
				gas.State = params.StateGasNewAccount
			} else {
				gas.Execution += params.CreateBySelfdestructGas
			}
		}

		// Probe the flag only when the refund can apply: the probe records a
		// SelfDestructPath read, which under parallel execution races another
		// tx's SELFDESTRUCT of the same contract for no observable effect.
		if refundsEnabled {
			hasSelfdestructed, err := evm.TransactionState().HasSelfdestructed(callContext.Address())
			if err != nil {
				return mdgas.MdGasCost{}, err
			}
			if !hasSelfdestructed {
				evm.TransactionState().AddRefund(params.SelfdestructRefundGas)
			}
		}
		return gas, nil
	}
	return gasFunc
}

var (
	gasCallEIP7702         = makeCallVariantGasCallEIP7702(statelessGasCall, statefulGasCall, true)
	gasDelegateCallEIP7702 = makeCallVariantGasCallEIP7702(statelessGasDelegateCall, statefulGasDelegateCall, false)
	gasStaticCallEIP7702   = makeCallVariantGasCallEIP7702(statelessGasStaticCall, statefulGasStaticCall, false)
	gasCallCodeEIP7702     = makeCallVariantGasCallEIP7702(statelessGasCallCode, statefulGasCallCode, false)
)

func makeCallVariantGasCallEIP7702(statelessCalculator statelessGasFunc, statefulCalculator statefulGasFunc, rejectStaticValueTransfer bool) gasFunc {
	return func(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		// In static mode, CALL with value must fail before EIP-7702 can warm
		// the target or delegated address.
		if rejectStaticValueTransfer && evm.readOnly && !callContext.Stack.back(2).IsZero() {
			return mdgas.MdGasCost{}, ErrWriteProtection
		}
		addr := evm.intraBlockState.InternAddress(callContext.Stack.back(1))
		repeat := callContext.callee.addr == addr && evm.intraBlockState.ReusesCallee(addr) && evm.intraBlockState.AddressInAccessList(addr)
		if !repeat {
			callContext.callee.addr, callContext.callee.code = accounts.Address{}, accounts.Code{}
		}
		coldAccountAccess := coldAccountAccessCost(evm.ChainRules())
		// Check slot presence in the access list
		var accessGas uint64
		if !repeat && !evm.intraBlockState.AddressInAccessList(addr) {
			// The WarmStorageReadCostEIP2929 (100) is already deducted in the form of a constant cost, so
			// the cost to charge for cold access, if any, is Cold - Warm
			accessGas = coldAccountAccess - params.WarmStorageReadCostEIP2929
			// Charge the remaining difference here already, to correctly calculate available
			// gas for call
			if availableGas.Execution < accessGas {
				return mdgas.MdGasCost{}, ErrOutOfGas
			}

			evm.intraBlockState.AddAddressToAccessList(addr)
		}

		// Call the old calculator, which takes into account
		// - create new account
		// - transfer value
		// - memory expansion
		statelessBaseGas, transfersValue, err := statelessCalculator(evm, callContext, availableGas, memorySize, false)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}
		if statelessGas, overflow := math.SafeAdd(statelessBaseGas.Execution, accessGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		} else if availableGas.Execution < statelessGas {
			return mdgas.MdGasCost{}, ErrOutOfGas
		}

		statefulBaseGas, err := statefulCalculator(evm, callContext, statelessBaseGas, mdgas.MdGas{Execution: availableGas.Execution - accessGas}, transfersValue)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}

		// Account for base costs and state-gas spill before the 63/64 rule.
		executionBase := accessGas + statefulBaseGas.Execution
		if availableGas.Execution < executionBase {
			return mdgas.MdGasCost{}, ErrOutOfGas
		}
		availableGas.Execution -= executionBase

		if statefulBaseGas.State > 0 {
			if evm.FrameContext != nil {
				if uint64(statefulBaseGas.State) > evm.FrameContext.StateGasLeft() {
					return mdgas.MdGasCost{}, ErrOutOfGas
				}
			} else {
				var used mdgas.MdGasUsage
				if !mdgas.Consume(&availableGas, &used, uint64(statefulBaseGas.State), mdgas.StateGas) {
					return mdgas.MdGasCost{}, ErrOutOfGas
				}
			}
		}

		// Check if code is a delegation and if so, charge for resolution.
		var dd accounts.Address
		var ok bool
		if !repeat {
			if dd, ok, err = evm.intraBlockState.GetDelegatedDesignation(addr); err != nil {
				return mdgas.MdGasCost{}, err
			}
		}

		var delegationGas uint64
		if ok {
			if !evm.intraBlockState.AddressInAccessList(dd) {
				delegationGas = coldAccountAccess
			} else {
				delegationGas = params.WarmStorageReadCostEIP2929
			}
			_, err := evm.intraBlockState.GetCode(addr)
			if err != nil {
				return mdgas.MdGasCost{}, err
			}
			if availableGas.Execution < delegationGas {
				return mdgas.MdGasCost{}, ErrOutOfGas
			}
			availableGas.Execution -= delegationGas
			evm.intraBlockState.AddAddressToAccessList(dd)
		}
		if !ok && !callContext.callee.off && (repeat || evm.intraBlockState.ReusesCallee(addr)) {
			callContext.callee.addr = addr
		}

		// 63/64ths rule with the reduced gas (after base + state + delegation).
		callGas, err := calcCallGas(evm, callContext, availableGas.Execution, 0)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}

		if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
			fmt.Printf("%d (%d.%d) Variant Gas: base %d, access: %d, delegation: %d, call: %d\n",
				evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(),
				statefulBaseGas, accessGas, delegationGas, callGas)
		}
		gas := statefulBaseGas
		var overflow bool
		if gas.Execution, overflow = math.SafeAdd(gas.Execution, accessGas+delegationGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		if gas.Execution, overflow = math.SafeAdd(gas.Execution, callGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		return gas, nil
	}
}
