// Copyright 2017 The go-ethereum Authors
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
	"bytes"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func gasSetSelfDelegate(evm *EVM, scope *CallContext, _ mdgas.MdGas, _ uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	ts := evm.TransactionState()
	code, err := ts.GetCode(scope.Address())
	if err != nil {
		return mdgas.MdGasCost{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	current, delegated := types.ParseDelegationForExecution(code, true)
	// Let the opcode report a missing delegation. Returning that error here
	// would cause the interpreter to wrap it with ErrOutOfGas.
	scope.hasDelegation = delegated
	delegate := scope.peekAddress(evm)
	if !delegated || delegate == accounts.ZeroAddress {
		return mdgas.MdGasCost{}, nil
	}
	// A pending indicator is always ECDSA-disabled. With no pending change,
	// retiring an enabled key costs a write even when the delegate stays the same.
	previous := ts.PendingDelegation(scope.Address())
	if previous.IsNil() && bytes.HasPrefix(code, params.ECDSADisabledDelegationPrefix) {
		previous = current
	}
	if delegate == previous {
		return mdgas.MdGasCost{}, nil
	}
	return mdgas.MdGasCost{Execution: params.AccountWriteCostEIP8038}, nil
}

func callValueTransferGas(rules *chain.Rules) uint64 {
	if rules.IsAmsterdam {
		return params.CallValueTransferGasEIP8038
	}
	return params.CallValueTransferGas
}

func coldAccountAccessCost(rules *chain.Rules) uint64 {
	if rules.IsAmsterdam {
		return params.ColdAccountAccessCostEIP8038
	}
	return params.ColdAccountAccessCostEIP2929
}

func coldStorageAccessCost(rules *chain.Rules) uint64 {
	if rules.IsAmsterdam {
		return params.ColdStorageAccessCostEIP8038
	}
	return params.ColdSloadCostEIP2929
}

// maxMemoryGasSize is the largest memory size whose word count squared fits in a uint64.
const maxMemoryGasSize = 0x1FFFFFFFE0

func totalMemoryGas(words uint64) uint64 {
	return words*params.MemoryGas + words*words/params.QuadCoeffDiv
}

// memoryGasCost calculates the quadratic gas for memory expansion. It does so
// only for the memory region that is expanded, not the total memory.
func memoryGasCost(callContext *CallContext, newMemSize uint64) (uint64, error) {
	if newMemSize == 0 {
		return 0, nil
	}
	// The maximum that will fit in a uint64 is max_word_count - 1. Anything above
	// that will result in an overflow. Additionally, a newMemSize which results in
	// a newMemSizeWords larger than 0xFFFFFFFF will cause the square operation to
	// overflow. The constant 0x1FFFFFFFE0 is the highest number that can be used
	// without overflowing the gas calculation.
	if newMemSize > maxMemoryGasSize {
		return 0, ErrGasUintOverflow
	}
	newMemSizeWords := ToWordSize(newMemSize)
	newMemSize = newMemSizeWords * 32

	if newMemSize > uint64(callContext.Memory.Len()) {
		newTotalFee := totalMemoryGas(newMemSizeWords)

		fee := newTotalFee - callContext.Memory.lastGasCost
		callContext.Memory.lastGasCost = newTotalFee

		return fee, nil
	}
	return 0, nil
}

// memoryCopierGas creates the gas functions for the following opcodes, and takes
// the stack position of the operand which determines the size of the data to copy
// as argument:
// CALLDATACOPY (stack position 2)
// CODECOPY (stack position 2)
// MCOPY (stack position 2)
// EXTCODECOPY (stack position 3)
// RETURNDATACOPY (stack position 2)
func memoryCopierGas(stackpos int) gasFunc {
	return func(_ *EVM, callContext *CallContext, scaopeGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		// Gas for expanding the memory
		gas, err := memoryGasCost(callContext, memorySize)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}
		// And gas for copying data, charged per word at param.CopyGas
		words, overflow := callContext.Stack.back(stackpos).Uint64WithOverflow()
		if overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}

		if words, overflow = math.SafeMul(ToWordSize(words), params.CopyGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}

		if gas, overflow = math.SafeAdd(gas, words); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		return mdgas.MdGasCost{Execution: gas}, nil
	}
}

var (
	gasCallDataCopy   = memoryCopierGas(2)
	gasCodeCopy       = memoryCopierGas(2)
	gasMcopy          = memoryCopierGas(2)
	gasExtCodeCopy    = memoryCopierGas(3)
	gasReturnDataCopy = memoryCopierGas(2)
)

func gasSStore(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	value := callContext.Stack.back(1)
	key := callContext.peekStorageKey(evm)
	current, _ := evm.TransactionState().GetState(callContext.Address(), key)
	// The legacy gas metering only takes into consideration the current state
	// Legacy rules should be applied if we are in Petersburg (removal of EIP-1283)
	// OR Constantinople is not active
	if evm.ChainRules().IsPetersburg || !evm.ChainRules().IsConstantinople {
		// This checks for 3 scenario's and calculates gas accordingly:
		//
		// 1. From a zero-value address to a non-zero value         (NEW VALUE)
		// 2. From a non-zero value address to a zero-value address (DELETE)
		// 3. From a non-zero to a non-zero                         (CHANGE)
		switch {
		case current.IsZero() && !value.IsZero(): // 0 => non 0
			return mdgas.MdGasCost{Execution: params.SstoreSetGas}, nil
		case !current.IsZero() && value.IsZero(): // non 0 => 0
			evm.TransactionState().AddRefund(params.SstoreRefundGas)
			return mdgas.MdGasCost{Execution: params.SstoreClearGas}, nil
		default: // non 0 => non 0 (or 0 => 0)
			return mdgas.MdGasCost{Execution: params.SstoreResetGas}, nil
		}
	}
	// The new gas metering is based on net gas costs (EIP-1283):
	//
	// 1. If current value equals new value (this is a no-op), 200 gas is deducted.
	// 2. If current value does not equal new value
	//   2.1. If original value equals current value (this storage slot has not been changed by the current execution context)
	//     2.1.1. If original value is 0, 20000 gas is deducted.
	// 	   2.1.2. Otherwise, 5000 gas is deducted. If new value is 0, add 15000 gas to refund counter.
	// 	2.2. If original value does not equal current value (this storage slot is dirty), 200 gas is deducted. Apply both of the following clauses.
	// 	  2.2.1. If original value is not 0
	//       2.2.1.1. If current value is 0 (also means that new value is not 0), remove 15000 gas from refund counter. We can prove that refund counter will never go below 0.
	//       2.2.1.2. If new value is 0 (also means that current value is not 0), add 15000 gas to refund counter.
	// 	  2.2.2. If original value equals new value (this storage slot is reset)
	//       2.2.2.1. If original value is 0, add 19800 gas to refund counter.
	// 	     2.2.2.2. Otherwise, add 4800 gas to refund counter.
	if current.Eq(value) { // noop (1)
		return mdgas.MdGasCost{Execution: params.NetSstoreNoopGas}, nil
	}
	original, _ := evm.TransactionState().GetCommittedState(callContext.Address(), key)
	if original == current {
		if original.IsZero() { // create slot (2.1.1)
			return mdgas.MdGasCost{Execution: params.NetSstoreInitGas}, nil
		}
		if value.IsZero() { // delete slot (2.1.2b)
			evm.TransactionState().AddRefund(params.NetSstoreClearRefund)
		}
		return mdgas.MdGasCost{Execution: params.NetSstoreCleanGas}, nil // write existing slot (2.1.2)
	}
	if !original.IsZero() {
		if current.IsZero() { // recreate slot (2.2.1.1)
			if err := evm.TransactionState().SubRefund(params.NetSstoreClearRefund); err != nil {
				return mdgas.MdGasCost{}, err
			}
		} else if value.IsZero() { // delete slot (2.2.1.2)
			evm.TransactionState().AddRefund(params.NetSstoreClearRefund)
		}
	}
	if original.Eq(value) {
		if original.IsZero() { // reset to original inexistent slot (2.2.2.1)
			evm.TransactionState().AddRefund(params.NetSstoreResetClearRefund)
		} else { // reset to original existing slot (2.2.2.2)
			evm.TransactionState().AddRefund(params.NetSstoreResetRefund)
		}
	}

	return mdgas.MdGasCost{Execution: params.NetSstoreDirtyGas}, nil
}

//  0. If *gasleft* is less than or equal to 2300, fail the current call.
//  1. If current value equals new value (this is a no-op), SLOAD_GAS is deducted.
//  2. If current value does not equal new value:
//     2.1. If original value equals current value (this storage slot has not been changed by the current execution context):
//     2.1.1. If original value is 0, SSTORE_SET_GAS (20K) gas is deducted.
//     2.1.2. Otherwise, SSTORE_RESET_GAS gas is deducted. If new value is 0, add SSTORE_CLEARS_SCHEDULE to refund counter.
//     2.2. If original value does not equal current value (this storage slot is dirty), SLOAD_GAS gas is deducted. Apply both of the following clauses:
//     2.2.1. If original value is not 0:
//     2.2.1.1. If current value is 0 (also means that new value is not 0), subtract SSTORE_CLEARS_SCHEDULE gas from refund counter.
//     2.2.1.2. If new value is 0 (also means that current value is not 0), add SSTORE_CLEARS_SCHEDULE gas to refund counter.
//     2.2.2. If original value equals new value (this storage slot is reset):
//     2.2.2.1. If original value is 0, add SSTORE_SET_GAS - SLOAD_GAS to refund counter.
//     2.2.2.2. Otherwise, add SSTORE_RESET_GAS - SLOAD_GAS gas to refund counter.
func gasSStoreEIP2200(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	// If we fail the minimum gas availability invariant, fail (0)
	if callContext.gas <= params.SstoreSentryGasEIP2200 {
		return mdgas.MdGasCost{}, errors.New("not enough gas for reentrancy sentry")
	}
	// Gas sentry honoured, do the actual gas calculation based on the stored value
	value := callContext.Stack.back(1)
	key := callContext.peekStorageKey(evm)
	current, _ := evm.TransactionState().GetState(callContext.Address(), key)

	if current.Eq(value) { // noop (1)
		return mdgas.MdGasCost{Execution: params.SloadGasEIP2200}, nil
	}

	original, _ := evm.TransactionState().GetCommittedState(callContext.Address(), key)
	if original == current {
		if original.IsZero() { // create slot (2.1.1)
			return mdgas.MdGasCost{Execution: params.SstoreSetGasEIP2200}, nil
		}
		if value.IsZero() { // delete slot (2.1.2b)
			evm.TransactionState().AddRefund(params.SstoreClearsScheduleRefundEIP2200)
		}
		return mdgas.MdGasCost{Execution: params.SstoreResetGasEIP2200}, nil // write existing slot (2.1.2)
	}
	if !original.IsZero() {
		if current.IsZero() { // recreate slot (2.2.1.1)
			if err := evm.TransactionState().SubRefund(params.SstoreClearsScheduleRefundEIP2200); err != nil {
				return mdgas.MdGasCost{}, err
			}
		} else if value.IsZero() { // delete slot (2.2.1.2)
			evm.TransactionState().AddRefund(params.SstoreClearsScheduleRefundEIP2200)
		}
	}
	if original.Eq(value) {
		if original.IsZero() { // reset to original inexistent slot (2.2.2.1)
			evm.TransactionState().AddRefund(params.SstoreSetGasEIP2200 - params.SloadGasEIP2200)
		} else { // reset to original existing slot (2.2.2.2)
			evm.TransactionState().AddRefund(params.SstoreResetGasEIP2200 - params.SloadGasEIP2200)
		}
	}
	return mdgas.MdGasCost{Execution: params.SloadGasEIP2200}, nil // dirty update (2.2)
}

func makeGasLog(n uint64) gasFunc {
	return func(_ *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
		requestedSize, overflow := callContext.Stack.back(1).Uint64WithOverflow()
		if overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}

		gas, err := memoryGasCost(callContext, memorySize)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}

		if gas, overflow = math.SafeAdd(gas, params.LogGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		if gas, overflow = math.SafeAdd(gas, n*params.LogTopicGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}

		var memorySizeGas uint64
		if memorySizeGas, overflow = math.SafeMul(requestedSize, params.LogDataGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		if gas, overflow = math.SafeAdd(gas, memorySizeGas); overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
		return mdgas.MdGasCost{Execution: gas}, nil
	}
}

// hasClaimLengthInRange reports whether a HASCLAIM length can be a claim length:
// 2 + k + m with k and m each from 32 to 64 bytes, so 66 to 130 inclusive.
func hasClaimLengthInRange(length *uint256.Int) bool {
	l, overflow := length.Uint64WithOverflow()
	if overflow {
		return false
	}
	return l >= 2+2*types.MinClaimLen && l <= 2+2*types.MaxClaimLen
}

// gasHasClaim charges 3 gas per claim word plus memory expansion when length is a
// valid claim length; an out-of-range length costs only the constant 3 gas.
func gasHasClaim(_ *EVM, callContext *CallContext, _ mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	length := callContext.Stack.back(2)
	if !hasClaimLengthInRange(length) {
		return mdgas.MdGasCost{}, nil
	}
	gas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	words, overflow := math.SafeMul(ToWordSize(length.Uint64()), params.CopyGas)
	if overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	if gas, overflow = math.SafeAdd(gas, words); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	return mdgas.MdGasCost{Execution: gas}, nil
}

func gasKeccak256(_ *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	gas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	wordGas, overflow := callContext.Stack.back(1).Uint64WithOverflow()
	if overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	if wordGas, overflow = math.SafeMul(ToWordSize(wordGas), params.Keccak256WordGas); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	if gas, overflow = math.SafeAdd(gas, wordGas); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	return mdgas.MdGasCost{Execution: gas}, nil
}

// pureMemoryGascost is used by several operations, which aside from their
// static cost have a dynamic cost which is solely based on the memory
// expansion
func pureMemoryGascost(_ *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	g, err := memoryGasCost(callContext, memorySize)
	return mdgas.MdGasCost{Execution: g}, err
}

var (
	gasReturn  = pureMemoryGascost
	gasRevert  = pureMemoryGascost
	gasMLoad   = pureMemoryGascost
	gasMStore8 = pureMemoryGascost
	gasMStore  = pureMemoryGascost
)

func gasCreate(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}
	g, err := memoryGasCost(callContext, memorySize)
	return mdgas.MdGasCost{Execution: g}, err
}

func gasCreate2(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	return initCodeGas(evm, callContext, availableGas, memorySize, CREATE2, false)
}

func gasCreateEip3860(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	return initCodeGas(evm, callContext, availableGas, memorySize, CREATE, true)
}

func gasCreate2Eip3860(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	return initCodeGas(evm, callContext, availableGas, memorySize, CREATE2, true)
}

func initCodeGas(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64, op OpCode, eip3860 bool) (mdgas.MdGasCost, error) {
	gas, err := gasCreate(evm, callContext, availableGas, memorySize)
	if err != nil {
		return gas, err
	}
	size, overflow := callContext.Stack.back(2).Uint64WithOverflow()
	if overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	var gasPerWord uint64
	if op == CREATE2 {
		gasPerWord = params.Keccak256WordGas
	}
	// EnableEIP can install the EIP-3860 gas handler before Shanghai.
	if eip3860 {
		if err := CheckMaxInitCodeSize(size, true, evm.chainRules.IsAmsterdam); err != nil {
			return mdgas.MdGasCost{}, err
		}
		gasPerWord += params.InitCodeWordGas
	}
	// A uint64 byte length rounds up to at most 2^59 words of 32 bytes. Even
	// at 8 gas per word (CREATE2 with EIP-3860), the product fits in uint64.
	wordGas := ToWordSize(size) * gasPerWord
	gas.Execution, overflow = math.SafeAdd(gas.Execution, wordGas)
	if overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	if !eip3860 {
		return gas, nil
	}
	return gasCreateAccount(evm, callContext, availableGas, gas, op, size)
}

type createGasPreparation struct {
	initCode    []byte
	address     accounts.Address
	codeHash    accounts.CodeHash
	preparation createPreparation
	err         error
	ready       bool
	overridden  bool
}

// Create2InitCode records the original CREATE2 input and its hash. New EVM
// memory is zero-filled, so the full length and the prefix through the last
// nonzero byte identify the input without expanding memory during replay.
type Create2InitCode struct {
	size   uint64
	prefix []byte
	hash   accounts.CodeHash
}

func NewCreate2InitCode(input []byte) *Create2InitCode {
	return &Create2InitCode{
		size:   uint64(len(input)),
		prefix: bytes.Clone(common.TrimRightZeroes(input)),
		hash:   accounts.NewCode(input).Hash,
	}
}

func (original *Create2InitCode) matches(scope *CallContext) bool {
	size := scope.Stack.back(2)
	if size.CmpUint64(original.size) != 0 {
		return false
	}
	memory := scope.Memory.Data()
	offset, overflow := scope.Stack.back(1).Uint64WithOverflow()
	if overflow || offset >= uint64(len(memory)) {
		return len(original.prefix) == 0
	}
	available := memory[offset:]
	input := available[:min(original.size, uint64(len(available)))]
	return bytes.Equal(common.TrimRightZeroes(input), original.prefix)
}

func (evm *EVM) reportCreateError(scope *CallContext, err error) {
	report := evm.config.OnInitCodeOverrideError
	if scope.create.ready {
		report(scope.create.address, err)
		return
	}
	if !errors.Is(err, ErrOutOfGas) && !errors.Is(err, ErrGasUintOverflow) {
		return
	}
	caller := scope.Contract.Address()
	// Failed gas checks reach the jump-table path, where savedPC identifies the failing opcode.
	switch scope.Contract.GetOp(scope.savedPC) {
	case CREATE:
		if nonce, readErr := evm.intraBlockState.GetNonce(caller); readErr == nil {
			report(accounts.InternAddress(types.CreateAddress(caller.Value(), nonce)), err)
		}
	case CREATE2:
		original := evm.config.OriginalCreate2InitCode
		if original != nil && original.matches(scope) {
			address := types.CreateAddress2(caller.Value(), scope.Stack.back(3).Bytes32(), original.hash)
			report(accounts.InternAddress(address), err)
		}
	}
}

// gasCreateAccount prepares the target in the call context, where the opcode
// reads it and any preparation error when it executes.
func gasCreateAccount(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, gas mdgas.MdGasCost, op OpCode, size uint64) (mdgas.MdGasCost, error) {
	override := evm.config.OverrideInitCode
	if override == nil && (!evm.chainRules.IsAmsterdam || availableGas.Execution < gas.Execution) {
		return gas, nil
	}
	prepared := &callContext.create
	*prepared = createGasPreparation{ready: true}
	caller := callContext.Contract.Address()
	if op == CREATE2 {
		offset := callContext.Stack.back(1).Uint64()
		if size > 0 {
			prepared.initCode = getData(callContext.Memory.Data(), offset, size)
		}
		prepared.codeHash = accounts.NewCode(prepared.initCode).Hash
		prepared.address = accounts.InternAddress(types.CreateAddress2(caller.Value(), callContext.Stack.back(3).Bytes32(), prepared.codeHash))
	} else {
		nonce, err := evm.intraBlockState.GetNonce(caller)
		if err != nil {
			prepared.err = fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			return gas, nil
		}
		prepared.address = accounts.InternAddress(types.CreateAddress(caller.Value(), nonce))
	}
	var replacement []byte
	if override != nil {
		replacement, prepared.overridden = override(prepared.address)
	}
	if prepared.overridden {
		prepared.initCode = replacement
		prepared.codeHash = accounts.NilCodeHash
		if err := CheckMaxInitCodeSize(uint64(len(replacement)), true, evm.chainRules.IsAmsterdam); err != nil {
			return mdgas.MdGasCost{}, err
		}
		// Memory expansion and CREATE2 hashing use the original input.
		// The EIP-3860 analysis charge uses the replacement's length.
		gas.Execution -= params.InitCodeWordGas * ToWordSize(size)
		var overflow bool
		gas.Execution, overflow = math.SafeAdd(gas.Execution, params.InitCodeWordGas*ToWordSize(uint64(len(replacement))))
		if overflow {
			return mdgas.MdGasCost{}, ErrGasUintOverflow
		}
	}
	// Preparing the target can add it to the block access list. First check
	// that execution gas covers memory expansion and the per-word charge.
	if !evm.chainRules.IsAmsterdam || availableGas.Execution < gas.Execution {
		return gas, nil
	}
	prepared.preparation, prepared.err = evm.prepareCreate(caller, prepared.address, *callContext.Stack.peek(), true, false, true)
	if prepared.err == nil && prepared.preparation.chargeNewAccount {
		gas.State = params.StateGasNewAccount
	}
	return gas, nil
}

func gasExpFrontier(_ *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	expByteLen := uint64(common.BitLenToByteLen(callContext.Stack.data[callContext.Stack.len()-2].BitLen()))

	var (
		gas      = expByteLen * params.ExpByteFrontier // no overflow check required. Max is 256 * ExpByte gas
		overflow bool
	)
	if gas, overflow = math.SafeAdd(gas, params.ExpGas); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	return mdgas.MdGasCost{Execution: gas}, nil
}

func gasExpEIP160(_ *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	expByteLen := uint64(common.BitLenToByteLen(callContext.Stack.data[callContext.Stack.len()-2].BitLen()))

	var (
		gas      = expByteLen * params.ExpByteEIP160 // no overflow check required. Max is 256 * ExpByte gas
		overflow bool
	)
	if gas, overflow = math.SafeAdd(gas, params.ExpGas); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}
	return mdgas.MdGasCost{Execution: gas}, nil
}

func gasCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	gas, _, err := statelessGasCall(evm, callContext, availableGas, memorySize, true)
	return gas, err
}

func statelessGasCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64, withCallGasCalc bool) (mdgas.MdGasCost, bool, error) {
	var gas mdgas.MdGasCost

	transfersValue := !callContext.Stack.back(2).IsZero()
	if transfersValue {
		gas.Execution += callValueTransferGas(evm.ChainRules())
	}
	memoryGas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, transfersValue, err
	}

	if evm.readOnly && transfersValue {
		return mdgas.MdGasCost{}, false, ErrWriteProtection
	}

	var overflow bool
	if gas.Execution, overflow = math.SafeAdd(gas.Execution, memoryGas); overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}

	if availableGas.Execution < gas.Execution {
		return mdgas.MdGasCost{}, false, ErrOutOfGas
	}

	if !withCallGasCalc {
		if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
			fmt.Printf("%d (%d.%d) Call Gas: avail: %d, base: %d memory(%d): %d\n",
				evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), availableGas, gas.Execution-memoryGas, memorySize, memoryGas)
		}
		return gas, transfersValue, nil
	}

	gas, err = statefulGasCall(evm, callContext, gas, availableGas, transfersValue)
	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}

	if availableGas.Execution < gas.Execution {
		return mdgas.MdGasCost{}, false, ErrOutOfGas
	}
	callGas, err := calcCallGas(evm, callContext, availableGas.Execution, gas.Execution)
	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}

	if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
		fmt.Printf("%d (%d.%d) Call Gas: avail: %d, base: %d memory(%d): %d call: %d\n",
			evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), availableGas, gas.Execution-memoryGas, memorySize, memoryGas, callGas)
	}

	gas.Execution, overflow = math.SafeAdd(gas.Execution, callGas)
	if overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}
	return gas, transfersValue, nil
}

func statefulGasCall(evm *EVM, callContext *CallContext, gas mdgas.MdGasCost, availableGas mdgas.MdGas, transfersValue bool) (mdgas.MdGasCost, error) {
	var accountGas uint64
	address := evm.intraBlockState.InternAddress(callContext.Stack.back(1))
	rules := evm.ChainRules()
	callContext.newAccountCharged = false
	if rules.IsEIP161Enabled() {
		// The target is a BAL access even when no value moves and its emptiness is not read.
		evm.TransactionState().MarkAddressAccess(address, false)
		empty := false
		if transfersValue {
			var err error
			if empty, err = evm.TransactionState().Empty(address); err != nil {
				return mdgas.MdGasCost{}, err
			}
		}
		if empty {
			if rules.IsAmsterdam {
				gas.State += params.StateGasNewAccount
				callContext.newAccountCharged = true
			} else {
				accountGas = params.CallNewAccountGas
			}
		}
	} else {
		exists, err := evm.TransactionState().Exist(address)
		if err != nil {
			return mdgas.MdGasCost{}, err
		}
		// Exist() reads account state for gas calculation — record for BAL.
		evm.TransactionState().MarkAddressAccess(address, false)
		if !exists {
			// note this doesn't need updating for amsterdam since
			// this branch is only for paths before spurious dragon
			accountGas = params.CallNewAccountGas
		}
	}

	var overflow bool
	if gas.Execution, overflow = math.SafeAdd(gas.Execution, accountGas); overflow {
		return mdgas.MdGasCost{}, ErrGasUintOverflow
	}

	if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
		fmt.Printf("%d (%d.%d) Call Gas: account: %d\n",
			evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), accountGas)
	}

	return gas, nil
}

func calcCallGas(evm *EVM, callContext *CallContext, availableGas, baseGas uint64) (uint64, error) {
	callGas, err := callGas(evm.ChainRules().IsTangerineWhistle, availableGas, baseGas, callContext.Stack.back(0))
	if err != nil {
		return 0, err
	}
	evm.SetCallGasTemp(callGas)
	return callGas, nil
}

func gasCallCode(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	gas, _, err := statelessGasCallCode(evm, callContext, availableGas, memorySize, true)
	return gas, err
}

func statefulGasCallCode(evm *EVM, callContext *CallContext, gas mdgas.MdGasCost, availableGas mdgas.MdGas, transfersValue bool) (mdgas.MdGasCost, error) {
	return gas, nil
}

func statelessGasCallCode(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64, withCallGasCalc bool) (mdgas.MdGasCost, bool, error) {
	memoryGas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}
	var (
		gas      mdgas.MdGasCost
		overflow bool
	)
	if !callContext.Stack.back(2).IsZero() {
		gas.Execution += callValueTransferGas(evm.ChainRules())
	}

	if gas.Execution, overflow = math.SafeAdd(gas.Execution, memoryGas); overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}

	if availableGas.Execution < gas.Execution {
		return mdgas.MdGasCost{}, false, ErrOutOfGas
	}

	if !withCallGasCalc {
		if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
			fmt.Printf("%d (%d.%d) CallCode Gas: base: %d memory(%d): %d\n",
				evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), gas.Execution-memoryGas, memorySize, memoryGas)
		}
		return gas, false, nil
	}

	callGas, err := calcCallGas(evm, callContext, availableGas.Execution, gas.Execution)

	if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
		fmt.Printf("%d (%d.%d) CallCode Gas: base: %d memory(%d): %d call: %d\n",
			evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), gas.Execution-memoryGas, memorySize, memoryGas, callGas)
	}

	gas.Execution, overflow = math.SafeAdd(gas.Execution, callGas)
	if overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}

	return gas, false, err
}

func gasDelegateCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	gas, _, err := statelessGasDelegateCall(evm, callContext, availableGas, memorySize, true)
	return gas, err
}

func statefulGasDelegateCall(evm *EVM, callContext *CallContext, gas mdgas.MdGasCost, availableGas mdgas.MdGas, transfersValue bool) (mdgas.MdGasCost, error) {
	return gas, nil
}

func statelessGasDelegateCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64, withCallGasCalc bool) (mdgas.MdGasCost, bool, error) {
	gas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}

	if availableGas.Execution < gas {
		return mdgas.MdGasCost{}, false, ErrOutOfGas
	}

	var callGasTemp uint64
	callGasTemp, err = callGas(evm.ChainRules().IsTangerineWhistle, availableGas.Execution, gas, callContext.Stack.back(0))
	evm.SetCallGasTemp(callGasTemp)

	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}

	if !withCallGasCalc {
		if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
			fmt.Printf("%d (%d.%d) DelegateCall Gas: memory(%d): %d\n",
				evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), memorySize, gas)
		}
		return mdgas.MdGasCost{Execution: gas}, false, nil
	}

	callGas, err := calcCallGas(evm, callContext, availableGas.Execution, gas)

	if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
		fmt.Printf("%d (%d.%d) DelegateCall Gas: memory(%d): %d call: %d\n",
			evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), memorySize, gas, callGas)
	}

	var overflow bool
	gas, overflow = math.SafeAdd(gas, callGas)
	if overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}

	return mdgas.MdGasCost{Execution: gas}, false, err
}

func gasProofStaticCall(evm *EVM, call *CallContext, gas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	to := evm.intraBlockState.InternAddress(call.Stack.back(1))
	p, active := evm.precompile(to)
	if _, stateful := p.(StatefulPrecompiledContract); !active || stateful {
		return mdgas.MdGasCost{}, ErrProofStaticCallTarget
	}
	// Eligible precompiles are always warm during proof execution, so pricing
	// STATICCALL needs no lookup or update in the transaction's access list.
	return gasStaticCall(evm, call, gas, memorySize)
}

func gasStaticCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	gas, _, err := statelessGasStaticCall(evm, callContext, availableGas, memorySize, true)
	return gas, err
}

func statefulGasStaticCall(evm *EVM, callContext *CallContext, gas mdgas.MdGasCost, availableGas mdgas.MdGas, transfersValue bool) (mdgas.MdGasCost, error) {
	return gas, nil
}

func statelessGasStaticCall(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64, withCallGasCalc bool) (mdgas.MdGasCost, bool, error) {
	gas, err := memoryGasCost(callContext, memorySize)
	if err != nil {
		return mdgas.MdGasCost{}, false, err
	}

	if availableGas.Execution < gas {
		return mdgas.MdGasCost{}, false, ErrOutOfGas
	}

	if !withCallGasCalc {
		if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
			fmt.Printf("%d (%d.%d) StaticCall Gas: memory(%d): %d\n",
				evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), memorySize, gas)
		}
		return mdgas.MdGasCost{Execution: gas}, false, nil
	}

	callGas, err := calcCallGas(evm, callContext, availableGas.Execution, gas)

	if dbg.TraceDynamicGas && evm.intraBlockState.Trace() {
		fmt.Printf("%d (%d.%d) StaticCall Gas: memory(%d): %d call: %d\n",
			evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), memorySize, gas, callGas)
	}

	var overflow bool
	gas, overflow = math.SafeAdd(gas, callGas)
	if overflow {
		return mdgas.MdGasCost{}, false, ErrGasUintOverflow
	}

	return mdgas.MdGasCost{Execution: gas}, false, err
}

func gasSelfdestruct(evm *EVM, callContext *CallContext, availableGas mdgas.MdGas, memorySize uint64) (mdgas.MdGasCost, error) {
	if evm.readOnly {
		return mdgas.MdGasCost{}, ErrWriteProtection
	}

	var gas mdgas.MdGasCost
	// TangerineWhistle (EIP150) gas reprice fork:
	if evm.ChainRules().IsTangerineWhistle {
		gas.Execution = params.SelfdestructGasEIP150
		address := callContext.peekAddress(evm)

		if evm.ChainRules().IsEIP161Enabled() {
			// if empty and transfers value
			empty, err := evm.TransactionState().Empty(address)
			if err != nil {
				return mdgas.MdGasCost{}, err
			}
			// Empty() reads account state for gas calculation — record for BAL.
			evm.TransactionState().MarkAddressAccess(address, false)
			balance, err := evm.TransactionState().GetBalance(callContext.Address())
			if err != nil {
				return mdgas.MdGasCost{}, err
			}
			if empty && !balance.IsZero() {
				gas.Execution += params.CreateBySelfdestructGas
			}
		} else {
			exist, err := evm.TransactionState().Exist(address)
			if err != nil {
				return mdgas.MdGasCost{}, err
			}
			// Exist() reads account state for gas calculation — record for BAL.
			evm.TransactionState().MarkAddressAccess(address, false)
			if !exist {
				gas.Execution += params.CreateBySelfdestructGas
			}
		}
	}

	hasSelfdestructed, err := evm.TransactionState().HasSelfdestructed(callContext.Address())
	if err != nil {
		return mdgas.MdGasCost{}, err
	}
	if !hasSelfdestructed {
		evm.TransactionState().AddRefund(params.SelfdestructRefundGas)
	}
	return gas, nil
}
