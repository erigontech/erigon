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

package vm

import (
	"errors"
	"fmt"
	"math"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// FrameEntryPoint supplies the protocol caller for DEFAULT, VERIFY and PROOF frames.
// Frames enter their targets directly, without executing an entry-point contract.
var FrameEntryPoint = accounts.InternAddress(common.HexToAddress("0xaa"))

const (
	setDelegateSelector = 0x00
	setKeySelector      = 0x01
)

var ErrFrameContext = errors.New("opcode requires a frame transaction")

var ErrProtocolVerifierCall = errors.New("protocol verifier requires a proof frame")

var ErrProofStaticCallTarget = errors.New("proof STATICCALL requires an active stateless precompile")

var ErrFrameSkipped = errors.New("frame skipped")

func opApprove(pc uint64, evm *EVM, call *CallContext) (uint64, []byte, error) {
	if evm.FrameContext == nil {
		return pc, nil, ErrFrameContext
	}
	ctx := evm.FrameContext
	if evm.readOnly && ctx.Transaction.Frames[ctx.Index].Mode != types.FrameVerify {
		return pc, nil, ErrWriteProtection
	}
	offset, length := call.Stack.pop2Uint64()
	scope := call.Stack.pop()
	if !scope.IsUint64() {
		return pc, nil, ErrExecutionReverted
	}
	if err := evm.approveFrame(call.Address(), scope.Uint64()); err != nil {
		return pc, nil, err
	}
	// Successful approval also returns from the current EVM call.
	return pc, evm.output(&call.Memory, offset, length), errStopToken
}

// approveFrame is shared by the APPROVE opcode and default EOA verification so
// both paths enforce the same approval scopes and payment side effects.
func (evm *EVM) approveFrame(address accounts.Address, scope uint64) error {
	ctx := evm.FrameContext
	tx := ctx.Transaction
	frame := &tx.Frames[ctx.Index]
	target := accounts.InternAddress(frame.ResolvedTarget(tx.SenderAddress))
	sender := accounts.InternAddress(tx.SenderAddress)
	if address != target || scope == 0 || scope & ^uint64(frame.Flags&types.FrameApproveBoth) != 0 {
		return ErrExecutionReverted
	}
	approved, payer := ctx.SenderApproved, ctx.Payer
	if scope&types.FrameApproveExecution != 0 {
		if approved || target != sender {
			return ErrExecutionReverted
		}
		approved = true
	}
	if scope&types.FrameApprovePayment != 0 {
		if !payer.IsNil() || !approved {
			return ErrExecutionReverted
		}
		balance, err := evm.intraBlockState.GetBalance(target)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		if balance.Lt(&ctx.MaxCost) {
			return ErrExecutionReverted
		}
		// Payment approval increments the sender nonce exactly once. The state journal
		// makes the nonce increment, fee debit and approval context revert together.
		if err := evm.consumeFrameNonce(); err != nil {
			return err
		}
		if err := evm.intraBlockState.SubBalance(target, ctx.MaxCost, tracing.BalanceDecreaseGasBuy); err != nil {
			return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		payer = target
	}
	ctx.SetApproval(approved, payer)
	return nil
}

func (evm *EVM) consumeFrameNonce() error {
	ctx := evm.FrameContext
	ts := evm.intraBlockState
	sender := accounts.InternAddress(ctx.Transaction.SenderAddress)
	// An earlier frame may already have incremented the sender nonce with CREATE.
	nonce, err := ts.GetNonce(sender)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if nonce == math.MaxUint64 {
		return ErrNonceUintOverflow
	}
	empty, err := ts.Empty(sender)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if empty && !ctx.ChargeStateGas(params.StateGasNewAccount) {
		return ErrOutOfGas
	}
	if err := ts.SetNonce(sender, nonce+1, tracing.NonceChangeEoACall); err != nil {
		return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	return nil
}

// ExecuteTransactionFrame runs a frame after AsMessage has checked its structure and native proofs.
// Nested calls share its state-gas pool; the protocol executor owns frame rollback
// and transaction-level sequencing, receipts and fee settlement.
func (evm *EVM) ExecuteTransactionFrame() (ret []byte, executionLeft uint64, err error) {
	ctx := evm.FrameContext
	tx := ctx.Transaction
	frame := &tx.Frames[ctx.Index]
	gas := frame.Limits
	target := accounts.InternAddress(frame.ResolvedTarget(tx.SenderAddress))
	caller := FrameEntryPoint
	if frame.Mode == types.FrameSender {
		caller = accounts.InternAddress(tx.SenderAddress)
	}
	evm.TraceFrame(caller, target)
	entered := false
	if evm.callTracingEnabled() {
		tracer := evm.config.Tracer
		// Native proofs, default approvals and early failures can finish without entering an EVM call.
		defer func() {
			if entered {
				return
			}
			typ := CALL
			if frame.IsStatic() {
				typ = STATICCALL
			}
			input := frame.Data
			if frame.Mode == types.FrameProof && (tracer.HasEnterHook() || evm.traceIO(typ, caller)) {
				input = frame.ProofInput(ctx.WideSigningHash)
			}
			left := mdgas.MdGas{Execution: executionLeft, State: ctx.StateGasLeft()}
			gas.State = left.State
			evm.captureBegin(0, typ, caller, target, false, input, gas, frame.Value, nil)
			evm.traceFrameGasBurn(gas, left, err, tracing.GasChangeCallProof)
			evm.captureEnd(0, typ, caller, target, left, mdgas.MdGasUsage{}, ret, err)
		}()
	}
	if frame.Mode == types.FrameProof {
		claim := frame.Claim(tx.SenderAddress, ctx.WideSigningHash)
		if evm.IsProtocolVerifier(target) {
			// AsMessage has already checked the native proof and its minimum gas.
			gas.Execution -= params.WarmStorageReadCostEIP2929
		} else {
			code, err := evm.prepareContractProof(target, &gas)
			if err != nil {
				return nil, 0, err
			}
			input := frame.ProofInput(ctx.WideSigningHash)
			entered = true
			if err := evm.runContractProof(target, code, gas, input); err != nil {
				return nil, 0, err
			}
		}
		ctx.RecordClaim(claim)
		return nil, 0, nil // A successful proof spends its full execution budget.
	}
	if !evm.chargeFrameAccess(target, &gas) {
		return nil, 0, ErrOutOfGas
	}
	evm.intraBlockState.MarkAddressAccess(target, false)
	evm.Origin = caller

	if !frame.Value.IsZero() {
		canTransfer, err := evm.Context.CanTransfer(evm.intraBlockState, caller, frame.Value)
		if err != nil {
			return nil, gas.Execution, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		if !canTransfer {
			return nil, gas.Execution, ErrExecutionReverted
		}
		empty, err := evm.intraBlockState.Empty(target)
		if err != nil {
			return nil, gas.Execution, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		if empty && !ctx.ChargeStateGas(params.StateGasNewAccount) {
			return nil, 0, ErrOutOfGas
		}
	}
	if evm.IsProtocolVerifier(target) {
		return nil, 0, ErrProtocolVerifierCall
	}
	_, precompile := evm.precompile(target)
	if !precompile {
		codeHash, err := evm.intraBlockState.GetCodeHash(target)
		if err != nil {
			return nil, gas.Execution, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		keyed := codeHash.Value() == types.FrameKeyedAccountCodeHash
		defaultCode := codeHash.IsEmpty() || keyed
		if frame.Mode == types.FrameVerify && defaultCode {
			scope := frame.Flags & types.FrameApproveBoth
			if scope == 0 || len(frame.Data) != 0 {
				return nil, gas.Execution, ErrExecutionReverted
			}
			if err := evm.proveFrameAccountKey(target, keyed, &gas.Execution); err != nil {
				return nil, gas.Execution, err
			}
			err = evm.approveFrame(target, uint64(scope))
			if errors.Is(err, ErrOutOfGas) {
				return nil, 0, err
			}
			return nil, gas.Execution, err
		}
		if frame.Mode == types.FrameSender && caller == target && defaultCode && len(frame.Data) > 0 && frame.Data[0] <= setKeySelector {
			entered = true
			evm.captureBegin(0, CALL, caller, target, false, frame.Data, gas, frame.Value, nil)
			operation := evm.setFrameDelegate
			if frame.Data[0] == setKeySelector {
				operation = evm.setFrameKey
			}
			left, err := operation(target, keyed, frame.Data, gas.Execution)
			remaining := mdgas.MdGas{Execution: left, State: ctx.StateGasLeft()}
			evm.traceFrameGasBurn(gas, remaining, err, tracing.GasChangeCallCodeStorage)
			evm.captureEnd(0, CALL, caller, target, remaining, mdgas.MdGasUsage{}, nil, err)
			return nil, left, err
		}
		if !keyed {
			delegated, ok, err := evm.CallDelegation(target)
			if err != nil {
				return nil, gas.Execution, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
			if ok && !evm.chargeFrameAccess(delegated, &gas) {
				return nil, 0, ErrOutOfGas
			}
		}
	}
	gas.State = ctx.StateGasLeft()
	var left mdgas.MdGas
	entered = true
	if frame.IsStatic() {
		ret, left, _, err = evm.StaticCall(caller, target, frame.Data, gas)
	} else {
		ret, left, _, err = evm.Call(caller, target, frame.Data, gas, frame.Value, false /* bailout */)
	}
	return ret, left.Execution, err
}

func (evm *EVM) proveFrameAccountKey(account accounts.Address, keyed bool, gas *uint64) error {
	ctx := evm.FrameContext
	if !keyed {
		key := account.Value().Hash()
		if !ctx.ProvesKey(types.FrameSecp256k1Verifier, key[:]) {
			return ErrExecutionReverted
		}
		return nil
	}
	var data [3 * length.Hash]byte
	words, k := 2, 0
	for i := 0; i < words; i++ {
		word, err := evm.frameSload(account, types.FrameKeySlot(i), gas)
		if err != nil {
			return err
		}
		word.WriteToSlice(data[i*length.Hash : (i+1)*length.Hash])
		if i == 1 {
			k = int(data[length.Addr])
			if k < types.FrameClaimMinLen || k > types.FrameClaimMaxLen {
				return ErrExecutionReverted
			}
			words = types.FrameAccountKeyWords(k)
		}
	}
	if !ctx.ProvesKey(common.Address(data[:length.Addr]), data[types.FrameAccountKeyPrefix:types.FrameAccountKeyPrefix+k]) {
		return ErrExecutionReverted
	}
	return nil
}

// Protocol code that touches storage without executing SLOAD or SSTORE uses
// nativeStorageRead and nativeStorageWrite, so that tracers see the access.
// The caller charges for the access first.

func (evm *EVM) nativeStorageRead(account accounts.Address, slot accounts.StorageKey) (uint256.Int, error) {
	evm.traceStorageAccess(account, slot)
	return evm.intraBlockState.GetState(account, slot)
}

func (evm *EVM) nativeStorageWrite(account accounts.Address, slot accounts.StorageKey, value uint256.Int) error {
	evm.traceStorageAccess(account, slot)
	return evm.intraBlockState.SetState(account, slot, value)
}

func (evm *EVM) traceStorageAccess(account accounts.Address, slot accounts.StorageKey) {
	if tracer := evm.config.Tracer; tracer != nil && tracer.OnStorageAccess != nil {
		tracer.OnStorageAccess(account, slot)
	}
}

func (evm *EVM) frameSload(account accounts.Address, slot accounts.StorageKey, gas *uint64) (uint256.Int, error) {
	ts := evm.intraBlockState
	cost := params.WarmStorageReadCostEIP2929
	if !ts.SlotKnownWarm(account, slot) {
		if _, added := ts.AddSlotToAccessList(account, slot); added {
			cost = coldStorageAccessCost(evm.chainRules)
		}
	}
	if *gas < cost {
		*gas = 0
		return uint256.Int{}, ErrOutOfGas
	}
	*gas -= cost
	value, err := evm.nativeStorageRead(account, slot)
	if err != nil {
		return uint256.Int{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	return value, nil
}

func (evm *EVM) setFrameDelegate(sender accounts.Address, keyed bool, data []byte, gas uint64) (uint64, error) {
	if len(data) != 1+length.Addr {
		return gas, ErrExecutionReverted
	}
	delegate := common.Address(data[1:])
	if delegate == (common.Address{}) || delegate == types.FrameDefaultAccount {
		return gas, ErrExecutionReverted
	}
	// Moving to a wallet permanently disables the sender's current key. Even with
	// prior execution approval, that key must have signed this transaction.
	if err := evm.proveFrameAccountKey(sender, keyed, &gas); err != nil {
		return gas, err
	}
	return evm.writeFrameIndicator(sender, keyed, types.AddressToECDSADisabledDelegation(accounts.InternAddress(delegate)), gas)
}

func (evm *EVM) writeFrameIndicator(sender accounts.Address, keyed bool, code []byte, gas uint64) (uint64, error) {
	empty, err := evm.intraBlockState.Empty(sender)
	if err != nil {
		return gas, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	// A keyed account already holds an indicator, so replacing it adds no state.
	var stateGas uint64
	if !keyed {
		stateGas = params.StateGasAuthBase
	}
	if empty {
		stateGas += params.StateGasNewAccount
	}
	if gas < params.AccountWriteCostEIP8038 || !evm.FrameContext.ChargeStateGas(stateGas) {
		return 0, ErrOutOfGas
	}
	if err := evm.intraBlockState.SetCode(sender, code, tracing.CodeChangeSelfDelegation); err != nil {
		return gas, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	return gas - params.AccountWriteCostEIP8038, nil
}

// The transaction must prove the new key too, so the account cannot move to a
// key that nothing can sign for.
func (evm *EVM) setFrameKey(sender accounts.Address, keyed bool, data []byte, gas uint64) (uint64, error) {
	const prefix = types.FrameAccountKeyPrefix
	if len(data) < prefix+types.FrameClaimMinLen || len(data) > prefix+types.FrameClaimMaxLen {
		return gas, ErrExecutionReverted
	}
	if err := evm.proveFrameAccountKey(sender, keyed, &gas); err != nil {
		return gas, err
	}
	verifier, key := common.Address(data[1:prefix]), data[prefix:]
	if !evm.FrameContext.ProvesKey(verifier, key) {
		return gas, ErrExecutionReverted
	}
	if !keyed {
		var err error
		if gas, err = evm.writeFrameIndicator(sender, false, types.FrameKeyedAccountCode, gas); err != nil {
			return gas, err
		}
	}
	for i, word := range types.EncodeFrameAccountKey(verifier, key) {
		if err := evm.frameSstore(sender, types.FrameKeySlot(i), word, &gas); err != nil {
			return gas, err
		}
	}
	return gas, nil
}

// frameSstore writes a slot for the default code as an SSTORE executed by
// account, with that instruction's checks, charges and refunds.
func (evm *EVM) frameSstore(account accounts.Address, slot accounts.StorageKey, value uint256.Int, gas *uint64) error {
	contract := Contract{caller: account, addr: account}
	scope := evm.getCallContext(&contract, nil, mdgas.MdGas{Execution: *gas, State: evm.FrameContext.StateGasLeft()})
	defer evm.putCallContext(scope)
	scope.cacheGen++
	slotHash := slot.Value()
	scope.Stack.push(value)
	scope.Stack.push(*new(uint256.Int).SetBytes32(slotHash[:]))
	cost, err := evm.jt[SSTORE].dynamicGas(evm, scope, scope.Gas(), 0)
	if err == nil && scope.gas < cost.Execution {
		err = ErrOutOfGas
	}
	if err != nil {
		*gas = 0
		if !errors.Is(err, ErrOutOfGas) {
			err = fmt.Errorf("%w: %w", ErrOutOfGas, err)
		}
		return err
	}
	scope.gas -= cost.Execution
	if cost.State != 0 && !applyStateGas(scope, cost.State) {
		*gas = 0
		return ErrOutOfGas
	}
	*gas = scope.gas
	if err := evm.nativeStorageWrite(account, slot, value); err != nil {
		return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	return nil
}

func (evm *EVM) chargeFrameAccess(addr accounts.Address, gas *mdgas.MdGas) bool {
	cost := coldAccountAccessCost(evm.chainRules)
	if evm.intraBlockState.AddressInAccessList(addr) {
		cost = params.WarmStorageReadCostEIP2929
	}
	if gas.Execution < cost {
		return false
	}
	gas.Execution -= cost
	evm.intraBlockState.AddAddressToAccessList(addr)
	return true
}

func (evm *EVM) prepareContractProof(target accounts.Address, gas *mdgas.MdGas) (accounts.Code, error) {
	// A contract verifier starts cold even if the transaction has already warmed it.
	// For an active precompile, check the warm entry cost before rejecting the target.
	cost := coldAccountAccessCost(evm.chainRules)
	_, precompile := evm.precompile(target)
	if precompile {
		cost = params.WarmStorageReadCostEIP2929
	}
	if gas.Execution < cost {
		return accounts.Code{}, ErrOutOfGas
	}
	gas.Execution -= cost
	evm.intraBlockState.MarkAddressAccess(target, false)
	if precompile {
		return accounts.Code{}, ErrExecutionReverted
	}
	code, err := evm.intraBlockState.ResolveCode(target, false)
	if err != nil {
		return accounts.Code{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if _, delegated := types.ParseDelegationForExecution(code.Bytes, true); code.IsEmpty() || delegated {
		return accounts.Code{}, ErrExecutionReverted
	}
	return code, nil
}

// A proof spends its full frame budget, including the part its verifier leaves unused.
func (evm *EVM) runContractProof(target accounts.Address, code accounts.Code, gas mdgas.MdGas, input []byte) (err error) {
	var output []byte
	var left mdgas.MdGas
	if evm.callTracingEnabled() {
		evm.captureBegin(0, STATICCALL, FrameEntryPoint, target, false, input, gas, uint256.Int{}, code.Bytes)
		defer func() {
			evm.traceFrameGasBurn(left, mdgas.MdGas{}, err, tracing.GasChangeCallProof)
			evm.captureEnd(0, STATICCALL, FrameEntryPoint, target, mdgas.MdGas{}, mdgas.MdGasUsage{}, output, err)
		}()
	}
	previous := evm.jt
	evm.jt, evm.pure = &proofInstructionSet, true
	defer func() { evm.jt, evm.pure = previous, false }()
	output, left, _, err = evm.Run(Contract{caller: FrameEntryPoint, addr: target, Code: code.Bytes, CodeHash: code.Hash}, gas, input, true)
	return err
}

func (evm *EVM) traceFrameGasBurn(before, after mdgas.MdGas, err error, reason tracing.GasChangeReason) {
	if before == after {
		return
	}
	if err != nil {
		reason = tracing.GasChangeCallFailedExecution
	}
	evm.config.Tracer.EmitGasChange(before, after, reason)
}

func (evm *EVM) TraceSkippedFrame(index int) {
	tracer := evm.Config().Tracer
	traced := tracer.HasEnterHook() || tracer.HasExitHook()
	if !traced && !evm.recordsTraceAddresses() {
		return
	}
	tx := evm.FrameContext.Transaction
	frame := &tx.Frames[index]
	caller, typ := FrameEntryPoint, CALL
	if frame.Mode == types.FrameSender {
		caller = accounts.InternAddress(tx.SenderAddress)
	} else if frame.IsStatic() {
		typ = STATICCALL
	}
	target := accounts.InternAddress(frame.ResolvedTarget(tx.SenderAddress))
	evm.TraceFrame(caller, target)
	if !traced {
		return
	}
	tracer.EmitEnter(1, byte(typ), caller, target, false, frame.Data, frame.Limits, frame.Value, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{}, ErrFrameSkipped, true)
}
