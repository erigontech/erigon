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
	"bytes"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// keyHeaderLen is the stored prefix before a keyed account's key: a 20-byte
// verifier address and a 1-byte key length.
const keyHeaderLen = length.Addr + 1

// KEY_SLOT is the first storage slot of a keyed account's verifier and key.
var frameKeySlot = *uint256.NewInt(0).SetBytes(
	common.FromHex("4CF110AF0614B7ABFDF5BFD60516D2AF6541BC1D8BEA938B4179B8D8C495C500"))

var frameKeyedAccountCode = types.FrameKeyedAccountCode

// defaultSenderOp returns the default-code operation a SENDER frame selects, or
// nil when the first calldata byte names no operation.
func (evm *EVM) defaultSenderOp(selector byte) func(*CallContext, accounts.Address, []byte) (bool, error) {
	switch selector {
	case setDelegateSelector[0]:
		return evm.defaultSetDelegate
	case setKeySelector[0]:
		return evm.defaultSetKey
	case vouchSelector[0]:
		return evm.defaultVouch
	}
	return nil
}

func (evm *EVM) isKeyedAccount(addr accounts.Address) (bool, error) {
	code, err := evm.intraBlockState.GetCode(addr)
	if err != nil {
		return false, err
	}
	return bytes.Equal(code, frameKeyedAccountCode), nil
}

// runsDefaultCode reports whether a non-proof frame runs the protocol default
// code at target: a target that is neither a protocol verifier nor a precompile
// and that has no code or is a keyed account.
func (evm *EVM) runsDefaultCode(target accounts.Address, codeHash accounts.CodeHash) (bool, error) {
	if evm.IsProtocolVerifier(target) {
		return false, nil
	}
	if _, isPrecompile := evm.precompile(target); isPrecompile {
		return false, nil
	}
	if codeHash.IsEmpty() {
		return true, nil
	}
	return evm.isKeyedAccount(target)
}

// defaultCodeScope builds a call context at target with empty code, seeded with
// the frame's execution gas, so default-code operations run their storage
// instructions with the real SLOAD/SSTORE gas and the frame's state-gas pool.
func (evm *EVM) defaultCodeScope(target accounts.Address, execGas uint64) *CallContext {
	contract := Contract{caller: target, addr: target, CodeHash: accounts.EmptyCodeHash}
	scope := evm.getCallContext(&contract, nil, mdgas.MdGas{Execution: execGas})
	scope.Stack.Reset()
	scope.slots.on = false
	return scope
}

// runStorageOp charges and executes a single SLOAD or SSTORE on scope,
// mirroring the interpreter's per-opcode accounting of execution and frame
// state gas. Operands must already be on the stack.
func (evm *EVM) runStorageOp(scope *CallContext, op OpCode) error {
	operation := &evm.jt[op]
	scope.cacheGen++
	if scope.gas < operation.constantGas {
		return ErrOutOfGas
	}
	scope.gas -= operation.constantGas
	cost, err := operation.dynamicGas(evm, scope, scope.Gas(), 0)
	if err != nil {
		if !errors.Is(err, ErrOutOfGas) && !errors.Is(err, ErrProofStaticCallTarget) {
			err = fmt.Errorf("%w: %w", ErrOutOfGas, err)
		}
		return err
	}
	if scope.gas < cost.Execution {
		return ErrOutOfGas
	}
	scope.gas -= cost.Execution
	if cost.State != 0 && !applyStateGas(scope, cost.State) {
		return ErrOutOfGas
	}
	evm.traceStorageAccess(scope.Contract.Address(), accounts.InternKey(scope.Stack.peek().Bytes32()))
	_, _, err = operation.execute(0, evm, scope)
	return err
}

// traceStorageAccess reports a default-code storage read or write to a tracer
// that wants storage accesses: the default code runs SLOAD and SSTORE outside
// the traced interpreter loop, so their slots would otherwise be invisible.
func (evm *EVM) traceStorageAccess(account accounts.Address, slot accounts.StorageKey) {
	if tracer := evm.config.Tracer; tracer != nil && tracer.OnStorageAccess != nil {
		tracer.OnStorageAccess(account, slot)
	}
}

func (evm *EVM) readKeyWord(scope *CallContext, index uint64) ([length.Hash]byte, error) {
	var slot uint256.Int
	slot.Add(&frameKeySlot, uint256.NewInt(index))
	scope.Stack.push(slot)
	if err := evm.runStorageOp(scope, SLOAD); err != nil {
		return [length.Hash]byte{}, err
	}
	return scope.Stack.pop().Bytes32(), nil
}

func (evm *EVM) writeKeyWord(scope *CallContext, index uint64, word []byte) error {
	var value, slot uint256.Int
	value.SetBytes(word)
	slot.Add(&frameKeySlot, uint256.NewInt(index))
	scope.Stack.push(value)
	scope.Stack.push(slot)
	return evm.runStorageOp(scope, SSTORE)
}

// accountKey resolves the verifier and key that authenticate target. A codeless
// account is keyed by its address under the secp256k1 verifier; a keyed account
// reads its stored verifier and key from KEY_SLOT, charging SLOAD gas. A stored
// key length outside the claim bounds returns ok=false (the operation reverts).
func (evm *EVM) accountKey(scope *CallContext, target accounts.Address) (verifier common.Address, key []byte, ok bool, err error) {
	keyed, err := evm.isKeyedAccount(target)
	if err != nil {
		return common.Address{}, nil, false, err
	}
	if !keyed {
		h := target.Value().Hash()
		return types.FrameSecp256k1Verifier, h[:], true, nil
	}
	w0, err := evm.readKeyWord(scope, 0)
	if err != nil {
		return common.Address{}, nil, false, err
	}
	w1, err := evm.readKeyWord(scope, 1)
	if err != nil {
		return common.Address{}, nil, false, err
	}
	stored := make([]byte, 0, 3*length.Hash)
	stored = append(stored, w0[:]...)
	stored = append(stored, w1[:]...)
	keyLength := int(stored[keyHeaderLen-1])
	if keyLength < types.MinClaimLen || keyLength > types.MaxClaimLen {
		return common.Address{}, nil, false, nil
	}
	if keyHeaderLen+keyLength > len(stored) {
		w2, err := evm.readKeyWord(scope, 2)
		if err != nil {
			return common.Address{}, nil, false, err
		}
		stored = append(stored, w2[:]...)
	}
	verifier = common.BytesToAddress(stored[:length.Addr])
	key = stored[keyHeaderLen : keyHeaderLen+keyLength]
	return verifier, key, true, nil
}

// provesKey reports whether a proof frame proved key under verifier over this
// transaction's 32- or 40-byte signature hash.
func (evm *EVM) provesKey(verifier common.Address, key []byte) bool {
	ctx := evm.FrameContext
	sig := ctx.SigHash40()
	for _, msgLen := range [...]int{length.Hash, types.SigHash40Size} {
		if ctx.HasClaim(verifier, types.ClaimBytesRaw(key, sig[:msgLen])) {
			return true
		}
	}
	return false
}

func (evm *EVM) provesAccountKey(scope *CallContext, target accounts.Address) (bool, error) {
	verifier, key, ok, err := evm.accountKey(scope, target)
	if err != nil || !ok {
		return false, err
	}
	return evm.provesKey(verifier, key), nil
}

// delegateToDefaultCode installs the default-account indicator on an account
// that is becoming keyed, charging the write and authorization costs.
func (evm *EVM) delegateToDefaultCode(scope *CallContext, account accounts.Address) error {
	empty, err := evm.intraBlockState.Empty(account)
	if err != nil {
		return err
	}
	if empty && !applyStateGas(scope, int64(params.StateGasNewAccount)) {
		return ErrOutOfGas
	}
	if scope.gas < params.AccountWriteCostEIP8038 {
		return ErrOutOfGas
	}
	scope.gas -= params.AccountWriteCostEIP8038
	if !applyStateGas(scope, int64(params.StateGasAuthBase)) {
		return ErrOutOfGas
	}
	return evm.intraBlockState.SetCode(account, frameKeyedAccountCode, tracing.CodeChangeSelfDelegation)
}

// defaultVerify runs the default verify code: it approves the frame's scope iff
// a proof frame proved the account's key. It returns false to revert the frame.
func (evm *EVM) defaultVerify(scope *CallContext, target accounts.Address, frame *types.Frame) (bool, error) {
	allowed := frame.Flags & types.FrameApproveBoth
	if allowed == 0 || len(frame.Data) != 0 {
		return false, nil
	}
	proven, err := evm.provesAccountKey(scope, target)
	if err != nil || !proven {
		return false, err
	}
	if err := evm.approveFrame(target, uint64(allowed)); err != nil {
		if errors.Is(err, ErrOutOfGas) {
			return false, err
		}
		return false, nil
	}
	return true, nil
}

// defaultSetDelegate installs a wallet delegation on a codeless or keyed sender.
func (evm *EVM) defaultSetDelegate(scope *CallContext, sender accounts.Address, data []byte) (bool, error) {
	if len(data) != len(setDelegateSelector)+length.Addr {
		return false, nil
	}
	delegate := accounts.InternAddress(common.BytesToAddress(data[len(setDelegateSelector):]))
	if delegate == accounts.ZeroAddress || delegate == frameDefaultAccount {
		return false, nil
	}
	proven, err := evm.provesAccountKey(scope, sender)
	if err != nil || !proven {
		return false, err
	}
	empty, err := evm.intraBlockState.Empty(sender)
	if err != nil {
		return false, err
	}
	if empty && !applyStateGas(scope, int64(params.StateGasNewAccount)) {
		return false, ErrOutOfGas
	}
	if scope.gas < params.AccountWriteCostEIP8038 {
		return false, ErrOutOfGas
	}
	scope.gas -= params.AccountWriteCostEIP8038
	keyed, err := evm.isKeyedAccount(sender)
	if err != nil {
		return false, err
	}
	if !keyed && !applyStateGas(scope, int64(params.StateGasAuthBase)) {
		return false, ErrOutOfGas
	}
	if err := evm.intraBlockState.SetCode(sender, types.AddressToECDSADisabledDelegation(delegate), tracing.CodeChangeSelfDelegation); err != nil {
		return false, err
	}
	return true, nil
}

// defaultSetKey makes the sender a keyed account, or replaces its key, storing
// the new verifier and key under KEY_SLOT.
func (evm *EVM) defaultSetKey(scope *CallContext, sender accounts.Address, data []byte) (bool, error) {
	keyStart := len(setKeySelector) + keyHeaderLen - 1
	if len(data) < keyStart {
		return false, nil
	}
	keyLength := len(data) - keyStart
	if keyLength < types.MinClaimLen || keyLength > types.MaxClaimLen {
		return false, nil
	}
	proven, err := evm.provesAccountKey(scope, sender)
	if err != nil || !proven {
		return false, err
	}
	verifier := common.BytesToAddress(data[len(setKeySelector):keyStart])
	key := data[keyStart:]
	if !evm.provesKey(verifier, key) {
		return false, nil
	}
	keyed, err := evm.isKeyedAccount(sender)
	if err != nil {
		return false, err
	}
	if !keyed {
		if err := evm.delegateToDefaultCode(scope, sender); err != nil {
			return false, err
		}
	}
	stored := make([]byte, 0, keyHeaderLen+keyLength+length.Hash)
	stored = append(stored, verifier[:]...)
	stored = append(stored, byte(keyLength))
	stored = append(stored, key...)
	if pad := len(stored) % length.Hash; pad != 0 {
		stored = append(stored, make([]byte, length.Hash-pad)...)
	}
	for i := 0; i < len(stored)/length.Hash; i++ {
		if err := evm.writeKeyWord(scope, uint64(i), stored[i*length.Hash:(i+1)*length.Hash]); err != nil {
			return false, err
		}
	}
	return true, nil
}

// defaultVouch records a vouch from a default-code account for the rest of the
// transaction, as the VOUCH opcode does for a contract.
func (evm *EVM) defaultVouch(scope *CallContext, sender accounts.Address, data []byte) (bool, error) {
	if len(data) != len(vouchSelector)+2*length.Hash {
		return false, nil
	}
	proven, err := evm.provesAccountKey(scope, sender)
	if err != nil || !proven {
		return false, err
	}
	if scope.gas < params.WarmStorageReadCostEIP2929 {
		return false, ErrOutOfGas
	}
	scope.gas -= params.WarmStorageReadCostEIP2929
	keyStart := len(vouchSelector)
	var key, value uint256.Int
	key.SetBytes(data[keyStart : keyStart+length.Hash])
	value.SetBytes(data[keyStart+length.Hash:])
	evm.intraBlockState.SetVouch(sender, (*state.TransientKey)(&key), &value)
	return true, nil
}
