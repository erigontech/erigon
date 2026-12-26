// Copyright 2014 The go-ethereum Authors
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
	"slices"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func (evm *EVM) precompile(addr accounts.Address) (PrecompiledContract, bool) {
	p, ok := evm.precompiles[addr]
	return p, ok
}

// IsProtocolVerifier reports whether the active fork reserves addr for native frame proofs.
func (evm *EVM) IsProtocolVerifier(addr accounts.Address) bool {
	return evm.chainRules.IsBogota && types.IsProtocolVerifier(addr)
}

// CallDelegation returns the delegate used to price a call. A protocol
// verifier rejects ordinary calls without consulting the code at its address.
func (evm *EVM) CallDelegation(addr accounts.Address) (accounts.Address, bool, error) {
	delegate, ok, _, err := evm.callDelegation(addr)
	return delegate, ok, err
}

// callDelegation is CallDelegation that also returns the code it read, if any.
func (evm *EVM) callDelegation(addr accounts.Address) (accounts.Address, bool, accounts.Code, error) {
	if evm.IsProtocolVerifier(addr) {
		return accounts.NilAddress, false, accounts.Code{}, nil
	}
	code, err := evm.intraBlockState.ResolveCode(addr, false)
	if err != nil {
		return accounts.ZeroAddress, false, accounts.Code{}, err
	}
	if delegate, ok := types.ParseDelegationForExecution(code.Bytes, evm.chainRules.IsBogota); ok {
		return delegate, true, code, nil
	}
	return accounts.ZeroAddress, false, code, nil
}

func (evm *EVM) resolveCallCode(addr accounts.Address) (accounts.Code, error) {
	if !evm.chainRules.IsBogota {
		return evm.intraBlockState.ResolveCode(addr, evm.chainRules.IsPrague)
	}
	if evm.IsProtocolVerifier(addr) {
		return accounts.EmptyCode, nil
	}
	code, err := evm.intraBlockState.ResolveCode(addr, false)
	if err != nil {
		return accounts.Code{}, err
	}
	target, delegated := types.ParseDelegationForExecution(code.Bytes, true)
	if !delegated {
		return code, nil
	}
	if evm.depth == 0 && evm.FrameContext != nil && bytes.Equal(code.Bytes, types.FrameKeyedAccountCode) {
		// A frame at a keyed account runs the default code: nothing is loaded from the delegate.
		return accounts.EmptyCode, nil
	}
	if evm.IsProtocolVerifier(target) {
		// The delegation accesses the verifier even though it supplies no code.
		evm.intraBlockState.MarkAddressAccess(target, false)
		return accounts.EmptyCode, nil
	}
	return evm.intraBlockState.ResolveCode(target, false)
}

// runPrecompile puts the output of a precompile that can append it into the buffer a RETURN of the
// callee frame would use. At the top level only identity does: the input there can be the previous
// transaction's output in that buffer, and only the copy of identity is safe when output and input overlap.
func (evm *EVM) runPrecompile(p PrecompiledContract, input []byte, gas mdgas.MdGas, tracer *tracing.Hooks) ([]byte, mdgas.MdGas, error) {
	if limit := evm.precompileGasCap; limit != 0 && p.RequiredGas(input) > uint64(limit) {
		return nil, gas, ErrOutOfGas
	}
	_, identity := p.(*dataCopy)
	var appender outputAppender
	if !identity && evm.depth > 0 {
		if _, stateful := p.(StatefulPrecompiledContract); !stateful {
			appender, _ = p.(outputAppender)
		}
	}
	if identity && len(input) == 0 || !identity && appender == nil {
		return RunPrecompiledContract(p, input, gas, evm.intraBlockState, tracer)
	}
	var size uint64 // an appender's output size is known only after it runs; the cap is checked then
	if identity {
		size = uint64(len(input))
	}
	buf := evm.outputBuffer(evm.depth+1, size)
	if buf == nil {
		return RunPrecompiledContract(p, input, gas, evm.intraBlockState, tracer)
	}
	gasCost := p.RequiredGas(input)
	if gas.Execution < gasCost {
		return nil, gas, ErrOutOfGas
	}
	remaining := gas
	remaining.Execution -= gasCost
	if tracer.HasGasChangeHook() {
		tracer.EmitGasChange(gas, remaining, tracing.GasChangeCallPrecompiledContract)
	}
	if identity {
		*buf = append((*buf)[:0], input...)
		return slices.Clip(*buf), remaining, nil
	}
	out, err := appender.RunAppend((*buf)[:0], input)
	if err == nil && uint64(len(out)) <= maxKeptCallOutput {
		*buf = out
	}
	return slices.Clip(out), remaining, err
}

// callOutputs holds the outputs of nested calls. Only the caller reads an output, and
// only until its next call.
type callOutputs struct {
	byDepth [16][]byte // the output of a nested call at depth, a frame or a precompile
	// lent is the memory of a nested frame whose output was too large for byDepth and
	// was returned without a copy; the next frame takes this memory over.
	lent []byte
}

// EVM is the Ethereum Virtual Machine base object and provides
// the necessary tools to run a contract on the given state with
// the provided context. It should be noted that any error
// generated through any of the calls should be considered a
// revert-state-and-consume-all-gas operation, no checks on
// specific errors should ever be performed. The interpreter makes
// sure that any errors generated are to be considered faulty code.
//
// The EVM is not thread safe.
type EVM struct {
	// Context provides auxiliary blockchain related information
	Context evmtypes.BlockContext
	evmtypes.TxContext
	FrameContext *state.FrameContext
	// TransactionState gives access to the underlying state
	intraBlockState *state.TransactionState

	// table holds the opcode specific handlers
	jt *JumpTable

	// depth is the current call stack
	depth int
	// A top-level Call or creation borrows this buffer from its transaction
	// state for the duration of the call. Other top-level frames get a fresh copy.
	txOutput *[]byte
	outputs  *callOutputs

	// chainConfig contains information about the current chain
	chainConfig *chain.Config
	// chain rules contains the chain rules for the current epoch
	chainRules *chain.Rules
	// virtual machine configuration options used to initialise the
	// evm.
	config Config
	// abort is used to abort the EVM calling operations
	abort            atomic.Bool
	precompileGasCap uint32
	// callGasTemp holds the gas available for the current call. This is needed because the
	// available gas is calculated in gasCall* according to the 63/64 rule and later
	// applied in opCall*.
	callGasTemp uint64
	// trace holds the from and to addresses of the transaction's frames, for the trace index. It is allocated
	// once and reused: its sets are nil while the frames are not recorded, and a reset for a system call clears them.
	trace *traceAddresses
	// precompiles is the active set: resolved from the chain rules on reset,
	// replaced wholesale by SetPrecompiles for state-override RPC calls.
	precompiles PrecompiledContracts

	readOnly   bool // Whether to throw on stateful modifications
	pure       bool
	returnData []byte // Last CALL's return data for subsequent reuse

	spareFrame  *CallContext // a finished nested frame's context, see putCallContext
	frameStacks *frameStacks // operand stacks of the active frames, from frameStacksPool
	// jumpDests keeps the shared-cache bitmaps of finished nested frames, so a later frame with
	// the same code skips the shared cache. At most maxJumpDests entries.
	jumpDests map[accounts.CodeHash]bitvec
}

// evmSizeClass is the Go allocation size class EVM fills. A field added here
// either packs into existing padding or bumps this const, and bumping it is the
// expected answer to growth someone meant.
// TestEVMFitsItsSizeClass is therefore a tripwire for the growth nobody meant,
// not a budget — a build-time assert would also fire in every package that
// grows an embedded type such as evmtypes.BlockContext.
const evmSizeClass = 512

// ZeroUnpricedBaseFee returns blockCtx with the base fee dropped for a call that
// skips the fee checks and puts no price on gas, so that its fee cap is never
// below the base fee. Call it before building the EVM, as ZeroUnpricedBlobBaseFee
// is called for the blob fee.
func ZeroUnpricedBaseFee(blockCtx evmtypes.BlockContext, txCtx evmtypes.TxContext, vmConfig Config) evmtypes.BlockContext {
	if vmConfig.NoBaseFee && txCtx.GasPrice.IsZero() {
		blockCtx.BaseFee = uint256.Int{}
	}
	return blockCtx
}

// NewEVM returns an EVM that can be reused with its reset methods.
// Execution and resets require exclusive access. Cancel and Cancelled may run concurrently.
func NewEVM(blockCtx evmtypes.BlockContext, txCtx evmtypes.TxContext, ts *state.TransactionState, chainConfig *chain.Config, vmConfig Config) *EVM {
	evm := &EVM{
		Context:         blockCtx,
		TxContext:       txCtx,
		intraBlockState: ts,
		config:          vmConfig,
		chainConfig:     chainConfig,
		chainRules:      blockCtx.Rules(chainConfig),
	}
	evm.jt = jumpTable(evm.chainRules, vmConfig)
	evm.precompiles = Precompiles(evm.chainRules)

	return evm
}

// Reset prepares the EVM for a new transaction and clears cancellation.
func (evm *EVM) Reset(txCtx evmtypes.TxContext, ts *state.TransactionState) {
	evm.TxContext = txCtx
	evm.intraBlockState = ts

	evm.abort.Store(false)
}

// RecordTraceAddresses records the from and to addresses of the transaction's frames
// until TakeTraceAddresses, ResetForSystemCall or ResetBetweenBlocks.
func (evm *EVM) RecordTraceAddresses() {
	if evm.trace == nil {
		evm.trace = &traceAddresses{}
	}
	*evm.trace = traceAddresses{froms: map[accounts.Address]struct{}{}, tos: map[accounts.Address]struct{}{}}
}

// TakeTraceAddresses hands over the recorded sets and stops recording.
func (evm *EVM) TakeTraceAddresses() (froms, tos map[accounts.Address]struct{}) {
	if !evm.recordsTraceAddresses() {
		return nil, nil
	}
	froms, tos = evm.trace.froms, evm.trace.tos
	evm.trace.froms, evm.trace.tos = nil, nil
	return froms, tos
}

func (evm *EVM) recordsTraceAddresses() bool { return evm.trace != nil && evm.trace.froms != nil }

// TraceFrame records a frame entry for the trace index.
func (evm *EVM) TraceFrame(from, to accounts.Address) {
	if evm.recordsTraceAddresses() {
		addTraceAddress(evm.trace.froms, &evm.trace.recentFroms, from)
		addTraceAddress(evm.trace.tos, &evm.trace.recentTos, to)
	}
}

type traceAddresses struct {
	froms, tos map[accounts.Address]struct{}
	// recentFroms and recentTos hold the last two addresses put in each set, so calls that go back and forth
	// between the same contracts skip the map writes. NilAddress marks an empty slot.
	recentFroms, recentTos [2]accounts.Address
}

func addTraceAddress(set map[accounts.Address]struct{}, recent *[2]accounts.Address, a accounts.Address) {
	if a == recent[0] || a == recent[1] {
		return
	}
	set[a] = struct{}{}
	recent[0], recent[1] = a, recent[0]
}

// ResetBetweenBlocks prepares the EVM for new work and clears cancellation.
func (evm *EVM) ResetBetweenBlocks(blockCtx evmtypes.BlockContext, txCtx evmtypes.TxContext, ts *state.TransactionState, vmConfig Config, chainRules *chain.Rules) {
	evm.ResetForSystemCall(blockCtx, txCtx, ts, vmConfig, chainRules)
	evm.abort.Store(false)
}

// ResetForSystemCall prepares the EVM for another system call while preserving
// cancellation. System calls within a task share that task's cancellation state.
func (evm *EVM) ResetForSystemCall(blockCtx evmtypes.BlockContext, txCtx evmtypes.TxContext, ts *state.TransactionState, vmConfig Config, chainRules *chain.Rules) {
	evm.Context = blockCtx
	evm.TxContext = txCtx
	evm.intraBlockState = ts
	evm.config = vmConfig
	evm.chainRules = chainRules
	if evm.trace != nil {
		evm.trace.froms, evm.trace.tos = nil, nil
	}

	evm.depth = 0
	evm.returnData = nil
	evm.jt = jumpTable(chainRules, vmConfig)
	evm.precompiles = Precompiles(chainRules)
}

// Cancel requests cancellation without waiting for execution to stop.
// It is safe to call concurrently and more than once.
func (evm *EVM) Cancel() { evm.abort.Store(true) }

// Cancelled reports whether cancellation is currently requested.
func (evm *EVM) Cancelled() bool { return evm.abort.Load() }

func (evm *EVM) burnFailedCallGas(gas mdgas.MdGas) mdgas.MdGas {
	left := mdgas.MdGas{State: gas.State}
	evm.config.Tracer.EmitGasChange(gas, left, tracing.GasChangeCallFailedExecution)
	return left
}

func (evm *EVM) handleFrameRevert(gasRemaining *mdgas.MdGas, gasUsed *mdgas.MdGasUsage, err error, snapshot int, entryStateReservoir uint64) {
	evm.intraBlockState.RevertToSnapshot(snapshot, err)
	tracer := evm.config.Tracer
	gasTracing := tracer.HasGasChangeHook()
	if evm.chainRules.IsAmsterdam {
		var old mdgas.MdGas
		if gasTracing {
			old = *gasRemaining
		}
		gasRemaining.Execution += gasUsed.StateSpill
		gasRemaining.State = entryStateReservoir
		gasUsed.State = 0
		gasUsed.StateSpill = 0
		if gasTracing && old != *gasRemaining {
			tracer.EmitGasChange(old, *gasRemaining, tracing.GasChangeRefundRevertedState)
		}
	}
	if err != ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		*gasRemaining = evm.burnFailedCallGas(*gasRemaining)
	}
}

// deriveFrameExecutionGasUsed derives the execution-gas component of a frame's
// gasUsed from the total gas it received (inputTotal), the total left over
// at exit (gasRemainingTotal), and the frame's signed net state-gas usage.
//
// Execution = (input − leftover) − state. Computed in uint64 modular
// arithmetic: a negative stateGasUsed becomes a large uint64 via the cast,
// and subtracting it wraps mod 2^64 into the correct positive sum. Safe at
// any gas magnitude.
func deriveFrameExecutionGasUsed(inputTotal, gasRemainingTotal uint64, stateGasUsed int64) uint64 {
	return inputTotal - gasRemainingTotal - uint64(stateGasUsed)
}

// CallGasTemp returns the callGasTemp for the EVM
func (evm *EVM) CallGasTemp() uint64 {
	return evm.callGasTemp
}

// SetCallGasTemp sets the callGasTemp for the EVM
func (evm *EVM) SetCallGasTemp(gas uint64) {
	evm.callGasTemp = gas
}

func isSystemCall(caller accounts.Address) bool {
	return caller == params.SystemAddress
}

func (evm *EVM) SetPrecompileGasCap(gas uint32) {
	evm.precompileGasCap = gas
}

// SetPrecompiles replaces the active set for state-override RPC calls. The
// next ResetBetweenBlocks restores the chain's own set. A nil map means the
// chain's own set; pass an empty non-nil map to disable every precompile.
func (evm *EVM) SetPrecompiles(precompiles PrecompiledContracts) {
	if precompiles == nil {
		precompiles = Precompiles(evm.chainRules)
	}
	evm.precompiles = precompiles
}

// Call executes the contract associated with the addr with the given input as
// parameters. It also handles any necessary value transfer required and takes
// the necessary steps to create accounts and reverses the state in case of an
// execution error or failed value transfer.
func (evm *EVM) Call(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int, bailout bool) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	return evm.call(caller, addr, input, gas, value, bailout, nil)
}

// call is Call for opCall, which passes its frame's memo of the last callee.
func (evm *EVM) call(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int, bailout bool, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	var f callFrame
	ret, gasRemaining, gasUsed, err = evm.beginCall(&f, caller, addr, input, gas, value, bailout, memo)
	return evm.runCall(&f, ret, gasRemaining, gasUsed, err)
}

// beginCall runs a CALL up to the callee's code. When the callee has code, it sets f.enter and the
// caller runs f.contract, then endCall; otherwise the results are final.
func (evm *EVM) beginCall(f *callFrame, caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int, bailout bool, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	f.typ, f.depth, f.caller, f.addr, f.gas = CALL, evm.depth, caller, addr, gas
	f.snapshotTaken, f.enter, f.child = false, false, nil
	if evm.abort.Load() {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, nil
	}

	depth := f.depth
	if depth == 0 {
		evm.txOutput = evm.intraBlockState.TxOutputBuffer()
	}
	gasRemaining = gas

	tracer := evm.Config().Tracer
	f.gasTracing = evm.callTracingEnabled()
	// One defer, so the compiler can open-code it despite the many returns.
	defer func() {
		if !f.enter {
			evm.closeCall(f, ret, &gasRemaining, &gasUsed, err)
		}
	}()

	repeat := memo != nil && memo.addr == addr && !memo.code.Hash.IsNil()
	var p PrecompiledContract
	var isPrecompile bool
	var code accounts.Code
	if repeat {
		code = memo.code
	} else if p, isPrecompile = evm.precompile(addr); !isPrecompile {
		code, err = evm.resolveCallCode(addr)
		if err != nil {
			f.gasTracing = false
			return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}

	// Invoke tracer hooks that signal entering/exiting a call frame
	evm.enterFrame(f.gasTracing, depth, CALL, caller, addr, isPrecompile, input, gas, value, code.Bytes)

	// BAL: record address access even if call fails due to gas/call depth/insufficient balance
	evm.intraBlockState.MarkAddressAccess(addr, false)

	if evm.config.NoRecursion && depth > 0 {
		return nil, gasRemaining, mdgas.MdGasUsage{}, nil
	}
	// Fail if we're trying to execute above the call depth limit
	if depth > int(params.CallCreateDepth) {
		return nil, gasRemaining, mdgas.MdGasUsage{}, ErrDepth
	}
	syscall := isSystemCall(caller)

	// Fail if we're trying to transfer more than the available balance.
	// Skip the check for zero-value calls, matching geth's short-circuit.
	if !value.IsZero() && !bailout {
		canTransfer, err := evm.Context.CanTransfer(evm.intraBlockState, caller, value)
		if err != nil {
			return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, err
		}
		if !canTransfer {
			return nil, gasRemaining, mdgas.MdGasUsage{}, ErrInsufficientBalance
		}
	}

	if evm.IsProtocolVerifier(addr) {
		return nil, evm.burnFailedCallGas(gas), gasUsed, ErrProtocolVerifierCall
	}
	f.snapshot = evm.intraBlockState.PushSnapshot()
	f.snapshotTaken = true

	exist, err := evm.intraBlockState.Exist(addr)
	if err != nil {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if !exist {
		// Under EIP-161, a zero-value CALL to a non-existent
		// non-precompile account short-circuits as a no-op instead of
		// creating the account. This also preserves the EIP-4788
		// beacon-root syscall's "no-op when not deployed" semantics at
		// the fork-transition block, before the contract is deployed.
		if !isPrecompile && evm.chainRules.IsEIP161Enabled() && value.IsZero() {
			return nil, gasRemaining, mdgas.MdGasUsage{}, nil
		}
		if err := evm.intraBlockState.CreateAccount(addr, false); err != nil {
			return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}
	// System calls skip Transfer (and, outside AuRa, TouchAccount) to avoid
	// spurious balance reads on the caller that would pollute the
	// Block Access List (EIP-7928). The touch is still needed so
	// AuRa/Gnosis keeps the empty system account in the PMT.
	if syscall && value.IsZero() {
		if evm.chainRules.IsAura {
			if err := evm.intraBlockState.TouchAccount(caller); err != nil {
				return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
		}
	} else if !value.IsZero() || code.Len() == 0 {
		// The Transfer of a zero-value call to an account with code is a no-op: such an account is not EIP-161 empty.
		if err := evm.Context.Transfer(evm.intraBlockState, caller, addr, value, bailout, evm.chainRules); err != nil {
			return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}

	switch {
	case isPrecompile:
		ret, gasRemaining, err = evm.runPrecompile(p, input, gasRemaining, tracer)
	case code.Len() > 0:
		// Initialise a new contract and set the code that is to be used by the EVM.
		// The contract is a scoped environment for this execution context only.
		f.enterCode(Contract{caller: caller, addr: addr, value: value, Code: code.Bytes, CodeHash: code.Hash}, input, false)
		return nil, gasRemaining, gasUsed, nil
	}
	err = evm.settleCall(f, &gasRemaining, &gasUsed, err)
	return ret, gasRemaining, gasUsed, err
}

// CallCode executes the contract associated with the addr with the given input
// as parameters. It also handles any necessary value transfer required and takes
// the necessary steps to create accounts and reverses the state in case of an
// execution error or failed value transfer.
//
// CallCode differs from Call in the sense that it executes the given address'
// code with the caller as context.
func (evm *EVM) CallCode(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	return evm.callCode(caller, addr, input, gas, value, nil)
}

// callCode is CallCode for opCallCode, which passes its frame's memo of the last callee.
func (evm *EVM) callCode(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	var f callFrame
	ret, gasRemaining, gasUsed, err = evm.beginCallCode(&f, caller, addr, input, gas, value, memo)
	return evm.runCall(&f, ret, gasRemaining, gasUsed, err)
}

func (evm *EVM) beginCallCode(f *callFrame, caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, value uint256.Int, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	f.typ, f.depth, f.caller, f.addr, f.gas = CALLCODE, evm.depth, caller, addr, gas
	f.snapshotTaken, f.enter, f.child = false, false, nil
	if evm.abort.Load() {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, nil
	}

	depth := f.depth
	gasRemaining = gas
	tracer := evm.Config().Tracer
	f.gasTracing = evm.callTracingEnabled()
	defer func() {
		if !f.enter {
			evm.closeCall(f, ret, &gasRemaining, &gasUsed, err)
		}
	}()

	code, repeat := memo.codeOf(addr)
	var p PrecompiledContract
	var isPrecompile bool
	if !repeat {
		if p, isPrecompile = evm.precompile(addr); !isPrecompile {
			code, err = evm.resolveCallCode(addr)
			if err != nil {
				f.gasTracing = false
				return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
		}
	}
	evm.enterFrame(f.gasTracing, depth, CALLCODE, caller, addr, isPrecompile, input, gas, value, code.Bytes)
	evm.intraBlockState.MarkAddressAccess(addr, false)

	if evm.config.NoRecursion && depth > 0 {
		return nil, gasRemaining, mdgas.MdGasUsage{}, nil
	}
	if depth > int(params.CallCreateDepth) {
		return nil, gasRemaining, mdgas.MdGasUsage{}, ErrDepth
	}
	if !value.IsZero() {
		canTransfer, err := evm.Context.CanTransfer(evm.intraBlockState, caller, value)
		if err != nil {
			return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, err
		}
		if !canTransfer {
			return nil, gasRemaining, mdgas.MdGasUsage{}, ErrInsufficientBalance
		}
	}

	if evm.IsProtocolVerifier(addr) {
		return nil, evm.burnFailedCallGas(gas), gasUsed, ErrProtocolVerifierCall
	}
	f.snapshot = evm.intraBlockState.PushSnapshot()
	f.snapshotTaken = true

	switch {
	case isPrecompile:
		ret, gasRemaining, err = evm.runPrecompile(p, input, gasRemaining, tracer)
	case code.Len() > 0:
		f.enterCode(Contract{caller: caller, addr: caller, value: value, Code: code.Bytes, CodeHash: code.Hash}, input, false)
		return nil, gasRemaining, gasUsed, nil
	}
	err = evm.settleCall(f, &gasRemaining, &gasUsed, err)
	return ret, gasRemaining, gasUsed, err
}

// DelegateCall executes the contract associated with the addr with the given input
// as parameters. It reverses the state in case of an execution error.
//
// DelegateCall differs from CallCode in the sense that it executes the given address'
// code with the caller as context and the caller is set to the caller of the caller.
func (evm *EVM) DelegateCall(caller accounts.Address, callerAddress accounts.Address, addr accounts.Address, input []byte, value uint256.Int, gas mdgas.MdGas) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	return evm.delegateCall(caller, callerAddress, addr, input, value, gas, nil)
}

// delegateCall is DelegateCall for opDelegateCall, which passes its frame's memo of the last callee.
func (evm *EVM) delegateCall(caller accounts.Address, callerAddress accounts.Address, addr accounts.Address, input []byte, value uint256.Int, gas mdgas.MdGas, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	var f callFrame
	ret, gasRemaining, gasUsed, err = evm.beginDelegateCall(&f, caller, callerAddress, addr, input, value, gas, memo)
	return evm.runCall(&f, ret, gasRemaining, gasUsed, err)
}

func (evm *EVM) beginDelegateCall(f *callFrame, caller accounts.Address, callerAddress accounts.Address, addr accounts.Address, input []byte, value uint256.Int, gas mdgas.MdGas, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	f.typ, f.depth, f.caller, f.addr, f.gas = DELEGATECALL, evm.depth, caller, addr, gas
	f.snapshotTaken, f.enter, f.child = false, false, nil
	if evm.abort.Load() {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, nil
	}

	depth := f.depth
	gasRemaining = gas
	tracer := evm.Config().Tracer
	f.gasTracing = evm.callTracingEnabled()
	defer func() {
		if !f.enter {
			evm.closeCall(f, ret, &gasRemaining, &gasUsed, err)
		}
	}()

	code, repeat := memo.codeOf(addr)
	var p PrecompiledContract
	var isPrecompile bool
	if !repeat {
		if p, isPrecompile = evm.precompile(addr); !isPrecompile {
			code, err = evm.resolveCallCode(addr)
			if err != nil {
				f.gasTracing = false
				return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
		}
	}
	evm.enterFrame(f.gasTracing, depth, DELEGATECALL, caller, addr, isPrecompile, input, gas, value, code.Bytes)
	evm.intraBlockState.MarkAddressAccess(addr, false)

	if evm.config.NoRecursion && depth > 0 {
		return nil, gasRemaining, mdgas.MdGasUsage{}, nil
	}
	if depth > int(params.CallCreateDepth) {
		return nil, gasRemaining, mdgas.MdGasUsage{}, ErrDepth
	}

	if evm.IsProtocolVerifier(addr) {
		return nil, evm.burnFailedCallGas(gas), gasUsed, ErrProtocolVerifierCall
	}
	f.snapshot = evm.intraBlockState.PushSnapshot()
	f.snapshotTaken = true

	switch {
	case isPrecompile:
		ret, gasRemaining, err = evm.runPrecompile(p, input, gasRemaining, tracer)
	case code.Len() > 0:
		f.enterCode(Contract{caller: callerAddress, addr: caller, value: value, Code: code.Bytes, CodeHash: code.Hash}, input, false)
		return nil, gasRemaining, gasUsed, nil
	}
	err = evm.settleCall(f, &gasRemaining, &gasUsed, err)
	return ret, gasRemaining, gasUsed, err
}

// StaticCall executes the contract associated with the addr with the given input
// as parameters while disallowing any modifications to the state during the call.
// Opcodes that attempt to perform such modifications will result in exceptions
// instead of performing the modifications.
func (evm *EVM) StaticCall(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	return evm.staticCall(caller, addr, input, gas, nil)
}

// staticCall is StaticCall for opStaticCall, which passes its frame's memo of the last callee.
func (evm *EVM) staticCall(caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	var f callFrame
	ret, gasRemaining, gasUsed, err = evm.beginStaticCall(&f, caller, addr, input, gas, memo)
	return evm.runCall(&f, ret, gasRemaining, gasUsed, err)
}

func (evm *EVM) beginStaticCall(f *callFrame, caller accounts.Address, addr accounts.Address, input []byte, gas mdgas.MdGas, memo *calleeMemo) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	f.typ, f.depth, f.caller, f.addr, f.gas = STATICCALL, evm.depth, caller, addr, gas
	f.snapshotTaken, f.enter, f.child = false, false, nil
	if evm.abort.Load() {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, nil
	}

	depth := f.depth
	gasRemaining = gas
	tracer := evm.Config().Tracer
	f.gasTracing = evm.callTracingEnabled()
	defer func() {
		if !f.enter {
			evm.closeCall(f, ret, &gasRemaining, &gasUsed, err)
		}
	}()

	code, repeat := memo.codeOf(addr)
	var p PrecompiledContract
	var isPrecompile bool
	if !repeat {
		if p, isPrecompile = evm.precompile(addr); !isPrecompile {
			code, err = evm.resolveCallCode(addr)
			if err != nil {
				f.gasTracing = false
				return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
		}
	}
	evm.enterFrame(f.gasTracing, depth, STATICCALL, caller, addr, isPrecompile, input, gas, uint256.Int{}, code.Bytes)
	evm.intraBlockState.MarkAddressAccess(addr, false)

	if evm.config.NoRecursion && depth > 0 {
		return nil, gasRemaining, mdgas.MdGasUsage{}, nil
	}
	if depth > int(params.CallCreateDepth) {
		return nil, gasRemaining, mdgas.MdGasUsage{}, ErrDepth
	}

	if evm.IsProtocolVerifier(addr) {
		return nil, evm.burnFailedCallGas(gas), gasUsed, ErrProtocolVerifierCall
	}
	f.snapshot = evm.intraBlockState.PushSnapshot()
	f.snapshotTaken = true

	// Trigger a touch on the callee so EIP-161 state clearing applies to
	// empty accounts (matters on test networks; on Mainnet all empties are
	// gone by Byzantium). Use TouchAccount rather than AddBalance(0): the
	// latter has a serial-mode shortcut for the RIPEMD-160 precompile
	// (special-snowflake balance-increase path) that bypasses
	// GetOrNewStateObject. Without loading the account the FinalizeTx
	// "exists in dirties but not stateObjects → skip" branch fires and
	// the touch never reaches state-clearing — diverging from
	// CALL's behavior, which loads the account via Exist() before the
	// zero-value Transfer. Affects ethereum/tests RevertPrecompiledTouch_d3.
	if err := evm.intraBlockState.TouchAccount(addr); err != nil {
		return nil, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}

	switch {
	case isPrecompile:
		ret, gasRemaining, err = evm.runPrecompile(p, input, gasRemaining, tracer)
	case code.Len() > 0:
		f.enterCode(Contract{caller: caller, addr: addr, Code: code.Bytes, CodeHash: code.Hash}, input, true)
		return nil, gasRemaining, gasUsed, nil
	}
	err = evm.settleCall(f, &gasRemaining, &gasUsed, err)
	return ret, gasRemaining, gasUsed, err
}

// callFrame is a CALL, CALLCODE, DELEGATECALL or STATICCALL from its begin function to endCall.
type callFrame struct {
	typ           OpCode
	depth         int
	caller        accounts.Address
	addr          accounts.Address
	gas           mdgas.MdGas
	snapshot      int
	snapshotTaken bool
	gasTracing    bool
	enter         bool // the callee has code: the caller runs contract and then calls endCall
	readOnly      bool
	contract      Contract
	input         []byte

	// Set when the frame runs in its caller's loop.
	parent          *CallContext
	child           *CallContext
	retOffset       uint64
	retSize         uint64
	restoreReadonly bool
}

func (f *callFrame) enterCode(contract Contract, input []byte, readOnly bool) {
	f.contract, f.input, f.readOnly, f.enter = contract, input, readOnly, true
}

// runCall finishes a call that its begin function started, running the callee's code if it has any.
func (evm *EVM) runCall(f *callFrame, ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	if !f.enter {
		return ret, gasRemaining, gasUsed, err
	}
	ret, gasRemaining, gasUsed, err = evm.Run(f.contract, f.gas, f.input, f.readOnly)
	return evm.endCall(f, ret, gasRemaining, gasUsed, err)
}

// runFrame is runCall for the top frame, which the callee's own calls may move in memory.
func (evm *EVM) runFrame() ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	i := len(evm.frameStacks.frames) - 1
	f := &evm.frameStacks.frames[i]
	ret, gasRemaining, gasUsed, err := evm.Run(f.contract, f.gas, f.input, f.readOnly)
	return evm.endCall(&evm.frameStacks.frames[i], ret, gasRemaining, gasUsed, err)
}

// endCall finishes a call after the callee's code ran: settleCall and closeCall, without the calls.
func (evm *EVM) endCall(f *callFrame, ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	if err == nil && f.typ == CALL && f.depth == 0 {
		err = evm.commitPendingDelegations()
	}
	if err != nil || evm.config.RestoreState {
		evm.handleFrameRevert(&gasRemaining, &gasUsed, err, f.snapshot, f.gas.State)
	}
	if f.typ == CALL && f.depth == 0 {
		evm.txOutput = nil
	}
	evm.intraBlockState.PopSnapshot(f.snapshot) // a callee with code runs after the snapshot
	gasUsed.Execution = deriveFrameExecutionGasUsed(f.gas.Total(), gasRemaining.Total(), gasUsed.State)
	if f.gasTracing {
		evm.captureEnd(f.depth, f.typ, f.caller, f.addr, gasRemaining, gasUsed, ret, err)
	}
	return ret, gasRemaining, gasUsed, err
}

func (evm *EVM) settleCall(f *callFrame, gasRemaining *mdgas.MdGas, gasUsed *mdgas.MdGasUsage, err error) error {
	if err == nil && f.typ == CALL && f.depth == 0 {
		err = evm.commitPendingDelegations()
	}
	// When an error was returned by the EVM or when setting the creation code
	// above we revert to the snapshot and consume any gas remaining. Additionally
	// when we're in Homestead this also counts for code storage gas errors.
	if err != nil || evm.config.RestoreState {
		evm.handleFrameRevert(gasRemaining, gasUsed, err, f.snapshot, f.gas.State)
	}
	return err
}

func (evm *EVM) closeCall(f *callFrame, ret []byte, gasRemaining *mdgas.MdGas, gasUsed *mdgas.MdGasUsage, err error) {
	if f.typ == CALL && f.depth == 0 {
		evm.txOutput = nil
	}
	if f.snapshotTaken {
		evm.intraBlockState.PopSnapshot(f.snapshot)
	}
	gasUsed.Execution = deriveFrameExecutionGasUsed(f.gas.Total(), gasRemaining.Total(), gasUsed.State)
	if f.gasTracing {
		evm.captureEnd(f.depth, f.typ, f.caller, f.addr, *gasRemaining, *gasUsed, ret, err)
	}
}

type codeAndHash struct {
	code []byte
	hash accounts.CodeHash
}

func (c *codeAndHash) Hash() accounts.CodeHash {
	if c.hash.IsZero() {
		c.hash = accounts.NewCode(c.code).Hash
	}
	return c.hash
}

type createPreparation struct {
	callerNonce          uint64
	chargeNewAccount     bool
	incrementCallerNonce bool
}

// CreateWithNonce is Create at the address of the caller's nonce, without reading or
// incrementing that nonce: the caller is charged at validation.
func (evm *EVM) CreateWithNonce(caller accounts.Address, code []byte, gas mdgas.MdGas, endowment uint256.Int, nonce uint64, bailout bool) (ret []byte, contractAddr accounts.Address, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	contractAddr = accounts.InternAddress(types.CreateAddress(caller.Value(), nonce))
	return evm.create(caller, &codeAndHash{code: code}, gas, endowment, contractAddr, CREATE, false /* incrementNonce */, bailout)
}

func (evm *EVM) prepareCreate(caller accounts.Address, address accounts.Address, value uint256.Int, incrementNonce bool, bailout bool, nested bool) (createPreparation, error) {
	var preparation createPreparation
	var err error
	if evm.depth > int(params.CallCreateDepth) {
		return preparation, ErrDepth
	}
	if !bailout {
		canTransfer, err := evm.Context.CanTransfer(evm.intraBlockState, caller, value)
		if err != nil {
			return preparation, err
		}
		if !canTransfer {
			return preparation, ErrInsufficientBalance
		}
	}
	if incrementNonce {
		preparation.callerNonce, err = evm.intraBlockState.GetNonce(caller)
		if err != nil {
			return preparation, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		if preparation.callerNonce+1 < preparation.callerNonce {
			return preparation, ErrNonceUintOverflow
		}
		if nested {
			preparation.incrementCallerNonce = true
		} else if err := evm.intraBlockState.SetNonce(caller, preparation.callerNonce+1, tracing.NonceChangeContractCreator); err != nil {
			return preparation, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}
	if evm.chainRules.IsBerlin {
		evm.intraBlockState.AddAddressToAccessList(address)
	}
	evm.intraBlockState.MarkAddressAccess(address, false)
	if evm.chainRules.IsAmsterdam && nested {
		preparation.chargeNewAccount, err = evm.intraBlockState.Empty(address)
		if err != nil {
			return preparation, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}
	return preparation, nil
}

func (evm *EVM) hasCreateCollision(address accounts.Address) (bool, error) {
	// An absent account has no nonce or code.
	if exists, err := evm.intraBlockState.Exist(address); err != nil || !exists {
		return false, err
	}
	targetCodeHash, err := evm.intraBlockState.GetCodeHash(address)
	if err != nil {
		return false, err
	}
	targetNonce, err := evm.intraBlockState.GetNonce(address)
	if err != nil {
		return false, err
	}
	return targetNonce != 0 || !targetCodeHash.IsEmpty(), nil
}

// create creates a new contract using code as deployment code.
func (evm *EVM) create(caller accounts.Address, codeAndHash *codeAndHash, gas mdgas.MdGas, value uint256.Int, address accounts.Address, typ OpCode, incrementNonce bool, bailout bool) ([]byte, accounts.Address, mdgas.MdGas, mdgas.MdGasUsage, error) {
	return evm.createWithPreparation(caller, codeAndHash, gas, value, address, typ, incrementNonce, bailout, nil)
}

func (evm *EVM) createPrepared(caller accounts.Address, codeAndHash *codeAndHash, gas mdgas.MdGas, value uint256.Int, address accounts.Address, typ OpCode, preparation createPreparation) ([]byte, accounts.Address, mdgas.MdGas, mdgas.MdGasUsage, error) {
	return evm.createWithPreparation(caller, codeAndHash, gas, value, address, typ, false, false, &preparation)
}

func (evm *EVM) createWithPreparation(caller accounts.Address, codeAndHash *codeAndHash, gas mdgas.MdGas, value uint256.Int, address accounts.Address, typ OpCode, incrementNonce bool, bailout bool, preparation *createPreparation) (ret []byte, createAddress accounts.Address, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	gasRemaining = gas
	// With EIP-3860, nested creations select the replacement when calculating
	// the initcode charge, before gas is forwarded to the constructor.
	if override := evm.config.OverrideInitCode; override != nil && (preparation == nil || !evm.config.HasEip3860(evm.chainRules)) {
		if replacement, matched := override(address); matched {
			codeAndHash.code = replacement
			codeAndHash.hash = accounts.NilCodeHash
		}
	}

	depth := evm.depth
	if depth == 0 {
		evm.txOutput = evm.intraBlockState.TxOutputBuffer()
	}
	inputTotal := gas.Total()
	tracer := evm.Config().Tracer
	gasTracing := evm.callTracingEnabled()
	var (
		snapshot      int
		snapshotTaken bool
	)
	defer func() {
		if depth == 0 {
			evm.txOutput = nil
		}
		if snapshotTaken {
			evm.intraBlockState.PopSnapshot(snapshot)
		}
		gasUsed.Execution = deriveFrameExecutionGasUsed(inputTotal, gasRemaining.Total(), gasUsed.State)
		if gasTracing {
			evm.captureEnd(depth, typ, caller, address, gasRemaining, gasUsed, ret, err)
		}
	}()

	evm.enterFrame(gasTracing, depth, typ, caller, address, false, codeAndHash.code, gas, value, nil)

	if preparation == nil {
		var prepared createPreparation
		prepared, err = evm.prepareCreate(caller, address, value, incrementNonce, bailout, false)
		if err != nil {
			if err != ErrDepth && err != ErrInsufficientBalance && err != ErrNonceUintOverflow { //nolint:errorlint // intentional bare sentinel check
				gasRemaining = mdgas.MdGas{}
			}
			return
		}
		preparation = &prepared
	}
	if preparation.incrementCallerNonce {
		if err = evm.intraBlockState.SetNonce(caller, preparation.callerNonce+1, tracing.NonceChangeContractCreator); err != nil {
			gasRemaining = mdgas.MdGas{}
			err = fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			return
		}
	}
	var collision bool
	collision, err = evm.hasCreateCollision(address)
	if err != nil {
		gasRemaining = mdgas.MdGas{}
		err = fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		return
	}
	if collision {
		err = ErrContractAddressCollision
		gasRemaining = evm.burnFailedCallGas(gasRemaining)
		return nil, accounts.NilAddress, gasRemaining, mdgas.MdGasUsage{}, err
	}
	// Create a new account on the state
	snapshot = evm.intraBlockState.PushSnapshot()
	snapshotTaken = true

	if err := evm.intraBlockState.CreateAccount(address, true); err != nil {
		return nil, accounts.NilAddress, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if evm.chainRules.IsEIP161Enabled() {
		if err := evm.intraBlockState.SetNonce(address, 1, tracing.NonceChangeNewContract); err != nil {
			return nil, accounts.NilAddress, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}
	if err := evm.Context.Transfer(evm.intraBlockState, caller, address, value, bailout, evm.chainRules); err != nil {
		return nil, accounts.NilAddress, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}

	// Initialise a new contract and set the code that is to be used by the EVM.
	// The contract is a scoped environment for this execution context only.
	contract := Contract{
		caller:     caller,
		addr:       address,
		value:      value,
		Code:       codeAndHash.code,
		CodeHash:   codeAndHash.hash,
		isInitCode: true,
	}

	if evm.config.NoRecursion && depth > 0 {
		return nil, address, gasRemaining, mdgas.MdGasUsage{}, nil
	}

	ret, gasRemaining, gasUsed, err = evm.Run(contract, gasRemaining, nil, false)

	// EIP-170: Contract code size limit
	if err == nil {
		err = CheckMaxCodeSize(len(ret), evm.chainRules)
	}
	// Reject code starting with 0xEF if EIP-3541 is enabled.
	if err == nil && evm.chainRules.IsLondon && len(ret) >= 1 && ret[0] == 0xEF {
		err = ErrInvalidCode
	}
	// If the contract creation ran successfully and no errors were returned,
	// calculate the gas required to store the code. If the code could not
	// be stored due to not enough gas, set an error when we're in Homestead and let it be handled
	// by the error checking condition below.
	if err == nil {
		// EIP-8037: GAS_CODE_DEPOSIT = cpsb/byte (state) + 6*ceil(len/32) (execution)
		// Pre-Amsterdam: GAS_CODE_DEPOSIT = 200/byte (execution only)
		var executionGas uint64
		if evm.chainRules.IsAmsterdam {
			executionGas = params.Keccak256WordGas * ToWordSize(uint64(len(ret)))
		} else {
			executionGas = uint64(len(ret)) * params.CreateDataGas
		}
		var gasOK bool
		gasRemaining, _, gasOK = useMdGas(gasRemaining, executionGas, mdgas.ExecutionGas, evm.Config().Tracer, tracing.GasChangeCallCodeStorage)

		var stateGas uint64
		var depositStateSpill uint64
		if gasOK && evm.chainRules.IsAmsterdam {
			stateGas = uint64(len(ret)) * params.CostPerStateByte
			if evm.FrameContext != nil {
				old := gasRemaining
				gasOK = evm.FrameContext.ChargeStateGas(stateGas)
				gasRemaining.State = evm.FrameContext.StateGasLeft()
				if gasOK && tracer.HasGasChangeHook() {
					tracer.EmitGasChange(old, gasRemaining, tracing.GasChangeCallCodeStorage)
				}
			} else {
				gasRemaining, depositStateSpill, gasOK = useMdGas(gasRemaining, stateGas, mdgas.StateGas, evm.Config().Tracer, tracing.GasChangeCallCodeStorage)
			}
		}

		if gasOK {
			if err := evm.intraBlockState.SetCode(address, slices.Clone(ret), tracing.CodeChangeContractCreation); err != nil {
				return nil, accounts.NilAddress, mdgas.MdGas{}, mdgas.MdGasUsage{}, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
			}
			// EIP-8037: post-Run code-deposit state charge counts toward this
			// frame's state-gas usage; its spilled portion propagates so an
			// ancestor revert refills it from the right pool.
			gasUsed.State += int64(stateGas)
			gasUsed.StateSpill += depositStateSpill
		} else {
			// If we run out of gas, we do not store the code: the returned code must be empty.
			ret = []byte{}
			if evm.chainRules.IsHomestead {
				err = ErrCodeStoreOutOfGas
			}
		}
	}

	if err == nil && depth == 0 {
		err = evm.commitPendingDelegations()
	}
	// When an error was returned by the EVM or when setting the creation code
	// above, we revert to the snapshot and consume any gas remaining. Additionally,
	// when we're in Homestead, this also counts for code storage gas errors.
	if err != nil && (evm.chainRules.IsHomestead || err != ErrCodeStoreOutOfGas) { //nolint:errorlint // intentional bare sentinel check
		evm.handleFrameRevert(&gasRemaining, &gasUsed, err, snapshot, gas.State)
	}

	return ret, address, gasRemaining, gasUsed, err
}

// Pending delegations become visible when an ordinary transaction, an EIP-8141 frame,
// or a protocol system call ends successfully.
func (evm *EVM) commitPendingDelegations() error {
	if evm.chainRules.IsBogota {
		if err := evm.intraBlockState.CommitPendingDelegations(); err != nil {
			return fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
	}
	return nil
}

// Create creates a new contract using code as deployment code.
// If salt is non-nil, CREATE2 addressing is used (keccak256(0xff ++ msg.sender ++ salt ++ keccak256(init_code))[12:]);
// otherwise the usual sender-and-nonce-hash is used (CREATE).
// DESCRIBED: docs/programmers_guide/guide.md#nonce
func (evm *EVM) Create(caller accounts.Address, code []byte, gas mdgas.MdGas, endowment uint256.Int, salt *uint256.Int, bailout bool) (ret []byte, contractAddr accounts.Address, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	ch := &codeAndHash{code: code}
	op := CREATE
	if salt != nil {
		op = CREATE2
		contractAddr = accounts.InternAddress(types.CreateAddress2(caller.Value(), salt.Bytes32(), ch.Hash()))
	} else {
		var nonce uint64
		nonce, err = evm.intraBlockState.GetNonce(caller)
		if err != nil {
			return nil, accounts.NilAddress, mdgas.MdGas{}, mdgas.MdGasUsage{}, err
		}
		contractAddr = accounts.InternAddress(types.CreateAddress(caller.Value(), nonce))
	}
	ret, contractAddr, gasRemaining, gasUsed, err = evm.create(caller, ch, gas, endowment, contractAddr, op, true /* incrementNonce */, bailout)
	return
}

// SysCreate is a special (system) contract creation methods for genesis constructors.
// Unlike the normal Create & Create2, it doesn't increment caller's nonce.
func (evm *EVM) SysCreate(caller accounts.Address, code []byte, gas mdgas.MdGas, endowment uint256.Int, contractAddr accounts.Address) (ret []byte, gasRemaining mdgas.MdGas, err error) {
	ret, _, gasRemaining, _, err = evm.create(caller, &codeAndHash{code: code}, gas, endowment, contractAddr, CREATE, false /* incrementNonce */, false)
	return
}

// Config returns the environment's chain configuration
func (evm *EVM) Config() Config {
	return evm.config
}

// ChainConfig returns the environment's chain configuration
func (evm *EVM) ChainConfig() *chain.Config {
	return evm.chainConfig
}

// ChainRules returns the environment's chain rules
func (evm *EVM) ChainRules() *chain.Rules {
	return evm.chainRules
}

// TransactionState returns the EVM's TransactionState
func (evm *EVM) TransactionState() *state.TransactionState {
	return evm.intraBlockState
}

// GetVMContext provides context about the block being executed as well as state
// to the tracers.
func (evm *EVM) GetVMContext() *tracing.VMContext {
	rules := *evm.chainRules
	if rules.ChainID != nil {
		rules.ChainID = rules.ChainID.Clone()
	}
	return &tracing.VMContext{
		Coinbase:         evm.Context.Coinbase,
		BlockNumber:      evm.Context.BlockNumber,
		Time:             evm.Context.Time,
		Random:           evm.Context.PrevRanDao,
		GasPrice:         evm.TxContext.GasPrice,
		ChainConfig:      evm.ChainConfig(),
		TransactionState: evm.TransactionState(),
		Rules:            &rules,
		TxHash:           evm.TxHash,
	}
}

func (evm *EVM) callTracingEnabled() bool {
	tracer := evm.config.Tracer
	return tracer.HasEnterHook() || tracer.HasExitHook() || tracer.HasGasChangeHook() || dbg.TraceTransactionIO
}

func (evm *EVM) traceIO(typ OpCode, caller accounts.Address) bool {
	isCreate := typ == CREATE || typ == CREATE2
	return dbg.TraceTransactionIO && (isCreate || !dbg.TraceInstructions) && (evm.intraBlockState.Trace() || dbg.TraceAccount(caller.Value()))
}

// Frame calls sit below a synthetic transaction root. Opcode depths
// still follow the real EVM stack.
func (evm *EVM) callTraceDepth(depth int) int {
	if evm.FrameContext != nil {
		return depth + 1
	}
	return depth
}

func (evm *EVM) enterFrame(traced bool, depth int, typ OpCode, from, to accounts.Address, precompile bool, input []byte, startGas mdgas.MdGas, value uint256.Int, code []byte) {
	evm.TraceFrame(from, to)
	if traced {
		evm.captureBegin(depth, typ, from, to, precompile, input, startGas, value, code)
	}
}

func (evm *EVM) captureBegin(depth int, typ OpCode, from accounts.Address, to accounts.Address, precompile bool, input []byte, startGas mdgas.MdGas, value uint256.Int, code []byte) {
	if evm.traceIO(typ, from) {
		version := evm.intraBlockState.Version()
		fmt.Printf("%d (%d.%d) %s: %x %x\n", evm.intraBlockState.BlockNumber(), version.TxIndex, version.Incarnation, typ, to, input)
	}
	tracer := evm.Config().Tracer
	initial := startGas
	if evm.FrameContext != nil && depth == 0 {
		initial = evm.FrameContext.Transaction.Frames[evm.FrameContext.Index].Limits
	}
	tracer.EmitEnter(evm.callTraceDepth(depth), byte(typ), from, to, precompile, input, initial, value, code)
	tracer.EmitGasChange(mdgas.MdGas{}, initial, tracing.GasChangeCallInitialBalance)
	if initial != startGas {
		tracer.EmitGasChange(initial, startGas, tracing.GasChangeCallFrameEntry)
	}
}

func (evm *EVM) captureEnd(depth int, typ OpCode, from accounts.Address, to accounts.Address, leftOverGas mdgas.MdGas, gasUsed mdgas.MdGasUsage, ret []byte, err error) {
	tracer := evm.Config().Tracer
	if !tracer.HasExitHook() && !tracer.HasGasChangeHook() && !dbg.TraceTransactionIO {
		return
	}
	if evm.traceIO(typ, from) {
		version := evm.intraBlockState.Version()
		fmt.Printf("%d (%d.%d) RETURN (%s): %x: %x, %d, %v\n", evm.intraBlockState.BlockNumber(), version.TxIndex, version.Incarnation, typ, to, ret, leftOverGas, err)
	}
	if tracer.HasGasChangeHook() && leftOverGas != (mdgas.MdGas{}) {
		tracer.EmitGasChange(leftOverGas, mdgas.MdGas{}, tracing.GasChangeCallLeftOverReturned)
	}
	var reverted bool
	if err != nil {
		reverted = true
	}
	if !evm.chainRules.IsHomestead && errors.Is(err, ErrCodeStoreOutOfGas) {
		reverted = false
	}
	if ctx := evm.FrameContext; ctx != nil && depth == 0 {
		gasUsed.Execution = ctx.Transaction.Frames[ctx.Index].Limits.Execution - leftOverGas.Execution
		gasUsed.State = int64(ctx.Receipts[ctx.Index].GasUsed.State)
		if err != nil {
			gasUsed.State = 0
		}
	}
	tracer.EmitExit(evm.callTraceDepth(depth), ret, gasUsed, VMErrorFromErr(err), reverted)
}
