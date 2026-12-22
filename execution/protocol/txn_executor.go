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

package protocol

import (
	"errors"
	"fmt"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

/*
TxnExecutor applies a single transaction to the current world state.

 1. Compute intrinsic gas and run pre-execution validation (preCheck): nonce,
    sender eligibility, block gas availability, fee caps, transaction gas caps,
    SetCode prerequisites, affordability, intrinsic gas, and initcode size.
    This phase does not mutate state or reserve block gas.
 2. Reserve blob gas and, unless gas bailout is enabled, debit the precomputed
    gas and blob fees (buyGas)
 3. Increment sender nonce
 4. Execute: if contract creation, run initcode and store result as code;
    otherwise, call the recipient
 5. Refund unused gas to the sender; deduct gas used from the block pool
 6. Pay tips to coinbase, burn base fee
*/

var ErrTxnExecutionFailed = errors.New("txn execution failed")

// ErrExecPanic wraps a panic recovered during versioned transition execution. It is an
// infrastructure failure, not a block-validity verdict, so callers route it operationally
// (fail the stage retryably) rather than as ErrInvalidBlock.
var ErrExecPanic = errors.New("transition exec panic")

// nonceError formats lazily: under parallel execution a nonce mismatch is a
// routine re-execution signal whose text is discarded.
type nonceError struct {
	err        error // ErrNonceTooHigh or ErrNonceTooLow
	from       accounts.Address
	txNonce    uint64
	stateNonce uint64
}

func (e *nonceError) Error() string {
	return fmt.Sprintf("%s: address %v, tx: %d state: %d", e.err, e.from, e.txNonce, e.stateNonce)
}

func (e *nonceError) Unwrap() error { return e.err }

type TxnExecutor struct {
	gp                    *GasPool
	msg                   Message
	gasRemaining          mdgas.MdGas
	blockExecutionGasUsed uint64 // Per-tx execution gas for block-level accounting (pre-Amsterdam: same as block gas)
	blockStateGasUsed     uint64 // Per-tx state gas for block-level Bottleneck (EIP-8037)
	txnGasUsed            uint64
	txnGasUsedB4Refunds   uint64 // txnGasUsed before refunds
	gasPrice              *uint256.Int
	feeCap                *uint256.Int
	tipCap                *uint256.Int
	isFree                bool
	value                 uint256.Int
	data                  []byte
	state                 *state.TransactionState
	evm                   *vm.EVM
	mintsValue            bool
	nonceless             bool
	gas                   uint64

	// If true, fee burning and tipping won't happen during transition. Instead, their values will be included in the
	// ExecutionResult, which caller can use the values to update the balance of burner and coinbase account.
	// This is useful during parallel txn execution, where the common account read/write should be minimized.
	noFeeBurnAndTip bool

	chargeSenderAtValidation bool
}

// Message represents a message sent to a contract.
type Message interface {
	From() accounts.Address
	To() accounts.Address

	GasPrice() *uint256.Int
	FeeCap() *uint256.Int
	TipCap() *uint256.Int
	Gas() uint64
	CheckGas() bool
	SkipExecutionGasCap() bool
	BlobGas() uint64
	MaxFeePerBlobGas() *uint256.Int
	Value() *uint256.Int

	Nonce() uint64
	CheckNonce() bool
	CheckTransaction() bool
	Data() []byte
	AccessList() types.AccessList
	BlobHashes() []common.Hash
	Authorizations() []types.Authorization
	Authorities(chainID *uint256.Int) *types.RecoveredAuthorities
	DynamicFeeArgs() bool

	IsFree() bool // service transactions on Gnosis are exempt from EIP-1559 mandatory fees
	SetIsFree(bool)
}

// NewTxnExecutor initialises and returns a new transaction executor.
func NewTxnExecutor(evm *vm.EVM, msg Message, gp *GasPool) *TxnExecutor {
	return &TxnExecutor{
		gp:         gp,
		evm:        evm,
		msg:        msg,
		gasPrice:   msg.GasPrice(),
		feeCap:     msg.FeeCap(),
		tipCap:     msg.TipCap(),
		isFree:     msg.IsFree(),
		value:      *msg.Value(),
		data:       msg.Data(),
		state:      evm.TransactionState(),
		mintsValue: mintsValue(msg),
		nonceless:  nonceless(msg),
		gas:        executionGas(msg, gp, evm.ChainRules().IsAmsterdam),
	}
}

// executionGas returns the gas msg executes with: its gas limit or, when it
// takes its gas from the block, at most the largest limit the block admits.
func executionGas(msg Message, gp *GasPool, isAmsterdam bool) uint64 {
	if !TakesGasFromBlock(msg) || gp == nil {
		return msg.Gas()
	}
	return min(msg.Gas(), MaxInclusionGas(gp, isAmsterdam, msg.SkipExecutionGasCap()))
}

// TakesGasFromBlock reports whether msg executes with the gas its block has
// left, at most its gas limit: a replay of it alone needs a pool of that gas.
func TakesGasFromBlock(msg Message) bool {
	fromBlock, ok := msg.(interface{ GasFromBlock() bool })
	return ok && fromBlock.GasFromBlock()
}

// mintsValue reports whether msg has a registered type whose value the outer
// call mints.
func mintsValue(msg Message) bool {
	typed, ok := msg.(interface{ TxType() byte })
	return ok && typed.TxType() != 0 && types.TxTypeMintsValue(typed.TxType())
}

// nonceless reports whether msg has a registered type that leaves its
// sender's nonce alone.
func nonceless(msg Message) bool {
	typed, ok := msg.(interface{ TxType() byte })
	return ok && typed.TxType() != 0 && types.TxTypeNonceless(typed.TxType())
}

// ApplyMessage applies msg to the EVM state and returns its execution result.
// The result contains return data, gas accounting and any EVM failure of an
// accepted transaction. A returned error rejects or aborts the transaction.
//
// refunds enables gas refunds. For ordinary transactions, gasBailout skips
// sender fee debits and refunds, and allows an underfunded value transfer
// without debiting the sender; producer tips are still credited.
// Frame transactions ignore gasBailout and require normal payment approval
// and value transfers.
func ApplyMessage(evm *vm.EVM, msg Message, gp *GasPool, refunds bool, gasBailout bool, engine rules.EngineReader) (*evmtypes.ExecutionResult, error) {
	return applyMessage(evm, msg, gp, refunds, gasBailout, false, false, engine)
}

func applyMessage(evm *vm.EVM, msg Message, gp *GasPool, refunds bool, gasBailout bool, noFeeBurnAndTip bool, chargeSenderAtValidation bool, engine rules.EngineReader) (
	*evmtypes.ExecutionResult, error,
) {
	st := NewTxnExecutor(evm, msg, gp)
	if msg.FeeCap().IsZero() && !st.isFree && engine != nil {
		blockContext := evm.Context
		blockContext.Coinbase = params.SystemAddress
		syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
			ret, err := SysCallContractWithBlockContext(contract, data, evm.ChainConfig(), evm.TransactionState(), blockContext, true, evm.Config())
			return ret, err
		}
		st.isFree = engine.IsServiceTransaction(msg.From(), syscall)
	}
	st.noFeeBurnAndTip = noFeeBurnAndTip
	st.chargeSenderAtValidation = chargeSenderAtValidation
	return st.Execute(refunds, gasBailout)
}

func ApplyMessageNoFeeBurnOrTip(evm *vm.EVM, msg Message, gp *GasPool, refunds bool, gasBailout bool, engine rules.EngineReader) (*evmtypes.ExecutionResult, error) {
	return applyMessage(evm, msg, gp, refunds, gasBailout, true, false, engine)
}

// ApplyMessageChargeSenderAtValidation is ApplyMessageNoFeeBurnOrTip without the sender charge (nonce, gas, value).
func ApplyMessageChargeSenderAtValidation(evm *vm.EVM, msg Message, gp *GasPool, engine rules.EngineReader) (*evmtypes.ExecutionResult, error) {
	return applyMessage(evm, msg, gp, true, false, true, true, engine)
}

// to returns the recipient of the message.
func (st *TxnExecutor) to() accounts.Address {
	if st.msg == nil || st.msg.To().IsNil() /* contract creation */ {
		return accounts.ZeroAddress
	}
	return st.msg.To()
}

// upfrontTxnFees holds the gas and blob fees computed by preCheck for buyGas.
type upfrontTxnFees struct {
	gasVal     uint256.Int
	blobGasVal uint256.Int
}

// UpfrontFees returns the fees debited from the sender before execution: the gas limit times the gas price
// and the blob gas times the blob base fee.
func UpfrontFees(msg Message, blobBaseFee uint256.Int) (gasFee, blobFee uint256.Int, err error) {
	gasFee, overflow := u256.MulOverflow(u256.U64(msg.Gas()), *msg.GasPrice())
	if overflow {
		return uint256.Int{}, uint256.Int{}, fmt.Errorf("%w: address %v", ErrInsufficientFunds, msg.From())
	}
	if blobGas := msg.BlobGas(); blobGas > 0 {
		blobFee, overflow = u256.MulOverflow(blobBaseFee, u256.U64(blobGas))
		if overflow {
			return uint256.Int{}, uint256.Int{}, fmt.Errorf("%w: overflow converting blob gas: %s", ErrInsufficientFunds, blobFee.String())
		}
	}
	return gasFee, blobFee, nil
}

// buyGas reserves blob gas and, unless gas bailout is enabled, debits the
// precomputed gas and blob fees. It assumes preCheck has validated the
// transaction.
func (st *TxnExecutor) buyGas(fees upfrontTxnFees, gasBailout bool) error {
	if st.evm.ChainRules().IsCancun {
		if err := st.gp.SubBlobGas(st.msg.BlobGas()); err != nil {
			return err
		}
	}

	if !gasBailout && !st.chargeSenderAtValidation {
		if err := st.state.SubBalance(st.msg.From(), fees.gasVal, tracing.BalanceDecreaseGasBuy); err != nil {
			return err
		}
		if err := st.state.SubBalance(st.msg.From(), fees.blobGasVal, tracing.BalanceDecreaseGasBuy); err != nil {
			return err
		}
	}

	if tracer := st.evm.Config().Tracer; tracer.HasGasChangeHook() {
		tracer.EmitGasChange(mdgas.MdGas{}, mdgas.MdGas{Execution: st.gas}, tracing.GasChangeTxInitialBalance)
	}

	return nil
}

func CheckEip1559TxGasFeeCap(from accounts.Address, feeCap, tipCap, baseFee *uint256.Int, isFree bool) error {
	if feeCap.Lt(tipCap) {
		return fmt.Errorf("%w: address %v, tipCap: %s, feeCap: %s", ErrTipAboveFeeCap, from, tipCap, feeCap)
	}
	if baseFee != nil && feeCap.Lt(baseFee) && !isFree {
		return fmt.Errorf("%w: address %v, feeCap: %s baseFee: %s", ErrFeeCapTooLow, from, feeCap, baseFee)
	}
	return nil
}

// preCheck validates the transaction and computes the fees for buyGas without
// mutating state or reserving block gas.
// DESCRIBED: docs/programmers_guide/guide.md#nonce
func (st *TxnExecutor) preCheck(gasBailout bool, intrinsic mdgas.IntrinsicGasCalcResult) (upfrontTxnFees, error) {
	rules := st.evm.ChainRules()
	from := st.msg.From()

	if rules.IsOsaka && len(st.msg.BlobHashes()) > params.MaxBlobsPerTxn {
		return upfrontTxnFees{}, fmt.Errorf("%w: address %v, blobs: %d", ErrTooManyBlobs, from, len(st.msg.BlobHashes()))
	}

	// Make sure this transaction's nonce is correct.
	if st.msg.CheckNonce() && !st.chargeSenderAtValidation && !st.nonceless {
		stNonce, err := st.state.GetNonce(from)
		if err != nil {
			return upfrontTxnFees{}, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if msgNonce := st.msg.Nonce(); stNonce < msgNonce {
			return upfrontTxnFees{}, &nonceError{err: ErrNonceTooHigh, from: from, txNonce: msgNonce, stateNonce: stNonce}
		} else if stNonce > msgNonce {
			return upfrontTxnFees{}, &nonceError{err: ErrNonceTooLow, from: from, txNonce: msgNonce, stateNonce: stNonce}
		} else if _, overflow := math.SafeAdd(stNonce, 1); overflow {
			return upfrontTxnFees{}, fmt.Errorf("%w: address %v, nonce: %d", ErrNonceMax,
				from, stNonce)
		}
	}

	if st.msg.CheckTransaction() {
		// Make sure the sender is an EOA (EIP-3607)
		codeHash, err := st.state.GetCodeHash(from)
		if err != nil {
			return upfrontTxnFees{}, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if !codeHash.IsEmpty() {
			// common.Hash{} means that the sender is not in the state.
			// Historically there were transactions with 0 gas price and non-existing sender,
			// so we have to allow that.

			// From Prague, only the ECDSA-enabled EIP-7702 delegation indicator
			// exempts a sender with code from EIP-3607.
			ok := false
			if rules.IsPrague {
				_, ok, err = st.state.GetDelegatedDesignation(from, false)
				if err != nil {
					return upfrontTxnFees{}, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
				}
			}
			if !ok {
				return upfrontTxnFees{}, fmt.Errorf("%w: address %v, codehash: %s", ErrSenderNoEOA,
					from, codeHash)
			}
		}
	}

	gas := st.gas
	blobGas := st.msg.BlobGas()
	executionContribution, stateContribution := InclusionContributions(gas, rules.IsAmsterdam, st.msg.SkipExecutionGasCap())
	if err := CheckBlockGasInclusion(st.gp, executionContribution, stateContribution, blobGas); err != nil {
		return upfrontTxnFees{}, err
	}

	if rules.IsLondon {
		// Skip the checks if gas fields are zero and baseFee was explicitly disabled (eth_call)
		skipCheck := st.evm.Config().NoBaseFee && st.feeCap.IsZero() && st.tipCap.IsZero()
		if !skipCheck {
			if err := CheckEip1559TxGasFeeCap(from, st.feeCap, st.tipCap, &st.evm.Context.BaseFee, st.isFree); err != nil {
				return upfrontTxnFees{}, err
			}
		}
	}

	// eth_call builds a Message directly, bypassing the per-type AsMessage gates.
	if st.msg.AccessList() != nil && !rules.IsBerlin {
		return upfrontTxnFees{}, types.ErrAccessListPreBerlin
	}
	if st.msg.DynamicFeeArgs() && !rules.IsLondon {
		return upfrontTxnFees{}, types.ErrDynamicFeePreLondon
	}
	if st.msg.BlobHashes() != nil {
		if err := types.ValidateBlobPrerequisites(st.msg.BlobHashes(), st.msg.To().IsNil(), rules.IsCancun); err != nil {
			return upfrontTxnFees{}, err
		}
	}

	// EIP-4844.
	var maxFeePerBlobGas uint256.Int
	hasBlobGas := rules.IsCancun && blobGas > 0
	var skipBlobCheck bool
	if hasBlobGas {
		blobGasPrice := st.evm.Context.BlobBaseFee
		if feeCap := st.msg.MaxFeePerBlobGas(); feeCap != nil {
			maxFeePerBlobGas.Set(feeCap)
		}
		skipBlobCheck = st.evm.Config().NoBaseFee && maxFeePerBlobGas.IsZero()
		if !skipBlobCheck && blobGasPrice.Cmp(&maxFeePerBlobGas) > 0 {
			return upfrontTxnFees{}, fmt.Errorf("%w: address %v, maxFeePerBlobGas: %s < blobGasPrice: %s",
				ErrMaxFeePerBlobGas, from, maxFeePerBlobGas.String(), blobGasPrice.String())
		}
	}

	if st.msg.CheckGas() && rules.IsOsaka && mdgas.ExceedsDeclaredGasCap(gas, rules.IsAmsterdam) {
		return upfrontTxnFees{}, fmt.Errorf("%w: address %v, gas limit %d", ErrGasLimitTooHigh, from, gas)
	}
	if intrinsic.ExceedsExecutionGasCap(rules.IsAmsterdam) && !st.msg.SkipExecutionGasCap() {
		return upfrontTxnFees{}, fmt.Errorf("%w: execution gas cap %d exceeds TX_MAX_GAS_LIMIT %d",
			ErrIntrinsicGas, intrinsic.RequiredGas(), params.MaxTxnGasLimit)
	}

	// Fee and gas caps take precedence here. To match geth's EIP-7702 error
	// order, report SetCode prerequisite errors before checking the sender's
	// funds or whether the gas limit covers the intrinsic cost.
	if auths := st.msg.Authorizations(); auths != nil {
		if err := types.ValidateSetCodePrerequisites(auths, st.msg.To().IsNil(), rules.IsPrague); err != nil {
			return upfrontTxnFees{}, err
		}
	}

	var (
		fees     upfrontTxnFees
		overflow bool
		err      error
	)
	// With NoBaseFee and a zero blob fee cap the blob fee check is skipped, so no blob fee is charged,
	// as no gas fee is charged for zero fee fields.
	blobBaseFee := st.evm.Context.BlobBaseFee
	if skipBlobCheck {
		blobBaseFee.Clear()
	}
	fees.gasVal, fees.blobGasVal, err = UpfrontFees(st.msg, blobBaseFee)
	if err != nil {
		return upfrontTxnFees{}, err
	}

	if !gasBailout && !st.chargeSenderAtValidation {
		balanceCheck := fees.gasVal
		if st.feeCap != nil {
			balanceCheck, overflow = u256.MulOverflow(u256.U64(gas), *st.feeCap)
			if overflow {
				return upfrontTxnFees{}, fmt.Errorf("%w: address %v", ErrInsufficientFunds, from)
			}
			if !st.mintsValue {
				balanceCheck, overflow = u256.AddOverflow(balanceCheck, st.value)
				if overflow {
					return upfrontTxnFees{}, fmt.Errorf("%w: address %v", ErrInsufficientFunds, from)
				}
			}
			if hasBlobGas {
				maxBlobFee, overflow := u256.MulOverflow(maxFeePerBlobGas, u256.U64(blobGas))
				if overflow {
					return upfrontTxnFees{}, fmt.Errorf("%w: address %v", ErrInsufficientFunds, from)
				}
				balanceCheck, overflow = u256.AddOverflow(balanceCheck, maxBlobFee)
				if overflow {
					return upfrontTxnFees{}, fmt.Errorf("%w: address %v", ErrInsufficientFunds, from)
				}
			}
		}
		balance, err := st.state.GetBalance(from)
		if err != nil {
			return upfrontTxnFees{}, err
		}
		if balance.Cmp(&balanceCheck) < 0 {
			return upfrontTxnFees{}, fmt.Errorf("%w: address %v have %s want %s", ErrInsufficientFunds, from, balance.String(), balanceCheck.String())
		}
		if st.mintsValue {
			// As if the value were minted to the sender ahead of the transfer.
			if _, overflow := u256.AddOverflow(balance, st.value); overflow {
				return upfrontTxnFees{}, fmt.Errorf("%w: address %v", ErrMintOverflow, from)
			}
		}
	}

	if intrinsic.ExceedsGasLimit(gas) {
		return upfrontTxnFees{}, fmt.Errorf("%w: have %d, want %d", ErrIntrinsicGas, gas, intrinsic.RequiredGas())
	}

	if st.msg.To().IsNil() {
		vmConfig := st.evm.Config()
		if err := vm.CheckMaxInitCodeSize(uint64(len(st.data)), vmConfig.HasEip3860(rules), rules.IsAmsterdam); err != nil {
			return upfrontTxnFees{}, err
		}
	}

	return fees, nil
}

// Execute will transition the state by applying the current message and
// returning the evm execution result with following fields.
//
//   - used gas:
//     total gas used (including gas being refunded)
//   - returndata:
//     the returned data from evm
//   - concrete execution error:
//     various **EVM** error which aborts the execution,
//     e.g. ErrOutOfGas, ErrExecutionReverted
//
// However if any consensus issue encountered, return the error directly with
// nil evm execution result.
func (st *TxnExecutor) Execute(refunds bool, gasBailout bool) (result *evmtypes.ExecutionResult, err error) {
	defer func() {
		if r := recover(); r != nil {
			// An in-flight dependency aborts via result.Dep, it does not panic,
			// so any panic here is a genuine failure.
			err = fmt.Errorf("%w: %v at: %s", ErrExecPanic, r, dbg.Stack())
		}
	}()

	if msg, ok := st.msg.(*types.Message); ok && msg.FrameTransaction() != nil {
		return st.executeFrameTransaction(msg.FrameTransaction(), refunds, nil)
	}
	coinbase := st.evm.Context.Coinbase
	msg := st.msg
	sender := msg.From()
	contractCreation := msg.To().IsNil()
	accessTuples := slices.Clone[types.AccessList](msg.AccessList())
	auths := msg.Authorizations()

	rules := st.evm.ChainRules()
	vmConfig := st.evm.Config()
	intrinsicGasResult, overflow := intrinsicGas(msg, rules, vmConfig.HasEip3860(rules))
	if overflow {
		return nil, ErrGasUintOverflow
	}

	// Complete pre-execution validation before buyGas or nonce mutation so a
	// rejected transaction leaves sender state and gas pools unchanged.
	fees, err := st.preCheck(gasBailout, intrinsicGasResult)
	if err != nil {
		return nil, err
	}
	if err := st.buyGas(fees, gasBailout); err != nil {
		return nil, err
	}

	if !contractCreation && !st.chargeSenderAtValidation && !st.nonceless {
		// Increment the nonce for the next transaction
		nonce, err := st.state.GetNonce(sender)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if err := st.state.SetNonce(msg.From(), nonce+1, tracing.NonceChangeEoACall); err != nil {
			return nil, err
		}
	}

	intrinsicGas := intrinsicGasResult.ExecutionGas
	st.gasRemaining = mdgas.SplitTxnGasLimit(st.gas, intrinsicGas, rules, st.msg.SkipExecutionGasCap())

	if tracer := st.evm.Config().Tracer; tracer.HasGasChangeHook() {
		tracer.EmitGasChange(mdgas.MdGas{Execution: st.gas}, st.gasRemaining, tracing.GasChangeTxIntrinsicGas)
	}

	// The value debit is part of the sender charge applied at validation.
	bailout := st.chargeSenderAtValidation
	// Gas bailout (for trace_call) should only be applied if there is not sufficient balance to perform value transfer
	if gasBailout {
		canTransfer, err := st.evm.Context.CanTransfer(st.state, msg.From(), *msg.Value())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if !msg.Value().IsZero() && !canTransfer {
			bailout = true
		}
	}
	// The outer call credits a minted value without debiting the sender; its
	// revert takes the credit back.
	if st.mintsValue {
		bailout = true
	}

	var (
		ret             []byte
		vmerr           error
		gasUsed         runtimeGasAccounting
		runtimeGas      mdgas.MdGas
		runtimeSnapshot = -1
		createAddress   accounts.Address
		createNonce     uint64
	)
	st.state.Prepare(rules, msg.From(), coinbase, msg.To(), vm.ActivePrecompiles(rules), accessTuples)
	if st.evm.Config().NoBAL {
		st.state.StopAccessRecording()
	}
	if rules.IsAmsterdam {
		runtimeGas = st.gasRemaining
		runtimeSnapshot = st.state.PushSnapshot()
		defer st.state.PopSnapshot(runtimeSnapshot)
	}
	st.gasRemaining, gasUsed.auth, vmerr = st.verifyAuthorities(auths, rules.ChainID, st.gasRemaining)
	if vmerr == nil {
		if contractCreation {
			if st.chargeSenderAtValidation {
				createNonce = st.msg.Nonce()
			} else if createNonce, vmerr = st.state.GetNonce(sender); vmerr != nil {
				vmerr = fmt.Errorf("%w: %w", ErrTxnExecutionFailed, vmerr)
			}
			if vmerr == nil && createNonce+1 >= createNonce {
				createAddress = accounts.InternAddress(types.CreateAddress(sender.Value(), createNonce))
				st.gasRemaining, gasUsed.topLevel, vmerr = st.handleRuntimeCreate(createAddress, st.gasRemaining)
			}
		} else {
			st.gasRemaining, gasUsed.topLevel, vmerr = st.handleRuntimeCall(st.gasRemaining)
		}
	}
	if vmerr != nil {
		if !rules.IsAmsterdam {
			return nil, vmerr
		}
		st.state.RevertToSnapshot(runtimeSnapshot, vmerr)
		if !errors.Is(vmerr, vm.ErrRuntimeOutOfGas) {
			return nil, vmerr
		}
		if contractCreation {
			if err := st.state.SetNonce(sender, createNonce+1, tracing.NonceChangeContractCreator); err != nil {
				return nil, err
			}
		}
		typ := vm.CALL
		destination := st.to()
		if contractCreation {
			typ = vm.CREATE
			destination = createAddress
		}
		frameGasUsed := st.handleRuntimeFailure(typ, destination, runtimeGas, vmerr)
		gasUsed = runtimeGasAccounting{frame: frameGasUsed}
	} else {
		frameGas := st.gasRemaining
		switch {
		case contractCreation && st.chargeSenderAtValidation:
			ret, _, st.gasRemaining, gasUsed.frame, vmerr = st.evm.CreateWithNonce(sender, st.data, st.gasRemaining, st.value, st.msg.Nonce(), bailout)
		case contractCreation:
			ret, _, st.gasRemaining, gasUsed.frame, vmerr = st.evm.Create(sender, st.data, st.gasRemaining, st.value, nil, bailout)
		case st.chargeSenderAtValidation && RecipientCreditedAtValidation(sender, st.to(), coinbase, st.value, vmConfig.Tracer, rules, st.state.StateReader()):
			st.evm.TraceFrame(sender, st.to())
			tracer := vmConfig.Tracer
			tracer.EmitEnter(0, byte(vm.CALL), sender, st.to(), false, st.data, st.gasRemaining, st.value, nil)
			tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
		default:
			ret, st.gasRemaining, gasUsed.frame, vmerr = st.evm.Call(sender, st.to(), st.data, st.gasRemaining, st.value, bailout)
		}
		gasUsed.finishFrame(frameGas, st.gasRemaining, vmerr)
		gasUsed.refillTopLevelState(&st.gasRemaining, vmConfig.RestoreState, vmerr, vmConfig.Tracer)
	}

	totalGasUsed := gasUsed.total()
	if rules.IsAmsterdam {
		combined := totalGasUsed.PlusIntrinsic(intrinsicGas)
		st.blockStateGasUsed = combined.StateClamped()
		st.blockExecutionGasUsed = max(combined.Execution, intrinsicGasResult.FloorGasCost)
		st.txnGasUsedB4Refunds = combined.Total()
	} else {
		st.txnGasUsedB4Refunds = intrinsicGas + totalGasUsed.Execution
	}
	gasLeft := st.gasRemaining
	gasTracing := vmConfig.Tracer.HasGasChangeHook()
	applyRefunds := refunds && !gasBailout
	refundQuotient := params.RefundQuotient
	if rules.IsLondon {
		refundQuotient = params.RefundQuotientEIP3529
	}
	var refund uint64
	if applyRefunds {
		var old mdgas.MdGas
		if gasTracing {
			old = gasLeft
		}
		refund = min(st.txnGasUsedB4Refunds/refundQuotient, st.state.GetRefund())
		gasLeft.Execution += refund
		if gasTracing {
			vmConfig.Tracer.EmitGasChange(old, gasLeft, tracing.GasChangeTxRefunds)
		}
	}
	st.txnGasUsed = st.gas - gasLeft.Total()
	if st.txnGasUsed < intrinsicGasResult.FloorGasCost && (rules.IsAmsterdam || (rules.IsPrague && applyRefunds)) {
		var old mdgas.MdGas
		if gasTracing {
			old = gasLeft
		}
		floorAdjustment := intrinsicGasResult.FloorGasCost - st.txnGasUsed
		executionAdjustment := min(floorAdjustment, gasLeft.Execution)
		gasLeft.Execution -= executionAdjustment
		// calls that skip the execution gas cap can pay part of the floor from state gas.
		gasLeft.State -= floorAdjustment - executionAdjustment
		st.txnGasUsed = intrinsicGasResult.FloorGasCost
		if gasTracing {
			vmConfig.Tracer.EmitGasChange(old, gasLeft, tracing.GasChangeTxDataFloor)
		}
	}
	if applyRefunds {
		if !rules.IsAmsterdam {
			st.blockExecutionGasUsed = st.txnGasUsed
		}
		if !st.chargeSenderAtValidation {
			if err := st.refundGas(gasLeft); err != nil {
				return nil, err
			}
		}
	} else if !rules.IsAmsterdam {
		st.blockExecutionGasUsed = st.gas
		if !gasBailout {
			// A trace without refunds hides them from its transaction, not from the block.
			st.blockExecutionGasUsed = st.txnGasUsed - min(st.txnGasUsedB4Refunds/refundQuotient, st.state.GetRefund())
			if rules.IsPrague {
				st.blockExecutionGasUsed = max(st.blockExecutionGasUsed, intrinsicGasResult.FloorGasCost)
			}
		}
	}
	// EIP-8037: deduct the actual per-dimension usage from the block pool.
	// Pre-Amsterdam only the execution dimension exists.
	if err := st.gp.ConsumeExecution(st.blockExecutionGasUsed); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
	}
	if rules.IsAmsterdam {
		if err := st.gp.ConsumeState(st.blockStateGasUsed); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
	}

	tipAmount, err := st.payCoinbase(st.txnGasUsed)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
	}
	burnAmount, burntContractAddress, err := st.burnFees(st.txnGasUsed, fees.blobGasVal)
	if err != nil {
		return nil, err
	}

	if dbg.TraceGas || st.state.Trace() || dbg.TraceAccount(st.msg.From().Value()) {
		fmt.Printf("%d (%d.%d) Fees %x: tipped: %s, burnt: %s, price: %d, gas: %d\n", st.state.BlockNumber(), st.state.TxIndex(), st.state.Incarnation(), st.msg.From(), tipAmount.String(), burnAmount.String(), st.gasPrice, st.txnGasUsed)
	}

	result = &evmtypes.ExecutionResult{
		TxnGasUsage: mdgas.TxnGasUsage{
			BlockExecutionGasUsed: st.blockExecutionGasUsed,
			BlockStateGasUsed:     st.blockStateGasUsed,
			GasRefund:             refund,
		},
		ReceiptGasUsed: st.txnGasUsed,
		MaxGasUsed:     max(st.txnGasUsedB4Refunds, intrinsicGasResult.FloorGasCost),
		Err:            vmerr,
		Reverted:       errors.Is(vmerr, vm.ErrExecutionReverted),
		ReturnData:     ret,
		FeeTipped:      tipAmount,
		FeeBurnt:       burnAmount,
	}

	result.BurntContractAddress = burntContractAddress

	if st.evm.Context.PostApplyMessage != nil {
		st.evm.Context.PostApplyMessage(st.state, msg.From(), coinbase, result, rules)
	}

	return result, nil
}

func (st *TxnExecutor) handleRuntimeFailure(typ vm.OpCode, destination accounts.Address, startGas mdgas.MdGas, err error) mdgas.MdGasUsage {
	return HandleRuntimeFailure(st.evm, typ, st.msg.From(), destination, st.data, startGas, &st.gasRemaining, st.value, err)
}

func (st *TxnExecutor) handleRuntimeCall(gasRemaining mdgas.MdGas) (mdgas.MdGas, mdgas.MdGasUsage, error) {
	gasRemaining, gasUsed, err := HandleRuntimeCall(st.evm, st.to(), st.value, gasRemaining)
	if err != nil && !errors.Is(err, vm.ErrRuntimeOutOfGas) {
		err = fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
	}
	return gasRemaining, gasUsed, err
}

func (st *TxnExecutor) handleRuntimeCreate(destination accounts.Address, gasRemaining mdgas.MdGas) (mdgas.MdGas, mdgas.MdGasUsage, error) {
	gasRemaining, gasUsed, err := HandleRuntimeCreate(st.evm, destination, gasRemaining)
	if err != nil && !errors.Is(err, vm.ErrRuntimeOutOfGas) {
		err = fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
	}
	return gasRemaining, gasUsed, err
}

// RecipientCreditedAtValidation reports whether a value transfer runs no frame: at block start the
// recipient exists and has no code, so validation credits it after every lower tx. A recorded read
// of the recipient would conflict with each lower credit, so the run peeks at block-start state and
// validation re-checks the code. A tracer that follows balances or gas needs the frame.
func RecipientCreditedAtValidation(from, to, coinbase accounts.Address, value uint256.Int, tracer *tracing.Hooks, rules *chain.Rules, blockStart state.StateReader) bool {
	if value.IsZero() || to == coinbase || to == from || tracer.HasGasChangeHook() || tracer != nil && tracer.OnBalanceChange != nil ||
		slices.Contains(vm.ActivePrecompiles(rules), to) {
		return false
	}
	acc, err := blockStart.ReadAccountData(to)
	return err == nil && acc != nil && acc.CodeHash.IsEmpty()
}

// verifyAuthorities applies individual EIP-7702 authorizations after
// types.ValidateSetCodePrerequisites checks the transaction. It skips invalid
// tuples and updates the authority's code and nonce for each accepted tuple.
func (st *TxnExecutor) verifyAuthorities(auths []types.Authorization, chainID *uint256.Int, gasRemaining mdgas.MdGas) (mdgas.MdGas, mdgas.MdGasUsage, error) {
	var gasUsed mdgas.MdGasUsage
	if auths == nil {
		return gasRemaining, gasUsed, nil
	}
	isAmsterdam := st.evm.ChainRules().IsAmsterdam
	writtenAccounts := map[accounts.Address]struct{}{st.msg.From(): {}}
	if !st.msg.Value().IsZero() {
		writtenAccounts[st.msg.To()] = struct{}{}
	}
	preTxDelegates := make(map[accounts.Address]bool)
	delegationSetFor := make(map[accounts.Address]bool)
	recovered := st.msg.Authorities(chainID)
	for i := range auths {
		auth := &auths[i]

		// 1. chainId check
		if !auth.ChainID.IsZero() && !auth.ChainID.Eq(chainID) {
			log.Debug("invalid chainID, skipping", "chainId", auth.ChainID, "authIndex", i)
			continue
		}

		// 2. authority recover
		var signer common.Address
		var err error
		if recovered != nil {
			signer, err = recovered.Signers[i], recovered.Errs[i]
		} else {
			signer, err = auth.RecoverSigner()
		}
		if err != nil {
			log.Trace("authority recover failed, skipping", "err", err, "authIndex", i)
			continue
		}
		authority := accounts.InternAddress(signer)

		// 3. add authority account to accesses_addresses
		st.state.AddAddressToAccessList(authority)
		st.state.MarkAddressAccess(authority, false)

		// 4. The authority must have empty code or an ECDSA-enabled delegation indicator.
		codeHash, err := st.state.GetCodeHash(authority)
		if err != nil {
			return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		hasCode := !codeHash.IsEmpty()
		if hasCode {
			_, ok, err := st.state.GetDelegatedDesignation(authority, false)
			if err != nil {
				return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
			}
			if !ok {
				log.Debug("authority code disallows ECDSA authorization, skipping", "authIndex", i)
				continue
			}
		}

		// 5. nonce check
		authorityNonce, err := st.state.GetNonce(authority)
		if err != nil {
			return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if authorityNonce != auth.Nonce {
			log.Trace("invalid nonce, skipping", "authIndex", i)
			continue
		}

		exists, err := st.state.Exist(authority)
		if err != nil {
			return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
		if isAmsterdam {
			if !exists && !consumeGas(&gasRemaining, &gasUsed, params.StateGasNewAccount, mdgas.StateGas, st.evm.Config().Tracer, tracing.GasChangeTxAuthorization) {
				return gasRemaining, gasUsed, vm.ErrRuntimeOutOfGas
			}
			if _, written := writtenAccounts[authority]; !written {
				if !consumeGas(&gasRemaining, &gasUsed, params.AccountWriteCostEIP8038, mdgas.ExecutionGas, st.evm.Config().Tracer, tracing.GasChangeTxAuthorization) {
					return gasRemaining, gasUsed, vm.ErrRuntimeOutOfGas
				}
				writtenAccounts[authority] = struct{}{}
			}
			preTxDelegated, seen := preTxDelegates[authority]
			if !seen {
				preTxDelegated = hasCode
				preTxDelegates[authority] = preTxDelegated
			}
			if auth.Address != (common.Address{}) {
				if !preTxDelegated && !delegationSetFor[authority] {
					if !consumeGas(&gasRemaining, &gasUsed, params.StateGasAuthBase, mdgas.StateGas, st.evm.Config().Tracer, tracing.GasChangeTxAuthorization) {
						return gasRemaining, gasUsed, vm.ErrRuntimeOutOfGas
					}
				}
				delegationSetFor[authority] = true
			}
		} else if exists {
			st.state.AddRefund(params.PerEmptyAccountCost - params.PerAuthBaseCost)
		}

		// 7. set authority code
		if auth.Address == (common.Address{}) {
			if err := st.state.SetCode(authority, nil, tracing.CodeChangeAuthorizationClear); err != nil {
				return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
			}
		} else {
			if err := st.state.SetCode(authority, types.AddressToDelegation(accounts.InternAddress(auth.Address)), tracing.CodeChangeAuthorization); err != nil {
				return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
			}
		}

		// 8. increase the nonce of authority
		if err := st.state.SetNonce(authority, authorityNonce+1, tracing.NonceChangeAuthorization); err != nil {
			return gasRemaining, gasUsed, fmt.Errorf("%w: %w", ErrTxnExecutionFailed, err)
		}
	}

	return gasRemaining, gasUsed, nil
}

func (st *TxnExecutor) payCoinbase(gasUsed uint64) (uint256.Int, error) {
	effectiveTip := *st.gasPrice
	if st.evm.ChainRules().IsLondon {
		effectiveTip = types.CalcEffectiveGasTip(&st.evm.Context.BaseFee, st.msg.TipCap, st.msg.FeeCap)
	}
	return st.payCoinbaseAmount(u256.Mul(u256.U64(gasUsed), effectiveTip))
}

func (st *TxnExecutor) payCoinbaseAmount(tipAmount uint256.Int) (uint256.Int, error) {
	if st.noFeeBurnAndTip {
		return tipAmount, nil
	}
	return tipAmount, st.state.AddBalance(st.evm.Context.Coinbase, tipAmount, tracing.BalanceIncreaseRewardTransactionFee)
}

func (st *TxnExecutor) burnFees(gasUsed uint64, blobCost uint256.Int) (uint256.Int, accounts.Address, error) {
	rules := st.evm.ChainRules()
	if st.isFree || !rules.IsLondon {
		return uint256.Int{}, accounts.NilAddress, nil
	}
	address := st.evm.ChainConfig().GetBurntContract(st.evm.Context.BlockNumber)
	if address.IsNil() {
		address = st.evm.ChainConfig().GetFeeCollector()
	}
	if address.IsNil() {
		return uint256.Int{}, address, nil
	}
	amount := u256.Mul(u256.U64(gasUsed), st.evm.Context.BaseFee)
	if rules.IsAura && rules.IsPrague {
		// https://github.com/gnosischain/specs/blob/master/network-upgrades/pectra.md#eip-4844-pectra
		amount = u256.Add(amount, blobCost)
	}
	if st.noFeeBurnAndTip {
		return amount, address, nil
	}
	return amount, address, st.state.AddBalance(address, amount, tracing.BalanceChangeUnspecified)
}

func (st *TxnExecutor) refundGas(gasLeft mdgas.MdGas) error {
	// Return ETH for remaining gas, exchanged at the original rate.
	remaining := u256.Mul(u256.U64(gasLeft.Total()), *st.gasPrice)
	if dbg.TraceGas || st.state.Trace() || dbg.TraceAccount(st.msg.From().Value()) {
		fmt.Printf("%d (%d.%d) Refund %x: remaining: %d, price: %d val: %s\n", st.state.BlockNumber(), st.state.TxIndex(), st.state.Incarnation(), st.msg.From(), st.gasRemaining, st.gasPrice, remaining.String())
	}
	if err := st.state.AddBalance(st.msg.From(), remaining, tracing.BalanceIncreaseGasReturn); err != nil {
		return err
	}
	if tracer := st.evm.Config().Tracer; gasLeft.Total() > 0 && tracer.HasGasChangeHook() {
		tracer.EmitGasChange(gasLeft, mdgas.MdGas{}, tracing.GasChangeTxLeftOverReturned)
	}
	return nil
}

func intrinsicGas(msg Message, rules *chain.Rules, isEIP3860 bool) (mdgas.IntrinsicGasCalcResult, bool) {
	contractCreation := msg.To().IsNil()
	accessList := msg.AccessList()
	return mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data:               msg.Data(),
		AuthorizationsLen:  uint64(len(msg.Authorizations())),
		AccessListLen:      uint64(len(accessList)),
		StorageKeysLen:     uint64(accessList.StorageKeys()),
		IsContractCreation: contractCreation,
		IsSelfTransfer:     !contractCreation && msg.To() == msg.From(),
		HasValue:           !msg.Value().IsZero(),
		IsEIP2:             rules.IsHomestead,
		IsEIP2028:          rules.IsIstanbul,
		IsEIP3860:          isEIP3860,
		IsEIP7623:          rules.IsPrague,
		IsEIP7976:          rules.IsAmsterdam,
		IsEIP7981:          rules.IsAmsterdam,
		IsEIP2780:          rules.IsAmsterdam,
	})
}

// PrecompileCallRunsOutOfGas reports whether a value transfer to a precompile cannot pay the precompile
// gas after the intrinsic charge. Such a frame fails and reverts the transfer, so it writes nothing to
// the recipient, but it still reads it.
func PrecompileCallRunsOutOfGas(msg Message, rules *chain.Rules) bool {
	p, ok := vm.Precompiles(rules)[msg.To()]
	if !ok || len(msg.Authorizations()) > 0 {
		return false
	}
	intrinsic, overflow := intrinsicGas(msg, rules, false)
	if overflow || msg.Gas() < intrinsic.ExecutionGas {
		return false
	}
	frameGas := mdgas.SplitTxnGasLimit(msg.Gas(), intrinsic.ExecutionGas, rules, msg.SkipExecutionGasCap())
	return frameGas.Execution < p.RequiredGas(msg.Data())
}
