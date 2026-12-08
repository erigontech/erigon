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

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// FrameValidation describes a successful pool simulation at one state snapshot.
// The execution frames can still fail.
//
// Dependencies lists the accounts the pool watches for changes. A scanned target
// counts as a proxy if its code contains DELEGATECALL or CALLCODE. Both opcodes
// run another account's code in the current account's context. ProxyDependencies
// lets the pool cap how many frame transactions share each proxy, since a change
// to its code can force revalidation across many senders.
//
// MaxCost is the amount debited from the payer at payment approval using the
// simulated fees. The pool reserves the full signed MaxFee, which can be higher.
type FrameValidation struct {
	Payer              common.Address
	MaxCost            uint256.Int
	PayerBalance       uint256.Int
	Paymaster          bool
	Deadline           uint64
	Dependencies       []common.Address
	ProxyDependencies  []common.Address
	Signers            []FrameSignerDependency
	CreationNonces     []FrameCreationNonce
	CanonicalPaymaster bool
	PendingWithdrawal  uint256.Int
}

// FrameSignerDependency records a recovered signer's paid ECRECOVER code read,
// including reads that reject the signer. CodeAllowed means the raw code is
// empty or an exact EIP-7702 delegation designator.
// Canonical means the digest equals TXPARAM(0x08); Paymaster means the recovery
// occurred in the separate payment frame.
type FrameSignerDependency struct {
	Address     common.Address
	CodeAllowed bool
	Canonical   bool
	Paymaster   bool
}

// FrameCreationNonce bounds the creator nonce that preserves validation. CREATE
// uses an exact nonce; CREATE2 can use a range bounded by nonce overflow.
type FrameCreationNonce struct {
	Address  common.Address
	MinNonce uint64
	MaxNonce uint64
}

// framePrefix records the result of shape and gas budget checks. Approval and
// other state-dependent conditions still require simulation.
type framePrefix struct {
	paymentFrame    int
	deploymentFrame int    // -1 when the prefix has no deployment frame
	deadline        uint64 // meaningful only with an expiry frame; zero is a valid deadline
}

// frameValidationTracer enforces pool-only restrictions through EVM hooks, so
// simulation shares the consensus executor without restricting mined transactions.
type frameValidationTracer struct {
	FrameValidation
	framePrefix
	evm          *vm.EVM
	err          error
	dependencies map[common.Address]struct{}
	codeKinds    map[accounts.CodeHash]validationCodeKind
	creations    map[common.Address]frameCreationTrace
	recoveryHash common.Hash
}

type frameCreationTrace struct {
	count uint64
	exact bool
}

const (
	maxFrameValidationExecutionGas = 100_000
	maxFrameValidationStateGas     = 500_000
)

var errFrameValidationPrefix = errors.New("unrecognized frame validation prefix")

var frameExpiryCode = common.FromHex("60083614600a575f5ffd5b5f3560c01c4211601657005b5f5ffd")

var canonicalPaymasterCode = common.FromHex("0x3461004a5736610051575b60016001b415610084575f6001b45f5460601b60601c14156100845760026001b4610084573615610044576001355f5460a01c1115610084575b60015f5faa5b3661008457005b5f3560f81c80156101c857806005146101d7578060011461008857806002146100db578060031461013657600414610179575b5f5ffd5b50335f5460601b60601c146100bd5760016001b415610084575f6001b45f5460601b60601c14156100845760026001b4610084575b60025461008457600135801561008457600155426201518001600255005b50335f5460601b60601c146101105760016001b415610084575f6001b45f5460601b60601c14156100845760026001b4610084575b600254610084576001358015610084578060a01c61008457600355426201518001600255005b50335f5460601b60601c1461016b5760016001b415610084575f6001b45f5460601b60601c14156100845760026001b4610084575b5f6001555f6002555f600355005b60025480156100845742106100845760015480156101af575f6001555f6002555f5f5f5f845f5460601b60601c5af11561008457005b506003545f5460a01c60a01b175f555f6003555f600255005b5036602114156100845761000a565b50335f5460601b60601c1461020c5760016001b415610084575f6001b45f5460601b60601c14156100845760026001b4610084575b6001358060601c61008457805f5460a01c10156100845760a01b5f5460601b60601c175f5500")

var canonicalPaymasterCodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(canonicalPaymasterCode))

var canonicalPaymasterWithdrawalSlot = accounts.InternKey(common.Hash{31: 1})

// FrameValidationTime estimates the next block's timestamp for pool validation.
// If the next slot after the head has passed, it uses the current time.
func FrameValidationTime(config *chain.Config, headTime uint64) uint64 {
	return max(headTime+config.SecondsPerSlot(), uint64(time.Now().Unix()))
}

// ValidateFrameTransactionPrefix checks public-pool structure and gas budgets
// without verifying signatures or accessing state.
func ValidateFrameTransactionPrefix(tx *types.FrameTransaction) error {
	_, err := parseFrameValidationPrefix(tx)
	return err
}

// ValidateFrameTransaction applies public-mempool policy to the validation prefix,
// stopping after payment approval and reverting all simulated state changes.
func ValidateFrameTransaction(evm *vm.EVM, tx *types.FrameTransaction) (*FrameValidation, error) {
	prefix, err := parseFrameValidationPrefix(tx)
	if err != nil {
		return nil, err
	}
	msg, err := tx.AsMessage(types.Signer{}, &evm.Context.BaseFee, evm.ChainRules())
	if err != nil {
		return nil, err
	}
	if tx.Frames[0].IsExpiryVerifier() && prefix.deadline < evm.Context.Time {
		return nil, errors.New("expired frame transaction")
	}
	validation := &frameValidationTracer{
		FrameValidation: FrameValidation{Deadline: prefix.deadline},
		framePrefix:     prefix,
		evm:             evm,
		codeKinds:       make(map[accounts.CodeHash]validationCodeKind),
	}
	config, txContext := evm.Config(), evm.TxContext
	defer evm.ResetBetweenBlocks(evm.Context, txContext, evm.TransactionState(), config, evm.ChainRules())
	validation.dependencies = map[common.Address]struct{}{tx.SenderAddress: {}}
	if !tx.UsesLegacyNonce() {
		// Keyed nonces depend on the manager account as well as their selected storage slots.
		validation.dependencies[types.FrameNonceManager] = struct{}{}
	}
	config.Tracer = &tracing.Hooks{
		OnOpcodeV2:    validation.onOpcode,
		OnEnterV2:     validation.onEnter,
		OnAccountRead: validation.onAccountRead,
	}
	evm.ResetBetweenBlocks(evm.Context, NewEVMTxContext(msg), evm.TransactionState(), config, evm.ChainRules())
	st := NewTxnExecutor(evm, msg, NewGasPool(msg.Gas(), tx.GetBlobGas()))
	if _, err := st.executeFrameTransaction(tx, true, validation); err != nil {
		return nil, err
	}
	validation.Dependencies = make([]common.Address, 0, len(validation.dependencies))
	validation.Dependencies = slices.AppendSeq(validation.Dependencies, maps.Keys(validation.dependencies))
	// Simulation has reverted state, so these bounds use the pre-prefix nonce.
	for address, creation := range validation.creations {
		nonce, err := evm.TransactionState().GetNonce(accounts.InternAddress(address))
		if err != nil {
			return nil, err
		}
		// Counting reverted attempts too only narrows the safe CREATE2 range.
		dependency := FrameCreationNonce{Address: address, MaxNonce: math.MaxUint64 - creation.count}
		if creation.exact || nonce > dependency.MaxNonce {
			// A prefix may ignore a failed creation. Preserve its overflow outcome too.
			dependency.MinNonce, dependency.MaxNonce = nonce, nonce
		}
		validation.CreationNonces = append(validation.CreationNonces, dependency)
	}
	return &validation.FrameValidation, nil
}

// parseFrameValidationPrefix recognizes optional expiry and deployment
// frames followed by sender approval and, if separate, payer approval.
// To bound unpaid validation work, the pool simulates only through payment
// approval. The parser still rejects any VERIFY frame after that approval.
func parseFrameValidationPrefix(tx *types.FrameTransaction) (framePrefix, error) {
	if len(tx.Frames) == 0 {
		return framePrefix{}, errFrameValidationPrefix
	}
	prefix := framePrefix{deploymentFrame: -1}
	i := 0
	if f := &tx.Frames[0]; f.IsExpiryVerifier() {
		if len(f.Data) != 8 || f.Flags != 0 || f.Limits.State != 0 {
			return framePrefix{}, errFrameValidationPrefix
		}
		prefix.deadline = binary.BigEndian.Uint64(f.Data)
		i++
	}
	if i < len(tx.Frames) && tx.Frames[i].Mode == types.FrameDefault && tx.Frames[i].Flags == 0 {
		prefix.deploymentFrame = i
		i++
	}
	if i >= len(tx.Frames) {
		return framePrefix{}, errFrameValidationPrefix
	}
	verify := &tx.Frames[i]
	if verify.Mode != types.FrameVerify || verify.ResolvedTarget(tx.SenderAddress) != tx.SenderAddress {
		return framePrefix{}, errFrameValidationPrefix
	}
	switch verify.Flags {
	case types.FrameApproveBoth:
	case types.FrameApproveExecution:
		i++
		if i >= len(tx.Frames) || tx.Frames[i].Mode != types.FrameVerify || tx.Frames[i].Flags != types.FrameApprovePayment {
			return framePrefix{}, errFrameValidationPrefix
		}
	default:
		return framePrefix{}, errFrameValidationPrefix
	}
	prefix.paymentFrame = i
	var execution, state uint64
	for _, sig := range tx.Signatures {
		execution += sig.VerificationGas()
		if execution > maxFrameValidationExecutionGas {
			return framePrefix{}, errors.New("frame signature validation exceeds gas limit")
		}
	}
	for j, frame := range tx.Frames {
		if j > prefix.paymentFrame {
			if frame.Mode == types.FrameVerify {
				return framePrefix{}, errFrameValidationPrefix
			}
			continue
		}
		if frame.Limits.Execution > maxFrameValidationExecutionGas-execution ||
			frame.Limits.State > maxFrameValidationStateGas-state {
			return framePrefix{}, errors.New("frame validation exceeds gas limit")
		}
		execution += frame.Limits.Execution
		state += frame.Limits.State
	}
	return prefix, nil
}

func (v *frameValidationTracer) fail(err error) {
	if v.err == nil {
		v.err = err
		v.evm.Cancel()
	}
}

// checkTarget records the accounts whose code affects prefix validation.
// At the top level, contract bytecode stored at the sender's own address is
// exempt from the static scan. If the sender delegates under EIP-7702, the pool
// follows the delegation once, records the target as a dependency, and scans
// any contract bytecode stored there.
func (v *frameValidationTracer) checkTarget(address accounts.Address, top bool) {
	if v.err != nil {
		return
	}
	v.dependencies[address.Value()] = struct{}{}
	if _, ok := vm.Precompiles(v.evm.ChainRules())[address]; ok {
		return
	}
	ctx := v.evm.FrameContext
	sender := address.Value() == ctx.Transaction.SenderAddress
	ts := v.evm.TransactionState()
	code, err := ts.ResolveCode(address, false)
	if err != nil {
		v.fail(err)
		return
	}
	if delegated, ok := types.ParseDelegation(code.Bytes); ok {
		if !top || !sender {
			v.fail(errors.New("delegated validation target"))
			return
		}
		v.dependencies[delegated.Value()] = struct{}{}
		address = delegated
		code, err = ts.ResolveCode(delegated, false)
		if err != nil {
			v.fail(err)
			return
		}
		if _, nested := types.ParseDelegation(code.Bytes); nested {
			return
		}
	} else if top && sender {
		return
	}
	if code.IsEmpty() {
		if !sender && !(top && ctx.Transaction.Frames[ctx.Index].Mode == types.FrameVerify) {
			v.fail(errors.New("validation target has no code"))
		}
		return
	}
	kind, known := v.codeKinds[code.Hash]
	if !known {
		kind = classifyValidationCode(code.Bytes)
		v.codeKinds[code.Hash] = kind
	}
	if kind == mutableValidationCode {
		v.fail(errors.New("mutable validation target"))
	} else if kind == proxyValidationCode && !slices.Contains(v.ProxyDependencies, address.Value()) {
		v.ProxyDependencies = append(v.ProxyDependencies, address.Value())
	}
}

type validationCodeKind byte

const (
	fixedValidationCode validationCodeKind = iota
	proxyValidationCode
	mutableValidationCode
)

// classifyValidationCode considers opcodes even on paths that simulation did not take.
func classifyValidationCode(code []byte) validationCodeKind {
	kind := fixedValidationCode
	for pc := 0; pc < len(code); pc++ {
		op := vm.OpCode(code[pc])
		switch {
		case op == vm.SETCODEFROM:
			return mutableValidationCode
		case op == vm.DELEGATECALL || op == vm.CALLCODE:
			kind = proxyValidationCode
		case op.IsPushWithImmediateArgs():
			pc += int(op-vm.PUSH1) + 1
		case op == vm.DUPN || op == vm.SWAPN || op == vm.EXCHANGE:
			// PUSH1 through PUSH32 are invalid operands here. Jump destination analysis
			// treats them as opcodes, so this scan must skip their data the same way.
			if pc+1 < len(code) && !vm.OpCode(code[pc+1]).IsPushWithImmediateArgs() {
				pc++
			}
		}
	}
	return kind
}

func (v *frameValidationTracer) beforeFrame() error {
	ctx := v.evm.FrameContext
	f := &ctx.Transaction.Frames[ctx.Index]
	target := accounts.InternAddress(f.ResolvedTarget(ctx.Transaction.SenderAddress))
	v.checkTarget(target, true)
	if ctx.Index == v.paymentFrame {
		// APPROVE debits MaxCost. Reservations need the payer's balance before
		// that debit so the same transaction is not counted twice.
		var err error
		v.PayerBalance, err = v.evm.TransactionState().GetBalance(target)
		if err != nil {
			return err
		}
		if f.Flags == types.FrameApprovePayment {
			hash, err := v.evm.TransactionState().GetCodeHash(target)
			if err != nil {
				return err
			}
			v.Paymaster = !hash.IsEmpty()
			if v.CanonicalPaymaster = hash == canonicalPaymasterCodeHash; v.CanonicalPaymaster {
				v.PendingWithdrawal, err = v.evm.TransactionState().GetState(target, canonicalPaymasterWithdrawalSlot)
				if err != nil {
					return err
				}
			}
		}
	}
	return v.err
}

func (v *frameValidationTracer) afterFrame() error {
	if v.err != nil {
		return v.err
	}
	ctx := v.evm.FrameContext
	f := &ctx.Transaction.Frames[ctx.Index]
	missingExecutionApproval := f.Flags&types.FrameApproveExecution != 0 && !ctx.SenderApproved
	missingPaymentApproval := f.Flags&types.FrameApprovePayment != 0 && ctx.Payer.IsNil()
	if missingExecutionApproval || missingPaymentApproval {
		return errors.New("validation frame did not approve its scope")
	}
	if ctx.Index == v.deploymentFrame {
		hash, err := v.evm.TransactionState().GetCodeHash(accounts.InternAddress(ctx.Transaction.SenderAddress))
		if err != nil {
			return err
		}
		if hash.IsEmpty() {
			return errors.New("deployment frame did not install sender code")
		}
	}
	v.Payer, v.MaxCost = ctx.Payer.Value(), ctx.MaxCost
	return nil
}

func (v *frameValidationTracer) onAccountRead(addr accounts.Address) {
	// SETCODEFROM also emits this hook, but any attempt rejects the prefix.
	// Only ECRECOVER reads can contribute to a successful validation result.
	ctx := v.evm.FrameContext
	if addr.Value() == ctx.Transaction.SenderAddress {
		return
	}
	code, err := v.evm.TransactionState().GetCode(addr)
	if err != nil {
		v.fail(err)
		return
	}
	dependency := FrameSignerDependency{
		Address:     addr.Value(),
		CodeAllowed: types.EcrecoverCodeAllowed(code),
		Canonical:   v.recoveryHash == ctx.SigningHash(),
		Paymaster:   v.Paymaster,
	}
	if !slices.Contains(v.Signers, dependency) {
		v.Signers = append(v.Signers, dependency)
	}
}

func (v *frameValidationTracer) onOpcode(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, opErr error) {
	// Attempting SETCODEFROM disqualifies the validation prefix even if the opcode faults.
	if v.err != nil || (opErr != nil && vm.OpCode(op) != vm.SETCODEFROM) {
		return
	}
	ctx := v.evm.FrameContext
	if v.CanonicalPaymaster && ctx.Index == v.paymentFrame {
		return
	}
	deploying := ctx.Index == v.deploymentFrame
	stack := scope.StackData()
	banned := false
	switch vm.OpCode(op) {
	case vm.BLOCKHASH, vm.COINBASE, vm.NUMBER, vm.SLOTNUM, vm.DIFFICULTY, vm.GASLIMIT,
		vm.GASPRICE, vm.BASEFEE, vm.BLOBBASEFEE,
		vm.BALANCE, vm.SELFBALANCE,
		vm.INVALID, vm.SELFDESTRUCT, vm.SETCODEFROM:
		banned = true
	case vm.TIMESTAMP:
		frame := &ctx.Transaction.Frames[ctx.Index]
		banned = ctx.Index != 0 || !frame.IsExpiryVerifier() || scope.Address().Value() != types.FrameExpiryVerifier || !bytes.Equal(scope.Code(), frameExpiryCode)
	case vm.GAS:
		code := scope.Code()
		banned = pc+1 >= uint64(len(code))
		if !banned {
			next := vm.OpCode(code[pc+1])
			banned = next != vm.CALL && next != vm.CALLCODE && next != vm.DELEGATECALL && next != vm.STATICCALL
		}
	case vm.CREATE, vm.CREATE2:
		banned = !deploying
		// Helper balances are not allowed dependencies under EIP-8141's pool policy:
		// https://eips.ethereum.org/EIPS/eip-8141#policy-summary
		if len(stack) > 0 && !stack[len(stack)-1].IsZero() {
			v.fail(errors.New("value transfer during frame validation"))
			return
		}
		if !banned {
			if v.creations == nil {
				v.creations = make(map[common.Address]frameCreationTrace)
			}
			address := scope.Address().Value()
			creation := v.creations[address]
			creation.count++
			creation.exact = creation.exact || vm.OpCode(op) == vm.CREATE
			v.creations[address] = creation
		}
	case vm.SSTORE:
		banned = !deploying || scope.Address().Value() != ctx.Transaction.SenderAddress
	case vm.SLOAD:
		banned = scope.Address().Value() != ctx.Transaction.SenderAddress
	case vm.EXTCODESIZE, vm.EXTCODEHASH, vm.EXTCODECOPY:
		if len(stack) > 0 {
			address := accounts.InternAddress(common.Address(stack[len(stack)-1].Bytes20()))
			if vm.OpCode(op) == vm.EXTCODEHASH {
				// Empty and funded precompiles have different EXTCODEHASH results,
				// exposing a helper balance forbidden by the pool policy:
				// https://eips.ethereum.org/EIPS/eip-8141#policy-summary
				// Proposed clarification: https://github.com/ethereum/EIPs/pull/12596
				_, banned = vm.Precompiles(v.evm.ChainRules())[address]
			}
			v.checkTarget(address, false)
		}
	case vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL:
		if len(stack) > 1 {
			v.checkTarget(accounts.InternAddress(common.Address(stack[len(stack)-2].Bytes20())), false)
		}
	case vm.APPROVE:
		if len(stack) >= 3 {
			banned = !stack[len(stack)-3].IsUint64() || stack[len(stack)-3].Uint64() != uint64(ctx.Transaction.Frames[ctx.Index].Flags)
		}
	}
	if banned {
		v.fail(fmt.Errorf("opcode %s is not allowed in frame validation", vm.OpCode(op)))
	}
}

func (v *frameValidationTracer) onEnter(depth int, typ byte, from, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	v.recoveryHash = common.Hash{}
	copy(v.recoveryHash[:], input)
	ctx := v.evm.FrameContext
	if typ == byte(vm.CREATE) || typ == byte(vm.CREATE2) {
		if ctx.Index != v.deploymentFrame || to.Value() != ctx.Transaction.SenderAddress {
			v.fail(errors.New("validation may only create the sender account"))
		}
	} else if !value.IsZero() {
		v.fail(errors.New("value transfer during frame validation"))
	}
}
