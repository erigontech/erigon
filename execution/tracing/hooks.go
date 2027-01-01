// Copyright 2024 The go-ethereum Authors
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

package tracing

import (
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// OpContext provides the context at which the opcode is being
// executed in, including the memory, stack and various contract-level information.
type OpContext interface {
	MemoryData() []byte
	StackData() []uint256.Int
	Gas() mdgas.MdGas
	Caller() accounts.Address
	Address() accounts.Address
	CallValue() uint256.Int
	CallInput() []byte
	Code() []byte
	CodeHash() accounts.CodeHash
	RefundBeforeOpcode() uint64
}

// TransactionState gives tracers access to the whole state.
type TransactionState interface {
	GetBalance(accounts.Address) (uint256.Int, error)
	GetNonce(accounts.Address) (uint64, error)
	GetCode(accounts.Address) ([]byte, error)
	GetCodeHash(accounts.Address) (accounts.CodeHash, error)
	GetState(addr accounts.Address, key accounts.StorageKey) (uint256.Int, error)
	Exist(accounts.Address) (bool, error)
	HasSelfdestructed(accounts.Address) (bool, error)
	GetRefund() uint64
}

// VMContext provides the context for the EVM execution.
type VMContext struct {
	Coinbase    accounts.Address
	BlockNumber uint64
	Time        uint64
	Random      *common.Hash
	// Effective txn gas price
	GasPrice         uint256.Int
	ChainConfig      *chain.Config
	TransactionState TransactionState

	// Rules is the resolved rule set the EVM ran under. Tracers classify
	// precompiles from it rather than rebuilding one, so a chain whose forks or
	// precompile set are resolved per-chain cannot dispatch in the EVM and stay
	// invisible to the tracer.
	Rules *chain.Rules

	TxHash common.Hash
}

// BlockEvent is emitted upon tracing an incoming block.
// It contains the block as well as consensus related information.
type BlockEvent struct {
	Block     *types.Block
	TD        *uint256.Int
	Finalized *types.Header
	Safe      *types.Header
}

type (
	/*
		- VM events -
	*/

	// TxStartHook is called before the execution of a transaction starts.
	// Call simulations don't come with a valid signature. `from` field
	// to be used for address of the caller.
	TxStartHook = func(vm *VMContext, txn types.Transaction, from accounts.Address) // i think txn should be message, we can get rid of `ToTransaction` in callargs (api.go)

	// TxEndHook is called after the execution of a transaction ends.
	TxEndHook = func(receipt *types.Receipt, err error)

	// TxEndHookV2 takes precedence over TxEndHook.
	TxEndHookV2 = func(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error)

	// EnterHook is invoked when the processing of a message starts.
	EnterHook = func(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas uint64, value uint256.Int, code []byte)

	// EnterHookV2 reports both gas balances and takes precedence over EnterHook.
	EnterHookV2 = func(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte)

	// ExitHook is invoked when the processing of a message ends.
	// `revert` is true when there was an error during the execution.
	// Exceptionally, before the homestead hardfork a contract creation that
	// ran out of gas when attempting to persist the code to database did not
	// count as a call failure and did not cause a revert of the call. This will
	// be indicated by `reverted == false` and `err == ErrCodeStoreOutOfGas`.
	ExitHook = func(depth int, output []byte, gasUsed uint64, err error, reverted bool)

	// ExitHookV2 reports multidimensional gas usage and takes precedence over ExitHook.
	ExitHookV2 = func(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool)

	// OpcodeHook is invoked just prior to the execution of an opcode.
	OpcodeHook = func(pc uint64, op byte, gas, cost uint64, scope OpContext, rData []byte, depth int, err error)

	// OpcodeHookV2 reports execution and state gas and takes precedence over OpcodeHook.
	OpcodeHookV2 = func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope OpContext, rData []byte, depth int, err error)

	// FaultHook is invoked when an error occurs during the execution of an opcode.
	FaultHook = func(pc uint64, op byte, gas, cost uint64, scope OpContext, depth int, err error)

	// FaultHookV2 reports execution and state gas and takes precedence over FaultHook.
	FaultHookV2 = func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope OpContext, depth int, err error)

	// GasChangeHook reports changes to the execution gas balance.
	GasChangeHook = func(old, new uint64, reason GasChangeReason)

	// GasChangeHookV2 takes precedence over GasChangeHook when both are registered.
	GasChangeHookV2 = func(old, new mdgas.MdGas, reason GasChangeReason)

	/*
		- Chain events -
	*/

	// BlockchainInitHook is called when the blockchain is initialized.
	BlockchainInitHook = func(chainConfig *chain.Config)

	// BlockStartHook is called before executing `block`.
	// `td` is the total difficulty prior to `block`.
	BlockStartHook = func(event BlockEvent)

	// BlockEndHook is called after executing a block.
	BlockEndHook = func(err error)

	// BlockAccessListHook is called after a block is executed with the block access
	// list built from its execution. It lets a caller observe the BAL on any fork
	// (the consensus BAL path runs only once Amsterdam is active), without a build flag.
	BlockAccessListHook = func(blockNum uint64, bal types.BlockAccessList)

	// GenesisBlockHook is called when the genesis block is being processed.
	GenesisBlockHook = func(genesis *types.Block, alloc types.GenesisAlloc)

	// OnSystemCallStartHook is called before a system call.
	//
	// After this hook, the EVM call tracing will happened as usual so you will receive a `OnEnter/OnExit`
	// as well as state hooks between this hook and the `OnSystemCallEndHook`.
	//
	// Note that system call happens outside normal transaction execution, so the `OnTxStart/OnTxEnd` hooks
	// will not be invoked.
	OnSystemCallStartHook = func()

	// OnSystemCallStartHookV2 is called when a system call is about to be executed. Refer
	// to `OnSystemCallStartHook` for more information.
	OnSystemCallStartHookV2 = func(vm *VMContext)

	// OnSystemCallEndHook is called after a system call finishes.
	OnSystemCallEndHook = func()

	/*
		- State events -
	*/

	// AccountAccessHook reports an account access by a precompile
	// before its gas charge. The charge can fail, so handlers must leave the
	// account unread and its warmth unchanged in execution state.
	AccountAccessHook = func(addr accounts.Address)

	// AccountReadHook runs before a precompile reads the account,
	// after the access charge succeeds.
	AccountReadHook = func(addr accounts.Address)

	// DelegateReadHook runs after a call frame loads its code from the EIP-7702 or
	// EIP-7851 delegate of the called account, before the frame's enter hook.
	DelegateReadHook = func(delegate accounts.Address)

	// StorageAccessHook runs when protocol code reads or writes a storage slot
	// without executing SLOAD or SSTORE. It runs after the charge for the
	// access succeeds and before a write changes the slot.
	StorageAccessHook = func(addr accounts.Address, slot accounts.StorageKey)

	// BalanceChangeHook is called when the balance of an account changes.
	BalanceChangeHook = func(addr accounts.Address, prev, new uint256.Int, reason BalanceChangeReason)

	// NonceChangeHook is called when the nonce of an account changes.
	NonceChangeHook = func(addr accounts.Address, prev, new uint64)

	// NonceChangeHookV2 is called when the nonce of an account changes.
	NonceChangeHookV2 = func(addr accounts.Address, prev, new uint64, reason NonceChangeReason)

	// CodeChangeHook is called when the code of an account changes.
	CodeChangeHook = func(addr accounts.Address, prevCodeHash accounts.CodeHash, prevCode []byte, codeHash accounts.CodeHash, code []byte)

	// CodeChangeHookV2 is called when the code of an account changes.
	CodeChangeHookV2 = func(addr accounts.Address, prevCodeHash accounts.CodeHash, prevCode []byte, codeHash accounts.CodeHash, code []byte, reason CodeChangeReason)

	// StorageChangeHook is called when the storage of an account changes.
	StorageChangeHook = func(addr accounts.Address, slot accounts.StorageKey, prev, new uint256.Int)

	// LogHook is called when a log is emitted.
	LogHook = func(log *types.Log)
)

type Hooks struct {
	// VM events
	OnTxStart     TxStartHook
	OnTxEnd       TxEndHook
	OnTxEndV2     TxEndHookV2
	OnEnter       EnterHook
	OnEnterV2     EnterHookV2
	OnExit        ExitHook
	OnExitV2      ExitHookV2
	OnOpcode      OpcodeHook
	OnOpcodeV2    OpcodeHookV2
	OnFault       FaultHook
	OnFaultV2     FaultHookV2
	OnGasChange   GasChangeHook
	OnGasChangeV2 GasChangeHookV2
	OnOpcodeMask  *OpcodeMask
	// Chain events
	OnBlockchainInit    BlockchainInitHook
	OnBlockStart        BlockStartHook
	OnBlockEnd          BlockEndHook
	OnBlockAccessList   BlockAccessListHook
	OnGenesisBlock      GenesisBlockHook
	OnSystemCallStart   OnSystemCallStartHook
	OnSystemCallStartV2 OnSystemCallStartHookV2
	OnSystemCallEnd     OnSystemCallEndHook
	// State events
	OnAccountAccess AccountAccessHook
	OnAccountRead   AccountReadHook
	OnDelegateRead  DelegateReadHook
	OnStorageAccess StorageAccessHook
	OnBalanceChange BalanceChangeHook
	OnNonceChange   NonceChangeHook
	OnNonceChangeV2 NonceChangeHookV2
	OnCodeChange    CodeChangeHook
	OnCodeChangeV2  CodeChangeHookV2
	OnStorageChange StorageChangeHook
	OnLog           LogHook
	Flush           func(tx types.Transaction)
}

func (h *Hooks) HasTxEndHook() bool {
	return h != nil && (h.OnTxEndV2 != nil || h.OnTxEnd != nil)
}

func (h *Hooks) EmitTxEnd(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
	if h == nil {
		return
	}
	if h.OnTxEndV2 != nil {
		h.OnTxEndV2(receipt, txnGasUsage, err)
	} else if h.OnTxEnd != nil {
		h.OnTxEnd(receipt, err)
	}
}

func (h *Hooks) HasEnterHook() bool {
	return h != nil && (h.OnEnterV2 != nil || h.OnEnter != nil)
}

func (h *Hooks) EmitEnter(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	if h == nil {
		return
	}
	if h.OnEnterV2 != nil {
		h.OnEnterV2(depth, typ, from, to, precompile, input, gas, value, code)
	} else if h.OnEnter != nil {
		h.OnEnter(depth, typ, from, to, precompile, input, gas.Execution, value, code)
	}
}

func (h *Hooks) HasExitHook() bool {
	return h != nil && (h.OnExitV2 != nil || h.OnExit != nil)
}

func (h *Hooks) EmitExit(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if h == nil {
		return
	}
	if h.OnExitV2 != nil {
		h.OnExitV2(depth, output, gasUsed, err, reverted)
	} else if h.OnExit != nil {
		h.OnExit(depth, output, gasUsed.Execution, err, reverted)
	}
}

func (h *Hooks) HasOpcodeHook() bool {
	return h != nil && (h.OnOpcodeV2 != nil || h.OnOpcode != nil)
}

func (h *Hooks) EmitOpcode(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope OpContext, rData []byte, depth int, err error) {
	if h == nil {
		return
	}
	if h.OnOpcodeV2 != nil {
		h.OnOpcodeV2(pc, op, gas, cost, scope, rData, depth, err)
	} else if h.OnOpcode != nil {
		h.OnOpcode(pc, op, gas.Execution, cost.Execution, scope, rData, depth, err)
	}
}

func (h *Hooks) HasFaultHook() bool {
	return h != nil && (h.OnFaultV2 != nil || h.OnFault != nil)
}

func (h *Hooks) EmitFault(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope OpContext, depth int, err error) {
	if h == nil {
		return
	}
	if h.OnFaultV2 != nil {
		h.OnFaultV2(pc, op, gas, cost, scope, depth, err)
	} else if h.OnFault != nil {
		h.OnFault(pc, op, gas.Execution, cost.Execution, scope, depth, err)
	}
}

func (h *Hooks) HasGasChangeHook() bool {
	return h != nil && (h.OnGasChangeV2 != nil || h.OnGasChange != nil)
}

// EmitGasChange prefers V2; the legacy hook receives only execution gas.
func (h *Hooks) EmitGasChange(old, new mdgas.MdGas, reason GasChangeReason) {
	if h == nil || reason == GasChangeIgnored {
		return
	}
	if h.OnGasChangeV2 != nil {
		h.OnGasChangeV2(old, new, reason)
	} else if h.OnGasChange != nil {
		h.OnGasChange(old.Execution, new.Execution, reason)
	}
}

func (h *Hooks) EmitSystemCallStart(vmctx *VMContext) {
	if h == nil {
		return
	}
	if h.OnSystemCallStartV2 != nil && vmctx != nil {
		h.OnSystemCallStartV2(vmctx)
	} else if h.OnSystemCallStart != nil {
		h.OnSystemCallStart()
	}
}

// BalanceChangeReason is used to indicate the reason for a balance change, useful
// for tracing and reporting.
type BalanceChangeReason byte

//go:generate stringer -type=BalanceChangeReason -output gen_balance_change_reason_stringer.go

const (
	BalanceChangeUnspecified BalanceChangeReason = 0

	// Issuance
	// BalanceIncreaseRewardMineUncle is a reward for mining an uncle block.
	BalanceIncreaseRewardMineUncle BalanceChangeReason = 1
	// BalanceIncreaseRewardMineBlock is a reward for mining a block.
	BalanceIncreaseRewardMineBlock BalanceChangeReason = 2
	// BalanceIncreaseWithdrawal is ether withdrawn from the beacon chain.
	BalanceIncreaseWithdrawal BalanceChangeReason = 3
	// BalanceIncreaseGenesisBalance is ether allocated at the genesis block.
	BalanceIncreaseGenesisBalance BalanceChangeReason = 4

	// Transaction fees
	// BalanceIncreaseRewardTransactionFee is the transaction tip increasing block builder's balance.
	BalanceIncreaseRewardTransactionFee BalanceChangeReason = 5
	// BalanceDecreaseGasBuy is spent to purchase gas for execution a transaction.
	// Part of this gas will be burnt as per EIP-1559 rules.
	BalanceDecreaseGasBuy BalanceChangeReason = 6
	// BalanceIncreaseGasReturn is ether returned for unused gas at the end of execution.
	BalanceIncreaseGasReturn BalanceChangeReason = 7

	// DAO fork
	// BalanceIncreaseDaoContract is ether sent to the DAO refund contract.
	BalanceIncreaseDaoContract BalanceChangeReason = 8
	// BalanceDecreaseDaoAccount is ether taken from a DAO account to be moved to the refund contract.
	BalanceDecreaseDaoAccount BalanceChangeReason = 9

	// BalanceChangeTransfer is ether transferred via a call.
	// it is a decrease for the sender and an increase for the recipient.
	BalanceChangeTransfer BalanceChangeReason = 10
	// BalanceChangeTouchAccount is a transfer of zero value. It is only there to
	// touch-create an account.
	BalanceChangeTouchAccount BalanceChangeReason = 11

	// BalanceIncreaseSelfdestruct is added to the recipient as indicated by a selfdestructing account.
	BalanceIncreaseSelfdestruct BalanceChangeReason = 12
	// BalanceDecreaseSelfdestruct is deducted from a contract due to self-destruct.
	BalanceDecreaseSelfdestruct BalanceChangeReason = 13
	// BalanceDecreaseSelfdestructBurn is ether that is sent to an already self-destructed
	// account within the same txn (captured at end of tx).
	// Note it doesn't account for a self-destruct which appoints itself as recipient.
	BalanceDecreaseSelfdestructBurn BalanceChangeReason = 14
	// BalanceChangeRevert is emitted when the balance is reverted back to a previous value due to call failure.
	// It is only emitted when the tracer has opted in to use the journaling wrapper (WrapWithJournal).
	BalanceChangeRevert BalanceChangeReason = 15
)

// GasChangeReason is used to indicate the reason for a gas change, useful
// for tracing and reporting.
//
// There is essentially two types of gas changes, those that can be emitted once per transaction
// and those that can be emitted on a call basis, so possibly multiple times per transaction.
//
// They can be recognized easily by their name, those that start with `GasChangeTx` are emitted
// once per transaction, while those that start with `GasChangeCall` are emitted on a call basis.
type GasChangeReason byte

//go:generate stringer -type=GasChangeReason -output gen_gas_change_reason_stringer.go

const (
	GasChangeUnspecified GasChangeReason = 0

	// GasChangeTxInitialBalance is the initial balance for the call which will be equal to the gasLimit of the call. There is only
	// one such gas change per transaction.
	GasChangeTxInitialBalance GasChangeReason = 1
	// GasChangeTxIntrinsicGas is the amount of gas that will be charged for the intrinsic cost of the transaction, there is
	// always exactly one of those per transaction.
	GasChangeTxIntrinsicGas GasChangeReason = 2
	// GasChangeTxRefunds is the sum of all refunds which happened during the txn execution (e.g. storage slot being cleared)
	// this generates an increase in gas. There is at most one of such gas change per transaction.
	GasChangeTxRefunds GasChangeReason = 3
	// GasChangeTxLeftOverReturned is the amount of gas left over at the end of transaction's execution that will be returned
	// to the chain. This change will always be a negative change as we "drain" left over gas towards 0. If there was no gas
	// left at the end of execution, no such even will be emitted. The returned gas's value in Wei is returned to caller.
	// There is at most one of such gas change per transaction.
	GasChangeTxLeftOverReturned GasChangeReason = 4

	// GasChangeCallInitialBalance is the initial balance for the call which will be equal to the gasLimit of the call. There is only
	// one such gas change per call.
	GasChangeCallInitialBalance GasChangeReason = 5
	// GasChangeCallLeftOverReturned is the amount of gas left over that will be returned to the caller, this change will always
	// be a negative change as we "drain" left over gas towards 0. If there was no gas left at the end of execution, no such even
	// will be emitted.
	GasChangeCallLeftOverReturned GasChangeReason = 6
	// GasChangeCallLeftOverRefunded is the amount of gas that will be refunded to the call after the child call execution it
	// executed completed. This value is always positive as we are giving gas back to the you, the left over gas of the child.
	// If there was no gas left to be refunded, no such even will be emitted.
	GasChangeCallLeftOverRefunded GasChangeReason = 7
	// GasChangeCallContractCreation is gas forwarded to a CREATE child.
	GasChangeCallContractCreation GasChangeReason = 8
	// GasChangeCallContractCreation2 is gas forwarded to a CREATE2 child.
	GasChangeCallContractCreation2 GasChangeReason = 9
	// GasChangeCallCodeStorage is the amount of gas that will be charged for code storage.
	GasChangeCallCodeStorage GasChangeReason = 10
	// GasChangeCallOpCode is the amount of gas that will be charged for an opcode executed by the EVM, exact opcode that was
	// performed can be check by `OnOpcode` handling.
	GasChangeCallOpCode GasChangeReason = 11
	// GasChangeCallPrecompiledContract is the amount of gas that will be charged for a precompiled contract execution.
	GasChangeCallPrecompiledContract GasChangeReason = 12
	// GasChangeCallStorageColdAccess is the amount of gas that will be charged for a cold storage access as controlled by EIP2929 rules.
	GasChangeCallStorageColdAccess GasChangeReason = 13
	// GasChangeCallFailedExecution burns the remaining execution gas on an exceptional halt or a rejected proof.
	GasChangeCallFailedExecution GasChangeReason = 14
	// GasChangeDelegatedDesignation records the gas charged to access the delegate.
	GasChangeDelegatedDesignation GasChangeReason = 15
	// GasChangeCallStateGasReturned is EIP-8037 state gas moving out of the reservoir back into gas_left, after a
	// child frame refilled a slot this frame had spilled gas_left to allocate. This value is always positive. It is
	// not GasChangeCallLeftOverRefunded: no gas crosses a frame boundary, it changes dimension within one frame.
	GasChangeCallStateGasReturned GasChangeReason = 16
	// GasChangeRefundRevertedState is state gas restored on frame rollback.
	GasChangeRefundRevertedState GasChangeReason = 17
	// GasChangeCallGasForwarded is gas forwarded to a child call.
	GasChangeCallGasForwarded GasChangeReason = 18
	// state gas charged for account creation before the transaction's first frame.
	GasChangeRuntimeNewAccount GasChangeReason = 19
	// GasChangeTxAuthorization is gas charged for processing an EIP-7702 authorization.
	GasChangeTxAuthorization GasChangeReason = 20
	// GasChangeRefundAccountCreation is state gas refunded for cancelled account creation.
	GasChangeRefundAccountCreation GasChangeReason = 21
	// gas charged to reach the transaction calldata floor.
	GasChangeTxDataFloor GasChangeReason = 22
	// GasChangeCallFrameEntry is gas charged on entry to a transaction frame before its code runs.
	GasChangeCallFrameEntry GasChangeReason = 23
	// GasChangeCallProof charges the rest of a successful proof frame's execution budget.
	GasChangeCallProof GasChangeReason = 24

	// GasChangeIgnored is a special value that can be used to indicate that the gas change should be ignored as
	// it will be "manually" tracked by a direct emit of the gas change event.
	GasChangeIgnored GasChangeReason = 0xFF
)

// NonceChangeReason is used to indicate the reason for a nonce change.
type NonceChangeReason byte

//go:generate go run golang.org/x/tools/cmd/stringer -type=NonceChangeReason -trimprefix NonceChange -output gen_nonce_change_reason_stringer.go

const (
	NonceChangeUnspecified NonceChangeReason = 0

	// NonceChangeGenesis is the nonce allocated to accounts at genesis.
	NonceChangeGenesis NonceChangeReason = 1

	// NonceChangeEoACall is the nonce change due to an EoA call.
	NonceChangeEoACall NonceChangeReason = 2

	// NonceChangeContractCreator is the nonce change of an account creating a contract.
	NonceChangeContractCreator NonceChangeReason = 3

	// NonceChangeNewContract is the nonce change of a newly created contract.
	NonceChangeNewContract NonceChangeReason = 4

	// NonceChangeAuthorization is the nonce change due to an EIP-7702 authorization.
	NonceChangeAuthorization NonceChangeReason = 5

	// NonceChangeRevert is emitted when the nonce is reverted back to a previous value due to call failure.
	// It is only emitted when the tracer has opted in to use the journaling wrapper (WrapWithJournal).
	NonceChangeRevert NonceChangeReason = 6

	// NonceChangeSelfdestruct is emitted when the nonce is reset to zero due to a self-destruct.
	// Spelling (lowercase "d") matches geth; CodeChangeSelfDestruct uses capital "D" — same
	// inconsistency carried for parity.
	NonceChangeSelfdestruct NonceChangeReason = 7
)

// CodeChangeReason is used to indicate the reason for a code change.
type CodeChangeReason byte

//go:generate go run golang.org/x/tools/cmd/stringer -type=CodeChangeReason -trimprefix=CodeChange -output gen_code_change_reason_stringer.go

const (
	CodeChangeUnspecified CodeChangeReason = 0

	// CodeChangeContractCreation records code deposited from the initcode's return data.
	CodeChangeContractCreation CodeChangeReason = 1

	// CodeChangeGenesis is when contract code is set during blockchain genesis or initial setup.
	CodeChangeGenesis CodeChangeReason = 2

	// CodeChangeAuthorization is when code is set via EIP-7702 Set Code Authorization.
	CodeChangeAuthorization CodeChangeReason = 3

	// CodeChangeAuthorizationClear is when EIP-7702 delegation is cleared by setting to zero address.
	CodeChangeAuthorizationClear CodeChangeReason = 4

	// CodeChangeSelfDestruct is when contract code is cleared due to self-destruct.
	CodeChangeSelfDestruct CodeChangeReason = 5

	// CodeChangeRevert is emitted when the code is reverted back to a previous value due to call failure.
	// It is only emitted when the tracer has opted in to use the journaling wrapper (WrapWithJournal).
	CodeChangeRevert CodeChangeReason = 6

	// CodeChangeSelfDelegation records the ECDSA-disabled delegation indicator
	// installed by SETSELFDELEGATE or EIP-8141's default setDelegate call.
	CodeChangeSelfDelegation CodeChangeReason = 7
)

// OpcodeMask is the set of opcodes a tracer asks to see, one bit per opcode so the
// whole set is 32 bytes and the interpreter's test stays inside one cache line.
// The words are unexported so a mask shared by several tracers cannot be narrowed
// through one of them.
type OpcodeMask struct{ words [4]uint64 }

// NewOpcodeMask returns a mask holding exactly ops.
func NewOpcodeMask(ops ...byte) *OpcodeMask {
	var m OpcodeMask
	for _, op := range ops {
		m.words[op>>6] |= 1 << (op & 63)
	}
	return &m
}

// wants reports whether op is in the mask. A nil mask wants everything.
func (m *OpcodeMask) wants(op byte) bool {
	return m == nil || m.words[op>>6]&(1<<(op&63)) != 0
}

// WantsOpcode reports whether the hooks ask to see op.
func (h *Hooks) WantsOpcode(op byte) bool { return h.OnOpcodeMask.wants(op) }

// WantsAnyOpcode reports whether the hooks ask to see any op in m.
func (h *Hooks) WantsAnyOpcode(m *OpcodeMask) bool {
	if h.OnOpcodeMask == nil {
		return true
	}
	for i, w := range h.OnOpcodeMask.words {
		if w&m.words[i] != 0 {
			return true
		}
	}
	return false
}
