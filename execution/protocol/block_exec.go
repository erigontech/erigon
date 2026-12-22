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
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

var blockExecutionTimer = metrics.GetOrCreateSummary("chain_execution_seconds")

type SyncMode string

const (
	// See gas_limit in https://github.com/gnosischain/specs/blob/master/execution/withdrawals.md
	SysCallGasLimit = uint64(30_000_000)
)

type RejectedTx struct {
	Index int    `json:"index"`
	Err   string `json:"error"`
}

type RejectedTxs []*RejectedTx

type EphemeralExecResult struct {
	StateRoot   common.Hash           `json:"stateRoot"`
	TxRoot      common.Hash           `json:"txRoot"`
	ReceiptRoot common.Hash           `json:"receiptsRoot"`
	LogsHash    common.Hash           `json:"logsHash"`
	Bloom       types.Bloom           `json:"logsBloom"`
	Receipts    types.Receipts        `json:"receipts"`
	Rejected    RejectedTxs           `json:"rejected,omitempty"`
	Difficulty  *math.HexOrDecimal256 `json:"currentDifficulty"`
	GasUsed     math.HexOrDecimal64   `json:"gasUsed"`
}

// ExecuteBlockEphemerally runs a block from provided stateReader and
// writes the result to the provided stateWriter
func ExecuteBlockEphemerally(
	chainConfig *chain.Config, vmConfig *vm.Config,
	blockHashFunc func(n uint64) (common.Hash, error),
	engine rules.Engine, block *types.Block,
	stateReader state.StateReader, stateWriter state.StateWriter,
	chainReader rules.ChainReader, getTracer func(txIndex int, txHash common.Hash) (*tracing.Hooks, error),
	logger log.Logger,
) (res *EphemeralExecResult, executeBlockErr error) {
	defer blockExecutionTimer.ObserveDuration(time.Now())
	bs := state.NewBlockState(nil)
	blockTracer := vmConfig.Tracer
	header := block.Header()
	blockNum := block.NumberU64()
	if blockHashFunc == nil {
		blockHashFunc = GetHashFnFromChain(header, chainReader)
	}
	blockContext := NewEVMBlockContext(header, GetHashFn(header, nil), engine, accounts.NilAddress, chainConfig)
	blockRules := blockContext.Rules(chainConfig)
	_, noopWriter := stateWriter.(*state.NoopWriter)
	writesState := stateWriter != nil && !noopWriter
	// endPhase writes the finished phase to stateWriter and publishes it to the version map for the next one.
	endPhase := func(ts *state.TransactionState) error {
		writes, err := ts.FinalizedWrites(blockRules)
		if err != nil {
			return err
		}
		ts.FlushWritesToVersionMap(writes)
		if writesState {
			if err := ts.WriteFlushedTo(writes, stateWriter); err != nil {
				return err
			}
		}
		ts.ResetIO()
		return nil
	}

	gasUsed := new(GasUsed)
	gp := new(GasPool)
	gp.AddGas(block.GasLimit()).AddBlobGas(chainConfig.GetMaxBlobGasPerBlock(block.Time()))

	if vmConfig.Tracer != nil && vmConfig.Tracer.OnBlockStart != nil {
		vmConfig.Tracer.OnBlockStart(tracing.BlockEvent{
			Block:     block,
			TD:        chainReader.GetTd(block.ParentHash(), block.NumberU64()-1),
			Finalized: chainReader.CurrentFinalizedHeader(),
			Safe:      chainReader.CurrentSafeHeader(),
		})
	}

	if vmConfig.Tracer != nil && vmConfig.Tracer.OnBlockEnd != nil {
		defer func() {
			vmConfig.Tracer.OnBlockEnd(executeBlockErr)
		}()
	}

	startState := state.AcquireExec(stateReader, bs, blockNum, -1)
	startState.SetHooks(blockTracer)
	if err := InitializeBlockExecutionWithHash(engine, chainReader, block.Header(), chainConfig, startState, logger, vmConfig.Tracer, blockHashFunc); err != nil {
		state.ReleaseExec(startState)
		return nil, err
	}
	if err := endPhase(startState); err != nil {
		state.ReleaseExec(startState)
		return nil, fmt.Errorf("init of block %d: %w", blockNum, err)
	}
	state.ReleaseExec(startState)

	var rejectedTxs []*RejectedTx
	includedTxs := make(types.Transactions, 0, block.Transactions().Len())
	receipts := make(types.Receipts, 0, block.Transactions().Len())

	for i, txn := range block.Transactions() {
		cur := state.AcquireExec(stateReader, bs, blockNum, i)
		cur.SetHooks(blockTracer)
		writeTrace := false
		if vmConfig.Tracer == nil && getTracer != nil {
			tracer, err := getTracer(i, txn.Hash())
			if err != nil {
				state.ReleaseExec(cur)
				return nil, fmt.Errorf("could not obtain tracer: %w", err)
			}
			vmConfig.Tracer = tracer
			writeTrace = true
		}
		err := CheckTxGas(engine, chainConfig.IsAmsterdam(header.Time), txn, gp)
		var receipt *types.Receipt
		if err == nil {
			receipt, err = ApplyTransactionPostProcessed(chainConfig, blockHashFunc, engine, accounts.NilAddress, gp, cur, header, txn, gasUsed, *vmConfig,
				TxPostProcess(engine, chainConfig, cur, block.Transactions(), i))
		}
		if writeTrace && vmConfig.Tracer != nil && vmConfig.Tracer.Flush != nil {
			vmConfig.Tracer.Flush(txn)
			vmConfig.Tracer = nil
		}

		if err != nil {
			if !vmConfig.StatelessExec || errors.Is(err, ErrExecPanic) {
				state.ReleaseExec(cur)
				return nil, fmt.Errorf("could not apply txn %d from block %d [%v]: %w", i, block.NumberU64(), txn.Hash().Hex(), err)
			}
			rejectedTxs = append(rejectedTxs, &RejectedTx{i, err.Error()})
		} else {
			if err := endPhase(cur); err != nil {
				state.ReleaseExec(cur)
				return nil, fmt.Errorf("could not apply txn %d from block %d [%v]: %w", i, blockNum, txn.Hash().Hex(), err)
			}
			includedTxs = append(includedTxs, txn)
			if !vmConfig.NoReceipts {
				receipts = append(receipts, receipt)
			}
		}
		state.ReleaseExec(cur)
	}

	receiptSha := types.DeriveSha(receipts)
	if !vmConfig.StatelessExec && chainConfig.IsByzantium(header.Number.Uint64()) && !vmConfig.NoReceipts && receiptSha != block.ReceiptHash() {
		if dbg.LogHashMismatchReason() {
			ethutils.LogReceipts(log.LvlWarn, "receipt hash mismatch in ExecuteBlockEphemerally", receipts, includedTxs, chainConfig, header, logger)
		}

		return nil, fmt.Errorf("mismatched receipt headers for block %d (%s != %s)", block.NumberU64(), receiptSha.Hex(), block.ReceiptHash().Hex())
	}

	// EIP-8037: compute block-level Bottleneck for Amsterdam.
	// Pre-Amsterdam: blockStateGasUsed is 0, so this is a no-op.
	blockGasUsed := gasUsed.BlockGasUsed()
	if !vmConfig.StatelessExec && blockGasUsed != header.GasUsed {
		return nil, fmt.Errorf("gas used by execution: %d, in header: %d", blockGasUsed, header.GasUsed)
	}

	if header.BlobGasUsed != nil && gasUsed.Blob != *header.BlobGasUsed {
		return nil, fmt.Errorf("blob gas used by execution: %d, in header: %d", gasUsed.Blob, *header.BlobGasUsed)
	}

	var bloom types.Bloom
	if !vmConfig.NoReceipts {
		// ApplyTransaction populated each receipt's Bloom, so merge those
		// instead of hashing all logs again.
		bloom = receipts.MergedBloom()
		if !vmConfig.StatelessExec && bloom != header.Bloom {
			return nil, fmt.Errorf("bloom computed by execution: %x, in header: %x", bloom, header.Bloom)
		}
	}
	var newBlock *types.Block
	var err error
	if !vmConfig.ReadOnly {
		txs := block.Transactions()
		endState := state.AcquireExec(stateReader, bs, blockNum, len(txs))
		endState.SetHooks(blockTracer)
		newBlock, _, err = FinalizeBlockExecutionWithHash(engine, block.Header(), txs, block.Uncles(), chainConfig, endState, receipts, block.Withdrawals(), chainReader, true, logger, blockHashFunc)
		if err != nil {
			state.ReleaseExec(endState)
			return nil, err
		}
		if err := endPhase(endState); err != nil {
			state.ReleaseExec(endState)
			return nil, fmt.Errorf("finalize of block %d: %w", blockNum, err)
		}
		endState.EndTransaction()
		state.ReleaseExec(endState)
	}
	newRoot := newBlock.Root()
	execRs := &EphemeralExecResult{
		StateRoot:   newRoot,
		TxRoot:      types.DeriveSha(includedTxs),
		ReceiptRoot: receiptSha,
		Bloom:       bloom,
		LogsHash:    bs.BlockLogsRlpHash(),
		Receipts:    receipts,
		Difficulty:  (*math.HexOrDecimal256)(header.Difficulty.ToBig()),
		GasUsed:     math.HexOrDecimal64(blockGasUsed),
		Rejected:    rejectedTxs,
	}

	return execRs, nil
}

func SysCallContract(contract accounts.Address, data []byte, chainConfig *chain.Config, ts *state.TransactionState, header *types.Header, engine rules.EngineReader, constCall bool, vmCfg vm.Config, getHash func(uint64) (common.Hash, error)) (result []byte, err error) {
	return SysCallContractWithEVM(nil, contract, data, chainConfig, ts, header, engine, constCall, vmCfg, getHash)
}

func SysCallContractWithBlockContext(contract accounts.Address, data []byte, chainConfig *chain.Config, ts *state.TransactionState, blockContext evmtypes.BlockContext, constCall bool, vmCfg vm.Config) (result []byte, err error) {
	return sysCallContract(nil, contract, data, chainConfig, ts, blockContext, constCall, vmCfg)
}

// NewSysCallEVM builds an EVM for SysCallContractWithEVM to reuse.
func NewSysCallEVM(chainConfig *chain.Config, vmCfg vm.Config) *vm.EVM {
	return vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chainConfig, vmCfg)
}

// SysCallContractWithEVM runs a system call on an EVM owned by the caller.
// Reuse preserves cancellation but replaces the block and transaction contexts,
// intra-block state and VM configuration. The EVM must not execute other calls concurrently.
// A nil EVM or one with a different chainConfig is replaced for this call.
func SysCallContractWithEVM(evm *vm.EVM, contract accounts.Address, data []byte, chainConfig *chain.Config, ts *state.TransactionState, header *types.Header, engine rules.EngineReader, constCall bool, vmCfg vm.Config, getHash func(uint64) (common.Hash, error)) (result []byte, err error) {
	if getHash == nil {
		getHash = GetHashFn(header, nil)
	}
	blockContext := NewEVMBlockContext(header, getHash, engine, accounts.NilAddress, chainConfig)
	return sysCallContract(evm, contract, data, chainConfig, ts, blockContext, constCall, vmCfg)
}

func sysCallContract(evm *vm.EVM, contract accounts.Address, data []byte, chainConfig *chain.Config, ts *state.TransactionState, blockContext evmtypes.BlockContext, constCall bool, vmCfg vm.Config) (result []byte, err error) {
	msg := types.NewMessage(
		params.SystemAddress,
		contract,
		0, &u256.Num0,
		SysCallGasLimit,
		&u256.Num0,
		nil, nil,
		data, nil,
		false, // checkNonce
		false, // checkTransaction
		false, // checkGas
		true,  // isFree
		nil,   // maxFeePerBlobGas
	)
	vmConfig := vmCfg
	vmConfig.RestoreState = constCall
	vmConfig.Tracer = nil // set to nil to avoid trace sysCallContract
	// Create a new context to be used in the EVM environment
	txContext := NewEVMTxContext(msg)
	if evm == nil || evm.ChainConfig() != chainConfig {
		evm = vm.NewEVM(blockContext, txContext, ts, chainConfig, vmConfig)
	} else {
		evm.ResetForSystemCall(blockContext, txContext, ts, vmConfig, blockContext.Rules(chainConfig))
	}
	mdGas := mdgas.MdGas{
		Execution: msg.Gas(),
		State:     0, // pre-Amsterdam: state-gas reservoir not used; spills into execution gas
	}
	if evm.ChainRules().IsAmsterdam {
		// EIP-8037: extra state-gas reservoir on top of the 30M execution budget
		// so system calls keep their pre-EIP-8037 execution margin.
		mdGas.State = params.StateGasSystemMaxSstores
	}
	// A system call starts with empty transient storage, like a transaction, so it never
	// sees values left by a transaction or by another system call.
	if constCall {
		defer ts.IsolateTransientStorage()()
	} else {
		ts.ClearTransientStorage()
	}
	ret, _, _, err := evm.Call(
		msg.From(),
		msg.To(),
		msg.Data(),
		mdGas,
		*msg.Value(),
		false,
	)
	return ret, err
}

// SysCreate is a special (system) contract creation methods for genesis constructors.
func SysCreate(contract accounts.Address, data []byte, chainConfig *chain.Config, ts *state.TransactionState, header *types.Header, getHash func(uint64) (common.Hash, error)) (result []byte, err error) {
	if getHash == nil {
		getHash = GetHashFn(header, nil)
	}
	msg := types.NewMessage(
		contract,
		accounts.NilAddress, // to
		0, &u256.Num0,
		SysCallGasLimit,
		&u256.Num0,
		nil, nil,
		data, nil,
		false, // checkNonce
		false, // checkGas
		false, // checkTransaction
		true,  // isFree
		nil,   // maxFeePerBlobGas
	)
	// Create a new context to be used in the EVM environment
	author := contract
	txContext := NewEVMTxContext(msg)
	blockContext := NewEVMBlockContext(header, getHash, nil, author, chainConfig)
	evm := vm.NewEVM(blockContext, txContext, ts, chainConfig, vm.Config{})
	mdGas := mdgas.MdGas{
		Execution: msg.Gas(),
		State:     0, // state gas reservoir will consume from execution gas for sys calls
	}
	ret, _, err := evm.SysCreate(
		msg.From(),
		msg.Data(),
		mdGas,
		*msg.Value(),
		contract,
	)
	return ret, err
}

func FinalizeBlockExecution(
	engine rules.Engine,
	header *types.Header, txs types.Transactions, uncles []*types.Header,
	cc *chain.Config,
	ts *state.TransactionState, receipts types.Receipts,
	withdrawals []*types.Withdrawal, chainReader rules.ChainReader,
	isMining bool,
	logger log.Logger,
) (newBlock *types.Block, retRequests types.FlatRequests, err error) {
	return FinalizeBlockExecutionWithHash(engine, header, txs, uncles, cc, ts, receipts, withdrawals, chainReader, isMining, logger, GetHashFnFromChain(header, chainReader))
}

func FinalizeBlockExecutionWithHash(engine rules.Engine, header *types.Header, txs types.Transactions, uncles []*types.Header, cc *chain.Config, ts *state.TransactionState, receipts types.Receipts, withdrawals []*types.Withdrawal, chainReader rules.ChainReader, isMining bool, logger log.Logger, getHash func(uint64) (common.Hash, error)) (newBlock *types.Block, retRequests types.FlatRequests, err error) {
	syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
		ret, err := SysCallContract(contract, data, cc, ts, header, engine, false /* constCall */, vm.Config{}, getHash)
		return ret, err
	}

	ts.StartAccessRecording()

	if isMining {
		newBlock, retRequests, err = engine.FinalizeAndAssemble(cc, header, ts, txs, uncles, receipts, withdrawals, chainReader, syscall, nil, logger)
	} else {
		retRequests, err = engine.Finalize(cc, header, ts, uncles, receipts, withdrawals, chainReader, syscall, false, logger)
	}
	if err != nil {
		return nil, nil, err
	}
	return newBlock, retRequests, nil
}

func InitializeBlockExecution(engine rules.Engine, chain rules.ChainHeaderReader, header *types.Header,
	cc *chain.Config, ts *state.TransactionState, logger log.Logger, tracer *tracing.Hooks,
) error {
	return InitializeBlockExecutionWithHash(engine, chain, header, cc, ts, logger, tracer, GetHashFnFromChain(header, chain))
}

func InitializeBlockExecutionWithHash(engine rules.Engine, chain rules.ChainHeaderReader, header *types.Header, cc *chain.Config, ts *state.TransactionState, logger log.Logger, tracer *tracing.Hooks, getHash func(uint64) (common.Hash, error)) error {
	err := engine.Initialize(cc, chain, header, ts, func(contract accounts.Address, data []byte, ibState *state.TransactionState, header *types.Header, constCall bool) ([]byte, error) {
		ret, err := SysCallContract(contract, data, cc, ibState, header, engine, constCall, vm.Config{}, getHash)
		return ret, err
	}, logger, tracer)
	if err != nil {
		return err
	}
	ts.EndTransaction()
	return nil
}
