// Copyright 2019 The go-ethereum Authors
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
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// PostProcessTx runs the per-transaction rule of engine, when it has one,
// after txs[i] executed on ts.
func PostProcessTx(engine rules.EngineReader, config *chain.Config, ts *state.TransactionState, txs types.Transactions, i int) error {
	p, ok := engine.(rules.TxPostProcessor)
	if !ok {
		return nil
	}
	return p.PostProcessTx(config, ts, txs, i)
}

// TxPostProcess returns PostProcessTx of txs[i] for the postProcess argument
// of the Apply*PostProcessed functions, nil when engine has no rule.
func TxPostProcess(engine rules.EngineReader, config *chain.Config, ts *state.TransactionState, txs types.Transactions, i int) func() error {
	p, ok := engine.(rules.TxPostProcessor)
	if !ok {
		return nil
	}
	return func() error { return p.PostProcessTx(config, ts, txs, i) }
}

// BindTxGas returns txn with the gas limit engine binds it to when gp is its
// block's pool before it.
func BindTxGas(engine rules.EngineReader, isAmsterdam bool, txn types.Transaction, gp *GasPool) (types.Transaction, error) {
	b, ok := engine.(rules.TxGasBinder)
	if !ok {
		return txn, nil
	}
	return b.BindTxGas(txn, MaxInclusionGas(gp, isAmsterdam, false))
}

// CheckTxGas checks that txn has the gas limit engine binds it to when gp is
// its block's pool before it.
func CheckTxGas(engine rules.EngineReader, isAmsterdam bool, txn types.Transaction, gp *GasPool) error {
	bound, err := BindTxGas(engine, isAmsterdam, txn, gp)
	if err != nil {
		return err
	}
	if have, want := txn.GetGasLimit(), bound.GetGasLimit(); have != want {
		return fmt.Errorf("%w: %d, want %d", ErrGasLimitPosition, have, want)
	}
	return nil
}

type GasUsed struct {
	Receipt        uint64 // Gas used with refunds (what the user pays) - see EIP-7778
	BlockExecution uint64 // Execution gas accumulated across block (pre-Amsterdam: same as block gas)
	BlockState     uint64 // State gas accumulated across block (EIP-8037)
	Blob           uint64 // Blob gas - see EIP-4844
}

// BlockGasUsed returns the EIP-8037 "bottleneck" gas: max(execution, state).
// Pre-Amsterdam blockStateGasUsed is 0, so this equals BlockExecution.
func (gu *GasUsed) BlockGasUsed() uint64 { return max(gu.BlockExecution, gu.BlockState) }

// AddResult accumulates one transaction: the post-refund receipt gas and the
// pre-refund gas of each block dimension (EIP-7778, EIP-8037).
func (gu *GasUsed) AddResult(result *evmtypes.ExecutionResult) {
	gu.Receipt += result.ReceiptGasUsed
	gu.BlockExecution += result.BlockExecutionGasUsed
	gu.BlockState += result.BlockStateGasUsed
}

func SetGasUsed(h *types.Header, gu *GasUsed) {
	h.GasUsed = gu.BlockGasUsed()
	if h.BlobGasUsed != nil {
		blobGasUsed := gu.Blob
		h.BlobGasUsed = &blobGasUsed
	}
}

// applyTransaction attempts to apply a transaction to the given state database
// and uses the input parameters for its environment. It returns the receipt
// for the transaction, gas used and an error if the transaction failed,
// indicating the block was invalid. A non-nil postProcess runs on the state the
// transaction left, before the transaction ends.
func applyTransaction(config *chain.Config, engine rules.EngineReader, gp *GasPool, ts *state.TransactionState,
	header *types.Header, txn types.Transaction, gasUsed *GasUsed,
	evm *vm.EVM, cfg vm.Config, postProcess func() error,
) (*types.Receipt, error) {
	var (
		receipt *types.Receipt
		result  *evmtypes.ExecutionResult
		err     error
	)

	rules := evm.ChainRules()
	blockNum := header.Number.Uint64()
	msg, err := txn.AsMessage(*types.MakeSigner(config, blockNum, header.Time), header.BaseFee, rules)
	if err != nil {
		return nil, err
	}
	msg.SetCheckNonce(!cfg.StatelessExec)

	if cfg.Tracer != nil {
		if cfg.Tracer.OnTxStart != nil {
			cfg.Tracer.OnTxStart(evm.GetVMContext(), txn, msg.From())
		}
		if cfg.Tracer.HasTxEndHook() {
			defer func() {
				if err == nil {
					return
				}
				var txnGasUsage mdgas.TxnGasUsage
				if result != nil {
					txnGasUsage = result.TxnGasUsage
				}
				cfg.Tracer.EmitTxEnd(receipt, txnGasUsage, err)
			}()
		}
	}

	txContext := NewEVMTxContext(msg)

	// Update the evm with the new transaction context.
	evm.Reset(txContext, ts)
	result, err = ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
	if err != nil {
		return nil, err
	}
	if postProcess != nil {
		err = postProcess()
		if err != nil {
			return nil, err
		}
	}
	gasUsed.AddResult(result)
	gasUsed.Blob += txn.GetBlobGas()

	// Set the receipt logs and create the bloom filter.
	// based on the eip phase, we're passing whether the root touch-delete accounts.
	if !cfg.NoReceipts {
		// by the txn
		receipt = MakeReceipt(&header.Number, header.Hash(), txn, gasUsed.Receipt, result, ts, evm)
	}
	// EndTransaction clears the journal that lets reads see the tx's own versioned writes,
	// so the tracer's tx-end hook fires first.
	if cfg.Tracer.HasTxEndHook() {
		cfg.Tracer.EmitTxEnd(receipt, result.TxnGasUsage, nil)
	}
	ts.EndTransaction()

	return receipt, nil
}

// ApplyTransaction attempts to apply a transaction to the given state database
// and uses the input parameters for its environment. It returns the receipt
// for the transaction, gas used and an error if the transaction failed,
// indicating the block was invalid.
func ApplyTransaction(config *chain.Config, blockHashFunc func(n uint64) (common.Hash, error), engine rules.EngineReader,
	author accounts.Address, gp *GasPool, ts *state.TransactionState,
	header *types.Header, txn types.Transaction, gasUsed *GasUsed, cfg vm.Config,
) (*types.Receipt, error) {
	return ApplyTransactionPostProcessed(config, blockHashFunc, engine, author, gp, ts, header, txn, gasUsed, cfg, nil)
}

// ApplyTransactionPostProcessed is ApplyTransaction with postProcess run on the
// state txn left, before the transaction ends: ended, the state answers a read
// with what the transaction read, not what it wrote.
func ApplyTransactionPostProcessed(config *chain.Config, blockHashFunc func(n uint64) (common.Hash, error), engine rules.EngineReader,
	author accounts.Address, gp *GasPool, ts *state.TransactionState,
	header *types.Header, txn types.Transaction, gasUsed *GasUsed, cfg vm.Config, postProcess func() error,
) (*types.Receipt, error) {
	// Create a new context to be used in the EVM environment
	blockContext := NewEVMBlockContext(header, blockHashFunc, engine, author, config)
	vmenv := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, cfg)

	return applyTransaction(config, engine, gp, ts, header, txn, gasUsed, vmenv, cfg, postProcess)
}

func CreateEVM(config *chain.Config, blockHashFunc func(n uint64) (common.Hash, error), engine rules.EngineReader, author accounts.Address, ts *state.TransactionState, header *types.Header, cfg vm.Config) *vm.EVM {
	// Create a new context to be used in the EVM environment
	blockContext := NewEVMBlockContext(header, blockHashFunc, engine, author, config)
	return vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, cfg)
}

func ApplyTransactionWithEVM(config *chain.Config, engine rules.EngineReader, gp *GasPool,
	ts *state.TransactionState, header *types.Header, txn types.Transaction, gasUsed *GasUsed,
	cfg vm.Config, vmenv *vm.EVM,
) (*types.Receipt, error) {
	return ApplyTransactionWithEVMPostProcessed(config, engine, gp, ts, header, txn, gasUsed, cfg, vmenv, nil)
}

// ApplyTransactionWithEVMPostProcessed is ApplyTransactionWithEVM with
// postProcess run on the state txn left, before the transaction ends.
func ApplyTransactionWithEVMPostProcessed(config *chain.Config, engine rules.EngineReader, gp *GasPool,
	ts *state.TransactionState, header *types.Header, txn types.Transaction, gasUsed *GasUsed,
	cfg vm.Config, vmenv *vm.EVM, postProcess func() error,
) (*types.Receipt, error) {
	return applyTransaction(config, engine, gp, ts, header, txn, gasUsed, vmenv, cfg, postProcess)
}

func MakeReceipt(
	blockNumber *uint256.Int,
	blockHash common.Hash,
	txn types.Transaction,
	cumulativeGasUsed uint64,
	result *evmtypes.ExecutionResult,
	ts *state.TransactionState,
	evm *vm.EVM,
) *types.Receipt {
	receipt := &types.Receipt{Type: txn.Type(), CumulativeGasUsed: cumulativeGasUsed, Payer: result.Payer, FrameReceipts: result.FrameReceipts}
	if result.Failed() {
		receipt.Status = types.ReceiptStatusFailed
	} else {
		receipt.Status = types.ReceiptStatusSuccessful
	}
	receipt.TxHash = txn.Hash()
	receipt.GasUsed = result.ReceiptGasUsed
	receipt.BlobGasUsed = txn.GetBlobGas()
	// If the transaction created a contract, store the creation address in the receipt.
	if txn.IsContractDeploy() {
		receipt.ContractAddress = types.CreateAddress(evm.Origin.Value(), txn.GetNonce())
	}
	// Set the receipt logs and create a bloom for filtering
	receipt.SetLogs(ts.GetLogs(ts.TxnIndex(), txn.Hash(), blockNumber.Uint64(), blockHash))
	// Number the logs with their block-wide indices; EndTransaction then folds them into
	// the block aggregate, advancing the count this stamp reads.
	ts.StampReceipt(receipt)
	receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
	receipt.BlockNumber = blockNumber
	receipt.TransactionIndex = uint(ts.TxnIndex())
	return receipt
}
