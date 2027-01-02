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
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// executeFrameTransaction owns transaction validity, frame sequencing, rollback
// boundaries and fee settlement; the EVM executes each individual frame.
// A non-nil validation tracer limits execution to the pool's validation prefix
// and causes all simulated changes to be reverted.
func (st *TxnExecutor) executeFrameTransaction(tx *types.FrameTransaction, refunds bool, validation *frameValidationTracer) (result *evmtypes.ExecutionResult, err error) {
	rules := st.evm.ChainRules()
	// Frame fee accounting uses the block's execution base fee, which AuRa can waive for certified senders.
	if !rules.IsBogota || rules.IsAura {
		return nil, types.ErrTxTypeNotSupported
	}
	intrinsic, floor, limits, err := tx.GasLimits()
	if err != nil {
		return nil, err
	}
	if err := CheckBlockGasInclusion(st.gp, limits.Execution, limits.State, tx.GetBlobGas()); err != nil {
		return nil, err
	}
	sender := accounts.InternAddress(tx.SenderAddress)
	if st.msg.CheckNonce() {
		nonce, err := st.state.GetNonce(sender)
		if err != nil {
			return nil, err
		}
		if nonce < tx.Nonce {
			return nil, &nonceError{ErrNonceTooHigh, sender, tx.Nonce, nonce}
		}
		if nonce > tx.Nonce {
			return nil, &nonceError{ErrNonceTooLow, sender, tx.Nonce, nonce}
		}
	}
	baseFee, blobBaseFee := st.evm.Context.BaseFee, st.evm.Context.BlobBaseFee
	if st.evm.Config().NoBaseFee && tx.Fees.MaxFee.IsZero() {
		blobBaseFee.Clear()
		if tx.Fees.TipCap.IsZero() {
			baseFee.Clear()
		}
	}
	budget, err := tx.Fees.Budget(limits.Total(), tx.GetBlobGas(), &baseFee, &blobBaseFee)
	if err != nil {
		return nil, err
	}
	st.state.Prepare(rules, sender, st.evm.Context.Coinbase, accounts.NilAddress, vm.ActivePrecompiles(rules), nil)
	if st.evm.Config().NoBAL {
		st.state.StopAccessRecording()
	}
	snapshot := st.state.PushSnapshot()
	defer st.state.PopSnapshot(snapshot)
	ctx := st.state.NewFrameContext(tx, budget.MaxCost)
	st.evm.FrameContext = ctx
	defer func() {
		st.evm.FrameContext = nil
		// Transaction rejection and mempool simulation undo every frame's changes.
		// A failure within an accepted transaction rolls back to the start of
		// the frame or its atomic batch.
		if err != nil || validation != nil {
			st.state.RevertToSnapshot(snapshot, err)
		}
	}()
	st.evm.BlobHashes = tx.BlobVersionedHashes
	st.evm.GasPrice = budget.GasPrice
	// Tracers need one transaction root with frames as ordered children. This
	// synthetic call emits hooks and records the root for the trace index; it does
	// not execute code or add EVM depth.
	st.evm.TraceFrame(sender, vm.FrameEntryPoint)
	if tracer := st.evm.Config().Tracer; tracer.HasEnterHook() || tracer.HasExitHook() {
		tracer.EmitEnter(0, byte(vm.CALL), sender, vm.FrameEntryPoint, false, nil, limits, uint256.Int{}, nil)
		defer func() {
			traceErr := err
			var gasUsed mdgas.MdGasUsage
			if result != nil {
				traceErr = result.Err
				gasUsed = mdgas.MdGasUsage{Execution: result.ReceiptGasUsed - result.BlockStateGasUsed, State: int64(result.BlockStateGasUsed)}
			}
			tracer.EmitExit(0, nil, gasUsed, vm.VMErrorFromErr(traceErr), err != nil)
		}()
	}
	var lastErr error
	batchStart, batchSnapshot := -1, -1
	for i := 0; i < len(tx.Frames); i++ {
		frame := &tx.Frames[i]
		ctx.Index = i
		if validation != nil {
			if err := validation.beforeFrame(); err != nil {
				return nil, err
			}
		}
		if frame.Mode == types.FrameSender && !ctx.SenderApproved {
			return nil, errors.New("sender frame without execution approval")
		}
		if batchStart < 0 && frame.Flags&types.FrameAtomicBatch != 0 {
			batchStart, batchSnapshot = i, st.state.PushSnapshot()
		}
		st.state.ResetFrameTransientStorage()
		frameSnapshot := st.state.PushSnapshot()
		logStart := st.state.LogCount()
		_, left, frameErr := st.evm.ExecuteTransactionFrame()
		if frameErr != nil {
			st.state.RevertToSnapshot(frameSnapshot, frameErr)
		}
		st.state.PopSnapshot(frameSnapshot)
		if readErr := st.state.StateReadError(); readErr != nil {
			return nil, readErr
		}
		if errors.Is(frameErr, vm.ErrTransactionStateFailed) {
			return nil, frameErr
		}
		if validation != nil && validation.err != nil {
			return nil, validation.err
		}
		if st.evm.Cancelled() {
			return nil, errors.New("frame execution cancelled")
		}
		ctx.Receipts[i].GasUsed.Execution = frame.Limits.Execution - left
		if frameErr == nil {
			ctx.Receipts[i].Status = types.ReceiptStatusSuccessful
			ctx.Receipts[i].Logs = st.state.LogsSince(logStart)
		} else {
			lastErr = frameErr
			// A failed VERIFY or PROOF rejects the transaction. Other failures affect the
			// receipts and the rollback boundary without invalidating the transaction.
			if frame.Mode == types.FrameVerify || frame.Mode == types.FrameProof {
				return nil, fmt.Errorf("verification frame %d failed: %w", i, frameErr)
			}
		}
		if validation != nil {
			if frameErr != nil {
				return nil, frameErr
			}
			if err := validation.afterFrame(); err != nil {
				return nil, err
			}
			if i == validation.paymentFrame {
				return nil, nil
			}
		}
		if batchStart >= 0 {
			if frameErr != nil {
				// The journal restores state-gas charges, including refills to earlier
				// frames. Executed frames keep their status and execution-gas usage.
				st.state.RevertToSnapshot(batchSnapshot, frameErr)
				for j := batchStart; j <= i; j++ {
					ctx.Receipts[j].Logs = nil
				}
				// The first frame without the flag is still part of this batch.
				for tx.Frames[i].Flags&types.FrameAtomicBatch != 0 {
					i++
					ctx.Receipts[i].Status = types.ReceiptStatusSkipped
					st.evm.TraceSkippedFrame(i)
				}
			}
			if frameErr != nil || frame.Flags&types.FrameAtomicBatch == 0 {
				st.state.PopSnapshot(batchSnapshot)
				batchStart, batchSnapshot = -1, -1
			}
		}
	}
	if ctx.Payer.IsNil() {
		return nil, errors.New("frame transaction without payment approval")
	}
	var used mdgas.MdGas
	used.Execution = intrinsic
	for _, receipt := range ctx.Receipts {
		used.Execution += receipt.GasUsed.Execution
		used.State += receipt.GasUsed.State
	}
	var refund uint64
	if refunds {
		refund = min(st.state.GetRefund(), used.Total()/params.RefundQuotientEIP3529)
	}
	// Refunds reduce the payer's fee, but do not free block execution capacity.
	// Apply the floor for RLP-encoded frames to execution gas before adding state gas.
	blockExecution := max(used.Execution, floor)
	paidExecution := floor
	if used.Execution > refund {
		paidExecution = max(used.Execution-refund, floor)
	}
	paid := paidExecution + used.State
	gasFee, tipPaid := budget.Settle(paid, &baseFee, &tx.Fees.TipCap)
	change := u256.Sub(budget.MaxCost, u256.Add(gasFee, budget.BlobCost))
	if err := st.state.AddBalance(ctx.Payer, change, tracing.BalanceIncreaseGasReturn); err != nil {
		return nil, err
	}
	tipped, err := st.payCoinbaseAmount(tipPaid)
	if err != nil {
		return nil, err
	}
	burned, burnAddress, err := st.burnFees(paid, budget.BlobCost)
	if err != nil {
		return nil, err
	}
	if err := st.gp.ConsumeExecution(blockExecution); err != nil {
		return nil, err
	}
	if err := st.gp.ConsumeState(used.State); err != nil {
		return nil, err
	}
	if err := st.gp.SubBlobGas(tx.GetBlobGas()); err != nil {
		return nil, err
	}
	payer := ctx.Payer.Value()
	result = &evmtypes.ExecutionResult{
		TxnGasUsage:    mdgas.TxnGasUsage{BlockExecutionGasUsed: blockExecution, BlockStateGasUsed: used.State, GasRefund: refund},
		ReceiptGasUsed: paid, MaxGasUsed: blockExecution + used.State,
		Payer: &payer, FrameReceipts: ctx.Receipts, Err: lastErr,
		FeeTipped: tipped, FeeBurnt: burned, BurntContractAddress: burnAddress,
	}
	if st.evm.Context.PostApplyMessage != nil {
		st.evm.Context.PostApplyMessage(st.state, sender, st.evm.Context.Coinbase, result, rules)
	}
	return result, nil
}
