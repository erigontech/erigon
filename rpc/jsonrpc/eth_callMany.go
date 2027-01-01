// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

type Bundle struct {
	Transactions  []ethapi.CallArgs
	BlockOverride ethapi.BlockOverrides
}

type StateContext struct {
	BlockNumber      rpc.BlockNumberOrHash
	TransactionIndex *int
}

func validateBundles(bundles []Bundle, chainID *uint256.Int) error {
	empty := true
	for b, bundle := range bundles {
		if err := bundle.BlockOverride.CheckNumber(); err != nil {
			return fmt.Errorf("bundle %d: %w", b, err)
		}
		for i := range bundle.Transactions {
			if err := ethapi.CheckChainID(bundle.Transactions[i].ChainID, chainID); err != nil {
				return fmt.Errorf("bundle %d, transaction %d: %w", b, i, err)
			}
			empty = false
		}
	}
	if empty {
		return errors.New("empty bundles")
	}
	return nil
}

// capEVMTimeout lets a client lower the server EVM timeout, never raise or remove it.
func capEVMTimeout(serverTimeout time.Duration, clientMilliSeconds int64) time.Duration {
	if clientMilliSeconds <= 0 {
		return serverTimeout
	}
	clientTimeout := time.Duration(min(clientMilliSeconds, math.MaxInt64/int64(time.Millisecond))) * time.Millisecond
	if serverTimeout > 0 {
		return min(clientTimeout, serverTimeout)
	}
	return clientTimeout
}

// setupEVMTimeout cancels the EVM registered via the returned store func once timeout
// elapses (or ctx is cancelled), and returns the deadline-carrying context. Callers must
// store the EVM once created — and again whenever it is recreated — so cancellation
// always hits the current instance, even when it fires before the EVM exists. The
// returned cleanup must be deferred.
func setupEVMTimeout(ctx context.Context, timeout time.Duration) (context.Context, func(*vm.EVM), func()) {
	evmPtr := &atomic.Pointer[vm.EVM]{}

	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	stop := context.AfterFunc(ctx, func() {
		if evm := evmPtr.Load(); evm != nil {
			evm.Cancel()
		}
	})
	store := func(evm *vm.EVM) {
		evmPtr.Store(evm)
		if ctx.Err() != nil {
			evm.Cancel()
		}
	}
	return ctx, store, func() {
		stop()
		cancel()
	}
}

// requestGasBudget is the gas all calls of a request share, as in eth_simulateV1: return data costs
// memory gas. --rpc.gascap=0 means no cap.
func requestGasBudget(gasCap uint64) uint64 {
	if gasCap == 0 {
		return math.MaxUint64 / 2
	}
	return gasCap
}

func (api *APIImpl) CallMany(ctx context.Context, bundles []Bundle, simulateContext StateContext, stateOverride *ethapi.StateOverrides, timeoutMilliSecondsPtr *int64) (_ [][]map[string]any, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if err := requireBlockSelector(simulateContext.BlockNumber); err != nil {
		return nil, err
	}
	if err := rejectPendingState(simulateContext.BlockNumber); err != nil {
		return nil, err
	}
	var (
		replayTransactions types.Transactions
		evm                *vm.EVM
		blockCtx           evmtypes.BlockContext
		txCtx              evmtypes.TxContext
		overrideBlockHash  map[uint64]common.Hash
	)

	overrideBlockHash = make(map[uint64]common.Hash)
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err := validateBundles(bundles, chainConfig.ChainID); err != nil {
		return nil, err
	}

	defer func(start time.Time) { log.Trace("Executing EVM callMany finished", "runtime", time.Since(start)) }(time.Now())

	blockNum, hash, _, err := rpchelper.ResolveExecutedBlock(ctx, simulateContext.BlockNumber.RequireCanonical, simulateContext.BlockNumber, tx, api._blockReader)
	if err != nil {
		return nil, err
	}

	err = api.checkBlockHistoryAvailable(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, hash, blockNum)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block %d(%x) not found", blockNum, hash)
	}

	// -1 is a default value for transaction index.
	// If it's -1, we will try to replay every single transaction in that block
	transactionIndex := -1

	if simulateContext.TransactionIndex != nil {
		transactionIndex = *simulateContext.TransactionIndex
	}
	if err := checkTxIndex(blockNum, transactionIndex, len(block.Transactions())); err != nil {
		return nil, err
	}

	if transactionIndex == -1 {
		transactionIndex = len(block.Transactions())
	}

	replayTransactions = block.Transactions()[:transactionIndex]

	// The state a block starts from is its parent state plus the opening system
	// transaction. Addressing it by the block itself keeps block 0 representable,
	// where the parent block number would underflow.
	cacheView, err := api.stateCache.View(ctx, tx)
	if err != nil {
		return nil, err
	}
	stateReader, err := rpchelper.CreateHistoryCachedStateReader(ctx, cacheView, tx, blockNum, 0, api._txNumReader)
	if err != nil {
		return nil, err
	}

	// Each transaction runs in a fresh per-transaction state over the one shared block
	// store; FinalizeCallTx publishes its writes there so the next one reads them.
	bs := state.NewBlockState(nil)

	header := block.HeaderNoCopy()

	var timeoutMilliSeconds int64
	if timeoutMilliSecondsPtr != nil {
		timeoutMilliSeconds = *timeoutMilliSecondsPtr
	}
	timeout := capEVMTimeout(api.evmCallTimeout, timeoutMilliSeconds)

	ctx, storeEVM, cleanup := setupEVMTimeout(ctx, timeout)
	defer cleanup()

	getHash := transactions.MakeBlockHashProvider(ctx, tx, api.viewReader(), overrideBlockHash)

	blockCtx = protocol.NewEVMBlockContext(header, getHash, api.engine(), accounts.NilAddress /* author */, chainConfig)

	signer := types.MakeSigner(chainConfig, blockNum, blockCtx.Time)
	rules := blockCtx.Rules(chainConfig)

	// Setup the gas pool (also for unmetered requests)
	// and apply the message.
	gp := new(protocol.GasPool).AddGas(math.MaxUint64).AddBlobGas(math.MaxUint64)
	for idx, txn := range replayTransactions {
		msg, err := txn.AsMessage(*signer, block.BaseFee(), rules)
		if err != nil {
			return nil, err
		}
		cur := state.AcquireExec(stateReader, bs, blockNum, idx)
		cur.SetNoConflictDetection()
		txCtx = protocol.NewEVMTxContext(msg)
		evm = vm.NewEVM(blockCtx, txCtx, cur, chainConfig, vm.Config{})
		storeEVM(evm)
		// Execute the transaction message
		_, err = protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, api.engine())
		if err != nil {
			state.ReleasePooled(cur)
			return nil, err
		}
		if err := ethapi.FinalizeCallTx(cur, rules); err != nil {
			state.ReleasePooled(cur)
			return nil, err
		}
		cancelled := evm.Cancelled()
		state.ReleasePooled(cur)
		if cancelled {
			return nil, fmt.Errorf("execution aborted (timeout = %v)", timeout)
		}
	}

	ret := make([][]map[string]any, len(bundles))

	// The bundle calls start after the replayed transactions; each gets the next index,
	// so it sees the ones before it.
	txIndex := len(replayTransactions)
	// The overrides apply after the replay: in the version map they win over the replayed writes.
	if stateOverride != nil && len(*stateOverride) > 0 {
		ov := state.AcquireExec(stateReader, bs, blockNum, txIndex)
		ov.SetNoConflictDetection()
		err := stateOverride.Override(ov, vm.ActivePrecompiledContracts(rules), rules)
		state.ReleasePooled(ov)
		if err != nil {
			return nil, err
		}
		txIndex++
	}
	gasBudget := requestGasBudget(api.GasCap)
	const budgetUsedUp = "the transactions of the request used all of --rpc.gascap"
	for bundleIdx, bundle := range bundles {
		// first change blockContext
		if err := bundle.BlockOverride.OverrideBlockContext(&blockCtx, ethapi.BlockHashOverrides(overrideBlockHash)); err != nil {
			return nil, err
		}
		activePrecompiles, err := stateOverride.ActivePrecompiles(blockCtx.Rules(chainConfig))
		if err != nil {
			return nil, err
		}
		results := make([]map[string]any, len(bundle.Transactions))
		for i := range bundle.Transactions {
			txn := &bundle.Transactions[i]
			cur := state.AcquireExec(stateReader, bs, blockNum, txIndex)
			txIndex++
			jsonResult, rerr := func() (map[string]any, error) {
				defer state.ReleasePooled(cur)
				cur.SetNoConflictDetection()
				if gasBudget == 0 {
					return nil, clientLimitExceededError(budgetUsedUp)
				}
				msg, err := txn.ToMessage(gasBudget, &blockCtx.BaseFee)
				if err != nil {
					return nil, err
				}
				msg.SetSkipExecutionGasCap(true)
				txCtx = protocol.NewEVMTxContext(msg)
				txBlockCtx := blockCtx
				txn.ZeroUnpricedBlobBaseFee(&txBlockCtx)
				vmConfig := vm.Config{NoBaseFee: true, NoReceipts: true, NoBAL: true}
				evm = vm.NewEVM(vm.ZeroUnpricedBaseFee(txBlockCtx, txCtx, vmConfig), txCtx, cur, chainConfig, vmConfig)
				evm.SetPrecompiles(activePrecompiles)
				storeEVM(evm)
				result, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, api.engine())
				if err != nil {
					if errors.Is(err, protocol.ErrIntrinsicGas) && msg.Gas() == gasBudget {
						return nil, clientLimitExceededError(budgetUsedUp)
					}
					return nil, err
				}

				if err := ethapi.FinalizeCallTx(cur, rules); err != nil {
					return nil, err
				}

				// If the timer caused an abort, return an appropriate error message
				if evm.Cancelled() {
					return nil, fmt.Errorf("execution aborted (timeout = %v)", timeout)
				}
				gasBudget -= result.ReceiptGasUsed
				if len(result.ReturnData) > api.ReturnDataLimit {
					return nil, fmt.Errorf("call returned result on length %d exceeding --rpc.returndata.limit %d", len(result.ReturnData), api.ReturnDataLimit)
				}
				jsonResult := make(map[string]any)
				if result.Err != nil {
					if len(result.Revert()) > 0 {
						revertErr := ethapi.NewRevertError(result)
						jsonResult["error"] = map[string]any{
							"message": revertErr.Error(),
							"data":    revertErr.ErrorData(),
						}
					} else {
						jsonResult["error"] = result.Err.Error()
					}
				} else {
					jsonResult["value"] = hex.EncodeToString(result.Return())
				}
				return jsonResult, nil
			}()
			if rerr != nil {
				return nil, rerr
			}
			results[i] = jsonResult
		}

		blockCtx.BlockNumber++
		blockCtx.Time++
		ret[bundleIdx] = results
	}

	return ret, err
}
