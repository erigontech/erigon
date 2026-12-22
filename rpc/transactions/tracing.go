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

package transactions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// ErrTraceTimeout is returned when a transaction trace runs out of time. The transaction may then have run in
// part only, so its state changes must not be used.
var ErrTraceTimeout = errors.New("execution timeout")

type BlockGetter interface {
	// GetBlockByHash retrieves a block from the database by hash, caching it if found.
	GetBlockByHash(hash common.Hash) (*types.Block, error)
	// GetBlock retrieves a block from the database by hash and number,
	// caching it if found.
	GetBlock(hash common.Hash, number uint64) *types.Block
}

// ComputeBlockContext returns the execution environment of a certain block.
func ComputeBlockContext(ctx context.Context, engine rules.EngineReader, header *types.Header, cfg *chain.Config,
	headerReader dbservices.HeaderReader, stateCache kvcache.Cache, txNumsReader rawdbv3.TxNumsReader, dbtx kv.TemporalTx,
	txIndex int,
) (*state.TransactionState, evmtypes.BlockContext, state.StateReader, *chain.Rules, *types.Signer, error) {
	var reader state.StateReader
	if stateCache != nil {
		cacheView, err := stateCache.View(ctx, dbtx)
		if err != nil {
			return nil, evmtypes.BlockContext{}, nil, nil, nil, err
		}
		reader, err = rpchelper.CreateHistoryCachedStateReader(ctx, cacheView, dbtx, header.Number.Uint64(), txIndex, txNumsReader)
		if err != nil {
			return nil, evmtypes.BlockContext{}, nil, nil, nil, err
		}
	} else {
		var err error
		reader, err = rpchelper.CreateHistoryStateReader(ctx, dbtx, header.Number.Uint64(), txIndex, txNumsReader)
		if err != nil {
			return nil, evmtypes.BlockContext{}, nil, nil, nil, err
		}
	}

	statedb := state.New(reader)

	getHeader := func(hash common.Hash, n uint64) (*types.Header, error) {
		return headerReader.HeaderByNumber(ctx, dbtx, n)
	}

	blockContext := protocol.NewEVMBlockContext(header, protocol.GetHashFn(header, getHeader), engine, accounts.NilAddress, cfg)
	rules := blockContext.Rules(cfg)

	// Recompute transactions up to the target index.
	signer := types.MakeSigner(cfg, header.Number.Uint64(), header.Time)

	return statedb, blockContext, reader, rules, signer, nil
}

// ComputeTxContext returns the execution environment of a certain transaction.
func ComputeTxContext(statedb *state.TransactionState, rules *chain.Rules, signer *types.Signer, block *types.Block, txIndex int) (protocol.Message, evmtypes.TxContext, error) {
	txn := block.Transactions()[txIndex]
	statedb.WithTxContext(block.NumberU64(), txIndex)
	msg, err := txn.AsMessage(*signer, block.BaseFee(), rules)
	if err != nil {
		return nil, evmtypes.TxContext{}, fmt.Errorf("convert transaction at index %d (%s) to message: %w", txIndex, txn.Hash(), err)
	}
	txContext := protocol.NewEVMTxContext(msg)
	return msg, txContext, nil
}

// TraceTx writes the transaction trace to stream and returns its gas usage. gp is the gas pool the
// transaction shares with its block; with nil it gets a pool of its own gas.
// postProcess, nil outside a block, runs on the state a successful message
// left, before the tracer ends the transaction, so the trace holds its changes.
func TraceTx(
	ctx context.Context,
	engine rules.EngineReader,
	tx types.Transaction,
	message protocol.Message,
	blockCtx evmtypes.BlockContext,
	txCtx evmtypes.TxContext,
	blockNumber *uint256.Int,
	blockHash common.Hash,
	txnIndex int,
	ts *state.TransactionState,
	postProcess func() error,
	config *tracersConfig.TraceConfig,
	chainConfig *chain.Config,
	stream *jsonstream.Stream,
	callTimeout time.Duration,
	precompiles vm.PrecompiledContracts,
	gp *protocol.GasPool,
) (txnGasUsage mdgas.TxnGasUsage, err error) {
	tracer, streaming, traceCtx, cancel, err := AssembleTracer(ctx, config, txCtx.TxHash, blockNumber, blockHash, txnIndex, stream, callTimeout)
	if err != nil {
		return mdgas.TxnGasUsage{}, err
	}
	defer cancel()
	execCb := func(evm *vm.EVM, refunds bool) (*evmtypes.ExecutionResult, error) {
		if gp == nil {
			gp = new(protocol.GasPool).AddGas(message.Gas()).AddBlobGas(message.BlobGas())
		}
		if tracer != nil && tracer.OnTxStart != nil {
			tracer.OnTxStart(evm.GetVMContext(), tx, message.From())
		}
		result, err := protocol.ApplyMessage(evm, message, gp, refunds, false /* gasBailout */, engine)
		if err == nil {
			txnGasUsage = result.TxnGasUsage
			if postProcess != nil {
				err = postProcess()
			}
		}
		if err != nil {
			if tracer != nil {
				tracer.EmitTxEnd(nil, mdgas.TxnGasUsage{}, err)
			}
			return result, err
		}
		if tracer != nil && tracer.HasTxEndHook() {
			tracer.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
		}
		return result, err
	}
	err = ExecuteTraceTx(traceCtx, blockCtx, txCtx, ts, config, chainConfig, stream, tracer, streaming, precompiles, execCb)
	return txnGasUsage, err
}

// traceTimeout lets a client lower the server timeout, never raise it.
func traceTimeout(serverTimeout time.Duration, clientTimeout *string) (time.Duration, error) {
	if clientTimeout == nil {
		return serverTimeout, nil
	}
	timeout, err := time.ParseDuration(*clientTimeout)
	if err != nil {
		return 0, err
	}
	return min(timeout, serverTimeout), nil
}

func AssembleTracer(
	ctx context.Context,
	config *tracersConfig.TraceConfig,
	txHash common.Hash,
	blockNumber *uint256.Int,
	blockHash common.Hash,
	txnIndex int,
	stream *jsonstream.Stream,
	callTimeout time.Duration,
) (*tracers.Tracer, bool, context.Context, context.CancelFunc, error) {
	// Assemble the structured logger or the JavaScript tracer
	switch {
	case config != nil && config.Tracer != nil:
		// Define a meaningful timeout of a single transaction trace
		timeout, err := traceTimeout(callTimeout, config.Timeout)
		if err != nil {
			return nil, false, nil, func() {}, err
		}

		// Construct the JavaScript tracer to execute with
		cfg := json.RawMessage("{}")
		if config.TracerConfig != nil {
			cfg = *config.TracerConfig
		}
		deadlineCtx, cancel := context.WithTimeout(ctx, timeout)
		tracer, err := tracers.New(*config.Tracer, &tracers.Context{TxHash: txHash, TxIndex: txnIndex, BlockHash: blockHash, Ctx: deadlineCtx, BlockNumber: blockNumber}, cfg)
		if err != nil {
			if deadlineCtx.Err() != nil {
				err = ErrTraceTimeout
			}
			cancel()
			return nil, false, nil, func() {}, err
		}

		// Handle timeouts and RPC cancellations
		go func() {
			<-deadlineCtx.Done()
			tracer.Stop(ErrTraceTimeout)
		}()

		return tracer, false, deadlineCtx, cancel, nil
	case config == nil:
		ctx, cancel := context.WithTimeout(ctx, callTimeout)
		return logger.NewJsonStreamLogger(nil, ctx, stream).Tracer(), true, ctx, cancel, nil
	default:
		if config.LogConfig != nil && config.LogConfig.Limit < 0 {
			return nil, false, nil, func() {}, &rpc.InvalidParamsError{Message: "limit must not be negative"}
		}
		ctx, cancel := context.WithTimeout(ctx, callTimeout)
		return logger.NewJsonStreamLogger(config.LogConfig, ctx, stream).Tracer(), true, ctx, cancel, nil
	}
}

// ExecuteTraceTx runs the transaction under the tracer AssembleTracer built, until ctx, the context it returned, ends.
func ExecuteTraceTx(
	ctx context.Context,
	blockCtx evmtypes.BlockContext,
	txCtx evmtypes.TxContext,
	ts *state.TransactionState,
	config *tracersConfig.TraceConfig,
	chainConfig *chain.Config,
	stream *jsonstream.Stream,
	tracer *tracers.Tracer,
	streaming bool,
	precompiles vm.PrecompiledContracts,
	execCb func(evm *vm.EVM, refunds bool) (*evmtypes.ExecutionResult, error),
) error {
	// Set the tracer hooks to the intra-block state before execute, so the OnLog hook may be set correctly.
	ts.SetHooks(tracer.Hooks)
	// Run the transaction with tracing enabled.
	vmConfig := vm.Config{Tracer: tracer.Hooks, NoBaseFee: true, NoBAL: true}
	evm := vm.NewEVM(vm.ZeroUnpricedBaseFee(blockCtx, txCtx, vmConfig), txCtx, ts, chainConfig, vmConfig)
	refunds := true
	if config != nil && config.NoRefunds != nil && *config.NoRefunds {
		refunds = false
	}
	if precompiles != nil {
		evm.SetPrecompiles(precompiles)
	}
	defer context.AfterFunc(ctx, evm.Cancel)()

	result, err := execCb(evm, refunds)
	// The tracers stop recording once ctx ends, so their output may be cut even if the EVM was not yet stopped.
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return ErrTraceTimeout
		}
		return ctxErr
	}
	if err != nil {
		return fmt.Errorf("tracing failed: %w", err)
	}

	// Depending on the tracer type, format and return the output
	if streaming {
		stream.WriteArrayEnd()
		stream.Field("gas")
		stream.Uint(result.ReceiptGasUsed)
		if evm.ChainRules().IsAmsterdam {
			stream.Field("regularGasUsed")
			stream.Uint(result.BlockExecutionGasUsed)
			stream.Field("stateGasUsed")
			stream.Uint(result.BlockStateGasUsed)
			stream.Field("gasRefund")
			stream.Uint(result.GasRefund)
		}
		stream.Field("failed")
		stream.WriteBool(result.Failed())
		// If the result contains a revert reason, return it.
		ret := result.Return()
		if len(result.Revert()) > 0 {
			ret = result.Revert()
		}
		ethjson.Data(stream, "returnValue", ret)
		stream.WriteObjectEnd()
	} else {
		if err := writeTracerResult(tracer, stream); err != nil {
			return err
		}
		if err := stream.Flush(); err != nil { // Client can use result of 1 tx-trace
			return err
		}
	}

	return nil
}

func writeTracerResult(tracer *tracers.Tracer, stream *jsonstream.Stream) error {
	if tracer.MarshalFastJSONTo != nil {
		return tracer.MarshalFastJSONTo(stream)
	}
	r, err := tracer.GetResult()
	if err != nil {
		return err
	}
	stream.WriteRawBytes(r)
	return nil
}

// BlockGasPool returns gp or, without it, for a message that takes its gas
// from the block, a pool of blockGasLeft, the gas its block has left before it,
// when known.
func BlockGasPool(gp *protocol.GasPool, msg protocol.Message, blockGasLeft *uint64) *protocol.GasPool {
	if gp != nil || blockGasLeft == nil || !protocol.TakesGasFromBlock(msg) {
		return gp
	}
	return new(protocol.GasPool).AddGas(*blockGasLeft).AddBlobGas(msg.BlobGas())
}
