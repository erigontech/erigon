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

// PausableTimeout is the timeout of one struct logger trace whose output may have to wait for other
// traces: that wait must not use up the time of the trace. Only the goroutine that traces uses it.
type PausableTimeout struct {
	cancel  context.CancelCauseFunc
	timer   *time.Timer
	left    time.Duration
	resumed time.Time
}

type pausableTimeoutKey struct{}

// WithPausableTimeout makes the struct logger trace that runs under ctx take its timeout from t.
func WithPausableTimeout(ctx context.Context, t *PausableTimeout) context.Context {
	return context.WithValue(ctx, pausableTimeoutKey{}, t)
}

func (t *PausableTimeout) start(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	t.cancel, t.left = cancel, timeout
	t.Resume()
	return ctx, func() {
		t.Pause()
		cancel(nil)
	}
}

// Pause reports whether it stopped a running timeout, which Resume must then restart.
func (t *PausableTimeout) Pause() bool {
	if t.timer == nil || !t.timer.Stop() {
		return false
	}
	t.left -= time.Since(t.resumed)
	return true
}

// Resume ends the trace at once when no time is left: a timer fires on another goroutine, maybe after the trace.
func (t *PausableTimeout) Resume() {
	if t.left <= 0 {
		t.cancel(context.DeadlineExceeded)
		return
	}
	t.resumed = time.Now()
	if t.timer != nil {
		t.timer.Reset(t.left)
		return
	}
	t.timer = time.AfterFunc(t.left, func() { t.cancel(context.DeadlineExceeded) })
}

type BlockGetter interface {
	// GetBlockByHash retrieves a block from the database by hash, caching it if found.
	GetBlockByHash(hash common.Hash) (*types.Block, error)
	// GetBlock retrieves a block from the database by hash and number,
	// caching it if found.
	GetBlock(hash common.Hash, number uint64) *types.Block
}

// ComputeBlockContext returns the execution environment of a certain block.
func ComputeBlockContext(ctx context.Context, engine rules.EngineReader, header *types.Header, cfg *chain.Config,
	canonicalReader dbservices.CanonicalReader, stateCache kvcache.Cache, txNumsReader rawdbv3.TxNumsReader, dbtx kv.TemporalTx,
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

	blockContext := protocol.NewEVMBlockContext(header, ReplayBlockHashProvider(ctx, dbtx, canonicalReader, header), engine, accounts.NilAddress, cfg)
	rules := blockContext.Rules(cfg)

	signer := types.MakeSigner(cfg, header.Number.Uint64(), header.Time)

	return statedb, blockContext, reader, rules, signer, nil
}

func ReplayBlockHashProvider(ctx context.Context, tx kv.Getter, reader dbservices.CanonicalReader, header *types.Header) BlockHashProvider {
	hashes := make(map[uint64]common.Hash)
	return func(n uint64) (common.Hash, error) {
		blockNumber := header.Number.Uint64()
		if n >= blockNumber {
			return common.Hash{}, nil
		}
		if n == blockNumber-1 {
			return header.ParentHash, nil
		}
		if hash, ok := hashes[n]; ok {
			return hash, nil
		}
		hash, ok, err := reader.CanonicalHash(ctx, tx, n)
		if err != nil {
			return common.Hash{}, err
		}
		if !ok {
			return common.Hash{}, fmt.Errorf("canonical hash of block %d not found", n)
		}
		hashes[n] = hash
		return hash, nil
	}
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

// TraceTx writes the transaction trace to stream and returns its execution result. gp is the gas pool
// the transaction shares with its block; with nil it gets a pool of its own gas.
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
	config *tracersConfig.TraceConfig,
	chainConfig *chain.Config,
	stream *jsonstream.Stream,
	callTimeout time.Duration,
	precompiles vm.PrecompiledContracts,
	gp *protocol.GasPool,
) (execResult *evmtypes.ExecutionResult, err error) {
	tracer, streaming, traceCtx, cancel, err := AssembleTracer(ctx, config, txCtx.TxHash, blockNumber, blockHash, txnIndex, stream, callTimeout)
	if err != nil {
		return nil, err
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
		if err != nil {
			if tracer != nil {
				tracer.EmitTxEnd(nil, mdgas.TxnGasUsage{}, err)
			}
			return result, err
		}
		if tracer != nil && tracer.HasTxEndHook() {
			tracer.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
		}
		execResult = result
		return result, err
	}
	err = ExecuteTraceTx(traceCtx, blockCtx, txCtx, ts, config, chainConfig, stream, tracer, streaming, precompiles, execCb)
	return execResult, err
}

// traceTimeout lets a client lower the server timeout, never raise it.
func traceTimeout(serverTimeout time.Duration, clientTimeout *string) (time.Duration, error) {
	if clientTimeout == nil {
		return serverTimeout, nil
	}
	timeout, err := time.ParseDuration(*clientTimeout)
	if err != nil {
		return 0, &rpc.InvalidParamsError{Message: err.Error()}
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
	// Define a meaningful timeout of a single transaction trace
	timeout := callTimeout
	var logConfig *logger.LogConfig
	if config != nil {
		logConfig = config.LogConfig
		var err error
		if timeout, err = traceTimeout(callTimeout, config.Timeout); err != nil {
			return nil, false, nil, func() {}, err
		}
	}

	// Assemble the structured logger or the JavaScript tracer
	if config != nil && config.Tracer != nil {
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
	}

	if logConfig != nil && logConfig.Limit < 0 {
		return nil, false, nil, func() {}, &rpc.InvalidParamsError{Message: "limit must not be negative"}
	}
	var cancel context.CancelFunc
	if pausable, ok := ctx.Value(pausableTimeoutKey{}).(*PausableTimeout); ok {
		ctx, cancel = pausable.start(ctx, timeout)
	} else {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	}
	return logger.NewJsonStreamLogger(logConfig, ctx, stream).Tracer(), true, ctx, cancel, nil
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
		if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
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
