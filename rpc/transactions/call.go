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
	"fmt"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	ethapi2 "github.com/erigontech/erigon/rpc/ethapi"
)

// DoCall runs a call. result.ReturnData lives in pooled state: read it before calling release.
func DoCall(
	ctx context.Context,
	engine rules.EngineReader,
	args ethapi2.CallArgs,
	tx kv.Tx,
	blockNrOrHash rpc.BlockNumberOrHash,
	header *types.Header,
	stateOverrides *ethapi2.StateOverrides,
	blockOverrides *ethapi2.BlockOverrides,
	gasCap uint64,
	chainConfig *chain.Config,
	stateReader state.StateReader,
	headerReader dbservices.HeaderReader,
	callTimeout time.Duration,
) (result *evmtypes.ExecutionResult, release func(), err error) {
	// todo: Pending state is only known by the miner
	/*
		if blockNrOrHash.BlockNumber != nil && *blockNrOrHash.BlockNumber == rpc.PendingBlockNumber {
			block, state, _ := b.eth.miner.Pending()
			return state, block.Header(), nil
		}
	*/

	// Setup context so it may be cancelled the call has completed
	// or, in case of unmetered gas, setup a context with a timeout.
	var cancel context.CancelFunc
	if callTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, callTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	// Make sure the context is cancelled when the call has completed
	// this makes sure resources are cleaned up.
	defer cancel()

	effectiveHeader := blockOverrides.OverrideHeader(header)

	// Get a new instance of the EVM.
	msg, err := args.ToMessage(gasCap, effectiveHeader.BaseFee)
	if err != nil {
		return nil, nil, err
	}
	msg.SetSkipExecutionGasCap(true)
	blockCtx := NewEVMBlockContext(engine, effectiveHeader, blockNrOrHash.RequireCanonical, tx, headerReader, chainConfig)
	if blockOverrides != nil {
		if err := blockOverrides.Override(&blockCtx); err != nil {
			return nil, nil, err
		}
	}
	args.ZeroUnpricedBlobBaseFee(&blockCtx)

	// State, code and balance overrides are read through the base view; only a
	// MovePrecompileTo override changes the EVM's precompile set.
	reader := stateReader
	var precompiles vm.PrecompiledContracts
	if stateOverrides != nil {
		rules := blockCtx.Rules(chainConfig)
		if reader, err = ethapi2.NewOverrideReader(stateReader, stateOverrides, rules); err != nil {
			return nil, nil, err
		}
		if precompiles, err = stateOverrides.ActivePrecompiles(rules); err != nil {
			return nil, nil, err
		}
	}

	ts := state.NewPooled(reader)
	defer func() {
		if err != nil {
			state.ReleasePooled(ts)
		}
	}()
	VersionedCallState(ts)

	txCtx := protocol.NewEVMTxContext(msg)
	vmConfig := vm.Config{NoBaseFee: true, NoReceipts: true, NoBAL: true}
	evm := vm.NewEVM(vm.ZeroUnpricedBaseFee(blockCtx, txCtx, vmConfig), txCtx, ts, chainConfig, vmConfig)
	if precompiles != nil {
		evm.SetPrecompiles(precompiles)
	}
	// stop() runs before cancel() (LIFO), so the callback cannot fire for a later call, and
	// this EVM is not reused, so a callback already running needs no join.
	var timedOut atomic.Bool
	stop := context.AfterFunc(ctx, func() {
		timedOut.Store(true)
		evm.Cancel()
	})
	defer stop()

	result, err = ApplyCallMessage(evm, msg, engine)
	if err != nil {
		return nil, nil, err
	}

	// If the timer caused an abort, return an appropriate error message
	if timedOut.Load() {
		return nil, nil, fmt.Errorf("execution aborted (timeout = %v)", callTimeout)
	}
	return result, func() { state.ReleasePooled(ts) }, nil
}

// ApplyCallMessage runs msg with refunds as a message whose writes are never finalized. It calls SetNoOrigins, so it must
// run after any state the caller finalizes, such as the state overrides, and FinalizedWrites refuses the state after it.
func ApplyCallMessage(evm *vm.EVM, msg protocol.Message, engine rules.EngineReader) (*evmtypes.ExecutionResult, error) {
	evm.TransactionState().SetNoOrigins()
	gp := new(protocol.GasPool).AddGas(msg.Gas()).AddBlobGas(msg.BlobGas())
	return protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
}

func NewEVMBlockContextWithOverrides(ctx context.Context, engine rules.EngineReader, header *types.Header, tx kv.Getter,
	reader dbservices.CanonicalReader, config *chain.Config, blockOverrides *ethapi2.BlockOverrides, blockHashOverrides ethapi2.BlockHashOverrides,
) (evmtypes.BlockContext, error) {
	blockHashFunc := MakeBlockHashProvider(ctx, tx, reader, blockHashOverrides)
	blockContext := protocol.NewEVMBlockContext(header, blockHashFunc, engine, accounts.NilAddress /* author */, config)
	err := blockOverrides.OverrideBlockContext(&blockContext, blockHashOverrides)
	return blockContext, err
}

func NewEVMBlockContext(engine rules.EngineReader, header *types.Header, requireCanonical bool, tx kv.Getter,
	headerReader dbservices.HeaderReader, config *chain.Config,
) evmtypes.BlockContext {
	blockHashFunc := MakeHeaderGetter(requireCanonical, tx, headerReader)
	return protocol.NewEVMBlockContext(header, blockHashFunc, engine, accounts.NilAddress /* author */, config)
}

type BlockHashProvider func(blockNum uint64) (common.Hash, error)

func MakeBlockHashProvider(ctx context.Context, tx kv.Getter, reader dbservices.CanonicalReader, overrides ethapi2.BlockHashOverrides) BlockHashProvider {
	return func(blockNum uint64) (common.Hash, error) {
		if blockHash, ok := overrides[blockNum]; ok {
			return blockHash, nil
		}
		blockHash, ok, err := reader.CanonicalHash(ctx, tx, blockNum)
		if err != nil || !ok {
			log.Debug("[evm] canonical hash not found", "blockNum", blockNum, "ok", ok, "err", err)
		}
		return blockHash, err
	}
}

func MakeHeaderGetter(requireCanonical bool, tx kv.Getter, headerReader dbservices.HeaderReader) BlockHashProvider {
	return func(n uint64) (common.Hash, error) {
		h, err := headerReader.HeaderByNumber(context.Background(), tx, n)
		if err != nil {
			log.Error("Can't get block hash by number", "number", n, "only-canonical", requireCanonical)
			return common.Hash{}, err
		}
		if h == nil {
			log.Warn("[evm] header is nil", "blockNum", n)
			return common.Hash{}, nil
		}
		return h.Hash(), nil
	}
}

type ReusableCaller struct {
	evm            *vm.EVM
	gasCap         uint64
	baseFee        *uint256.Int
	stateReader    state.StateReader
	stateOverrides *ethapi2.StateOverrides
	rules          *chain.Rules
	callTimeout    time.Duration
	message        *types.Message
}

// Close returns the state built by the last DoCallWithNewGas to its pools.
// r.evm is never cleared: the timeout watcher goroutine reads it and is never awaited.
func (r *ReusableCaller) Close() {
	if ts := r.evm.TransactionState(); ts != nil {
		state.ReleasePooled(ts)
	}
}

func (r *ReusableCaller) Message() *types.Message { return r.message }

// VersionedCallState puts a one-shot call on the versioned state path block execution
// uses. Reset clears the flags, so a reused state calls this again.
func VersionedCallState(ts *state.TransactionState) {
	VersionedBlockState(ts)
	ts.SetNoConflictDetection()
}

// VersionedBlockState is VersionedCallState for a state that runs several txs in order:
// a later tx may re-create an account an earlier one destroyed, so CreateAccount keeps
// the read that carries the balance it was given in between. The caller establishes the
// fresh version map (via New/NewPooled or Reset) before calling this.
func VersionedBlockState(ts *state.TransactionState) {
	ts.WithTxContext(0, 0)
}

// InitialState returns the state every call runs against, rewound to the request's
// overrides. eth_estimateGas probes the same state several times, so the state object
// is reused and reset rather than rebuilt: Reset returns its objects to their pools,
// which is what building a new one would have to allocate again.
// The precompiles come with it because a MovePrecompileTo override changes them.
// The state stays owned by the EVM, so Close must not run until the last probe: it
// nils the journal Reset would then rewind.
func (r *ReusableCaller) InitialState() (*state.TransactionState, vm.PrecompiledContracts, error) {
	ts := r.evm.TransactionState()
	if ts == nil {
		ts = state.NewPooled(r.stateReader)
	} else {
		ts.Reset()
	}
	VersionedCallState(ts)
	if r.stateOverrides == nil {
		return ts, nil, nil
	}
	precompiles, err := r.stateOverrides.ActivePrecompiles(r.rules)
	if err != nil {
		return nil, nil, err
	}
	return ts, precompiles, nil
}

func (r *ReusableCaller) DoCallWithNewGas(
	ctx context.Context,
	newGas uint64,
	engine rules.EngineReader,
) (*evmtypes.ExecutionResult, error) {
	var cancel context.CancelFunc
	if r.callTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, r.callTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	// Make sure the context is cancelled when the call has completed
	// this makes sure resources are cleaned up.
	defer cancel()

	r.message.ChangeGas(r.gasCap, newGas)

	// reset the EVM so that we can continue to use it with the new context
	txCtx := protocol.NewEVMTxContext(r.message)
	ts, precompiles, err := r.InitialState()
	if err != nil {
		return nil, err
	}
	if r.stateOverrides != nil {
		r.evm.SetPrecompiles(precompiles)
	}
	r.evm.Reset(txCtx, ts)

	// Cancel the EVM if the context is done while the call is running. The
	// deferred stop() runs before cancel() (LIFO), so on normal return the
	// callback can never fire and cancel the shared EVM during a later call.
	var timedOut atomic.Bool
	cancelled := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cancelled)
		timedOut.Store(true)
		r.evm.Cancel()
	})
	// stop() does not wait for a callback that already started, so join it: a
	// Cancel() landing after the next probe's Reset() aborts that probe, and an
	// aborted frame reports err == nil.
	defer func() {
		if !stop() {
			<-cancelled
		}
	}()

	result, err := ApplyCallMessage(r.evm, r.message, engine)
	if err != nil {
		return nil, err
	}

	// If the timer caused an abort, return an appropriate error message
	if timedOut.Load() {
		return nil, fmt.Errorf("execution aborted (timeout = %v)", r.callTimeout)
	}

	return result, nil
}

func NewReusableCaller(
	engine rules.EngineReader,
	stateReader state.StateReader,
	stateOverrides *ethapi2.StateOverrides,
	blockOverrides *ethapi2.BlockOverrides,
	header *types.Header,
	initialArgs ethapi2.CallArgs,
	gasCap uint64,
	blockNrOrHash rpc.BlockNumberOrHash,
	tx kv.Tx,
	headerReader dbservices.HeaderReader,
	chainConfig *chain.Config,
	callTimeout time.Duration,
) (*ReusableCaller, error) {
	baseFee := header.BaseFee

	msg, err := initialArgs.ToMessage(gasCap, baseFee)
	if err != nil {
		return nil, err
	}

	blockCtx := NewEVMBlockContext(engine, header, blockNrOrHash.RequireCanonical, tx, headerReader, chainConfig)

	if blockOverrides != nil {
		if err := blockOverrides.Override(&blockCtx); err != nil {
			return nil, err
		}
	}
	initialArgs.ZeroUnpricedBlobBaseFee(&blockCtx)
	txCtx := protocol.NewEVMTxContext(msg)
	vmConfig := vm.Config{NoBaseFee: true, NoReceipts: true, NoBAL: true}

	rules := blockCtx.Rules(chainConfig)
	reader := stateReader
	if stateOverrides != nil {
		overrideReader, err := ethapi2.NewOverrideReader(stateReader, stateOverrides, rules)
		if err != nil {
			return nil, err
		}
		reader = overrideReader
	}

	evm := vm.NewEVM(vm.ZeroUnpricedBaseFee(blockCtx, txCtx, vmConfig), txCtx, state.NewPooled(reader), chainConfig, vmConfig)

	return &ReusableCaller{
		evm:            evm,
		baseFee:        baseFee,
		gasCap:         gasCap,
		callTimeout:    callTimeout,
		stateReader:    reader,
		stateOverrides: stateOverrides,
		rules:          rules,
		message:        msg,
	}, nil
}
