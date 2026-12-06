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

package exec

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// evmLoopEngine drives a block-init run that executes a tight EVM loop directly on
// the worker's EVM, standing in for a long-running state transition the worker must
// abort on cancellation. cancelBefore cancels before the run (untraced path);
// otherwise the test arms the EVM tracer to cancel mid-run (traced path).
type evmLoopEngine struct {
	rules.Engine
	evm          *vm.EVM
	cancelBefore func()
	executionErr error
}

func (e *evmLoopEngine) Initialize(_ *chain.Config, _ rules.ChainHeaderReader, _ *types.Header,
	_ *state.TransactionState, _ rules.SysCallCustom, _ log.Logger, _ *tracing.Hooks,
) error {
	if e.cancelBefore != nil {
		e.cancelBefore()
	}
	// Finite gas makes a missing cancellation check fail instead of hanging.
	_, _, _, e.executionErr = e.evm.Run(vm.Contract{Code: []byte{byte(vm.JUMPDEST), byte(vm.PUSH1), 0, byte(vm.JUMP)}},
		mdgas.MdGas{Execution: 1_000}, nil, false)
	return nil
}

func TestWorkerCancellationStopsRunningEVM(t *testing.T) {
	for _, traced := range []bool{false, true} {
		t.Run(fmt.Sprintf("traced=%t", traced), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cancelWorker := func() {
					cancel()
					synctest.Wait()
				}
				engine := &evmLoopEngine{Engine: ethash.NewFaker()}
				if !traced {
					engine.cancelBefore = cancelWorker
				}
				w := NewWorkerContext(ctx, false, nil, nil, nil, chain.AllProtocolChanges, nil, engine, datadir.Dirs{}, log.New())
				defer w.Close()
				w.SetReader(state.NewNoopReader())
				engine.evm = w.evm
				var vmConfig vm.Config
				if traced {
					vmConfig.Tracer = &tracing.Hooks{OnOpcode: func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) {
						if ctx.Err() == nil {
							cancelWorker()
						}
					}}
				}
				blockCtx := evmtypes.BlockContext{}
				w.evm.ResetBetweenBlocks(blockCtx, evmtypes.TxContext{}, state.New(state.NewNoopReader()), vmConfig, blockCtx.Rules(chain.AllProtocolChanges))
				result := w.RunTxTask(&TxTask{BlockContext: &BlockContext{Config: chain.AllProtocolChanges, Engine: engine, Header: &types.Header{Number: *uint256.NewInt(1)}}, TxIndex: -1})
				require.ErrorIs(t, result.Err, context.Canceled)
				require.NoError(t, engine.executionErr, "cancelled EVM must stop before exhausting gas")
				require.True(t, w.evm.Cancelled())
			})
		})
	}
}

type systemCallCancellationEngine struct {
	rules.Engine
	cancelAfter int
	cancel      func()
	value       uint256.Int
}

func (e *systemCallCancellationEngine) Initialize(_ *chain.Config, _ rules.ChainHeaderReader, header *types.Header,
	ts *state.TransactionState, syscall rules.SysCallCustom, _ log.Logger, _ *tracing.Hooks,
) error {
	contract := accounts.InternAddress(common.HexToAddress("0xcafe"))
	if err := ts.CreateAccount(contract, false); err != nil {
		return err
	}
	code := []byte{byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}
	if err := ts.SetCode(contract, code, tracing.CodeChangeUnspecified); err != nil {
		return err
	}
	for call := range 2 {
		if call == e.cancelAfter {
			e.cancel()
		}
		if _, err := syscall(contract, nil, ts, header, false); err != nil {
			return err
		}
	}
	value, err := ts.GetState(contract, accounts.ZeroKey)
	e.value = value
	return err
}

func TestWorkerCancellationStopsSystemCalls(t *testing.T) {
	for cancelAfter, name := range []string{"before first call", "between calls"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				engine := &systemCallCancellationEngine{
					Engine: ethash.NewFaker(), cancelAfter: cancelAfter,
					cancel: func() {
						cancel()
						synctest.Wait()
					},
				}
				w := NewWorkerContext(ctx, false, nil, nil, nil, chain.AllProtocolChanges, nil, engine, datadir.Dirs{}, log.New())
				defer w.Close()
				w.SetReader(state.NewNoopReader())
				result := w.RunTxTask(&TxTask{BlockContext: &BlockContext{Config: chain.AllProtocolChanges, Header: &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000}}, TxIndex: -1})
				require.ErrorIs(t, result.Err, context.Canceled)
				require.Equal(t, uint64(cancelAfter), engine.value.Uint64(), "cancelled system calls must not write storage")
				require.True(t, w.evm.Cancelled())
			})
		})
	}
}

// initFlagEngine records whether its Initialize ran and optionally cancels from
// inside it, standing in for a block-init state transition under cancellation.
type initFlagEngine struct {
	rules.Engine
	initialized bool
	cancel      func()
}

func (e *initFlagEngine) Initialize(_ *chain.Config, _ rules.ChainHeaderReader, _ *types.Header,
	_ *state.TransactionState, _ rules.SysCallCustom, _ log.Logger, _ *tracing.Hooks,
) error {
	e.initialized = true
	if e.cancel != nil {
		e.cancel()
	}
	return nil
}

func TestCancelledWorkerDoesNotInvalidateBlock(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	engine := &initFlagEngine{Engine: ethash.NewFaker()}
	w := NewWorkerContext(ctx, false, nil, nil, nil, chain.AllProtocolChanges, nil, engine, datadir.Dirs{}, log.New())
	defer w.Close()
	w.SetReader(state.NewNoopReader())
	result := w.RunTxTask(&TxTask{BlockContext: &BlockContext{Config: chain.AllProtocolChanges, Engine: engine, Header: &types.Header{Number: *uint256.NewInt(1)}}, TxIndex: -1})

	require.False(t, engine.initialized, "a cancelled worker must not execute another task")
	require.ErrorIs(t, result.Err, context.Canceled)
	require.True(t, result.Operational, "cancellation is not evidence that a block is invalid")
}

func TestWorkerCancellationDuringExecutionReturnsOperationalError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine := &initFlagEngine{Engine: ethash.NewFaker(), cancel: cancel}
	w := NewWorkerContext(ctx, false, nil, nil, nil, chain.AllProtocolChanges, nil, engine, datadir.Dirs{}, log.New())
	defer w.Close()
	w.SetReader(state.NewNoopReader())
	result := w.RunTxTask(&TxTask{BlockContext: &BlockContext{Config: chain.AllProtocolChanges, Engine: engine, Header: &types.Header{Number: *uint256.NewInt(1)}}, TxIndex: -1})

	require.ErrorIs(t, result.Err, context.Canceled)
	require.True(t, result.Operational, "cancellation is not evidence that a block is invalid")
}

// A failed task reset reads nothing, so its result names no dependency: a scheduler must not wait on tx 0 for it.
func TestWorkerResetFailureRecordsNoDependency(t *testing.T) {
	w := NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()
	w.SetReader(state.NewNoopReader())

	// An unsigned transaction has no recoverable sender, so Reset fails building its message.
	badTx := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 0, GasLimit: 21000}}
	bc := &BlockContext{
		Config: chain.AllProtocolChanges,
		Header: &types.Header{Number: *uint256.NewInt(1)},
		Txs:    types.Transactions{badTx},
	}
	result := w.RunTxTask(bc.NewTask(1, 0))

	require.Error(t, result.Err)
	require.False(t, result.Operational, "a reset failure is the tx's verdict")
	require.Equal(t, state.UnknownDep, result.Dep)
}

type missingHeaderReader struct {
	dbservices.FullBlockReader
	t     *testing.T
	calls int
}

func (r *missingHeaderReader) Header(context.Context, kv.Getter, common.Hash, uint64) (*types.Header, error) {
	r.calls++
	if r.calls > 1 {
		r.t.Fatal("the lookup went on after a missing header")
	}
	return nil, nil
}

// A worker's BLOCKHASH lookup fails when an ancestor header is missing, instead of answering
// a hash or looking further.
func TestWorkerGetHashFailsOnAMissingHeader(t *testing.T) {
	reader := &missingHeaderReader{t: t}
	w := NewWorkerContext(t.Context(), false, nil, nil, reader, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()
	w.installWorkerGetHash(&TxTask{BlockContext: &BlockContext{Header: &types.Header{Number: *uint256.NewInt(10)}}})

	_, err := w.evm.Context.GetHash(5)
	require.ErrorContains(t, err, "not found")
	require.Equal(t, 1, reader.calls)
}

var _ interface{ ResetRegionHits(blockNum uint64) } = (*dbstate.AggregatorRoTx)(nil)

type regionHitsRecorder struct{ blocks []uint64 }

func (r *regionHitsRecorder) ResetRegionHits(blockNum uint64) { r.blocks = append(r.blocks, blockNum) }

type aggTxOnly struct {
	kv.TemporalTx
	agg any
}

func (tx aggTxOnly) AggTx() any { return tx.agg }

func TestWorkerResetsRegionHitsPerTask(t *testing.T) {
	w := NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()
	w.SetReader(state.NewNoopReader())
	rec := &regionHitsRecorder{}
	w.chainTx = aggTxOnly{agg: rec}
	w.SetExecuteOverride(func(*TxTask, *vm.EVM, *state.TransactionState) *TxResult { return &TxResult{} })
	for n := range uint64(3) {
		result := w.RunTxTask(&TxTask{
			BlockContext: &BlockContext{Header: &types.Header{Number: *uint256.NewInt(n + 1)}},
		})
		require.NoError(t, result.Err)
	}
	require.Equal(t, []uint64{1, 2, 3}, rec.blocks)
}
