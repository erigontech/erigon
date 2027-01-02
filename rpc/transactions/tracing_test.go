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

package transactions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/js"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/native" // registers callTracer
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestTraceTxnGasUsage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tracer string
		hexGas bool
	}{
		{name: "opcode"},
		{name: "call", tracer: "callTracer", hexGas: true},
		{name: "legacy call", tracer: "callTracerLegacy", hexGas: true},
		{name: "js context", tracer: `{fault: function() {}, result: function(ctx) {
			return {gasUsed: ctx.gasUsed, regularGasUsed: ctx.regularGasUsed,
				stateGasUsed: ctx.stateGasUsed, gasRefund: ctx.gasRefund};
		}}`},
	} {
		for _, fork := range []struct {
			name        string
			amsterdam   bool
			txnGasUsage mdgas.TxnGasUsage
		}{
			{name: "Amsterdam", amsterdam: true, txnGasUsage: mdgas.TxnGasUsage{BlockExecutionGasUsed: 30_000, BlockStateGasUsed: 12_000, GasRefund: 5_000}},
			{name: "pre-Amsterdam", txnGasUsage: mdgas.TxnGasUsage{BlockExecutionGasUsed: 30_000, BlockStateGasUsed: 12_000, GasRefund: 5_000}},
			{name: "zero state and refund", amsterdam: true, txnGasUsage: mdgas.TxnGasUsage{BlockExecutionGasUsed: 37_000}},
		} {
			t.Run(tc.name+"/"+fork.name, func(t *testing.T) {
				var output bytes.Buffer
				stream := jsonstream.New(&output)
				cfg := &tracersConfig.TraceConfig{}
				if tc.tracer != "" {
					cfg.Tracer = &tc.tracer
				}
				tracer, streaming, ctx, cancel, err := AssembleTracer(t.Context(), cfg, common.Hash{}, nil,
					common.Hash{}, 0, stream, time.Second)
				require.NoError(t, err)
				defer cancel()
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				txnGasUsage := fork.txnGasUsage
				chainConfig := *chain.AllProtocolChanges
				if !fork.amsterdam {
					chainConfig.AmsterdamTime = nil
				}
				err = ExecuteTraceTx(ctx, evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, cfg,
					&chainConfig, stream, tracer, streaming, nil, func(evm *vm.EVM, refunds bool) (*evmtypes.ExecutionResult, error) {
						tracer.OnTxStart(evm.GetVMContext(), types.NewTransaction(0, common.Address{}, nil, 100_000, nil, nil), accounts.ZeroAddress)
						tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
							mdgas.MdGas{Execution: 80_000, State: 10_000}, uint256.Int{}, nil)
						tracer.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
							mdgas.MdGas{Execution: 10_000, State: 10_000}, uint256.Int{}, nil)
						tracer.EmitExit(1, nil, mdgas.MdGasUsage{Execution: 500, State: 1_000}, nil, false)
						tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 2_000, State: 1_000}, nil, false)
						tracer.EmitTxEnd(&types.Receipt{GasUsed: 37_000}, txnGasUsage, nil)
						return &evmtypes.ExecutionResult{ReceiptGasUsed: 37_000, TxnGasUsage: txnGasUsage}, nil
					})
				require.NoError(t, err)
				require.NoError(t, stream.Flush())
				var result map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(output.Bytes(), &result))
				gasField := "gasUsed"
				if streaming {
					gasField = "gas"
				}
				for field, want := range map[string]uint64{
					gasField: 37_000, "regularGasUsed": txnGasUsage.BlockExecutionGasUsed,
					"stateGasUsed": txnGasUsage.BlockStateGasUsed, "gasRefund": txnGasUsage.GasRefund,
				} {
					if field != gasField && !fork.amsterdam {
						require.NotContains(t, result, field)
						continue
					}
					require.Contains(t, result, field)
					if tc.hexGas {
						require.JSONEq(t, fmt.Sprintf(`"0x%x"`, want), string(result[field]), field)
					} else {
						require.JSONEq(t, fmt.Sprint(want), string(result[field]), field)
					}
				}
				if tc.tracer == "callTracer" {
					var calls []map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(result["calls"], &calls))
					require.Len(t, calls, 1)
					require.JSONEq(t, `"0x1f4"`, string(calls[0]["gasUsed"]))
					require.NotContains(t, calls[0], "gasRefund")
					if fork.amsterdam {
						require.JSONEq(t, `"0x1f4"`, string(calls[0]["regularGasUsed"]))
						require.JSONEq(t, `"0x3e8"`, string(calls[0]["stateGasUsed"]))
						require.JSONEq(t, `"0x2710"`, string(calls[0]["stateGasReservoir"]))
					} else {
						require.NotContains(t, calls[0], "regularGasUsed")
						require.NotContains(t, calls[0], "stateGasUsed")
						require.NotContains(t, calls[0], "stateGasReservoir")
					}
				}
			})
		}
	}
}

func TestTraceTxCompletionV2(t *testing.T) {
	name := "testTxCompletionV2"
	var received mdgas.TxnGasUsage
	var receivedReceipt *types.Receipt
	var completionErr error
	var calls int
	tracers.RegisterLookup(false, func(code string, _ *tracers.Context, _ json.RawMessage) (*tracers.Tracer, error) {
		if code != name {
			return nil, errors.New("unknown tracer")
		}
		return &tracers.Tracer{
			Hooks: &tracing.Hooks{OnTxEndV2: func(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
				received = txnGasUsage
				receivedReceipt = receipt
				completionErr = err
				calls++
			}},
			GetResult: func() (json.RawMessage, error) { return json.RawMessage(`{}`), nil },
			Stop:      func(error) {},
		}, nil
	})
	for _, gasLimit := range []uint64{200_000, 100} {
		t.Run(fmt.Sprintf("gas=%d", gasLimit), func(t *testing.T) {
			calls = 0
			received = mdgas.TxnGasUsage{}
			receivedReceipt = nil
			completionErr = nil
			sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
			recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(recipient, []byte{
				byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP),
			}, tracing.CodeChangeUnspecified))
			msg := types.NewMessage(sender, recipient, 0, uint256.NewInt(0), gasLimit,
				uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0), nil, nil, false, false, true, false, nil)
			blockCtx := evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer, GasLimit: 1_000_000}
			execResult, err := TraceTx(t.Context(), nil, nil, msg, blockCtx, protocol.NewEVMTxContext(msg),
				uint256.NewInt(0), common.Hash{}, 0, ts, &tracersConfig.TraceConfig{Tracer: &name},
				chain.AllProtocolChanges, jsonstream.New(io.Discard), time.Second, nil, nil)
			require.Equal(t, 1, calls)
			if gasLimit == 100 {
				require.Error(t, err)
				require.ErrorIs(t, err, completionErr)
				require.Zero(t, received)
				require.Nil(t, receivedReceipt)
				require.Nil(t, execResult)
				return
			}
			require.NoError(t, err)
			require.NoError(t, completionErr)
			require.NotNil(t, receivedReceipt)
			require.Equal(t, received, execResult.TxnGasUsage)
			require.Equal(t, receivedReceipt.GasUsed, execResult.ReceiptGasUsed)
			require.EqualValues(t, params.StateGasPerStorageSet, received.BlockStateGasUsed)
			require.Equal(t, receivedReceipt.GasUsed, received.BlockExecutionGasUsed+received.BlockStateGasUsed)
			require.Zero(t, received.GasRefund)
			require.False(t, ts.AccessedAddr(recipient), "tracing does not build a block access list")
		})
	}
}

func assembleWithLogConfig(t *testing.T, cfg *logger.LogConfig, tracerName *string) error {
	t.Helper()
	_, _, _, cancel, err := AssembleTracer(
		t.Context(),
		&tracersConfig.TraceConfig{LogConfig: cfg, Tracer: tracerName},
		common.Hash{}, nil, common.Hash{}, 0,
		jsonstream.New(io.Discard),
		time.Second,
	)
	cancel()
	return err
}

// A tracer that fails before writing writes nothing, so the response's "result" can be taken back.
func TestWriteTracerResultWritesNothingOnError(t *testing.T) {
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	tracer := &tracers.Tracer{MarshalFastJSONTo: func(*jsonstream.Stream) error { return errors.New("stopped") }}
	require.EqualError(t, writeTracerResult(tracer, s), "stopped")
	require.Empty(t, s.Buffer())
}

// execution-apis gives the opcode logger's limit a minimum of 0, and a negative
// one would suppress every step, so it must be refused rather than served as an
// empty trace.
func TestAssembleTracerRejectsNegativeLimit(t *testing.T) {
	err := assembleWithLogConfig(t, &logger.LogConfig{Limit: -1}, nil)

	var invalidParams *rpc.InvalidParamsError
	require.ErrorAs(t, err, &invalidParams)
}

func TestAssembleTracerAcceptsNonNegativeLimit(t *testing.T) {
	for _, limit := range []int{0, 1, 1000} {
		require.NoError(t, assembleWithLogConfig(t, &logger.LogConfig{Limit: limit}, nil))
	}
}

// The limit belongs to the opcode logger, and execution-apis says a named tracer
// ignores it, so it must not turn into an error there.
func TestAssembleTracerIgnoresLimitForNamedTracer(t *testing.T) {
	callTracer := "callTracer"
	require.NoError(t, assembleWithLogConfig(t, &logger.LogConfig{Limit: -1}, &callTracer))
}

// On the versioned path the next transaction index of the same state reads the finalized
// writes, and the log index keeps counting across transactions.
func TestFinalizeCallTxPublishesWritesToNextTx(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x0201"))
	key := accounts.InternKey(common.HexToHash("0x11"))
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	ts.SetNoConflictDetection()
	ts.WithTxContext(0, 0)
	require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(7)))
	ts.AddLog(&types.Log{Address: addr.Value()})
	require.NoError(t, ethapi.FinalizeCallTx(ts, &chain.Rules{}))

	ts.WithTxContext(0, 1)
	got, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(7), got)
	ts.AddLog(&types.Log{Address: addr.Value()})
	require.Equal(t, hexutil.Uint(1), ts.Logs()[1].Index)
}

type emptyAccountReader struct {
	*state.NoopReader
	addr accounts.Address
}

func (r emptyAccountReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr == r.addr {
		acc := accounts.NewAccount()
		return &acc, nil
	}
	return nil, nil
}

// An existing account a transaction touches and leaves empty is gone for the next transaction
// of the same request (EIP-161), as with FinalizeTx on the materializing path.
func TestFinalizeCallTxRemovesTouchedEmptyAccount(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x0202"))
	ts := state.New(emptyAccountReader{NoopReader: state.NewNoopReader(), addr: addr})
	defer ts.Close()
	ts.SetNoConflictDetection()
	ts.WithTxContext(1, 0)
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	require.NoError(t, ts.TouchAccount(addr))
	require.NoError(t, ethapi.FinalizeCallTx(ts, &chain.Rules{IsSpuriousDragon: true}))

	ts.WithTxContext(1, 1)
	exists, err = ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists)
}

// An account deleted under EIP-161 by one transaction, recreated empty by the next (a zero-value
// call to a precompile) and deleted again, stays gone for the transaction after that.
func TestFinalizeCallTxKeepsARecreatedEmptyAccountDeleted(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x0203"))
	ts := state.New(emptyAccountReader{NoopReader: state.NewNoopReader(), addr: addr})
	defer ts.Close()
	ts.SetNoConflictDetection()
	rules := &chain.Rules{IsSpuriousDragon: true}

	ts.WithTxContext(1, 0)
	require.NoError(t, ts.TouchAccount(addr))
	require.NoError(t, ethapi.FinalizeCallTx(ts, rules))

	ts.WithTxContext(1, 1)
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists)
	require.NoError(t, ts.CreateAccount(addr, false))
	require.NoError(t, ts.TouchAccount(addr))
	require.NoError(t, ethapi.FinalizeCallTx(ts, rules))

	ts.WithTxContext(1, 2)
	exists, err = ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists)
}

func BenchmarkTraceTxAccountReads(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			sender := accounts.InternAddress(common.HexToAddress("0x1111"))
			recipient := accounts.InternAddress(common.HexToAddress("0x2222"))
			code := make([]byte, 0, count*5+1)
			for i := range count {
				code = append(code, byte(vm.PUSH2), byte((i+0x3000)>>8), byte(i+0x3000), byte(vm.BALANCE), byte(vm.POP))
			}
			code = append(code, byte(vm.STOP))
			ts := state.NewPooled(state.NewNoopReader())
			defer state.ReleasePooled(ts)
			msg := types.NewMessage(sender, recipient, 0, uint256.NewInt(0), 10_000_000,
				uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0), nil, nil, false, false, true, false, nil)
			txn := types.NewTransaction(0, recipient.Value(), uint256.NewInt(0), 10_000_000, uint256.NewInt(0), nil)
			blockCtx := evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer, GasLimit: 30_000_000}
			name := "callTracer"
			config := &tracersConfig.TraceConfig{Tracer: &name}
			b.ReportAllocs()
			for b.Loop() {
				ts.Reset()
				VersionedCallState(ts)
				if err := ts.SetCode(recipient, code, tracing.CodeChangeUnspecified); err != nil {
					b.Fatal(err)
				}
				_, err := TraceTx(b.Context(), nil, txn, msg, blockCtx, protocol.NewEVMTxContext(msg),
					uint256.NewInt(0), common.Hash{}, 0, ts, config, chain.TestChainOsakaConfig,
					jsonstream.New(io.Discard), time.Minute, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAssembleTracerStopsAJSConstructorAtTheTimeout(t *testing.T) {
	t.Parallel()
	code, timeout := "(function(){ while (true) {} })()", "50ms"
	done := make(chan error, 1)
	go func() {
		_, _, _, cancel, err := AssembleTracer(t.Context(), &tracersConfig.TraceConfig{Tracer: &code, Timeout: &timeout},
			common.Hash{}, nil, common.Hash{}, 0, jsonstream.New(io.Discard), time.Minute)
		cancel()
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "execution timeout")
	case <-time.After(10 * time.Second):
		t.Fatal("the JS tracer constructor outlived its timeout")
	}
}

func TestAssembleTracerStopsARegexpMatchSoonAfterTheTimeout(t *testing.T) {
	t.Parallel()
	code, timeout := "{fault: function() {}, result: function() { return /^(?=(a|aa)+b)/.test('a'.repeat(64)); }}", "500ms"
	tracer, _, _, cancel, err := AssembleTracer(t.Context(), &tracersConfig.TraceConfig{Tracer: &code, Timeout: &timeout},
		common.Hash{}, nil, common.Hash{}, 0, jsonstream.New(io.Discard), time.Minute)
	require.NoError(t, err, "the timeout must come from GetResult, not from tracer setup")
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := tracer.GetResult()
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "timeout")
	case <-time.After(5 * time.Second):
		t.Fatal("a regexp match outlived the trace timeout")
	}
}

func TestTraceTimeoutCannotExceedTheServerTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		client string
		want   time.Duration
	}{
		{"1h", 5 * time.Second},
		{"1s", time.Second},
		{"5s", 5 * time.Second},
	} {
		got, err := traceTimeout(5*time.Second, &tc.client)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.client)
	}
	got, err := traceTimeout(5*time.Second, nil)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, got)
	bad := "soon"
	_, err = traceTimeout(5*time.Second, &bad)
	var invalidParams *rpc.InvalidParamsError
	require.ErrorAs(t, err, &invalidParams)
}

func TestAssembleTracerCapsTheClientTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		code, timeout := "{result: function() { return 1 }, fault: function() {}}", "1h"
		config := &tracersConfig.TraceConfig{Tracer: &code, Timeout: &timeout}

		tracer, _, _, cancel, err := AssembleTracer(t.Context(), config, common.Hash{}, nil, common.Hash{}, 0, jsonstream.New(io.Discard), time.Second)
		require.NoError(t, err)
		defer cancel()

		synctest.Sleep(time.Second - time.Nanosecond)
		_, err = tracer.GetResult()
		require.NoError(t, err, "the tracer must run until the server timeout")

		synctest.Sleep(time.Nanosecond)
		_, err = tracer.GetResult()
		require.ErrorIs(t, err, ErrTraceTimeout, "the server timeout must stop the tracer")
	})
}

func TestAssembleTracerStructLoggerHonoursTheClientTimeout(t *testing.T) {
	t.Parallel()
	timeout := "10s"
	_, streaming, ctx, cancel, err := AssembleTracer(t.Context(), &tracersConfig.TraceConfig{Timeout: &timeout}, common.Hash{}, nil, common.Hash{}, 0, jsonstream.New(io.Discard), time.Hour)
	require.NoError(t, err)
	defer cancel()
	require.True(t, streaming)
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.LessOrEqual(t, time.Until(deadline), 10*time.Second)

	bad := "soon"
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	_, _, _, cancel, err = AssembleTracer(t.Context(), &tracersConfig.TraceConfig{Timeout: &bad}, common.Hash{}, nil, common.Hash{}, 0, stream, time.Hour)
	defer cancel()
	require.Error(t, err)
	require.NoError(t, stream.Flush())
	require.Empty(t, buf.Bytes())
}

func TestPausableTimeout(t *testing.T) {
	start := func(t *testing.T, timeout string) (*PausableTimeout, context.Context) {
		pausable := new(PausableTimeout)
		_, _, ctx, cancel, err := AssembleTracer(WithPausableTimeout(t.Context(), pausable), &tracersConfig.TraceConfig{Timeout: &timeout},
			common.Hash{}, nil, common.Hash{}, 0, jsonstream.New(io.Discard), time.Hour)
		require.NoError(t, err)
		t.Cleanup(cancel)
		return pausable, ctx
	}
	t.Run("expired from the start", func(t *testing.T) {
		for _, timeout := range []string{"0s", "-1s"} {
			_, ctx := start(t, timeout)
			require.ErrorIs(t, context.Cause(ctx), context.DeadlineExceeded, timeout)
		}
	})
	t.Run("a pause keeps the time left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pausable, ctx := start(t, "1s")
			time.Sleep(600 * time.Millisecond)
			require.True(t, pausable.Pause())
			time.Sleep(time.Minute)
			pausable.Resume()
			time.Sleep(300 * time.Millisecond)
			require.NoError(t, ctx.Err())
			time.Sleep(200 * time.Millisecond)
			require.ErrorIs(t, context.Cause(ctx), context.DeadlineExceeded)
		})
	})
}
