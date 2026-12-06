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

package native_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/stretchr/testify/require"
)

func TestCallTracerStateGas(t *testing.T) {
	for _, tc := range []struct {
		name      string
		amsterdam bool
	}{
		{"callTracer", true},
		{"flatCallTracer", true},
		{"callTracer", false},
		{"flatCallTracer", false},
	} {
		name := tc.name
		t.Run(fmt.Sprintf("%s/amsterdam=%v", name, tc.amsterdam), func(t *testing.T) {
			tracer, err := tracers.New(name, &tracers.Context{}, json.RawMessage("{}"))
			require.NoError(t, err)
			tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: tc.amsterdam}},
				types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
			tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
				mdgas.MdGas{Execution: 1000, State: 200}, uint256.Int{}, nil)
			for _, child := range []struct {
				op       vm.OpCode
				stateGas uint64
			}{
				{vm.CALL, 100},
				{vm.CREATE, 50},
				{vm.STATICCALL, 0},
			} {
				tracer.EmitEnter(1, byte(child.op), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
					mdgas.MdGas{Execution: 800, State: child.stateGas}, uint256.Int{}, nil)
				tracer.EmitExit(1, nil, mdgas.MdGasUsage{Execution: 20}, nil, false)
			}
			tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100}, nil, false)
			tracer.EmitTxEnd(&types.Receipt{GasUsed: 100}, mdgas.TxnGasUsage{}, nil)
			encoded, err := tracer.GetResult()
			require.NoError(t, err)
			var frames []map[string]json.RawMessage
			if name == "flatCallTracer" {
				require.NoError(t, json.Unmarshal(encoded, &frames))
				for i, frame := range frames {
					var action map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(frame["action"], &action))
					frames[i] = action
				}
			} else {
				var root map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(encoded, &root))
				require.NoError(t, json.Unmarshal(root["calls"], &frames))
				frames = append([]map[string]json.RawMessage{root}, frames...)
			}
			require.Len(t, frames, 4)
			require.JSONEq(t, `"0x186a0"`, string(frames[0]["gas"]))
			for i, want := range []string{`"0xc8"`, `"0x64"`, `"0x32"`, `"0x0"`} {
				if !tc.amsterdam {
					require.NotContains(t, frames[i], "stateGasReservoir")
					continue
				}
				require.JSONEq(t, want, string(frames[i]["stateGasReservoir"]))
			}
		})
	}
}

func TestFlatCallTracerTxnGasUsage(t *testing.T) {
	tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage("{}"))
	require.NoError(t, err)
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: true}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
		mdgas.MdGas{Execution: 1000, State: 200}, uint256.Int{}, nil)
	tracer.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
		mdgas.MdGas{Execution: 800, State: 200}, uint256.Int{}, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{Execution: 20, State: 240, StateSpill: 40}, nil, false)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100, State: 50}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{GasUsed: 37_000},
		mdgas.TxnGasUsage{BlockExecutionGasUsed: 30_000, BlockStateGasUsed: 12_000, GasRefund: 5_000}, nil)
	encoded, err := tracer.GetResult()
	require.NoError(t, err)
	var frames []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &frames))
	require.Len(t, frames, 2)
	require.JSONEq(t, `{"gasUsed":"0x9088","regularGasUsed":"0x7530","stateGasUsed":"0x2ee0","gasRefund":"0x1388","output":"0x"}`, string(frames[0]["result"]))
	require.JSONEq(t, `{"gasUsed":"0x3c","output":"0x"}`, string(frames[1]["result"]))
	for _, field := range []string{"regularGasUsed", "stateGasUsed", "gasRefund"} {
		require.NotContains(t, frames[0], field)
		require.NotContains(t, frames[1], field)
	}
}

func TestFlatCallTracerTxnGasUsagePresence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		amsterdam bool
		frameErr  error
		txnErr    error
	}{
		{name: "pre-Amsterdam"},
		{name: "zero totals", amsterdam: true},
		{name: "reverted creation", amsterdam: true, frameErr: vm.ErrExecutionReverted},
		{name: "failed creation", amsterdam: true, frameErr: vm.ErrOutOfGas},
		{name: "transaction error", amsterdam: true, txnErr: vm.ErrInsufficientBalance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage("{}"))
			require.NoError(t, err)
			tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: tc.amsterdam}},
				types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
			tracer.EmitEnter(0, byte(vm.CREATE), accounts.ZeroAddress, accounts.ZeroAddress, false, nil,
				mdgas.MdGas{Execution: 1000}, uint256.Int{}, nil)
			tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100}, tc.frameErr, tc.frameErr != nil)
			tracer.EmitTxEnd(&types.Receipt{GasUsed: 100}, mdgas.TxnGasUsage{}, tc.txnErr)
			encoded, err := tracer.GetResult()
			require.NoError(t, err)
			var frames []map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &frames))
			require.Len(t, frames, 1)
			for _, field := range []string{"regularGasUsed", "stateGasUsed", "gasRefund"} {
				require.NotContains(t, frames[0], field)
			}
			if errors.Is(tc.frameErr, vm.ErrOutOfGas) {
				require.NotContains(t, frames[0], "result")
				return
			}
			var result map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(frames[0]["result"], &result))
			for _, field := range []string{"regularGasUsed", "stateGasUsed", "gasRefund"} {
				if tc.amsterdam && tc.txnErr == nil {
					require.JSONEq(t, `"0x0"`, string(result[field]))
				} else {
					require.NotContains(t, result, field)
				}
			}
		})
	}
}

func TestFlatCallTracerTopLevelPrecompile(t *testing.T) {
	tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage("{}"))
	require.NoError(t, err)
	sha256 := accounts.InternAddress(common.HexToAddress("0x02"))
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, sha256.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, sha256, true, nil, mdgas.MdGas{Execution: 1000}, uint256.Int{}, nil)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{GasUsed: 21_060}, mdgas.TxnGasUsage{}, nil)
	encoded, err := tracer.GetResult()
	require.NoError(t, err)
	var frames []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &frames))
	require.Len(t, frames, 1)
	var action map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(frames[0]["action"], &action))
	require.JSONEq(t, `"0x0000000000000000000000000000000000000002"`, string(action["to"]))
}

// TestTracerStopRace exercises the concurrent Stop / GetResult path that the
// trace RPC handler uses: a timeout watchdog goroutine calls Stop while the
// main goroutine is still running the trace and will eventually call
// GetResult. Under -race, writes to the interruption reason field must not
// race with reads, for every tracer that implements it.
//
// callTracer and flatCallTracer's GetResult short-circuits when the callstack
// is empty, before loading the reason. For those tracers the test pushes a
// single top-level call frame via OnEnter so GetResult reaches the reason.Load()
// path where the race can be observed under -race.
func TestTracerStopRace(t *testing.T) {
	type setup struct {
		name       string
		needsFrame bool // whether GetResult requires a top-level call frame
	}
	cases := []setup{
		{"callTracer", true},
		{"flatCallTracer", true},
		{"4byteTracer", false},
		{"prestateTracer", false},
	}
	for _, s := range cases {
		t.Run(s.name, func(t *testing.T) {
			const iterations = 1000
			stopErr := errors.New("execution timeout")

			for range iterations {
				tr, err := tracers.New(s.name, &tracers.Context{}, json.RawMessage("{}"))
				require.NoError(t, err)

				if s.needsFrame && tr.HasEnterHook() {
					// Push a single top-level call frame so GetResult doesn't
					// short-circuit before reading the interruption reason.
					tr.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
				}

				start := make(chan struct{})
				var ready sync.WaitGroup
				var wg sync.WaitGroup
				ready.Add(2)
				wg.Go(func() {
					ready.Done()
					<-start
					tr.Stop(stopErr)
				})
				wg.Go(func() {
					ready.Done()
					<-start
					_, _ = tr.GetResult()
				})
				ready.Wait()
				close(start)
				wg.Wait()
			}
		})
	}
}

type fastJSON func(*jsonstream.Stream) error

func (f fastJSON) MarshalFastJSONTo(s *jsonstream.Stream) error { return f(s) }

func TestCallTracerFastJSONMatchesGetResult(t *testing.T) {
	tracer, err := tracers.New("callTracer", &tracers.Context{}, json.RawMessage(`{"withLog":true}`))
	require.NoError(t, err)
	to := accounts.InternAddress(common.HexToAddress("0xc0de"))
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: true}},
		types.NewTransaction(0, to.Value(), uint256.NewInt(7), 100_000, nil, []byte{1, 2}), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, to, false, []byte{1, 2},
		mdgas.MdGas{Execution: 1000, State: 200}, *uint256.NewInt(7), nil)
	tracer.OnLog(&types.Log{Address: to.Value(), Data: []byte{3}})
	tracer.OnLog(&types.Log{Address: to.Value(), Topics: []common.Hash{{0x0b}}})
	tracer.EmitEnter(1, byte(vm.CREATE2), to, to, false, nil, mdgas.MdGas{Execution: 800}, uint256.Int{}, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{Execution: 20, State: -30}, errors.New("a<b>&c\xff"), false)
	tracer.EmitEnter(1, byte(vm.CALL), to, to, false, nil, mdgas.MdGas{Execution: 800}, uint256.Int{}, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{Execution: 20}, errors.New("a<b>&c"), false)
	tracer.EmitExit(0, []byte{9}, mdgas.MdGasUsage{Execution: 100, State: 50}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{GasUsed: 37_000},
		mdgas.TxnGasUsage{BlockExecutionGasUsed: 30_000, BlockStateGasUsed: 12_000, GasRefund: 5_000}, nil)

	want, err := tracer.GetResult()
	require.NoError(t, err)
	got, err := jsonstream.Marshal(fastJSON(tracer.MarshalFastJSONTo))
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))

	tracer.Stop(errors.New("stopped"))
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	require.EqualError(t, tracer.MarshalFastJSONTo(s), "stopped")
	require.Empty(t, s.Buffer(), "a stopped tracer writes nothing")
}

func TestCallTracerFastJSONWritesNullForExcludedPrecompileRoot(t *testing.T) {
	tracer, err := tracers.New("callTracer", &tracers.Context{}, json.RawMessage(`{"includePrecompiles":false}`))
	require.NoError(t, err)
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, true, nil, mdgas.MdGas{Execution: 1000}, uint256.Int{}, nil)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{GasUsed: 100}, mdgas.TxnGasUsage{}, nil)

	got, err := jsonstream.Marshal(fastJSON(tracer.MarshalFastJSONTo))
	require.NoError(t, err)
	require.Equal(t, "null", string(got))
}

func TestFlatCallTracerFastJSONMatchesGetResult(t *testing.T) {
	to := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ecrecover := accounts.InternAddress(common.HexToAddress("0x01"))
	block := &tracers.Context{BlockHash: common.HexToHash("0xb1"), TxHash: common.HexToHash("0x71"), TxIndex: 7, BlockNumber: uint256.NewInt(99)}
	for _, ctx := range []*tracers.Context{{}, block} {
		for _, cfg := range []string{`{}`, `{"convertParityErrors":true,"includePrecompiles":true}`} {
			tracer, err := tracers.New("flatCallTracer", ctx, json.RawMessage(cfg))
			require.NoError(t, err)
			tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
				types.NewTransaction(0, to.Value(), nil, 100_000, nil, []byte{1}), accounts.ZeroAddress)
			tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, to, false, []byte{1}, mdgas.MdGas{Execution: 1000}, uint256.Int{}, nil)
			// Each level has one call that goes a level deeper, then a fan of every frame type and failure kind: 300
			// calls at the first and the deepest level, 9 in between.
			n := 0
			var call func(depth int)
			call = func(depth int) {
				if depth < 40 {
					tracer.EmitEnter(depth, byte(vm.CALL), to, to, false, []byte{byte(depth)}, mdgas.MdGas{Execution: 900}, *uint256.NewInt(1), nil)
					call(depth + 1)
					tracer.EmitExit(depth, []byte{byte(depth)}, mdgas.MdGasUsage{Execution: 30}, nil, false)
				}
				fan := 9
				if depth == 1 || depth == 40 {
					fan = 300
				}
				for range fan {
					n++
					input, output := []byte{byte(n), 0xaa}, []byte{byte(n), 0xbb}
					gas, used := mdgas.MdGas{Execution: 500}, mdgas.MdGasUsage{Execution: 20}
					var failure error
					switch n % 9 {
					case 0:
						tracer.EmitEnter(depth, byte(vm.CALL), to, to, false, input, gas, *uint256.NewInt(uint64(n)), nil)
					case 1:
						tracer.EmitEnter(depth, byte(vm.STATICCALL), to, to, false, input, gas, uint256.Int{}, nil)
						failure = vm.ErrExecutionReverted
					case 2:
						tracer.EmitEnter(depth, byte(vm.DELEGATECALL), to, to, false, input, gas, uint256.Int{}, nil)
						failure = vm.ErrOutOfGas
					case 3:
						tracer.EmitEnter(depth, byte(vm.CALLCODE), to, to, false, input, gas, uint256.Int{}, nil)
						failure = vm.ErrInvalidJump
					case 4:
						tracer.EmitEnter(depth, byte(vm.CREATE), to, to, false, input, gas, uint256.Int{}, nil)
					case 5:
						tracer.EmitEnter(depth, byte(vm.CREATE2), to, to, false, input, gas, *uint256.NewInt(2), nil)
						failure = vm.ErrMaxCodeSizeExceeded
					case 6:
						tracer.EmitEnter(depth, byte(vm.SELFDESTRUCT), to, accounts.ZeroAddress, false, []byte{}, mdgas.MdGas{}, *uint256.NewInt(3), nil)
						output, used = []byte{}, mdgas.MdGasUsage{}
					case 7:
						tracer.EmitEnter(depth, byte(vm.STATICCALL), to, ecrecover, true, input, gas, uint256.Int{}, nil)
					case 8:
						tracer.EmitEnter(depth, byte(vm.CALL), to, to, false, input, gas, uint256.Int{}, nil)
						failure = errors.New("invalid opcode: opcode 0xfe <a&b> \xff")
					}
					tracer.EmitExit(depth, output, used, failure, failure != nil)
				}
			}
			call(1)
			tracer.EmitExit(0, []byte{9}, mdgas.MdGasUsage{Execution: 100}, nil, false)
			tracer.EmitTxEnd(&types.Receipt{GasUsed: 21_000}, mdgas.TxnGasUsage{}, nil)

			want, err := tracer.GetResult()
			require.NoError(t, err)
			got, err := jsonstream.Marshal(fastJSON(tracer.MarshalFastJSONTo))
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
			var frames []struct {
				TraceAddress []int `json:"traceAddress"`
			}
			require.NoError(t, json.Unmarshal(got, &frames))
			deepest := 0
			for _, frame := range frames {
				deepest = max(deepest, len(frame.TraceAddress))
			}
			require.Greater(t, len(frames), 850)
			require.Equal(t, 40, deepest)

			tracer.Stop(errors.New("stopped"))
			var buf bytes.Buffer
			s := jsonstream.New(&buf)
			require.EqualError(t, tracer.MarshalFastJSONTo(s), "stopped")
			require.Empty(t, s.Buffer(), "a stopped tracer writes nothing")
		}
	}

	// A stopped tracer without calls returns the same error as GetResult.
	tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage(`{}`))
	require.NoError(t, err)
	tracer.Stop(errors.New("stopped"))
	_, want := tracer.GetResult()
	require.Error(t, want)
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	require.EqualError(t, tracer.MarshalFastJSONTo(s), want.Error())
	require.Empty(t, s.Buffer(), "a trace without calls writes nothing")
}
