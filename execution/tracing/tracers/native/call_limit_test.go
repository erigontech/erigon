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

package native

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// Call input or output whose hex passes the limit stops the tracer, and the tracer returns only the error. The
// callTracer input side is checked exactly in TestCallTracerBoundsTraceSize.
func TestCallTracerStopsAtSizeLimit(t *testing.T) {
	big := make([]byte, 1<<20)
	for _, tc := range []struct{ name, driver string }{{"callTracer", "output"}, {"flatCallTracer", "input"}, {"flatCallTracer", "output"}} {
		t.Run(tc.name+"/"+tc.driver, func(t *testing.T) {
			input, output := big, []byte(nil)
			if tc.driver == "output" {
				input, output = nil, big
			}
			res, err := traceCalls(t, tc.name, "{}", nil, slices.Repeat([]tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress, input: input, output: output}}, maxCallTraceBytes/(2*len(big))+1))
			require.ErrorIs(t, err, errCallTraceLimit)
			require.Nil(t, res)
		})
	}
}

// The root output is kept too, so it counts toward the limit with every tracer config: a root output whose hex fills
// the limit exactly is kept, one byte more is not.
func TestCallTracerCountsRootOutput(t *testing.T) {
	fits := (maxCallTraceBytes - frameOverhead) / 2
	// The flat tracer counts through the call tracer it wraps. The kept result is not encoded: it would take more than
	// 64 MiB of JSON.
	for _, cfg := range []string{"{}", `{"onlyTopCall":true}`} {
		ct, err := newCallTracerObject(json.RawMessage(cfg))
		require.NoError(t, err)
		ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(0, make([]byte, fits), mdgas.MdGasUsage{}, nil, false)
		require.Nil(t, ct.reason.Load(), cfg)
		require.Equal(t, maxCallTraceBytes, ct.tracedBytes, cfg)
	}
	for _, tc := range []struct{ name, cfg string }{{"callTracer", "{}"}, {"callTracer", `{"onlyTopCall":true}`}, {"flatCallTracer", "{}"}} {
		_, err := traceCalls(t, tc.name, tc.cfg, make([]byte, fits+1), nil)
		require.ErrorIs(t, err, errCallTraceLimit, tc.name+tc.cfg)
	}
}

// A frame keeps the output of a reverted call, as hex and as the reason decoded from it, so it counts eight bytes for
// every byte. It drops the output of a call that failed otherwise, such as a CREATE whose code is too large, and that
// counts nothing.
func TestCallTracerCountsOnlyKeptOutput(t *testing.T) {
	big := make([]byte, maxCallTraceBytes/8)
	_, err := traceCalls(t, "callTracer", "{}", nil, []tracedCall{{typ: vm.CALL, output: big, err: vm.ErrExecutionReverted}})
	require.ErrorIs(t, err, errCallTraceLimit)

	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	ct.OnEnterV2(0, byte(vm.CREATE), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnEnterV2(1, byte(vm.CREATE), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnExitV2(1, big, mdgas.MdGasUsage{}, vm.ErrMaxCodeSizeExceeded, false)
	ct.OnExitV2(0, big, mdgas.MdGasUsage{}, vm.ErrMaxCodeSizeExceeded, false)
	require.Nil(t, ct.reason.Load())
	require.Equal(t, 2*frameOverhead, ct.tracedBytes, "the two frames only")
	require.Nil(t, ct.callstack[0].Output, "root")
	require.Nil(t, ct.callstack[0].Calls[0].Output, "child")
}

// A stopped tracer returns its stop reason even when it kept no top-level frame: here the top-level call goes to a
// precompile the trace omits, and the request times out.
func TestCallTracerReturnsStopReasonWithoutRoot(t *testing.T) {
	stopped := errors.New("execution timeout")
	tracer, err := tracers.New("callTracer", &tracers.Context{}, json.RawMessage(`{"includePrecompiles":false}`))
	require.NoError(t, err)
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}}, types.NewTransaction(0, identity.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, identity, true, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.Stop(stopped)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	res, err := tracer.GetResult()
	require.ErrorIs(t, err, stopped)
	require.Nil(t, res)
}

// The flat tracer omits CALLs and STATICCALLs to precompiles by default, so their data is not counted either; with
// includePrecompiles the data is kept and counted, and other call types to precompiles are always kept.
func TestFlatCallTracerOmittedPrecompileCalls(t *testing.T) {
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	data := make([]byte, 1<<20)
	for _, typ := range []vm.OpCode{vm.CALL, vm.STATICCALL} {
		calls := append(slices.Repeat([]tracedCall{{typ: typ, to: identity, input: data, output: data}}, maxCallTraceBytes/len(data)+2),
			tracedCall{typ: vm.CALL, to: accounts.ZeroAddress, output: []byte{1}})
		res, err := traceCalls(t, "flatCallTracer", "{}", nil, calls)
		require.NoError(t, err)
		var frames []flatCallFrame
		require.NoError(t, json.Unmarshal(res, &frames))
		require.Len(t, frames, 2) // the root and the call after the omitted ones
		_, err = traceCalls(t, "flatCallTracer", `{"includePrecompiles":true}`, nil, calls)
		require.ErrorIs(t, err, errCallTraceLimit)
	}
	res, err := traceCalls(t, "flatCallTracer", "{}", nil, []tracedCall{{typ: vm.DELEGATECALL, to: identity}})
	require.NoError(t, err)
	var frames []flatCallFrame
	require.NoError(t, json.Unmarshal(res, &frames))
	require.Len(t, frames, 2)

	// Under a state override a precompile address can run code; its calls are omitted with it.
	omitted := tracedCall{typ: vm.CALL, to: identity, calls: []tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress}}}
	parent := tracedCall{typ: vm.CALL, to: accounts.ZeroAddress, calls: []tracedCall{omitted, {typ: vm.CALL, to: accounts.ZeroAddress}}}
	res, err = traceCalls(t, "flatCallTracer", "{}", nil, []tracedCall{parent})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(res, &frames))
	require.Len(t, frames, 3)
	require.Equal(t, 1, frames[0].Subtraces)
	require.Equal(t, 1, frames[1].Subtraces)
}

// tracedCall is one call in a traced transaction, with the calls it makes.
type tracedCall struct {
	typ           vm.OpCode
	to            accounts.Address
	input, output []byte
	err           error
	calls         []tracedCall
}

// traceCalls traces a transaction whose root makes calls and returns rootOutput.
func traceCalls(t *testing.T, name, cfg string, rootOutput []byte, calls []tracedCall) (json.RawMessage, error) {
	tracer, err := tracers.New(name, &tracers.Context{}, json.RawMessage(cfg))
	require.NoError(t, err)
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	var emit func(depth int, calls []tracedCall)
	emit = func(depth int, calls []tracedCall) {
		for _, c := range calls {
			tracer.EmitEnter(depth, byte(c.typ), accounts.ZeroAddress, c.to, false, c.input, mdgas.MdGas{}, uint256.Int{}, nil)
			emit(depth+1, c.calls)
			tracer.EmitExit(depth, c.output, mdgas.MdGasUsage{}, c.err, false)
		}
	}
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	emit(1, calls)
	tracer.EmitExit(0, rootOutput, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	return tracer.GetResult()
}

// The budget is checked before a frame is kept, so the trace never passes the limit: a call whose input fills it
// exactly is kept, and the next call keeps no frame although it has no data.
func TestCallTracerBoundsTraceSize(t *testing.T) {
	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, maxCallTraceBytes/2-frameOverhead), mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	require.Nil(t, ct.reason.Load(), "the limit is not passed yet")
	require.Equal(t, maxCallTraceBytes, ct.tracedBytes, "two frames and the hex of the input fill the limit exactly")
	ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	require.Len(t, ct.callstack, 1, "the call that passes the limit keeps no frame")
	ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	require.NotNil(t, ct.reason.Load())
	require.Equal(t, maxCallTraceBytes, ct.tracedBytes)
	require.Len(t, ct.callstack[0].Calls, 1)
}

// A top-level input over the limit stops the tracer before a frame is kept, and the flat tracer, which reads the call
// stack after each enter, does not read the empty stack.
func TestFlatCallTracerSurvivesRootOverLimit(t *testing.T) {
	tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage("{}"))
	require.NoError(t, err)
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, maxCallTraceBytes+1), mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	res, err := tracer.GetResult()
	require.ErrorIs(t, err, errCallTraceLimit)
	require.Nil(t, res)
}

// Frames still open when the tracer stops keep no output, the root included.
func TestCallTracerStoppedFramesKeepNoOutput(t *testing.T) {
	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	const depth = 8
	for d := range depth {
		ct.OnEnterV2(d, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	}
	ct.OnEnterV2(depth, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, maxCallTraceBytes+1), mdgas.MdGas{}, uint256.Int{}, nil)
	require.NotNil(t, ct.reason.Load())
	kept := ct.tracedBytes
	output := make([]byte, 1<<20)
	for d := depth; d >= 0; d-- {
		ct.OnExitV2(d, output, mdgas.MdGasUsage{}, nil, false)
	}
	require.Equal(t, kept, ct.tracedBytes)
	require.Nil(t, ct.callstack[0].Output)
}

// A frame the trace leaves out counts nothing, a reverted root output counts as hex and as its decoded reason, and the
// count is never below the size of the encoded result.
func TestCallTracerCountsKeptFrames(t *testing.T) {
	data := make([]byte, 1<<10)
	for _, cfg := range []string{`{"onlyTopCall":true}`, `{"includePrecompiles":false}`} {
		ct, err := newCallTracerObject(json.RawMessage(cfg))
		require.NoError(t, err)
		ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnEnterV2(1, byte(vm.STATICCALL), accounts.ZeroAddress, accounts.ZeroAddress, true, data, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, data, mdgas.MdGasUsage{}, nil, false)
		require.Equal(t, frameOverhead, ct.tracedBytes, cfg)
	}

	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	for range 1000 {
		ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	}
	// Error(string) with a reason of zero bytes, which the result writes escaped, six bytes for each.
	revert := make([]byte, 4+64+len(data))
	copy(revert, []byte{0x08, 0xc3, 0x79, 0xa0})
	revert[4+31] = 0x20
	binary.BigEndian.PutUint64(revert[4+56:], uint64(len(data)))
	ct.OnExitV2(0, revert, mdgas.MdGasUsage{}, vm.ErrExecutionReverted, true)
	require.Nil(t, ct.reason.Load())
	require.Equal(t, 1001*frameOverhead+8*len(revert), ct.tracedBytes)
	res, err := ct.GetResult()
	require.NoError(t, err)
	require.LessOrEqual(t, len(res), ct.tracedBytes)
}
