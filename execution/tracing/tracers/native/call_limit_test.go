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
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// Call input or output whose hex passes the limit stops the tracer, and the tracer returns only the error, also when
// the request deadline stops it later. The callTracer input side is checked exactly in TestCallTracerBoundsTraceSize.
func TestCallTracerStopsAtSizeLimit(t *testing.T) {
	data := make([]byte, 1<<10)
	// Two frames fit, their data does not.
	size := maxTraceBytes - 2*len(data)
	for _, tc := range []struct {
		name, driver string
		tracer       callTraceHooks
	}{
		{"callTracer", "output", newTestCallTracer(t, "{}", size)},
		{"flatCallTracer", "input", newTestFlatCallTracer(t, "{}", size)},
		{"flatCallTracer", "output", newTestFlatCallTracer(t, "{}", size)},
	} {
		t.Run(tc.name+"/"+tc.driver, func(t *testing.T) {
			input, output := data, []byte(nil)
			if tc.driver == "output" {
				input, output = nil, data
			}
			traceCalls(tc.tracer, nil, []tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress, input: input, output: output}})
			tc.tracer.Stop(errors.New("execution timeout"))
			res, err := tc.tracer.GetResult()
			require.EqualError(t, err, "trace exceeds the size limit")
			require.Nil(t, res)
		})
	}
}

// The root output is kept too, so it counts toward the limit with every tracer config: a root output whose hex fills
// the limit exactly is kept, one byte more is not.
func TestCallTracerCountsRootOutput(t *testing.T) {
	output := make([]byte, 1<<10)
	size := maxTraceBytes - frameOverhead - 2*len(output)
	for _, cfg := range []string{"{}", `{"onlyTopCall":true}`} {
		ct := newTestCallTracer(t, cfg, size)
		ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(0, output, mdgas.MdGasUsage{}, nil, false)
		require.Nil(t, ct.reason.Load(), cfg)
		require.Equal(t, maxTraceBytes, ct.tracedBytes, cfg)
		require.Len(t, ct.callstack[0].Output, len(output), cfg)
	}
	// The flat tracer counts through the call tracer it wraps.
	for _, tc := range []struct {
		name   string
		tracer callTraceHooks
	}{
		{"callTracer", newTestCallTracer(t, "{}", size)},
		{"callTracer onlyTopCall", newTestCallTracer(t, `{"onlyTopCall":true}`, size)},
		{"flatCallTracer", newTestFlatCallTracer(t, "{}", size)},
	} {
		traceCalls(tc.tracer, make([]byte, len(output)+1), nil)
		_, err := tc.tracer.GetResult()
		require.ErrorIs(t, err, errTraceLimit, tc.name)
	}
}

// A frame keeps the output of a reverted call as hex, and also the reason decoded from it when the output is an
// Error(string) or a Panic(uint256), so a revert counts eight bytes for every byte with those selectors and two with
// any other, such as a custom error. The flat result has no reason, so there every revert counts two. A frame drops
// the output of a call that failed otherwise, such as a CREATE whose code is too large, and that counts nothing.
func TestCallTracerCountsOnlyKeptOutput(t *testing.T) {
	output := make([]byte, 1<<10)
	for _, tc := range []struct {
		name    string
		output  []byte
		perByte int
	}{
		{"Error(string)", errorStringRevert(len(output)), 8},
		{"Panic(uint256)", append([]byte{0x4e, 0x48, 0x7b, 0x71}, make([]byte, 32)...), 8},
		{"custom error", append([]byte{0xde, 0xad, 0xbe, 0xef}, output...), 2},
	} {
		output := tc.output
		ct := newTestCallTracer(t, "{}", maxTraceBytes-2*frameOverhead-tc.perByte*len(output))
		ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, output, mdgas.MdGasUsage{}, vm.ErrExecutionReverted, true)
		require.Nil(t, ct.reason.Load(), tc.name)
		require.Equal(t, maxTraceBytes, ct.tracedBytes, "%s: a reverted output fills the limit exactly", tc.name)
		ct.OnExitV2(0, []byte{1}, mdgas.MdGasUsage{}, vm.ErrExecutionReverted, true)
		require.ErrorIs(t, *ct.reason.Load(), errTraceLimit, tc.name)
		require.Equal(t, tc.perByte == 8, ct.callstack[0].Calls[0].Revertal != "", "%s: reason decoded", tc.name)

		// The root, the child, its trace address and the hex of its output fill the limit exactly.
		ft := newTestFlatCallTracer(t, "{}", maxTraceBytes-2*frameOverhead-8-2*len(output))
		traceCalls(ft, nil, []tracedCall{{typ: vm.CALL, output: output, err: vm.ErrExecutionReverted}})
		require.Equal(t, maxTraceBytes, ft.tracer.tracedBytes, "%s: flat", tc.name)
		require.Empty(t, ft.tracer.callstack[0].Calls[0].Revertal, "%s: flat decodes no reason", tc.name)
		res, err := ft.GetResult()
		require.NoError(t, err, "%s: flat", tc.name)
		var frames []flatCallFrame
		require.NoError(t, json.Unmarshal(res, &frames), tc.name)
		require.Len(t, frames, 2, tc.name)
	}

	ct := newTestCallTracer(t, "{}", 0)
	ct.OnEnterV2(0, byte(vm.CREATE), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnEnterV2(1, byte(vm.CREATE), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnExitV2(1, output, mdgas.MdGasUsage{}, vm.ErrMaxCodeSizeExceeded, false)
	ct.OnExitV2(0, output, mdgas.MdGasUsage{}, vm.ErrMaxCodeSizeExceeded, false)
	require.Nil(t, ct.reason.Load())
	require.Equal(t, 2*frameOverhead, ct.tracedBytes, "the two frames only")
	require.Nil(t, ct.callstack[0].Output, "root")
	require.Nil(t, ct.callstack[0].Calls[0].Output, "child")
}

// A stopped tracer returns its stop reason even when it kept no top-level frame, also on the stream RPC writes: here
// the top-level call goes to a precompile the trace omits, and the request times out. The flat tracer stopped before
// the top-level call keeps and counts nothing after the stop.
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
	s := jsonstream.New(nil)
	require.ErrorIs(t, tracer.MarshalFastJSONTo(s), stopped)
	require.Empty(t, s.Buffer())

	ft := newTestFlatCallTracer(t, "{}", 0)
	ft.Stop(stopped)
	traceCalls(ft, nil, []tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress, input: make([]byte, 1<<10)}})
	require.Zero(t, ft.tracer.tracedBytes)
	res, err = ft.GetResult()
	require.ErrorIs(t, err, stopped)
	require.Nil(t, res)
}

// The flat tracer omits CALLs and STATICCALLs to precompiles by default, so their data is not counted either; with
// includePrecompiles the data is kept and counted, and other call types to precompiles are always kept.
func TestFlatCallTracerOmittedPrecompileCalls(t *testing.T) {
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	data := make([]byte, 1<<10)
	// The root and the call after the omitted one fill the limit exactly.
	size := maxTraceBytes - 2*frameOverhead - 8
	for _, typ := range []vm.OpCode{vm.CALL, vm.STATICCALL} {
		calls := []tracedCall{{typ: typ, to: identity, input: data, output: data}, {typ: vm.CALL, to: accounts.ZeroAddress}}
		ft := newTestFlatCallTracer(t, "{}", size)
		traceCalls(ft, nil, calls)
		require.Equal(t, maxTraceBytes, ft.tracer.tracedBytes)
		res, err := ft.GetResult()
		require.NoError(t, err)
		var frames []flatCallFrame
		require.NoError(t, json.Unmarshal(res, &frames))
		require.Len(t, frames, 2)

		ft = newTestFlatCallTracer(t, `{"includePrecompiles":true}`, size)
		traceCalls(ft, nil, calls)
		_, err = ft.GetResult()
		require.ErrorIs(t, err, errTraceLimit)
	}
	ft := newTestFlatCallTracer(t, "{}", 0)
	traceCalls(ft, nil, []tracedCall{{typ: vm.DELEGATECALL, to: identity}})
	res, err := ft.GetResult()
	require.NoError(t, err)
	var frames []flatCallFrame
	require.NoError(t, json.Unmarshal(res, &frames))
	require.Len(t, frames, 2)

	// Under a state override a precompile address can run code; its calls are omitted with it.
	omitted := tracedCall{typ: vm.CALL, to: identity, calls: []tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress}}}
	parent := tracedCall{typ: vm.CALL, to: accounts.ZeroAddress, calls: []tracedCall{omitted, {typ: vm.CALL, to: accounts.ZeroAddress}}}
	ft = newTestFlatCallTracer(t, "{}", 0)
	traceCalls(ft, nil, []tracedCall{parent})
	res, err = ft.GetResult()
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(res, &frames))
	require.Len(t, frames, 3)
	require.Equal(t, 1, frames[0].Subtraces)
	require.Equal(t, 1, frames[1].Subtraces)
}

// A flat frame keeps its trace address, an index for each level of its depth, so the flat tracer counts 8 bytes a level
// besides the frame. At depth 200, where the trace address is most of a frame, its result stays within that count. A
// call whose trace address does not fit keeps no frame, although its frame and input would fit.
func TestFlatCallTracerCountsTraceAddress(t *testing.T) {
	const depth, leaves = 200, 2000
	calls := slices.Repeat([]tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress}}, leaves)
	want := frameOverhead + leaves*(frameOverhead+8*depth)
	for d := depth - 1; d >= 1; d-- {
		calls = []tracedCall{{typ: vm.CALL, to: accounts.ZeroAddress, calls: calls}}
		want += frameOverhead + 8*d
	}
	ft := newTestFlatCallTracer(t, "{}", 0)
	traceCalls(ft, nil, calls)
	require.Equal(t, want, ft.tracer.tracedBytes)
	res, err := ft.GetResult()
	require.NoError(t, err)
	require.LessOrEqual(t, len(res), ft.tracer.tracedBytes)

	ft = newTestFlatCallTracer(t, "{}", maxTraceBytes-2*frameOverhead-2-7)
	ft.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ft.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, []byte{1}, mdgas.MdGas{}, uint256.Int{}, nil)
	require.ErrorIs(t, *ft.tracer.reason.Load(), errTraceLimit)
	require.Len(t, ft.tracer.callstack, 1, "the call whose trace address does not fit keeps no frame")
}

// With withLog every kept log counts too: logOverhead, two bytes for every data byte and a quoted hash and a comma, 69
// bytes, for every topic. A log that does not fit is not kept and stops the tracer.
func TestCallTracerCountsLogs(t *testing.T) {
	ct := newTestCallTracer(t, `{"withLog":true}`, 0)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnLog(&types.Log{})
	ct.OnLog(&types.Log{Topics: make([]common.Hash, 4), Data: make([]byte, 1<<10)})
	require.Equal(t, frameOverhead+2*logOverhead+4*69+2*(1<<10), ct.tracedBytes)
	ct.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	ct.OnTxEndV2(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	res, err := ct.GetResult()
	require.NoError(t, err)
	require.LessOrEqual(t, len(res), ct.tracedBytes)

	ct = newTestCallTracer(t, `{"withLog":true}`, maxTraceBytes-frameOverhead-logOverhead+1)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnLog(&types.Log{})
	require.Empty(t, ct.callstack[0].Logs)
	require.ErrorIs(t, *ct.reason.Load(), errTraceLimit)
}

// tracedCall is one call in a traced transaction, with the calls it makes.
type tracedCall struct {
	typ           vm.OpCode
	to            accounts.Address
	input, output []byte
	err           error
	calls         []tracedCall
}

// callTraceHooks is a callTracer or a flatCallTracer, as traceCalls drives it.
type callTraceHooks interface {
	OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address)
	OnEnterV2(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte)
	OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool)
	OnTxEndV2(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error)
	GetResult() (json.RawMessage, error)
	Stop(err error)
}

// newTestCallTracer returns a callTracer with cfg whose trace size starts at size, so a test reaches the limit with
// small data.
func newTestCallTracer(t *testing.T, cfg string, size int) *callTracer {
	ct, err := newCallTracerObject(json.RawMessage(cfg))
	require.NoError(t, err)
	ct.tracedBytes = size
	return ct
}

// newTestFlatCallTracer returns a flatCallTracer with cfg, built as newFlatCallTracer builds it, whose trace size
// starts at size.
func newTestFlatCallTracer(t *testing.T, cfg string, size int) *flatCallTracer {
	ft := &flatCallTracer{tracer: newTestCallTracer(t, "{}", size), ctx: &tracers.Context{}}
	ft.tracer.flat = true
	require.NoError(t, json.Unmarshal([]byte(cfg), &ft.config))
	return ft
}

// traceCalls traces a transaction whose root makes calls and returns rootOutput.
func traceCalls(tracer callTraceHooks, rootOutput []byte, calls []tracedCall) {
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	var emit func(depth int, calls []tracedCall)
	emit = func(depth int, calls []tracedCall) {
		for _, c := range calls {
			tracer.OnEnterV2(depth, byte(c.typ), accounts.ZeroAddress, c.to, false, c.input, mdgas.MdGas{}, uint256.Int{}, nil)
			emit(depth+1, c.calls)
			tracer.OnExitV2(depth, c.output, mdgas.MdGasUsage{}, c.err, false)
		}
	}
	tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	emit(1, calls)
	tracer.OnExitV2(0, rootOutput, mdgas.MdGasUsage{}, nil, false)
	tracer.OnTxEndV2(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
}

// The budget is checked before a frame is kept, so the trace never passes the limit: a call whose input fills it
// exactly is kept, and the next call keeps no frame although it has no data.
func TestCallTracerBoundsTraceSize(t *testing.T) {
	input := make([]byte, 1<<10)
	ct := newTestCallTracer(t, "{}", maxTraceBytes-2*frameOverhead-2*len(input))
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	require.Nil(t, ct.reason.Load(), "the limit is not passed yet")
	require.Equal(t, maxTraceBytes, ct.tracedBytes, "two frames and the hex of the input fill the limit exactly")
	ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	require.Len(t, ct.callstack, 1, "the call that passes the limit keeps no frame")
	ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	require.NotNil(t, ct.reason.Load())
	require.Equal(t, maxTraceBytes, ct.tracedBytes)
	require.Len(t, ct.callstack[0].Calls, 1)
}

// A top-level input over the limit stops the tracer before a frame is kept, and the flat tracer, which reads the call
// stack after each enter, does not read the empty stack.
func TestFlatCallTracerSurvivesRootOverLimit(t *testing.T) {
	input := make([]byte, 1<<10)
	ft := newTestFlatCallTracer(t, "{}", maxTraceBytes-frameOverhead-2*len(input)+1)
	ft.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	ft.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{}, uint256.Int{}, nil)
	ft.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ft.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	ft.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	ft.OnTxEndV2(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	res, err := ft.GetResult()
	require.ErrorIs(t, err, errTraceLimit)
	require.Nil(t, res)
}

// Frames still open when the tracer stops keep no output, the root included, also when the request deadline stops it
// below the limit.
func TestCallTracerStoppedFramesKeepNoOutput(t *testing.T) {
	const depth = 8
	ct := newTestCallTracer(t, "{}", maxTraceBytes-depth*frameOverhead)
	for d := range depth + 1 {
		ct.OnEnterV2(d, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	}
	require.NotNil(t, ct.reason.Load())
	output := make([]byte, 1<<10)
	for d := depth; d >= 0; d-- {
		ct.OnExitV2(d, output, mdgas.MdGasUsage{}, nil, false)
	}
	require.Equal(t, maxTraceBytes, ct.tracedBytes)
	require.Nil(t, ct.callstack[0].Output)

	ct = newTestCallTracer(t, "{}", 0)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ct.Stop(errors.New("execution timeout"))
	ct.OnExitV2(1, output, mdgas.MdGasUsage{}, nil, false)
	ct.OnExitV2(0, output, mdgas.MdGasUsage{}, nil, false)
	require.Equal(t, 2*frameOverhead, ct.tracedBytes)
	require.Nil(t, ct.callstack[0].Output)
	require.Empty(t, ct.callstack[0].Calls)
}

// A frame the trace leaves out counts nothing, a reverted root output counts as hex and as its decoded reason, and the
// count is never below the size of the encoded result.
func TestCallTracerCountsKeptFrames(t *testing.T) {
	data := make([]byte, 1<<10)
	for _, cfg := range []string{`{"onlyTopCall":true}`, `{"includePrecompiles":false}`} {
		ct := newTestCallTracer(t, cfg, 0)
		ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnEnterV2(1, byte(vm.STATICCALL), accounts.ZeroAddress, accounts.ZeroAddress, true, data, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, data, mdgas.MdGasUsage{}, nil, false)
		require.Equal(t, frameOverhead, ct.tracedBytes, cfg)
	}

	ct := newTestCallTracer(t, "{}", 0)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	for range 1000 {
		ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	}
	// Error(string) with a reason of zero bytes, which the result writes escaped, six bytes for each.
	revert := errorStringRevert(len(data))
	ct.OnExitV2(0, revert, mdgas.MdGasUsage{}, vm.ErrExecutionReverted, true)
	require.Nil(t, ct.reason.Load())
	require.Equal(t, 1001*frameOverhead+8*len(revert), ct.tracedBytes)
	res, err := ct.GetResult()
	require.NoError(t, err)
	require.LessOrEqual(t, len(res), ct.tracedBytes)
}

// errorStringRevert returns the revert data of Error(string) with a reason of n zero bytes.
func errorStringRevert(n int) []byte {
	out := make([]byte, 4+64+n)
	copy(out, []byte{0x08, 0xc3, 0x79, 0xa0})
	out[4+31] = 0x20
	binary.BigEndian.PutUint64(out[4+56:], uint64(n))
	return out
}
