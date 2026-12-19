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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/execution/vm/runtime"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// The tracer counts what keptTraceBytes counts, plus the undefined operation it drops; at exactly that count it keeps
// the same result, one byte less and it is over the limit.
func TestOeTracerCountsKeptBytes(t *testing.T) {
	result, budget := traceAllSites(t, 0, true)
	total := budget.used.Load()
	require.Equal(t, keptTraceBytes(result)+vmTraceOpSize, total)

	var reverted, created, returned, initCode, mem, store bool
	for _, trace := range result.Trace {
		switch r := trace.Result.(type) {
		case *TraceResult:
			reverted = reverted || trace.Error != "" && len(r.Output) > 0
			returned = returned || trace.Error == "" && len(trace.TraceAddress) > 0 && len(r.Output) > 0
		case *CreateTraceResult:
			created = created || len(r.Code) > 0
		}
	}
	for _, op := range result.VmTrace.Ops {
		initCode = initCode || op.Op == vm.CREATE2.String() && op.Sub != nil && len(op.Sub.Code) > 0
		mem = mem || op.Ex != nil && op.Ex.Mem != nil && op.Sub != nil // the output window of a call
		store = store || op.Ex != nil && op.Ex.Store != nil
	}
	require.True(t, reverted && created && returned && initCode && mem && store, "every kind of kept data is counted")

	want, err := json.Marshal(result)
	require.NoError(t, err)
	result, budget = traceAllSites(t, testTraceLimit-total, true)
	require.False(t, budget.exceeded())
	got, err := json.Marshal(result)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))

	_, budget = traceAllSites(t, testTraceLimit-total+1, true)
	require.True(t, budget.exceeded())

	result, budget = traceAllSites(t, 0, false)
	require.Equal(t, keptTraceBytes(result), budget.used.Load())
}

// Whichever item first does not fit, the tracer keeps nothing it has not counted, and nothing after it.
func TestOeTracerKeepsNothingPastLimit(t *testing.T) {
	for _, vmTrace := range []bool{false, true} {
		_, budget := traceAllSites(t, 0, vmTrace)
		total := budget.used.Load()
		for left := range total {
			result, budget := traceAllSites(t, testTraceLimit-left, vmTrace)
			require.True(t, budget.exceeded(), left)
			require.LessOrEqual(t, keptTraceBytes(result), left)
		}
	}
}

// However deep the calls nest, the count is at least the size of the trace_call answer.
func TestOeTracerCountsDeepFrames(t *testing.T) {
	result := &TraceCallResult{Trace: []*ParityTrace{}}
	ot := &OeTracer{r: result, budget: newTraceBudget(context.Background(), testTraceLimit), traceAddr: []int{}}
	_, _, err := runtime.Execute(deepCalls(50), traceLimitWord(64), &runtime.Config{
		GasLimit:  10_000_000,
		EVMConfig: vm.Config{Tracer: ot.Tracer().Hooks},
	})
	require.NoError(t, err)
	require.Len(t, result.Trace, 1+64+50)
	require.Len(t, result.Trace[len(result.Trace)-1].TraceAddress, 65)
	require.Equal(t, keptTraceBytes(result), ot.budget.used.Load())
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	require.LessOrEqual(t, int64(len(encoded)), ot.budget.used.Load())
}

// Once a frame of a frame transaction goes over the limit, the next frames add no operation to the vmTrace root.
func TestOeTracerFrameTransactionPastLimit(t *testing.T) {
	result := &TraceCallResult{VmTrace: &VmTrace{Ops: []*VmTraceOp{}}}
	ot := &OeTracer{r: result, budget: newTraceBudget(context.Background(), testTraceLimit)}
	hooks := ot.Tracer().Hooks
	hooks.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}}, &types.FrameTransaction{}, accounts.ZeroAddress)
	hooks.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	ot.budget.used.Store(testTraceLimit + 1)
	hooks.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, []byte{0})
	hooks.EmitExit(1, nil, mdgas.MdGasUsage{}, nil, false)
	hooks.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	require.Len(t, result.Trace, 1)
	require.Empty(t, result.VmTrace.Ops)
}

// Past the limit, the operations that the transaction still runs cost the tracer no allocation.
func TestOeTracerOpcodesPastLimitAllocateNothing(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector allocates")
	}
	ot := &OeTracer{r: &TraceCallResult{VmTrace: &VmTrace{}}, budget: newTraceBudget(context.Background(), testTraceLimit)}
	ot.lastVmOp, ot.lastOp = &VmTraceOp{Ex: &VmTraceEx{}}, vm.PUSH1
	ot.budget.used.Store(testTraceLimit + 1)
	scope := &vmTraceOpContext{stack: []uint256.Int{*uint256.NewInt(1)}, code: []byte{byte(vm.STOP)}}
	require.Zero(t, testing.AllocsPerRun(100, func() {
		ot.OnOpcodeV2(0, byte(vm.STOP), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, nil)
	}))
}

// ots_traceTransaction counts every entry it keeps and not the precompile calls it drops, and past the limit keeps
// nothing.
func TestTransactionTracerCountsKeptBytes(t *testing.T) {
	tracer := newLimitedTransactionTracer()
	hooks := tracer.TracingHooks()
	hooks.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, 3), mdgas.MdGas{}, uint256.Int{}, nil)
	hooks.OnEnterV2(1, byte(vm.STATICCALL), accounts.ZeroAddress, accounts.ZeroAddress, true, make([]byte, 5), mdgas.MdGas{}, uint256.Int{}, nil)
	hooks.OnExitV2(1, make([]byte, 7), mdgas.MdGasUsage{}, nil, false)
	hooks.OnExitV2(0, make([]byte, 2), mdgas.MdGasUsage{}, nil, false)
	require.Len(t, tracer.Results, 1)
	require.Equal(t, int64(traceFrameSize+2*3+2*2), tracer.budget.used.Load())

	// Past the limit, even with a precompile call open (a batch can pass it meanwhile), it keeps nothing.
	tracer = newLimitedTransactionTracer()
	hooks = tracer.TracingHooks()
	hooks.OnEnterV2(1, byte(vm.STATICCALL), accounts.ZeroAddress, accounts.ZeroAddress, true, make([]byte, 5), mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.budget.used.Store(testTraceLimit + 1)
	hooks.OnExitV2(1, make([]byte, 7), mdgas.MdGasUsage{}, nil, false)
	hooks.OnEnterV2(1, byte(vm.STATICCALL), accounts.ZeroAddress, accounts.ZeroAddress, true, make([]byte, 5), mdgas.MdGas{}, uint256.Int{}, nil)
	require.Len(t, tracer.stack, 1)
	require.Nil(t, tracer.stack[0].Output)

	for _, tc := range []struct {
		name   string
		left   int64
		kept   int
		output bool
	}{
		{name: "fits", left: traceFrameSize + 2*3 + 2*2, kept: 1, output: true},
		{name: "output does not fit", left: traceFrameSize + 2*3 + 2*2 - 1, kept: 1},
		{name: "input does not fit", left: traceFrameSize + 2*3 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer := newLimitedTransactionTracer()
			tracer.budget.used.Store(testTraceLimit - tc.left)
			hooks := tracer.TracingHooks()
			hooks.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, 3), mdgas.MdGas{}, uint256.Int{}, nil)
			hooks.OnExitV2(0, make([]byte, 2), mdgas.MdGasUsage{}, nil, false)
			require.Len(t, tracer.Results, tc.kept)
			require.Equal(t, !tc.output, tracer.budget.exceeded())
			if tc.kept == 1 {
				require.Equal(t, tc.output, tracer.Results[0].Output != nil)
			}
		})
	}
}

// Each trace_* method and ots_traceTransaction counts the traces of a request together and refuses it past the limit.
func TestTraceMethodsLimitTraceSize(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	c := newTraceLimitChain(t)
	api := newTraceLimitAPI(c.m, testTraceLimit)
	ctx := context.Background()

	_, err := api.Call(ctx, c.call(c.inputs, traceLimitOver), []string{TraceTypeTrace}, nil, nil, nil)
	requireTraceLimit(t, err, "trace_call")
	res, err := api.Call(ctx, c.call(c.inputs, traceLimitHalf), []string{TraceTypeTrace}, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, res.Trace, traceLimitHalf+1)
	_, err = api.Call(ctx, c.call(c.windows, traceLimitOver), []string{TraceTypeVmTrace}, nil, nil, nil)
	requireTraceLimit(t, err, "trace_call vmTrace")
	_, err = api.Call(ctx, c.call(c.windows, traceLimitOver), []string{TraceTypeTrace}, nil, nil, nil)
	require.NoError(t, err, "the output windows are kept only in the vmTrace")

	half, err := json.Marshal([]any{c.call(c.inputs, traceLimitHalf), []string{TraceTypeTrace}})
	require.NoError(t, err)
	_, err = api.CallMany(ctx, json.RawMessage("["+string(half)+","+string(half)+"]"), nil, nil, nil)
	requireTraceLimit(t, err, "trace_callMany")
	_, err = api.CallMany(ctx, json.RawMessage("["+string(half)+"]"), nil, nil, nil)
	require.NoError(t, err)

	raw := c.sign(t, c.inputs, c.nonce, traceLimitOver)
	_, err = api.RawTransaction(ctx, raw, []string{TraceTypeTrace})
	requireTraceLimit(t, err, "trace_rawTransaction")

	_, err = api.ReplayTransaction(ctx, c.over, []string{TraceTypeTrace}, nil)
	requireTraceLimit(t, err, "trace_replayTransaction")
	_, err = api.Transaction(ctx, c.over, nil)
	requireTraceLimit(t, err, "trace_transaction")
	_, err = api.Get(ctx, c.over, []hexutil.Uint64{0}, nil)
	requireTraceLimit(t, err, "trace_get")
	block := rpc.BlockNumber(c.overBlock)
	err = api.Filter(ctx, TraceFilterRequest{FromBlock: &block, ToBlock: &block}, nil, jsonstream.New(nil))
	requireTraceLimit(t, err, "trace_filter")
	_, err = NewOtterscanAPI(api.BaseAPI, c.m.DB, 25).TraceTransaction(ctx, c.over)
	requireTraceLimit(t, err, "ots_traceTransaction")

	for _, hash := range c.halves {
		traces, err := api.Transaction(ctx, hash, nil)
		require.NoError(t, err)
		require.Len(t, traces, traceLimitHalf+1)
	}
	block = rpc.BlockNumber(c.halvesBlock)
	_, err = api.Block(ctx, block, nil)
	requireTraceLimit(t, err, "trace_block")
	for _, traceTypes := range [][]string{{TraceTypeTrace}, {TraceTypeTrace, TraceTypeVmTrace}} {
		_, err = api.ReplayBlockTransactions(ctx, rpc.BlockNumberOrHash{BlockNumber: &block}, traceTypes, nil)
		requireTraceLimit(t, err, "trace_replayBlockTransactions %v", traceTypes)
	}

	// With the limit at 0 the request is answered as without one.
	res, err = newTraceLimitAPI(c.m, 0).Call(ctx, c.call(c.inputs, traceLimitOver), []string{TraceTypeTrace}, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, res.Trace, traceLimitOver+1)
}

// Each method counts the stateDiff of a transaction with its traces, and trace_callMany the diffs of its calls
// together.
func TestTraceMethodsLimitStateDiff(t *testing.T) {
	c := newTraceLimitChain(t)
	ctx := context.Background()
	const limit = 4096
	api := newTraceLimitAPI(c.m, limit)
	overLimit := newTraceBudget(ctx, limit).err()
	trace, all := []string{TraceTypeTrace}, []string{TraceTypeTrace, TraceTypeStateDiff}

	// 400 storage slots: about 91 KB of stateDiff for a trace of one frame.
	gas := hexutil.Uint64(10_000_000)
	slots := c.call(c.storer, 400)
	slots.Gas = &gas
	_, err := api.Call(ctx, slots, trace, nil, nil, nil)
	require.NoError(t, err)
	_, err = api.Call(ctx, slots, all, nil, nil, nil)
	require.Equal(t, overLimit, err, "trace_call")
	res, err := newTraceLimitAPI(c.m, 0).Call(ctx, slots, all, nil, nil, nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(res.StateDiff)
	require.NoError(t, err)
	kept := (&StateDiff{sdMap: res.StateDiff}).keptBytes()
	require.LessOrEqual(t, len(encoded), kept)
	require.Greater(t, len(encoded), kept*9/10)

	// The chain holds the first storerSlots slots, so a transaction to the next ones writes storerSlots new ones.
	raw := c.sign(t, c.storer, c.nonce, 2*storerSlots)
	_, err = api.RawTransaction(ctx, raw, trace)
	require.NoError(t, err)
	_, err = api.RawTransaction(ctx, raw, all)
	require.Equal(t, overLimit, err, "trace_rawTransaction")
	_, err = api.ReplayTransaction(ctx, c.stores, trace, nil)
	require.NoError(t, err)
	_, err = api.ReplayTransaction(ctx, c.stores, all, nil)
	require.Equal(t, overLimit, err, "trace_replayTransaction")
	block := rpc.BlockNumber(c.storesBlock)
	_, err = api.ReplayBlockTransactions(ctx, rpc.BlockNumberOrHash{BlockNumber: &block}, trace, nil)
	require.NoError(t, err)
	_, err = api.ReplayBlockTransactions(ctx, rpc.BlockNumberOrHash{BlockNumber: &block}, all, nil)
	require.Equal(t, overLimit, err, "trace_replayBlockTransactions")

	// Each call writes storerSlots new slots, about 7.5 KB of stateDiff: one fits in a limit of 12 KiB, two do not.
	api = newTraceLimitAPI(c.m, 12<<10)
	many := func(traceTypes []string, calls ...int) json.RawMessage {
		var items []any
		for _, n := range calls {
			items = append(items, []any{c.call(c.storer, n), traceTypes})
		}
		encoded, err := json.Marshal(items)
		require.NoError(t, err)
		return encoded
	}
	_, err = api.CallMany(ctx, many(all, 2*storerSlots), nil, nil, nil)
	require.NoError(t, err)
	_, err = api.CallMany(ctx, many(trace, 2*storerSlots, 3*storerSlots), nil, nil, nil)
	require.NoError(t, err)
	_, err = api.CallMany(ctx, many(all, 2*storerSlots, 3*storerSlots), nil, nil, nil)
	require.Equal(t, newTraceBudget(ctx, 12<<10).err(), err, "trace_callMany")
}

// Where the answer is held until it is complete, trace_filter counts the traces already written too, and the trace
// calls of a batch stay within the limit together, however many run at once.
func TestTraceLimitHeldAnswer(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	c := newTraceLimitChain(t)
	const limit = 20 << 20
	server := rpc.NewServer(1, false, false, false, log.New(), 100)
	require.NoError(t, server.RegisterName("trace", newTraceLimitAPI(c.m, limit)))
	block := rpc.BlockNumber(c.smallsBlock)
	req := TraceFilterRequest{FromBlock: &block, ToBlock: &block}
	limitErr := newTraceBudget(context.Background(), limit).err().Error()

	var traces []json.RawMessage
	err := rpc.DialInProc(server, log.New()).CallContext(t.Context(), &traces, "trace_filter", req)
	require.EqualError(t, err, limitErr, "in process")

	wsServer := httptest.NewServer(server.WebsocketHandler([]string{"*"}, nil, false, log.New()))
	defer wsServer.Close()
	ws, err := rpc.DialWebsocket(t.Context(), "ws"+strings.TrimPrefix(wsServer.URL, "http"), "", log.New())
	require.NoError(t, err)
	defer ws.Close()
	require.EqualError(t, ws.CallContext(t.Context(), &traces, "trace_filter", req), limitErr, "WebSocket")

	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	client, err := rpc.DialHTTP(httpServer.URL, log.New())
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CallContext(t.Context(), &traces, "trace_filter", req), "one HTTP call")
	require.Len(t, traces, 2*(traceLimitSmall+1))
	batch := []rpc.BatchElem{{Method: "trace_filter", Args: []any{req}, Result: &traces}}
	require.NoError(t, client.BatchCallContext(t.Context(), batch))
	require.EqualError(t, batch[0].Error, limitErr, "HTTP batch")

	var answer json.RawMessage
	require.NoError(t, client.CallContext(t.Context(), &answer, "trace_transaction", c.smalls[1]), "one HTTP call")
	for _, batchConcurrency := range []uint{1, 2, 4} {
		server, client, closeClient := newTraceLimitClient(t, c, limit, batchConcurrency)
		// Two trace calls that each fit alone and not together both get the limit error; another call keeps its answer.
		for _, method := range []string{"trace_transaction", "ots_traceTransaction"} {
			batch := []rpc.BatchElem{
				{Method: method, Args: []any{c.smalls[0]}, Result: new(json.RawMessage)},
				{Method: method, Args: []any{c.smalls[1]}, Result: new(json.RawMessage)},
			}
			require.NoError(t, client.BatchCallContext(t.Context(), batch))
			for i := range batch {
				require.EqualError(t, batch[i].Error, limitErr, "%s %d of a batch, batch concurrency %d", method, i, batchConcurrency)
			}
		}
		var modules map[string]string
		mixed := []rpc.BatchElem{
			{Method: "trace_transaction", Args: []any{c.smalls[0]}, Result: new(json.RawMessage)},
			{Method: "rpc_modules", Result: &modules},
			{Method: "trace_transaction", Args: []any{c.smalls[1]}, Result: new(json.RawMessage)},
			{Method: "trace_transaction", Args: []any{c.over}, Result: new(json.RawMessage)},
		}
		require.NoError(t, client.BatchCallContext(t.Context(), mixed))
		require.NoError(t, mixed[1].Error, "batch concurrency %d", batchConcurrency)
		require.Contains(t, modules, "trace")
		for _, i := range []int{0, 2, 3} {
			require.EqualError(t, mixed[i].Error, limitErr, "call %d of a mixed batch, batch concurrency %d", i, batchConcurrency)
		}
		// Only the answers of trace calls count.
		var alone, traced json.RawMessage
		require.NoError(t, client.CallContext(t.Context(), &alone, "trace_transaction", c.smalls[1]))
		bigServer, bigClient, closeBig := newTraceLimitClient(t, c, 3*len(alone)/2, batchConcurrency)
		require.NoError(t, bigServer.RegisterName("big", bigAnswer{}))
		big := []rpc.BatchElem{
			{Method: "big_answer", Args: []any{len(alone)}, Result: new(string)},
			{Method: "trace_transaction", Args: []any{c.smalls[1]}, Result: &traced},
		}
		require.NoError(t, bigClient.BatchCallContext(t.Context(), big))
		require.NoError(t, big[0].Error, "batch concurrency %d", batchConcurrency)
		require.NoError(t, big[1].Error, "batch concurrency %d", batchConcurrency)
		require.Equal(t, alone, traced)
		closeBig()
		if batchConcurrency == 1 {
			// A trace call's answer replaces what it reserved, so the next trace call has the rest of the limit again.
			_, handOff, closeHandOff := newTraceLimitClient(t, c, 5*len(alone)/4, batchConcurrency)
			calls := []rpc.BatchElem{
				{Method: "trace_call", Args: []any{c.call(c.inputs, traceLimitSmall/2), []string{TraceTypeVmTrace}}, Result: new(json.RawMessage)},
				{Method: "trace_transaction", Args: []any{c.smalls[1]}, Result: new(json.RawMessage)},
			}
			require.NoError(t, handOff.BatchCallContext(t.Context(), calls))
			require.NoError(t, calls[0].Error)
			require.NoError(t, calls[1].Error)
			closeHandOff()
		}
		// A notification that passes the limit with the others refuses them too, and still gets no answer.
		body := `[{"jsonrpc":"2.0","method":"trace_transaction","params":["` + c.smalls[0].Hex() + `"]},` +
			`{"jsonrpc":"2.0","id":2,"method":"trace_transaction","params":["` + c.smalls[1].Hex() + `"]}]`
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		var answers []struct {
			ID    int `json:"id"`
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answers))
		require.Len(t, answers, 1, "batch concurrency %d", batchConcurrency)
		require.Equal(t, 2, answers[0].ID)
		require.NotNil(t, answers[0].Error, "batch concurrency %d", batchConcurrency)
		require.Equal(t, limitErr, answers[0].Error.Message)

		// Calls whose answers fit together get the answers they get alone, even at 0.95 of the limit.
		for _, method := range []string{"trace_transaction", "ots_traceTransaction"} {
			alone, total := make([]json.RawMessage, 2), 0
			for i := range alone {
				require.NoError(t, client.CallContext(t.Context(), &alone[i], method, c.smalls[i]))
				total += len(alone[i])
			}
			_, near, closeNear := newTraceLimitClient(t, c, total*100/95, batchConcurrency)
			answers := make([]json.RawMessage, 2)
			batch := []rpc.BatchElem{
				{Method: method, Args: []any{c.smalls[0]}, Result: &answers[0]},
				{Method: method, Args: []any{c.smalls[1]}, Result: &answers[1]},
			}
			require.NoError(t, near.BatchCallContext(t.Context(), batch))
			for i := range batch {
				require.NoError(t, batch[i].Error, "%s %d of a batch at 0.95 of the limit, batch concurrency %d", method, i, batchConcurrency)
				require.Equal(t, alone[i], answers[i])
			}
			closeNear()
		}
		var one json.RawMessage
		require.NoError(t, client.CallContext(t.Context(), &one, "trace_transaction", c.smalls[0]))
		_, fit, closeFit := newTraceLimitClient(t, c, 4*len(one), batchConcurrency)
		batch := make([]rpc.BatchElem, 3)
		for i := range batch {
			batch[i] = rpc.BatchElem{Method: "trace_transaction", Args: []any{c.smalls[0]}, Result: &answer}
		}
		require.NoError(t, fit.BatchCallContext(t.Context(), batch))
		for i := range batch {
			require.NoError(t, batch[i].Error, "call %d of a batch within the limit, batch concurrency %d", i, batchConcurrency)
		}
		closeFit()
		closeClient()
	}
}

// newTraceLimitClient serves the trace and ots methods at limit and batchConcurrency over HTTP.
func newTraceLimitClient(t *testing.T, c *traceLimitChain, limit int, batchConcurrency uint) (*rpc.Server, *rpc.Client, func()) {
	t.Helper()
	api := newTraceLimitAPI(c.m, limit)
	server := rpc.NewServer(batchConcurrency, false, false, false, log.New(), 100)
	require.NoError(t, server.RegisterName("trace", api))
	require.NoError(t, server.RegisterName("ots", NewOtterscanAPI(api.BaseAPI, c.m.DB, 25)))
	httpServer := httptest.NewServer(server)
	client, err := rpc.DialHTTP(httpServer.URL, log.New())
	require.NoError(t, err)
	return server, client, func() {
		client.Close()
		httpServer.Close()
	}
}

// bigAnswer serves big_answer, a call other than a trace call.
type bigAnswer struct{}

// Answer returns n bytes.
func (bigAnswer) Answer(n int) string { return strings.Repeat("a", n) }

// The requests of a batch reserve in the bytes it holds; a reserve past the limit refuses the batch for good, and hold
// gives back what a request no longer keeps.
func TestTraceBudgetReservesInBatch(t *testing.T) {
	held, refused := new(atomic.Int64), new(atomic.Value)
	batchBudget := func() *traceBudget {
		return &traceBudget{limit: 100, held: held, reserved: new(atomic.Int64), refused: refused}
	}
	a, b := batchBudget(), batchBudget()
	require.True(t, a.reserve(60))
	require.True(t, b.reserve(30))
	require.False(t, b.reserve(20))
	require.Equal(t, int64(90), held.Load())
	require.Equal(t, int64(30), b.reserved.Load())
	require.True(t, b.exceeded())
	require.True(t, a.exceeded(), "the batch is refused, so every request of it is over")
	require.False(t, a.reserve(1))
	require.EqualError(t, refused.Load().(error), b.err().Error())
	held.Add(10 - b.reserved.Load()) // the batch puts b's answer, an error of 10 bytes, in place of what b reserved
	a.hold(5)
	require.Equal(t, int64(5), a.reserved.Load())
	require.Equal(t, int64(15), held.Load())
}

// Every trace method waits for a slot, fails as the server overloaded after --rpc.evmtimeout, and gives it back.
func TestTraceMethodsTakeASlot(t *testing.T) {
	m := execmoduletester.New(t)
	base := NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, TraceConcurrency: 1, EvmCallTimeout: 500 * time.Millisecond})
	api := NewTraceAPI(base, m.DB, &rpccfg.TraceApiConfig{})
	var raw bytes.Buffer
	require.NoError(t, types.NewTransaction(0, common.Address{}, uint256.NewInt(0), 21_000, uint256.NewInt(1), nil).MarshalBinary(&raw))
	block := rpc.BlockNumber(0)
	methods := map[string]func(context.Context) error{
		"trace_call": func(ctx context.Context) error {
			_, err := api.Call(ctx, TraceCallParam{}, []string{TraceTypeTrace}, nil, nil, nil)
			return err
		},
		"trace_callMany": func(ctx context.Context) error {
			_, err := api.CallMany(ctx, json.RawMessage("[]"), nil, nil, nil)
			return err
		},
		"trace_rawTransaction": func(ctx context.Context) error {
			_, err := api.RawTransaction(ctx, raw.Bytes(), []string{TraceTypeTrace})
			return err
		},
		"trace_replayTransaction": func(ctx context.Context) error {
			_, err := api.ReplayTransaction(ctx, common.Hash{}, []string{TraceTypeTrace}, nil)
			return err
		},
		"trace_replayBlockTransactions": func(ctx context.Context) error {
			_, err := api.ReplayBlockTransactions(ctx, rpc.BlockNumberOrHash{BlockNumber: &block}, []string{TraceTypeTrace}, nil)
			return err
		},
		"trace_transaction": func(ctx context.Context) error {
			_, err := api.Transaction(ctx, common.Hash{}, nil)
			return err
		},
		"trace_get": func(ctx context.Context) error {
			_, err := api.Get(ctx, common.Hash{}, []hexutil.Uint64{0}, nil)
			return err
		},
		"trace_block": func(ctx context.Context) error {
			_, err := api.Block(ctx, block, nil)
			return err
		},
		"trace_filter": func(ctx context.Context) error {
			return api.Filter(ctx, TraceFilterRequest{}, nil, jsonstream.New(nil))
		},
		"ots_traceTransaction": func(ctx context.Context) error {
			_, err := NewOtterscanAPI(base, m.DB, 25).TraceTransaction(ctx, common.Hash{})
			return err
		},
	}

	const busy = "server overloaded, retry later: all 1 trace slots (--rpc.trace.concurrency) stayed taken for 500ms (--rpc.evmtimeout)"
	release, err := base.acquireTraceSlot(context.Background())
	require.NoError(t, err)
	for name, call := range methods {
		require.Equal(t, &rpc.CustomError{Code: rpc.ErrCodeServerOverloaded, Message: busy}, call(t.Context()), name)
	}
	server := rpc.NewServer(1, false, false, false, log.New(), 100)
	require.NoError(t, server.RegisterName("trace", api))
	for _, call := range []string{`"trace_transaction","params":["0x` + strings.Repeat("00", 32) + `"]`, `"trace_filter","params":[{}]`} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":`+call+`}`))
		req.Header.Set("Content-Type", "application/json")
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, req)
		require.Equal(t, http.StatusServiceUnavailable, answer.Code, call)
		require.JSONEq(t, `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"`+busy+`"}}`, answer.Body.String(), call)
	}
	release()
	for name, call := range methods {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		require.NotErrorIs(t, call(ctx), context.DeadlineExceeded, name)
		cancel()
		require.Empty(t, base.traceSlots, name)
	}
}

// keptBytes counts a stateDiff at least at its encoded size.
func TestStateDiffKeptBytes(t *testing.T) {
	most := new(uint256.Int).SetAllOne()
	changed := &StateDiffAccount{
		Balance: map[string]*StateDiffBalance{"*": {From: (*hexutil.U256)(most), To: (*hexutil.U256)(most)}},
		Code:    map[string]*StateDiffCode{"*": {From: []byte{1, 2}, To: []byte{3, 4, 5}}},
		Nonce:   map[string]*StateDiffNonce{"*": {From: hexutil.Uint64(^uint64(0)), To: hexutil.Uint64(^uint64(0))}},
		Storage: map[common.Hash]map[string]any{},
	}
	alone := &StateDiff{sdMap: map[accounts.Address]*StateDiffAccount{accounts.ZeroAddress: changed}}
	encoded, err := json.Marshal(alone.sdMap)
	require.NoError(t, err)
	require.Equal(t, stateDiffAccountSize+2*(2+3), alone.keptBytes())
	require.Equal(t, len(encoded), alone.keptBytes())

	changed.Storage[common.Hash{1}] = map[string]any{"*": &StateDiffStorage{From: common.Hash{2}, To: most.Bytes32()}}
	encoded, err = json.Marshal(alone.sdMap)
	require.NoError(t, err)
	require.Equal(t, len(encoded)+1, alone.keptBytes()) // A slot also counts the comma that would follow it.
	created := &StateDiffAccount{
		Balance: map[string]*hexutil.U256{"+": (*hexutil.U256)(most)},
		Code:    map[string]hexutil.Bytes{"+": {6, 7, 8, 9}},
		Nonce:   map[string]hexutil.Uint64{"+": 1},
		Storage: map[common.Hash]map[string]any{},
	}
	sd := &StateDiff{sdMap: map[accounts.Address]*StateDiffAccount{
		accounts.ZeroAddress:                      changed,
		accounts.InternAddress(common.Address{1}): created,
	}}
	encoded, err = json.Marshal(sd.sdMap)
	require.NoError(t, err)
	require.Equal(t, 2*stateDiffAccountSize+stateDiffSlotSize+2*(2+3)+2*4, sd.keptBytes())
	require.LessOrEqual(t, len(encoded), sd.keptBytes())
}

// testTraceLimit is the limit of the tests, whatever the default of --rpc.trace.limit is.
const testTraceLimit = 128 << 20

// requireTraceLimit checks that a request got the error of a budget of testTraceLimit bytes.
func requireTraceLimit(t *testing.T, err error, msgAndArgs ...any) {
	t.Helper()
	require.Equal(t, newTraceBudget(context.Background(), testTraceLimit).err(), err, msgAndArgs...)
}

// newTraceLimitAPI returns a trace API whose requests may hold limit bytes of traces.
func newTraceLimitAPI(m *execmoduletester.ExecModuleTester, limit int) *TraceAPIImpl {
	base := NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, TraceLimit: limit})
	return NewTraceAPI(base, m.DB, &rpccfg.TraceApiConfig{})
}

func newLimitedTransactionTracer() *TransactionTracer {
	tracer := NewTransactionTracer(context.Background())
	tracer.budget = newTraceBudget(context.Background(), testTraceLimit)
	return tracer
}

const (
	// traceLimitOver calls of traceLimitData bytes each are over the limit.
	traceLimitOver = 300
	// traceLimitHalf calls are over half the limit and under the whole of it.
	traceLimitHalf = 160
	// traceLimitSmall calls are over half of 20 MiB and under the whole of it.
	traceLimitSmall = 24
	traceLimitData  = 256 << 10
)

// traceAllSites traces a transaction that keeps each kind of data the trace counts, on a budget already at used bytes.
func traceAllSites(t *testing.T, used int64, vmTrace bool) (*TraceCallResult, *traceBudget) {
	t.Helper()
	// Init code of a contract whose code returns 4 bytes.
	returner := program.New().ReturnViaCodeCopy(program.New().ReturnData([]byte{1, 2, 3, 4}).Bytes()).Bytes()
	reverter := program.New().Mstore([]byte{5, 6, 7}, 0).Push(3).Push(0).Op(vm.REVERT).Bytes()
	code := program.New().Create2(returner, 0)
	// Call the contract with 5 bytes of input and a 32-byte output window.
	code.Push(32).Push(0).Push(5).Push(0).Push(0).Op(vm.DUP6, vm.GAS, vm.CALL, vm.POP, vm.POP)
	code.Create2(reverter, 1).Op(vm.POP)
	code.Sstore(1, 2)
	code.Create2([]byte{0x0c}, 2).Op(vm.POP) // an undefined operation
	code.Return(0, 8)

	result := &TraceCallResult{Trace: []*ParityTrace{}}
	if vmTrace {
		result.VmTrace = &VmTrace{Ops: []*VmTraceOp{}}
	}
	ot := &OeTracer{r: result, budget: newTraceBudget(context.Background(), testTraceLimit), traceAddr: []int{}}
	ot.budget.used.Store(used)
	_, _, err := runtime.Execute(code.Bytes(), []byte{9, 9}, &runtime.Config{
		GasLimit:  1_000_000,
		EVMConfig: vm.Config{Tracer: ot.Tracer().Hooks},
	})
	require.NoError(t, err)
	return result, ot.budget
}

// keptTraceBytes counts a trace result as traceBudget counts it.
func keptTraceBytes(r *TraceCallResult) int64 {
	n := 2 * len(r.Output)
	for _, trace := range r.Trace {
		n += trace.keptBytes()
	}
	var countVmTrace func(*VmTrace)
	countVmTrace = func(vmTrace *VmTrace) {
		n += 2 * len(vmTrace.Code)
		for _, op := range vmTrace.Ops {
			n += vmTraceOpSize
			if op.Ex != nil {
				for _, value := range op.Ex.Push {
					n += len(value) + 3
				}
				if op.Ex.Mem != nil {
					n += len(op.Ex.Mem.Data) - len("0x")
				}
				if op.Ex.Store != nil {
					n += len(op.Ex.Store.Key) + len(op.Ex.Store.Val)
				}
			}
			if op.Sub != nil {
				countVmTrace(op.Sub)
			}
		}
	}
	if r.VmTrace != nil {
		countVmTrace(r.VmTrace)
	}
	return int64(n)
}

// traceLimitChain has contracts that make as many calls as the first word of their input says, inputs with
// traceLimitData bytes of input and windows with an output window of that size, and storer, which writes as many slots.
// Its blocks hold, in order: traceLimitOver calls; two transactions, of traceLimitHalf and of
// traceLimitSmall calls (traced in parallel); nothing; and a storer transaction.
type traceLimitChain struct {
	*baseFeeTestChain
	inputs, windows, storer common.Address
	over, stores            common.Hash
	halves                  []common.Hash
	smalls                  []common.Hash
	overBlock               uint64
	halvesBlock             uint64
	smallsBlock             uint64
	storesBlock             uint64
	nonce                   uint64
}

// storerSlots storage slots take most of the gas of a traceLimitChain transaction.
const storerSlots = 30

func newTraceLimitChain(t *testing.T) *traceLimitChain {
	t.Helper()
	bankKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	c := &traceLimitChain{
		inputs:  common.HexToAddress("0x00000000000000000000000000000000cafe1001"),
		windows: common.HexToAddress("0x00000000000000000000000000000000cafe1002"),
		storer:  common.HexToAddress("0x00000000000000000000000000000000cafe1003"),
	}
	cfg := chain.TestChainOsakaConfig.Copy()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: types.GenesisAlloc{
		bank:      {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
		c.inputs:  {Code: callLoop(traceLimitData, 0)},
		c.windows: {Code: callLoop(0, traceLimitData)},
		c.storer:  {Code: storeLoop()},
	}}), execmoduletester.WithKey(bankKey))
	c.baseFeeTestChain = &baseFeeTestChain{m: m, bankKey: bankKey, bankAddress: bank, signer: types.LatestSignerForChainID(cfg.ChainID), head: m.Genesis}

	mine := func(to common.Address, calls ...int) (uint64, []common.Hash) {
		var hashes []common.Hash
		pack := c.mineBlock(t, func(block *blockgen.BlockGen) {
			for _, n := range calls {
				txn, err := types.SignTx(c.tx(to, block.TxNonce(bank), n), *c.signer, bankKey)
				require.NoError(t, err)
				block.AddTx(txn)
				hashes = append(hashes, txn.Hash())
			}
		})
		c.nonce += uint64(len(calls))
		return pack.TopBlock.NumberU64(), hashes
	}
	var over, stores []common.Hash
	c.overBlock, over = mine(c.inputs, traceLimitOver)
	c.over = over[0]
	c.halvesBlock, c.halves = mine(c.inputs, traceLimitHalf, traceLimitHalf)
	c.smallsBlock, c.smalls = mine(c.inputs, traceLimitSmall, traceLimitSmall)
	mine(c.inputs)
	c.storesBlock, stores = mine(c.storer, storerSlots)
	c.stores = stores[0]
	return c
}

func (c *traceLimitChain) tx(to common.Address, nonce uint64, calls int) types.Transaction {
	return types.NewTransaction(nonce, to, new(uint256.Int), 1_000_000, uint256.NewInt(1_000_000_000), traceLimitWord(calls))
}

func (c *traceLimitChain) sign(t *testing.T, to common.Address, nonce uint64, calls int) hexutil.Bytes {
	t.Helper()
	txn, err := types.SignTx(c.tx(to, nonce, calls), *c.signer, c.bankKey)
	require.NoError(t, err)
	var raw bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&raw))
	return raw.Bytes()
}

func (c *traceLimitChain) call(to common.Address, calls int) TraceCallParam {
	gas := hexutil.Uint64(1_000_000)
	data := hexutil.Bytes(traceLimitWord(calls))
	return TraceCallParam{From: &c.bankAddress, To: &to, Gas: &gas, Data: &data}
}

func traceLimitWord(n int) []byte {
	return uint256.NewInt(uint64(n)).PaddedBytes(32)
}

// callLoop returns code that makes as many calls as its first input word says, with inSize input and outSize output.
func callLoop(inSize, outSize int) []byte {
	p := program.New().Push(0).Op(vm.CALLDATALOAD)
	p, loop := p.Jumpdest()
	p.Call(nil, 0xdead, 0, 0, inSize, 0, outSize).Op(vm.POP)
	p.Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(loop).Op(vm.JUMPI)
	return p.Op(vm.STOP).Bytes()
}

// storeLoop returns code that writes as many storage slots as its first input word says.
func storeLoop() []byte {
	p := program.New().Push(0).Op(vm.CALLDATALOAD)
	p, loop := p.Jumpdest()
	p.Op(vm.DUP1, vm.DUP1, vm.SSTORE).Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(loop).Op(vm.JUMPI)
	return p.Op(vm.STOP).Bytes()
}

// deepCalls returns code that calls itself as many levels deep as its first input word says, then makes the given
// number of calls.
func deepCalls(calls int) []byte {
	recurse := func(bottom uint64) *program.Program {
		p := program.New().Push(0).Op(vm.CALLDATALOAD, vm.DUP1, vm.ISZERO, vm.PUSH2).Append([]byte{byte(bottom >> 8), byte(bottom)})
		p.Op(vm.JUMPI).Push(1).Op(vm.SWAP1, vm.SUB).Push(0).Op(vm.MSTORE)
		return p.Push(0).Push(0).Push(32).Push(0).Push(0).Op(vm.ADDRESS, vm.GAS, vm.CALL, vm.STOP)
	}
	p, _ := recurse(uint64(recurse(0).Size())).Jumpdest()
	p, loop := p.Op(vm.POP).Push(calls).Jumpdest()
	p.Call(nil, 0xdead, 0, 0, 0, 0, 0).Op(vm.POP)
	p.Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(loop).Op(vm.JUMPI)
	return p.Op(vm.STOP).Bytes()
}

// Block reward traces in a held answer count towards the limit, though no transaction is traced after them.
func TestTraceFilterRewardsCountTowardsLimit(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(20, func(i int, gen *blockgen.BlockGen) {
		gen.SetCoinbase(common.Address{1})
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))

	const limit = 1000
	server := rpc.NewServer(1, false, false, false, log.New(), 100)
	defer server.Stop()
	require.NoError(t, server.RegisterName("trace", newTraceLimitAPI(m, limit)))
	client := rpc.DialInProc(server, log.New())
	defer client.Close()

	from, to := rpc.BlockNumber(1), rpc.BlockNumber(20)
	var traces []json.RawMessage
	err = client.CallContext(t.Context(), &traces, "trace_filter", TraceFilterRequest{FromBlock: &from, ToBlock: &to})
	require.EqualError(t, err, newTraceBudget(context.Background(), limit).err().Error())
}

// The call output counts towards the limit as often as the answer holds it, also without a tracer, and every result of
// trace_callMany counts too.
func TestTraceCallCountsOutputWithoutTracer(t *testing.T) {
	m := execmoduletester.New(t)
	const limit = 100_000
	api := newTraceLimitAPI(m, limit)
	limitErr := newTraceBudget(context.Background(), limit).err()
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	returner := common.HexToAddress("0x00000000000000000000000000000000cafe2001")
	// The output counts two bytes a byte, twice with trace, which writes it also in the root frame: 20,000 bytes fit,
	// 60,000 do not.
	for _, tc := range []struct {
		size string // PUSH3 operand of RETURN(0, size)
		err  error
	}{{"004e20", nil}, {"00ea60", limitErr}} {
		var cfg TraceCallConfig
		require.NoError(t, json.Unmarshal([]byte(`{"stateOverrides":{"`+returner.Hex()+`":{"code":"0x62`+tc.size+`6000f3"}}}`), &cfg))
		for _, traceTypes := range [][]string{{}, {TraceTypeStateDiff}, {TraceTypeTrace}} {
			_, err := api.Call(t.Context(), TraceCallParam{To: &returner}, traceTypes, nil, &cfg, nil)
			require.Equal(t, tc.err, err, "trace_call %v of 0x%s bytes", traceTypes, tc.size)
			typesJSON, err := json.Marshal(traceTypes)
			require.NoError(t, err)
			_, err = api.CallMany(t.Context(), json.RawMessage(`[[{"to":"`+returner.Hex()+`"},`+string(typesJSON)+`]]`), &latest, &cfg, nil)
			require.Equal(t, tc.err, err, "trace_callMany %v of 0x%s bytes", traceTypes, tc.size)
		}
	}

	// A contract creation that reverts with its output, mined for trace_replayTransaction and sent raw.
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	revert := func(nonce uint64, size string) types.Transaction {
		// REVERT(0, size)
		txn, err := types.SignTx(types.NewContractCreation(nonce, new(uint256.Int), 1_000_000, uint256.NewInt(10_000_000_000),
			common.FromHex("0x62"+size+"6000fd")), *signer, m.Key)
		require.NoError(t, err)
		return txn
	}
	sizes := []string{"004e20", "00ea60"}
	pack, err := m.GenerateChain(1, func(i int, gen *blockgen.BlockGen) {
		for nonce, size := range sizes {
			gen.AddTx(revert(uint64(nonce), size))
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	for i, err := range []error{nil, limitErr} {
		for _, traceTypes := range [][]string{{}, {TraceTypeStateDiff}, {TraceTypeTrace}} {
			_, gotErr := api.ReplayTransaction(t.Context(), pack.TopBlock.Transactions()[i].Hash(), traceTypes, nil)
			require.Equal(t, err, gotErr, "trace_replayTransaction %v of 0x%s bytes", traceTypes, sizes[i])
			var raw bytes.Buffer
			require.NoError(t, revert(uint64(len(sizes)), sizes[i]).MarshalBinary(&raw))
			_, gotErr = api.RawTransaction(t.Context(), raw.Bytes(), traceTypes)
			require.Equal(t, err, gotErr, "trace_rawTransaction %v of 0x%s bytes", traceTypes, sizes[i])
		}
	}

	for _, tc := range []struct {
		calls int
		err   error
	}{{1_000, nil}, {2_000, newTraceBudget(context.Background(), limit).err()}} {
		calls := "[" + strings.Repeat(`[{},[]],`, tc.calls-1) + `[{},[]]]`
		_, err := api.CallMany(t.Context(), json.RawMessage(calls), &latest, nil, nil)
		require.Equal(t, tc.err, err, "trace_callMany of %d empty calls", tc.calls)
	}
}

// The operation a frame transaction adds to the vmTrace root for each frame with code is counted.
func TestOeTracerCountsFrameTransactionOperation(t *testing.T) {
	result := &TraceCallResult{Trace: []*ParityTrace{}, VmTrace: &VmTrace{Ops: []*VmTraceOp{}}}
	ot := &OeTracer{r: result, budget: newTraceBudget(context.Background(), testTraceLimit), traceAddr: []int{}}
	hooks := ot.Tracer().Hooks
	hooks.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}}, &types.FrameTransaction{}, accounts.ZeroAddress)
	hooks.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	hooks.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, []byte{0})
	hooks.EmitExit(1, nil, mdgas.MdGasUsage{}, nil, false)
	hooks.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	require.NotEmpty(t, result.VmTrace.Ops)
	require.Equal(t, keptTraceBytes(result), ot.budget.used.Load())
}

// trace_transaction, trace_block and trace_filter count the block and transaction fields of every frame, so a limit one
// byte below the answer they hold refuses it.
func TestLocatedTraceMethodsCountTheirAnswer(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	c := newTraceLimitChain(t)
	ctx := context.Background()
	block, one := rpc.BlockNumber(c.smallsBlock), rpc.BlockNumber(c.overBlock)
	for _, method := range []struct {
		name   string
		answer func(api *TraceAPIImpl) ([]byte, error)
	}{
		{"trace_transaction", func(api *TraceAPIImpl) ([]byte, error) {
			traces, err := api.Transaction(ctx, c.smalls[0], nil)
			if err != nil {
				return nil, err
			}
			return json.Marshal(traces)
		}},
		{"trace_block", func(api *TraceAPIImpl) ([]byte, error) {
			traces, err := api.Block(ctx, block, nil)
			if err != nil {
				return nil, err
			}
			return json.Marshal(traces)
		}},
		{"trace_block of one transaction", func(api *TraceAPIImpl) ([]byte, error) {
			traces, err := api.Block(ctx, one, nil)
			if err != nil {
				return nil, err
			}
			return json.Marshal(traces)
		}},
		{"trace_filter", func(api *TraceAPIImpl) ([]byte, error) {
			// Through a client, as a buffered answer; a streamed one is counted only per transaction.
			server := rpc.NewServer(1, false, false, false, log.New(), 100)
			defer server.Stop()
			if err := server.RegisterName("trace", api); err != nil {
				return nil, err
			}
			client := rpc.DialInProc(server, log.New())
			defer client.Close()
			var answer json.RawMessage
			err := client.CallContext(ctx, &answer, "trace_filter", TraceFilterRequest{FromBlock: &block, ToBlock: &block})
			return answer, err
		}},
	} {
		answer, err := method.answer(newTraceLimitAPI(c.m, 0))
		require.NoError(t, err, method.name)
		limit := len(answer) - 1
		_, err = method.answer(newTraceLimitAPI(c.m, limit))
		require.EqualError(t, err, newTraceBudget(ctx, limit).err().Error(), method.name)
	}

	// A streamed trace_filter holds the frames of one transaction at a time, without their block and transaction
	// fields.
	limit := int64(0)
	for _, hash := range c.smalls {
		trace, err := newTraceLimitAPI(c.m, 0).ReplayTransaction(ctx, hash, []string{TraceTypeTrace}, nil)
		require.NoError(t, err)
		limit = max(limit, keptTraceBytes(trace))
	}
	err := newTraceLimitAPI(c.m, int(limit)).Filter(ctx, TraceFilterRequest{FromBlock: &block, ToBlock: &block}, nil, jsonstream.New(nil))
	require.NoError(t, err)
}

// The count of a mined transaction's frame covers its block and transaction fields too, which take at most
// traceLocationSize.
func TestLocatedFrameFitsItsCount(t *testing.T) {
	blockNumber, txPos := uint64(math.MaxUint64), uint64(math.MaxUint64)
	tr := &ParityTrace{
		Action:              &CallTraceAction{CallType: CALL, Gas: hexutil.U256(*uint256.NewInt(50_000)), Value: hexutil.U256(*uint256.NewInt(0))},
		Result:              &TraceResult{GasUsed: (*hexutil.U256)(uint256.NewInt(21_000))},
		TraceAddress:        []int{0},
		Type:                CALL,
		BlockHash:           &common.Hash{},
		BlockNumber:         &blockNumber,
		TransactionHash:     &common.Hash{},
		TransactionPosition: &txPos,
	}
	s := jsonstream.New(nil)
	tr.marshalFastJSONTo(s)
	located := len(s.Buffer())
	require.LessOrEqual(t, located, tr.keptBytes())

	tr.BlockHash, tr.BlockNumber, tr.TransactionHash, tr.TransactionPosition = nil, nil, nil, nil
	s = jsonstream.New(nil)
	tr.marshalFastJSONTo(s)
	require.Equal(t, traceLocationSize, located-len(s.Buffer()))
}
