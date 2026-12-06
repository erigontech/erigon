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

package native

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func init() {
	register("flatCallTracer", newFlatCallTracer)
}

var parityErrorMapping = map[string]string{
	"contract creation code storage out of gas": "Out of gas",
	"out of gas":                      "Out of gas",
	"gas uint64 overflow":             "Out of gas",
	"max code size exceeded":          "Out of gas",
	"invalid jump destination":        "Bad jump destination",
	"execution reverted":              "Reverted",
	"return data out of bounds":       "Out of bounds",
	"stack limit reached 1024 (1023)": "Out of stack",
	"precompiled failed":              "Built-in failed",
	"invalid input length":            "Built-in failed",
}

var parityErrorMappingStartingWith = map[string]string{
	"out of gas:":     "Out of gas", // convert OOG wrapped errors, eg `out of gas: not enough gas for reentrancy sentry`
	"invalid opcode:": "Bad instruction",
	"stack underflow": "Stack underflow",
}

// flatCallFrame is a standalone callframe.
type flatCallFrame struct {
	Action              flatCallAction  `json:"action"`
	BlockHash           *common.Hash    `json:"blockHash"`
	BlockNumber         uint64          `json:"blockNumber"`
	Error               string          `json:"error,omitempty"`
	Result              *flatCallResult `json:"result,omitempty"`
	Subtraces           int             `json:"subtraces"`
	TraceAddress        []int           `json:"traceAddress"`
	TransactionHash     *common.Hash    `json:"transactionHash"`
	TransactionPosition uint64          `json:"transactionPosition"`
	Type                string          `json:"type"`
}

type flatCallAction struct {
	Author         *common.Address `json:"author,omitempty"`
	RewardType     string          `json:"rewardType,omitempty"`
	SelfDestructed *common.Address `json:"address,omitempty"`
	Balance        *hexutil.U256   `json:"balance,omitempty"`
	CallType       string          `json:"callType,omitempty"`
	CreationMethod string          `json:"creationMethod,omitempty"`
	From           *common.Address `json:"from,omitempty"`
	Gas            *hexutil.Uint64 `json:"gas,omitempty"`
	StateGas       *hexutil.Uint64 `json:"stateGasReservoir,omitempty"`
	Init           *hexutil.Bytes  `json:"init,omitempty"`
	Input          *hexutil.Bytes  `json:"input,omitempty"`
	RefundAddress  *common.Address `json:"refundAddress,omitempty"`
	To             *common.Address `json:"to,omitempty"`
	Value          *hexutil.U256   `json:"value,omitempty"`
}

type flatCallResult struct {
	Address        *common.Address `json:"address,omitempty"`
	Code           *hexutil.Bytes  `json:"code,omitempty"`
	GasUsed        *hexutil.Uint64 `json:"gasUsed,omitempty"`        // root frame: receipt gas after refund and floor; child frame: gas minus the gas_left returned, so it includes the state-gas spill.
	RegularGasUsed *hexutil.Uint64 `json:"regularGasUsed,omitempty"` // amsterdam root frame: execution block contribution before refunds, with calldata floor.
	StateGasUsed   *hexutil.Int64  `json:"stateGasUsed,omitempty"`   // amsterdam root frame: nonnegative block contribution; EIP-8141 frame: the frame receipt's state gas.
	GasRefund      *hexutil.Uint64 `json:"gasRefund,omitempty"`
	Output         *hexutil.Bytes  `json:"output,omitempty"`
}

// flatCallTracer reports call frame information of a tx in a flat format, i.e.
// as opposed to the nested format of `callTracer`.
type flatCallTracer struct {
	tracer            *callTracer
	config            flatCallTracerConfig
	ctx               *tracers.Context   // Holds tracer context data
	interrupt         atomic.Bool        // Atomic flag to signal execution interruption
	activePrecompiles []accounts.Address // Updated on tx start based on given rules
}

type flatCallTracerConfig struct {
	ConvertParityErrors bool `json:"convertParityErrors"` // If true, call tracer converts errors to parity format
	IncludePrecompiles  bool `json:"includePrecompiles"`  // If true, call tracer includes calls to precompiled contracts
}

func newCallTracerObject(cfg json.RawMessage) (*callTracer, error) {
	config := defaultCallTracerConfig()
	if err := json.Unmarshal(cfg, &config); err != nil {
		return nil, err
	}
	// First callframe contains tx context info
	// and is populated on start and end.
	return &callTracer{callstack: make([]callFrame, 0, 1), config: config}, nil
}

// newFlatCallTracer returns a new flatCallTracer.
func newFlatCallTracer(ctx *tracers.Context, cfg json.RawMessage) (*tracers.Tracer, error) {
	var config flatCallTracerConfig
	if err := json.Unmarshal(cfg, &config); err != nil {
		return nil, err
	}

	// Create inner call tracer with default configuration, don't forward
	// the OnlyTopCall or WithLog to inner for now
	t, err := newCallTracerObject(json.RawMessage("{}"))
	if err != nil {
		return nil, err
	}

	ft := &flatCallTracer{tracer: t, ctx: ctx, config: config}
	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnTxStart: ft.OnTxStart,
			OnTxEndV2: ft.OnTxEndV2,
			OnEnterV2: ft.OnEnterV2,
			OnExitV2:  ft.OnExitV2,
		},
		Stop:              ft.Stop,
		GetResult:         ft.GetResult,
		MarshalFastJSONTo: ft.MarshalFastJSONTo,
	}, nil
}

// OnEnterV2 is called when EVM enters a new scope (via call, create or selfdestruct).
func (t *flatCallTracer) OnEnterV2(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	if t.interrupt.Load() {
		return
	}
	t.tracer.OnEnterV2(depth, typ, from, to, precompile, input, gas, value, code)

	if depth == 0 {
		return
	}
	// Child calls must have a value, even if it's zero.
	// Practically speaking, only STATICCALL has nil value. Set it to zero.
	if t.tracer.callstack[len(t.tracer.callstack)-1].Value == nil && value.IsZero() {
		t.tracer.callstack[len(t.tracer.callstack)-1].Value = new(hexutil.U256)
	}
}

// OnExitV2 is called when EVM exits a scope, even if the scope didn't execute any code.
func (t *flatCallTracer) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if t.interrupt.Load() {
		return
	}
	t.tracer.OnExitV2(depth, output, gasUsed, err, reverted)

	if depth == 0 {
		return
	}
	// Parity traces don't include CALL/STATICCALLs to precompiles.
	// By default we remove them from the callstack.
	if t.config.IncludePrecompiles || (t.tracer.frameTx != nil && depth == 1) {
		return
	}
	parent := t.tracer.callstack[len(t.tracer.callstack)-1]
	if len(parent.Calls) == 0 {
		return
	}
	var (
		// call has been nested in parent
		call = parent.Calls[len(parent.Calls)-1]
		typ  = call.Type
		to   = call.To
	)
	if typ == vm.CALL || typ == vm.STATICCALL {
		if to != nil && t.isPrecompiled(*to) {
			t.tracer.callstack[len(t.tracer.callstack)-1].Calls = parent.Calls[:len(parent.Calls)-1]
		}
	}
}

func (t *flatCallTracer) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	if t.interrupt.Load() {
		return
	}
	t.tracer.OnTxStart(env, tx, from)
	t.activePrecompiles = vm.ActivePrecompiles(env.Rules)
}

func (t *flatCallTracer) OnTxEndV2(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
	if t.interrupt.Load() {
		return
	}
	t.tracer.OnTxEndV2(receipt, txnGasUsage, err)
}

// GetResult returns an empty json object.
func (t *flatCallTracer) GetResult() (json.RawMessage, error) {
	if len(t.tracer.callstack) < 1 {
		return nil, errors.New("invalid number of calls")
	}

	flat, err := flatFromNested(&t.tracer.callstack[0], []int{}, t.config.ConvertParityErrors, t.ctx)
	if err != nil {
		return nil, err
	}
	if t.tracer.frameTx != nil && flat[0].Result == nil {
		flat[0].Result = newFlatCall(&t.tracer.callstack[0]).Result
	}

	res, err := json.Marshal(flat)
	if err != nil {
		return nil, err
	}
	if p := t.tracer.reason.Load(); p != nil {
		return res, *p
	}
	return res, nil
}

// MarshalFastJSONTo writes what GetResult returns one flat frame at a time, without building the whole flat trace.
func (t *flatCallTracer) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if len(t.tracer.callstack) < 1 {
		return errors.New("invalid number of calls")
	}
	if p := t.tracer.reason.Load(); p != nil {
		return *p
	}
	s.WriteArrayStart()
	if err := t.writeFlatFrames(s, &t.tracer.callstack[0], []int{}); err != nil {
		return err
	}
	s.WriteArrayEnd()
	return nil
}

// writeFlatFrames writes the flat frame of input and then those of the calls under it, in flatFromNested's order. The
// calls share one trace address slice, since each frame is encoded before the next call overwrites its last index.
func (t *flatCallTracer) writeFlatFrames(s *jsonstream.Stream, input *callFrame, traceAddress []int) error {
	frame, err := newFlatFrame(input, traceAddress, t.config.ConvertParityErrors, t.ctx)
	if err != nil {
		return err
	}
	if len(traceAddress) == 0 && t.tracer.frameTx != nil && frame.Result == nil {
		frame.Result = newFlatCall(input).Result
	}
	b, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	s.WriteRawBytes(b)
	if len(input.Calls) == 0 {
		return nil
	}
	child := childTraceAddress(traceAddress, 0)
	for i := range input.Calls {
		child[len(traceAddress)] = i
		if err := t.writeFlatFrames(s, &input.Calls[i], child); err != nil {
			return err
		}
	}
	return nil
}

// Stop terminates execution of the tracer at the first opportune moment.
func (t *flatCallTracer) Stop(err error) {
	t.tracer.Stop(err)
	t.interrupt.Store(true)
}

// isPrecompiled returns whether the addr is a precompile.
func (t *flatCallTracer) isPrecompiled(addr common.Address) bool {
	addr1 := accounts.InternAddress(addr)
	return slices.Contains(t.activePrecompiles, addr1)
}

func flatFromNested(input *callFrame, traceAddress []int, convertErrs bool, ctx *tracers.Context) (output []flatCallFrame, err error) {
	frame, err := newFlatFrame(input, traceAddress, convertErrs, ctx)
	if err != nil {
		return nil, err
	}
	output = append(output, *frame)
	for i := range input.Calls {
		childAddr := childTraceAddress(traceAddress, i)
		flat, err := flatFromNested(&input.Calls[i], childAddr, convertErrs, ctx)
		if err != nil {
			return nil, err
		}
		output = append(output, flat...)
	}

	return output, nil
}

// newFlatFrame returns the flat frame of input alone, without the calls under it.
func newFlatFrame(input *callFrame, traceAddress []int, convertErrs bool, ctx *tracers.Context) (*flatCallFrame, error) {
	var frame *flatCallFrame
	switch input.Type {
	case vm.CREATE, vm.CREATE2:
		frame = newFlatCreate(input)
	case vm.SELFDESTRUCT:
		frame = newFlatSelfdestruct(input)
	case vm.CALL, vm.STATICCALL, vm.CALLCODE, vm.DELEGATECALL:
		frame = newFlatCall(input)
	default:
		return nil, fmt.Errorf("unrecognized call frame type: %s", input.Type)
	}

	frame.TraceAddress = traceAddress
	frame.Error = input.Error
	frame.Subtraces = len(input.Calls)
	fillCallFrameFromContext(frame, ctx)
	if convertErrs {
		convertErrorToParity(frame)
	}

	// Revert output contains useful information (revert reason).
	// Otherwise discard result.
	if input.Error != "" && input.Error != vm.ErrExecutionReverted.Error() {
		frame.Result = nil
	}
	return frame, nil
}

func toHexUint64Ptr(v uint64) *hexutil.Uint64 {
	h := hexutil.Uint64(v)
	return &h
}

func newFlatCreate(input *callFrame) *flatCallFrame {
	return &flatCallFrame{
		Type: strings.ToLower(vm.CREATE.String()),
		Action: flatCallAction{
			CreationMethod: strings.ToLower(input.Type.String()),
			From:           &input.From,
			Gas:            toHexUint64Ptr(uint64(input.Gas)),
			StateGas:       input.StateGas,
			Value:          input.Value,
			Init:           &input.Input,
		},
		Result: &flatCallResult{
			GasUsed:        toHexUint64Ptr(uint64(input.GasUsed)),
			RegularGasUsed: input.RegularGasUsed,
			StateGasUsed:   input.StateGasUsed,
			GasRefund:      input.GasRefund,
			Address:        input.To,
			Code:           &input.Output,
		},
	}
}

func newFlatCall(input *callFrame) *flatCallFrame {
	return &flatCallFrame{
		Type: strings.ToLower(vm.CALL.String()),
		Action: flatCallAction{
			From:     &input.From,
			To:       input.To,
			Gas:      toHexUint64Ptr(uint64(input.Gas)),
			StateGas: input.StateGas,
			Value:    input.Value,
			CallType: strings.ToLower(input.Type.String()),
			Input:    &input.Input,
		},
		Result: &flatCallResult{
			GasUsed:        toHexUint64Ptr(uint64(input.GasUsed)),
			RegularGasUsed: input.RegularGasUsed,
			StateGasUsed:   input.StateGasUsed,
			GasRefund:      input.GasRefund,
			Output:         &input.Output,
		},
	}
}

func newFlatSelfdestruct(input *callFrame) *flatCallFrame {
	return &flatCallFrame{
		Type: "suicide",
		Action: flatCallAction{
			SelfDestructed: &input.From,
			Balance:        input.Value,
			RefundAddress:  input.To,
		},
	}
}

func fillCallFrameFromContext(callFrame *flatCallFrame, ctx *tracers.Context) {
	if ctx == nil {
		return
	}
	// insert info of the block if the txn reference a real txn present on the chain
	if ctx.BlockHash != (common.Hash{}) {
		callFrame.BlockHash = &ctx.BlockHash
	}
	if ctx.BlockNumber != nil {
		callFrame.BlockNumber = ctx.BlockNumber.Uint64()
	}
	if ctx.TxHash != (common.Hash{}) {
		callFrame.TransactionHash = &ctx.TxHash
	}
	callFrame.TransactionPosition = uint64(ctx.TxIndex)
}

func convertErrorToParity(call *flatCallFrame) {
	if call.Error == "" {
		return
	}

	if parityError, ok := parityErrorMapping[call.Error]; ok {
		call.Error = parityError
	} else {
		for gethError, parityError := range parityErrorMappingStartingWith {
			if strings.HasPrefix(call.Error, gethError) {
				call.Error = parityError
				break
			}
		}
	}
}

func childTraceAddress(a []int, i int) []int {
	child := make([]int, 0, len(a)+1)
	child = append(child, a...)
	child = append(child, i)
	return child
}
