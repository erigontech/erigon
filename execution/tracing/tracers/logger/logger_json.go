// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package logger

import (
	"encoding/json"
	"errors"
	"io"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// jsonStructLog is the EIP-3155 wire form of a StructLog. The wire types live
// here rather than on StructLog so that encoding stays off the json.Marshaler
// path, which re-scans and copies every entry.
type jsonStructLog struct {
	Pc            uint64              `json:"pc"`
	Op            vm.OpCode           `json:"op"`
	Gas           math.HexOrDecimal64 `json:"gas"`
	StateGas      uint64              `json:"stateGasReservoir,omitempty"`
	GasCost       math.HexOrDecimal64 `json:"gasCost"`
	StateGasCost  int64               `json:"stateGasCost,omitempty"`
	Memory        hexutil.Bytes       `json:"memory"`
	MemorySize    int                 `json:"memSize"`
	Stack         []hexutil.U256      `json:"stack"`
	ReturnData    hexutil.Bytes       `json:"returnData"`
	Depth         int                 `json:"depth"`
	RefundCounter uint64              `json:"refund"`
	OpName        string              `json:"opName"`
	ErrorString   string              `json:"error,omitempty"`
}

type JSONLogger struct {
	encoder *json.Encoder
	cfg     *LogConfig
	env     *tracing.VMContext

	// The last captured step is written at the next event, so that a halt found while its
	// opcode runs (OnFaultV2) can still mark it. Memory and return data are copied at the
	// capture, since the opcode may change them.
	pending    jsonStructLog
	hasPending bool
	memory     []byte
	returnData []byte
}

// NewJSONLogger creates a new EVM tracer that prints execution steps as JSON objects
// into the provided stream.
func NewJSONLogger(cfg *LogConfig, writer io.Writer) *JSONLogger {
	l := &JSONLogger{encoder: json.NewEncoder(writer), cfg: cfg}
	if l.cfg == nil {
		l.cfg = &LogConfig{}
	}
	return l
}

func (l *JSONLogger) Tracer() *tracers.Tracer {
	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnTxStart:           l.OnTxStart,
			OnSystemCallStartV2: l.OnSystemCallStartV2,
			OnExitV2:            l.OnExitV2,
			OnOpcodeV2:          l.OnOpcodeV2,
			OnFaultV2:           l.OnFaultV2,
		},
	}
}

func (l *JSONLogger) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	l.env = env
}

func (l *JSONLogger) OnSystemCallStartV2(env *tracing.VMContext) {
	l.env = env
}

// OnOpcodeV2 outputs state information on the logger.
func (l *JSONLogger) OnOpcodeV2(pc uint64, typ byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	l.writePending()
	memory := scope.MemoryData()
	stack := scope.StackData()
	op := vm.OpCode(typ)

	l.pending = jsonStructLog{
		Pc:            pc,
		Op:            op,
		Gas:           math.HexOrDecimal64(gas.Execution),
		GasCost:       math.HexOrDecimal64(cost.Execution),
		StateGasCost:  cost.State,
		StateGas:      gas.State,
		MemorySize:    len(memory),
		Depth:         depth,
		RefundCounter: l.env.IntraBlockState.GetRefund(),
		OpName:        op.String(),
	}
	l.hasPending = true
	if err != nil {
		l.pending.ErrorString = err.Error()
	}
	if l.cfg.EnableMemory {
		l.memory = append(l.memory[:0], memory...)
		l.pending.Memory = l.memory
	}
	if !l.cfg.DisableStack {
		logstack := make([]hexutil.U256, len(stack))
		for i := range stack {
			logstack[i] = hexutil.U256(stack[i])
		}
		l.pending.Stack = logstack
	}
	if l.cfg.EnableReturnData {
		l.returnData = append(l.returnData[:0], rData...)
		l.pending.ReturnData = l.returnData
	}
}

// OnFaultV2 marks the pending step with the exceptional halt of its opcode. A REVERT that
// completes also ends with an error here, but it is not a halt.
func (l *JSONLogger) OnFaultV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, depth int, err error) {
	if l.hasPending && l.pending.Pc == pc && l.pending.Op == vm.OpCode(op) && l.pending.Depth == depth &&
		!errors.Is(err, vm.ErrExecutionReverted) {
		l.pending.ErrorString = err.Error()
	}
}

// writePending writes the entry of the pending step, if any.
func (l *JSONLogger) writePending() {
	if !l.hasPending {
		return
	}
	l.hasPending = false
	if l.pending.ErrorString != "" {
		l.pending.GasCost, l.pending.StateGasCost = 0, 0
	}
	_ = l.encoder.Encode(&l.pending) //nolint:errchkjson
}

func (l *JSONLogger) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	l.writePending()
	if depth > 0 {
		return
	}

	type endLog struct {
		Output       string              `json:"output"`
		GasUsed      math.HexOrDecimal64 `json:"gasUsed"`                // root frame execution gas.
		StateGasUsed *int64              `json:"stateGasUsed,omitempty"` // amsterdam: signed net root frame state usage.
		Err          string              `json:"error,omitempty"`
	}
	log := endLog{Output: common.Bytes2Hex(output), GasUsed: math.HexOrDecimal64(gasUsed.Execution)}
	if l.env.Rules.IsAmsterdam {
		log.StateGasUsed = &gasUsed.State
	}
	if err != nil {
		log.Err = err.Error()
	}
	_ = l.encoder.Encode(log) //nolint:errchkjson
}
