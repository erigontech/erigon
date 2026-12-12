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

package logger

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"unsafe"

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
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

// JsonStreamLogger is an EVM state logger and implements Tracer.
//
// JsonStreamLogger can capture state based on the given Log configuration and also keeps
// a track record of modified storage which is used in reporting snapshots of the
// contract their storage.
type JsonStreamLogger struct {
	ctx    context.Context
	cfg    LogConfig
	stream *jsonstream.Stream
	// Scratch for the hex helpers below. Every result aliases it, so only one is
	// live at a time: hand it to the stream, which copies, before encoding the next.
	hexEncodeBuf [128]byte
	stack        stackJSON
	fields       []byte // scratch for the fixed members of a step
	firstCapture bool
	opcodeSteps  int // steps captured so far; executed-but-suppressed ones don't count

	locations common.Hashes // For sorting
	storage   map[accounts.Address]Storage
	env       *tracing.VMContext

	// The last captured step is written at the next event, so that a halt found while its
	// opcode runs (OnFaultV2) can still mark it. What the opcode may change before then is
	// kept from the capture: the stack encoding (l.stack.json), and copies of memory and return data.
	pending    pendingStep
	memory     []byte
	returnData []byte
}

type pendingStep struct {
	ok       bool
	pc       uint64
	op       vm.OpCode
	gas      mdgas.MdGas
	cost     mdgas.MdGasCost
	depth    int
	refund   uint64
	err      error
	contract accounts.Address
	storage  bool
}

// NewStructLogger returns a new logger
func NewJsonStreamLogger(cfg *LogConfig, ctx context.Context, stream *jsonstream.Stream) *JsonStreamLogger {
	logger := &JsonStreamLogger{
		ctx:          ctx,
		stream:       stream,
		storage:      make(map[accounts.Address]Storage),
		firstCapture: true,
	}
	if cfg != nil {
		logger.cfg = *cfg
	}
	return logger
}

func (l *JsonStreamLogger) Tracer() *tracers.Tracer {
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

func (l *JsonStreamLogger) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	l.env = env
}

func (l *JsonStreamLogger) OnSystemCallStartV2(env *tracing.VMContext) {
	l.env = env
}

// stackJSON is the JSON array of the stack last written. Between steps only the top
// of the stack changes, so the encoding of the unchanged bottom is kept.
type stackJSON struct {
	vals []uint256.Int
	ends []int // len(json) after each value
	json []byte
}

// encode returns stack as a JSON array, valid until the next call.
func (s *stackJSON) encode(stack []uint256.Int) []byte {
	n := min(len(stack), len(s.vals))
	k := 0
	// Most steps change only the top slot: one memequal over the rest is cheaper than a compare per slot.
	if n > 1 && bytes.Equal(wordBytes(s.vals[:n-1]), wordBytes(stack[:n-1])) {
		k = n - 1
	}
	for k < n && s.vals[k] == stack[k] {
		k++
	}
	s.vals = append(s.vals[:k], stack[k:]...)
	s.ends = s.ends[:k]
	if k == 0 {
		s.json = append(s.json[:0], '[')
	} else {
		s.json = s.json[:s.ends[k-1]]
	}
	for i := k; i < len(stack); i++ {
		if i > 0 {
			s.json = append(s.json, ',')
		}
		s.json = append(s.json, '"')
		s.json, _ = hexutil.U256(stack[i]).AppendText(s.json)
		s.json = append(s.json, '"')
		s.ends = append(s.ends, len(s.json))
	}
	s.json = append(s.json, ']')
	return s.json
}

func wordBytes(words []uint256.Int) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(words))), len(words)*32)
}

// hexWithPrefix encodes h into hexEncodeBuf as 0x-prefixed hex. It takes a hash
// rather than a slice so the result is known to fit; the buffer is not resized.
func (l *JsonStreamLogger) hexWithPrefix(h *common.Hash) string {
	l.hexEncodeBuf[0] = '0'
	l.hexEncodeBuf[1] = 'x'
	n := hex.Encode(l.hexEncodeBuf[2:], h[:])
	return common.ToStringZeroCopy(l.hexEncodeBuf[:2+n])
}

// writeWord writes a word as a 0x-prefixed hex string padded to 32 bytes.
func (l *JsonStreamLogger) writeWord(word []byte) {
	padded := l.hexEncodeBuf[:32]
	clear(padded[copy(padded, word):])
	l.stream.WriteHex(padded)
}

func (l *JsonStreamLogger) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	l.writePending()
	l.writePrologueOnce()
}

// OnFaultV2 marks the pending step with the exceptional halt of its opcode. A REVERT that
// completes also ends with an error here, but it is not a halt.
func (l *JsonStreamLogger) OnFaultV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, depth int, err error) {
	if l.pending.ok && l.pending.pc == pc && l.pending.op == vm.OpCode(op) && l.pending.depth == depth &&
		!errors.Is(err, vm.ErrExecutionReverted) {
		l.pending.err = err
	}
}

// writePrologueOnce opens the response object and the structLogs array. Every
// frame exits through OnExitV2, and the caller closes one object and one array, so
// a second prologue would leave the response unbalanced.
func (l *JsonStreamLogger) writePrologueOnce() {
	if !l.firstCapture {
		return
	}
	l.firstCapture = false
	l.stream.WriteObjectStart()
	l.stream.Field("structLogs")
	l.stream.WriteArrayStart()
}

// OnOpcodeV2 also tracks SLOAD/SSTORE ops to track storage change.
func (l *JsonStreamLogger) OnOpcodeV2(pc uint64, typ byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	l.writePending()
	contractAddr := scope.Address()
	memory := scope.MemoryData()
	stack := scope.StackData()

	op := vm.OpCode(typ)
	select {
	case <-l.ctx.Done():
		return
	default:
	}
	// check if already captured the specified number of opcode steps. Execution
	// keeps going, we just stop recording. Must happen before anything is written
	// to the stream, otherwise a dangling separator would be emitted.
	if l.cfg.Limit != 0 && l.cfg.Limit <= l.opcodeSteps {
		return
	}
	l.writePrologueOnce()
	l.opcodeSteps++
	var outputStorage bool
	if !l.cfg.DisableStorage && err == nil {
		// capture SLOAD opcodes and record the read entry in the local storage
		if op == vm.SLOAD && len(stack) >= 1 {
			var (
				address = accounts.InternKey(stack[len(stack)-1].Bytes32())
				value   uint256.Int
			)
			value, _ = l.env.TransactionState.GetState(contractAddr, address)
			l.contractStorage(contractAddr)[address.Value()] = value.Bytes32()
			outputStorage = true
		}
		// capture SSTORE opcodes and record the written entry in the local storage.
		if op == vm.SSTORE && len(stack) >= 2 {
			var (
				value   = common.Hash(stack[len(stack)-2].Bytes32())
				address = common.Hash(stack[len(stack)-1].Bytes32())
			)
			l.contractStorage(contractAddr)[address] = value
			outputStorage = true
		}
	}
	l.pending = pendingStep{
		ok: true, pc: pc, op: op, gas: gas, cost: cost, depth: depth,
		refund: scope.RefundBeforeOpcode(), err: err, contract: contractAddr, storage: outputStorage,
	}
	if !l.cfg.DisableStack {
		l.stack.encode(stack)
	}
	if l.cfg.EnableMemory {
		l.memory = append(l.memory[:0], memory...)
	}
	if l.cfg.EnableReturnData {
		l.returnData = append(l.returnData[:0], rData...)
	}
}

func (l *JsonStreamLogger) contractStorage(addr accounts.Address) Storage {
	s := l.storage[addr]
	if s == nil {
		s = make(Storage)
		l.storage[addr] = s
	}
	return s
}

// writePending writes the entry of the pending step, if any. The storage of its contract
// changes only when a later step is captured, so it is read here.
func (l *JsonStreamLogger) writePending() {
	p := &l.pending
	if !p.ok {
		return
	}
	p.ok = false
	cost := p.cost
	if p.err != nil {
		// A step that halts exceptionally reports no cost.
		cost = mdgas.MdGasCost{}
	}
	// The fixed members go out in one raw write: a stream call per member costs more than the member.
	f := l.fields[:0]
	f = append(f, `"pc":`...)
	f = strconv.AppendUint(f, p.pc, 10)
	f = append(f, `,"op":"`...)
	f = append(f, l.opName(p)...)
	f = append(f, `","gas":`...)
	f = strconv.AppendUint(f, p.gas.Execution, 10)
	f = append(f, `,"gasCost":`...)
	f = strconv.AppendUint(f, cost.Execution, 10)
	if cost.State != 0 {
		f = append(f, `,"stateGasCost":`...)
		f = strconv.AppendInt(f, cost.State, 10)
	}
	if p.gas.State != 0 {
		f = append(f, `,"stateGasReservoir":`...)
		f = strconv.AppendUint(f, p.gas.State, 10)
	}
	f = append(f, `,"depth":`...)
	f = strconv.AppendInt(f, int64(p.depth), 10)
	if p.refund != 0 {
		f = append(f, `,"refund":`...)
		f = strconv.AppendUint(f, p.refund, 10)
	}
	l.stream.WriteObjectStart()
	if p.err != nil {
		// The message may need escaping, so it takes the checked path.
		l.stream.RawFields(f)
		l.stream.Field("error")
		l.stream.WriteString(p.err.Error())
		f = f[:0]
	}
	if !l.cfg.DisableStack {
		if len(f) > 0 {
			f = append(f, ',')
		}
		f = append(f, `"stack":`...)
		f = append(f, l.stack.json...)
	}
	if len(f) > 0 {
		l.stream.RawFields(f)
	}
	l.fields = f
	if l.cfg.EnableMemory && len(l.memory) > 0 {
		l.stream.Field("memory")
		l.stream.WriteArrayStart()
		for i := 0; i < len(l.memory); i += 32 {
			end := min(i+32, len(l.memory))
			l.writeWord(l.memory[i:end])
		}
		l.stream.WriteArrayEnd()
	}
	if l.cfg.EnableReturnData && len(l.returnData) > 0 {
		ethjson.Data(l.stream, "returnData", l.returnData)
	}
	if p.storage {
		l.stream.Field("storage")
		l.stream.WriteObjectStart()
		// Sorted by location for easier comparison with geth
		s := l.storage[p.contract]
		l.locations = slices.AppendSeq(l.locations[:0], maps.Keys(s))
		l.locations.Sort()
		for i := range l.locations {
			loc := &l.locations[i]
			value := s[*loc]
			l.stream.Field(l.hexWithPrefix(loc))
			l.writeWord(value[:])
		}
		l.stream.WriteObjectEnd()
	}
	l.stream.WriteObjectEnd()
}

// opName returns the name of the step's opcode at the fork of the block. A byte that the
// fork does not define halts as an undefined opcode, and 0x44 is PREVRANDAO after the merge.
func (l *JsonStreamLogger) opName(p *pendingStep) string {
	if p.err != nil && p.op != vm.INVALID {
		var invalid *vm.ErrInvalidOpCode
		if errors.As(p.err, &invalid) && invalid.Undefined() {
			return fmt.Sprintf("opcode %#x not defined", int(p.op))
		}
	}
	if p.op == vm.DIFFICULTY && l.env.Random != nil {
		return "PREVRANDAO"
	}
	return p.op.String()
}
