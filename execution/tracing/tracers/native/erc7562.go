// Copyright 2025 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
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

package native

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/abi"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

func init() {
	register("erc7562Tracer", newErc7562Tracer)
}

type contractSizeWithOpcode struct {
	ContractSize int
	Opcode       vm.OpCode
}

type callFrameWithOpcodes struct {
	Type              vm.OpCode
	From              common.Address
	Gas               uint64
	GasUsed           uint64
	To                *common.Address
	Input             []byte
	Output            []byte
	Error             string
	RevertReason      string
	Logs              callLogs
	Value             *uint256.Int
	AccessedSlots     accessedSlots
	ExtCodeAccessInfo []common.Address
	UsedOpcodes       map[vm.OpCode]uint64
	ContractSize      map[common.Address]contractSizeWithOpcode
	OutOfGas          bool
	Calls             []callFrameWithOpcodes
}

// accessedSlots keeps one read per slot: the value before the frame first wrote or read it.
type accessedSlots struct {
	Reads           map[common.Hash]common.Hash
	Writes          map[common.Hash]uint64
	TransientReads  map[common.Hash]uint64
	TransientWrites map[common.Hash]uint64
}

func (f *callFrameWithOpcodes) failed() bool {
	return len(f.Error) > 0
}

func (f *callFrameWithOpcodes) processOutput(output []byte, err error, reverted bool) {
	// Clear error if tx wasn't reverted. This happened
	// for pre-homestead contract storage OOG.
	if err != nil && !reverted {
		err = nil
	}
	if err == nil {
		f.Output = bytes.Clone(output)
		return
	}
	f.Error = err.Error()
	if f.Type == vm.CREATE || f.Type == vm.CREATE2 {
		f.To = nil
	}
	if !errors.Is(err, vm.ErrExecutionReverted) || len(output) == 0 {
		return
	}
	f.Output = bytes.Clone(output)
	if len(output) < 4 {
		return
	}
	if unpacked, err := abi.UnpackRevert(output); err == nil {
		f.RevertReason = unpacked
	}
}

// keptOutputSize is what processOutput adds to the trace: the output it keeps, two hex characters per byte, and on a
// revert up to six more per byte for the reason decoded from it, which the result holds escaped.
func keptOutputSize(output []byte, err error, reverted bool) int {
	switch {
	case err == nil || !reverted:
		return 2 * len(output)
	case !errors.Is(err, vm.ErrExecutionReverted):
		return 0
	case len(output) >= 4:
		return 8 * len(output)
	}
	return 2 * len(output)
}

// The trace counts what each item adds to it, the larger of its size in memory and in the result. A frame besides its
// input and output: about 680 bytes in memory and 350 in the result. A new used opcode: a map slot in memory. A new
// contract size: up to 81 bytes in the result. A log besides its data and topics: about 90 bytes in memory and 120 in
// the result. A keccak preimage besides its bytes: about 55 bytes in memory.
const (
	opcodeFrameSize  = 704
	usedOpcodeSize   = 32
	contractSizeSize = 88
	opcodeLogSize    = 128
	keccakEntrySize  = 64
)

// slotSize is what a slot key adds to the result.
var slotSize = hexutil.QuotedLen(length.Hash) + len(":,")

type erc7562Tracer struct {
	config    erc7562TracerConfig
	gasLimit  uint64
	reason    atomic.Pointer[error]
	env       *tracing.VMContext
	ignored   [256]bool
	callstack []callFrameWithOpcodes
	// lastOp is the operation that ran last if it was GAS, or an EXTCODE* with lastExtAddress on the stack, and STOP
	// otherwise: the next operation looks at it.
	lastOp         vm.OpCode
	lastExtAddress common.Address
	keccak         map[string]struct{}
	tracedBytes    int // Size of the trace so far, as maxTraceBytes counts it
}

type erc7562TracerConfig struct {
	IgnoredOpcodes []hexutil.Uint64 `json:"ignoredOpcodes"` // Opcodes left out of usedOpcodes; nil means the default set
	WithLog        bool             `json:"withLog"`        // If true, erc7562 tracer will collect event logs
}

func newErc7562Tracer(_ *tracers.Context, cfg json.RawMessage) (*tracers.Tracer, error) {
	var config erc7562TracerConfig
	if cfg != nil {
		if err := json.Unmarshal(cfg, &config); err != nil {
			return nil, err
		}
	}
	t := &erc7562Tracer{config: config, keccak: make(map[string]struct{})}
	if config.IgnoredOpcodes == nil {
		for op := vm.PUSH0; op <= vm.SWAP16; op++ {
			t.ignored[op] = true
		}
		for _, op := range []vm.OpCode{
			vm.POP, vm.ADD, vm.SUB, vm.MUL,
			vm.DIV, vm.EQ, vm.LT, vm.GT,
			vm.SLT, vm.SGT, vm.SHL, vm.SHR,
			vm.AND, vm.OR, vm.NOT, vm.ISZERO,
		} {
			t.ignored[op] = true
		}
	}
	for _, op := range config.IgnoredOpcodes {
		t.ignored[byte(op)] = true
	}
	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnTxStart:  t.OnTxStart,
			OnOpcodeV2: t.OnOpcodeV2,
			OnTxEnd:    t.OnTxEnd,
			OnEnterV2:  t.OnEnterV2,
			OnExitV2:   t.OnExitV2,
			OnLog:      t.OnLog,
		},
		GetResult:         t.GetResult,
		MarshalFastJSONTo: t.MarshalFastJSONTo,
		Stop:              t.Stop,
	}, nil
}

func (t *erc7562Tracer) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	t.env = env
	t.gasLimit = tx.GetGasLimit()
}

func (t *erc7562Tracer) OnEnterV2(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	if !t.reserve(opcodeFrameSize + 2*len(input)) {
		return
	}
	call := callFrameWithOpcodes{
		Type:  vm.OpCode(typ),
		From:  from.Value(),
		Input: bytes.Clone(input),
		Gas:   gas.Execution,
		AccessedSlots: accessedSlots{
			Reads:           map[common.Hash]common.Hash{},
			Writes:          map[common.Hash]uint64{},
			TransientReads:  map[common.Hash]uint64{},
			TransientWrites: map[common.Hash]uint64{},
		},
		UsedOpcodes:       map[vm.OpCode]uint64{},
		ExtCodeAccessInfo: []common.Address{},
		ContractSize:      map[common.Address]contractSizeWithOpcode{},
	}
	toValue := to.Value()
	call.To = &toValue
	if call.Type != vm.STATICCALL {
		call.Value = &value
	}
	if depth == 0 {
		call.Gas = t.gasLimit
	}
	t.callstack = append(t.callstack, call)
}

func (t *erc7562Tracer) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if t.reason.Load() != nil {
		return
	}
	if depth == 0 {
		if len(t.callstack) == 1 && t.reserve(keptOutputSize(output, err, reverted)) {
			t.callstack[0].processOutput(output, err, reverted)
		}
		return
	}
	size := len(t.callstack)
	if size <= 1 {
		return
	}
	call := t.callstack[size-1]
	t.callstack = t.callstack[:size-1]
	size -= 1
	if !t.reserve(keptOutputSize(output, err, reverted)) {
		return
	}
	if errors.Is(err, vm.ErrCodeStoreOutOfGas) || errors.Is(err, vm.ErrOutOfGas) {
		call.OutOfGas = true
	}
	call.GasUsed = gasUsed.Execution + gasUsed.StateSpill
	call.processOutput(output, err, reverted)
	t.callstack[size-1].Calls = append(t.callstack[size-1].Calls, call)
}

func (t *erc7562Tracer) OnTxEnd(receipt *types.Receipt, err error) {
	// Error happened during tx validation.
	if t.reason.Load() != nil || err != nil {
		return
	}
	t.callstack[0].GasUsed = receipt.GasUsed
	if t.config.WithLog {
		// Logs are not emitted when the call fails
		clearFailedFrameLogs(&t.callstack[0], false)
	}
}

func (t *erc7562Tracer) OnLog(log *types.Log) {
	if !t.config.WithLog || !t.reserve(opcodeLogSize+2*len(log.Data)+len(log.Topics)*(hexutil.QuotedLen(length.Hash)+1)) {
		return
	}
	frame := &t.callstack[len(t.callstack)-1]
	frame.Logs = append(frame.Logs, callLog{
		Address: log.Address, Topics: log.Topics, Data: log.Data,
		Index: hexutil.Uint64(log.Index), Position: hexutil.Uint(len(frame.Calls)),
	})
}

func (t *erc7562Tracer) OnOpcodeV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	if t.reason.Load() != nil {
		return
	}
	opcode := vm.OpCode(op)
	stack := scope.StackData()
	frame := &t.callstack[len(t.callstack)-1]
	if opcode != vm.RETURN && opcode != vm.REVERT {
		// [OP-051]
		if isEXT(t.lastOp) && !(t.lastOp == vm.EXTCODESIZE && opcode == vm.ISZERO) {
			if !t.reserve(hexutil.QuotedLen(length.Addr) + len(",")) {
				return
			}
			frame.ExtCodeAccessInfo = append(frame.ExtCodeAccessInfo, t.lastExtAddress)
		}
		// [OP-012]
		if t.lastOp == vm.GAS && !isCall(opcode) && !countKey(t, frame.UsedOpcodes, vm.GAS, usedOpcodeSize) {
			return
		}
	}
	if opcode != vm.GAS && !t.ignored[op] && !countKey(t, frame.UsedOpcodes, opcode, usedOpcodeSize) {
		return
	}
	// The stack can be too short when the operation is about to fail.
	switch {
	case isEXT(opcode) && len(stack) > 0:
		t.storeContractSize(frame, opcode, tracers.StackBack(stack, 0))
	case isCall(opcode) && len(stack) > 1:
		t.storeContractSize(frame, opcode, tracers.StackBack(stack, 1))
	case opcode == vm.SLOAD && len(stack) > 0:
		slot := common.Hash(tracers.StackBack(stack, 0).Bytes32())
		_, read := frame.AccessedSlots.Reads[slot]
		_, written := frame.AccessedSlots.Writes[slot]
		if !read && !written {
			if !t.reserve(keySize(len(frame.AccessedSlots.Reads), 2*slotSize)) {
				return
			}
			value, readErr := t.env.TransactionState.GetState(scope.Address(), accounts.InternKey(slot))
			if readErr != nil {
				t.Stop(readErr)
				return
			}
			frame.AccessedSlots.Reads[slot] = value.Bytes32()
		}
	case opcode == vm.SSTORE && len(stack) > 0:
		countKey(t, frame.AccessedSlots.Writes, tracers.StackBack(stack, 0).Bytes32(), slotSize)
	case opcode == vm.TLOAD && len(stack) > 0:
		countKey(t, frame.AccessedSlots.TransientReads, tracers.StackBack(stack, 0).Bytes32(), slotSize)
	case opcode == vm.TSTORE && len(stack) > 0:
		countKey(t, frame.AccessedSlots.TransientWrites, tracers.StackBack(stack, 0).Bytes32(), slotSize)
	case opcode == vm.KECCAK256:
		t.storeKeccak(scope, err)
	}
	t.lastOp = vm.STOP
	switch {
	case opcode == vm.GAS:
		t.lastOp = opcode
	case isEXT(opcode) && len(stack) > 0:
		t.lastOp, t.lastExtAddress = opcode, tracers.StackBack(stack, 0).Bytes20()
	}
}

// [OP-041]
func (t *erc7562Tracer) storeContractSize(frame *callFrameWithOpcodes, opcode vm.OpCode, word *uint256.Int) {
	addr := common.Address(word.Bytes20())
	if _, ok := frame.ContractSize[addr]; ok || !t.reserve(keySize(len(frame.ContractSize), contractSizeSize)) {
		return
	}
	code, err := t.env.TransactionState.GetCode(accounts.InternAddress(addr))
	if err != nil {
		t.Stop(err)
		return
	}
	frame.ContractSize[addr] = contractSizeWithOpcode{ContractSize: len(code), Opcode: opcode}
}

func (t *erc7562Tracer) storeKeccak(scope tracing.OpContext, err error) {
	preimage, _, unpaid, ok := readKeccakPreimage(scope, err)
	if !ok || !t.reserve(unpaid) {
		return
	}
	if _, ok := t.keccak[string(preimage)]; ok {
		return
	}
	if t.reserve(keccakEntrySize + hexutil.QuotedLen(len(preimage)) + len(",") - unpaid) {
		t.keccak[string(preimage)] = struct{}{}
	}
}

// countKey adds one to counts[key], reserving size first for a new key.
func countKey[K comparable](t *erc7562Tracer, counts map[K]uint64, key K, size int) bool {
	if _, ok := counts[key]; !ok && !t.reserve(keySize(len(counts), size)) {
		return false
	}
	counts[key]++
	return true
}

// keySize is what a new key of size adds to a map of n keys: the first one allocates a group of eight slots.
func keySize(n, size int) int {
	if n == 0 {
		return 8 * size
	}
	return size
}

// reserve adds n bytes the trace is about to grow by to its size. It returns false when the tracer has stopped, or
// stops it when they do not fit, so the trace never grows past maxTraceBytes.
func (t *erc7562Tracer) reserve(n int) bool {
	return t.reason.Load() == nil && reserveTraceBytes(&t.tracedBytes, n, t.Stop)
}

func (t *erc7562Tracer) GetResult() (json.RawMessage, error) {
	return jsonstream.Marshal(t)
}

func (t *erc7562Tracer) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if p := t.reason.Load(); p != nil {
		return *p
	}
	if len(t.callstack) != 1 {
		return errors.New("incorrect number of top-level calls")
	}
	return writeFrameWithOpcodes(s, &t.callstack[0], slices.Sorted(maps.Keys(t.keccak)))
}

// Stop keeps the first reason.
func (t *erc7562Tracer) Stop(err error) {
	t.reason.CompareAndSwap(nil, &err)
}

// clearFailedFrameLogs clears the logs of a callframe and all its children
// in case of execution failure.
func clearFailedFrameLogs(cf *callFrameWithOpcodes, parentFailed bool) {
	failed := cf.failed() || parentFailed
	if failed {
		cf.Logs = nil
	}
	for i := range cf.Calls {
		clearFailedFrameLogs(&cf.Calls[i], failed)
	}
}

// writeFrameWithOpcodes writes a frame in the field order and number forms geth uses, and keccak in the root frame.
func writeFrameWithOpcodes(s *jsonstream.Stream, f *callFrameWithOpcodes, keccak []string) error {
	s.WriteObjectStart()
	ethjson.Data(s, "from", f.From[:])
	ethjson.Quantity(s, "gas", f.Gas)
	ethjson.Quantity(s, "gasUsed", f.GasUsed)
	if f.To != nil {
		ethjson.Data(s, "to", f.To[:])
	}
	ethjson.Data(s, "input", f.Input)
	if len(f.Output) > 0 {
		ethjson.Data(s, "output", f.Output)
	}
	if f.Error != "" {
		ethjson.String(s, "error", f.Error)
	}
	if f.RevertReason != "" {
		ethjson.String(s, "revertReason", f.RevertReason)
	}
	if len(f.Logs) > 0 {
		s.Field("logs")
		if err := f.Logs.MarshalFastJSONTo(s); err != nil {
			return err
		}
	}
	if f.Value != nil {
		ethjson.Quantity256(s, "value", f.Value)
	}
	s.Field("accessedSlots").WriteObjectStart()
	s.Field("reads").WriteObjectStart()
	for _, slot := range slices.SortedFunc(maps.Keys(f.AccessedSlots.Reads), common.Hash.Cmp) {
		value := f.AccessedSlots.Reads[slot]
		jsonstream.HexKey(s, slot[:])
		s.WriteArrayStart()
		s.WriteHex(value[:])
		s.WriteArrayEnd()
	}
	s.WriteObjectEnd()
	writeSlotCounts(s, "writes", f.AccessedSlots.Writes)
	writeSlotCounts(s, "transientReads", f.AccessedSlots.TransientReads)
	writeSlotCounts(s, "transientWrites", f.AccessedSlots.TransientWrites)
	s.WriteObjectEnd()
	s.Field("extCodeAccessInfo").WriteArrayStart()
	for _, addr := range f.ExtCodeAccessInfo {
		s.WriteHex(addr[:])
	}
	s.WriteArrayEnd()
	// geth keys usedOpcodes by hex quantity, and encoding/json sorts the keys as text.
	s.Field("usedOpcodes").WriteObjectStart()
	for _, op := range slices.SortedFunc(maps.Keys(f.UsedOpcodes), func(a, b vm.OpCode) int {
		var x, y [2]byte
		return bytes.Compare(strconv.AppendUint(x[:0], uint64(a), 16), strconv.AppendUint(y[:0], uint64(b), 16))
	}) {
		s.Field(hexutil.EncodeUint64(uint64(op))).Uint(f.UsedOpcodes[op])
	}
	s.WriteObjectEnd()
	s.Field("contractSize").WriteObjectStart()
	for _, addr := range slices.SortedFunc(maps.Keys(f.ContractSize), common.Address.Cmp) {
		size := f.ContractSize[addr]
		jsonstream.HexKey(s, addr[:])
		s.WriteObjectStart()
		s.Field("contractSize").Int(int64(size.ContractSize))
		s.Field("opcode").Uint(uint64(size.Opcode))
		s.WriteObjectEnd()
	}
	s.WriteObjectEnd()
	s.Field("outOfGas").WriteBool(f.OutOfGas)
	if len(keccak) > 0 {
		s.Field("keccak").WriteArrayStart()
		for _, preimage := range keccak {
			s.WriteHex([]byte(preimage))
		}
		s.WriteArrayEnd()
	}
	if len(f.Calls) > 0 {
		s.Field("calls").WriteArrayStart()
		for i := range f.Calls {
			if err := writeFrameWithOpcodes(s, &f.Calls[i], nil); err != nil {
				return err
			}
		}
		s.WriteArrayEnd()
	}
	ethjson.String(s, "type", f.Type.String())
	s.WriteObjectEnd()
	return nil
}

func writeSlotCounts(s *jsonstream.Stream, name string, counts map[common.Hash]uint64) {
	s.Field(name).WriteObjectStart()
	for _, slot := range slices.SortedFunc(maps.Keys(counts), common.Hash.Cmp) {
		jsonstream.HexKey(s, slot[:])
		s.Uint(counts[slot])
	}
	s.WriteObjectEnd()
}

func isEXT(opcode vm.OpCode) bool {
	return opcode == vm.EXTCODEHASH ||
		opcode == vm.EXTCODESIZE ||
		opcode == vm.EXTCODECOPY
}

func isCall(opcode vm.OpCode) bool {
	return opcode == vm.CALL ||
		opcode == vm.CALLCODE ||
		opcode == vm.DELEGATECALL ||
		opcode == vm.STATICCALL
}
