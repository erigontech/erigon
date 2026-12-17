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
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// runErc7562Tracer runs code as the only call of a transaction. runtime.Execute starts the transaction without one,
// so the tracer takes only the VM context from OnTxStart.
func runErc7562Tracer(t *testing.T, tracer *erc7562Tracer, code string, gas uint64) {
	t.Helper()
	runKeccakTracer(t, &tracers.Tracer{Hooks: &tracing.Hooks{
		OnTxStart:  func(env *tracing.VMContext, _ types.Transaction, _ accounts.Address) { tracer.env = env },
		OnEnterV2:  tracer.OnEnterV2,
		OnExitV2:   tracer.OnExitV2,
		OnOpcodeV2: tracer.OnOpcodeV2,
	}}, code, gas)
}

// An operation that fails with a stack underflow is counted, and the tracer reads nothing from its short stack.
func TestErc7562TracerStackUnderflow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code string
		op   vm.OpCode
	}{
		{"54", vm.SLOAD},
		{"55", vm.SSTORE},
		{"5c", vm.TLOAD},
		{"5d", vm.TSTORE},
		{"3b", vm.EXTCODESIZE},
		{"3f", vm.EXTCODEHASH},
		{"3c", vm.EXTCODECOPY},
		{"6000f1", vm.CALL},
		{"6000f2", vm.CALLCODE},
		{"6000f4", vm.DELEGATECALL},
		{"6000fa", vm.STATICCALL},
		{"600020", vm.KECCAK256},
	} {
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
			runErc7562Tracer(t, tracer, tc.code, 100_000)
			require.Nil(t, tracer.reason.Load())
			require.Len(t, tracer.callstack, 1)
			root := tracer.callstack[0]
			require.Contains(t, root.Error, "stack underflow")
			require.Equal(t, uint64(1), root.UsedOpcodes[tc.op])
			require.Equal(t, accessedSlots{
				Reads:           map[common.Hash]common.Hash{},
				Writes:          map[common.Hash]uint64{},
				TransientReads:  map[common.Hash]uint64{},
				TransientWrites: map[common.Hash]uint64{},
			}, root.AccessedSlots)
			require.Empty(t, root.ContractSize)
			require.Empty(t, tracer.keccak)
		})
	}
	// An EXTCODE* that fails leaves no address for the next operation, which can run in the calling frame.
	tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
	tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.OnOpcodeV2(0, byte(vm.EXTCODESIZE), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{}, nil, 1, nil)
	tracer.OnOpcodeV2(0, byte(vm.STOP), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{}, nil, 1, nil)
	require.Empty(t, tracer.callstack[0].ExtCodeAccessInfo)
}

// A failed state read fails the trace with the read error.
func TestErc7562TracerStateReadError(t *testing.T) {
	t.Parallel()
	slot := common.Hash{31: 1}
	target := common.Address{19: 0xaa}
	readErr := errors.New("remote state read failed")
	for _, tc := range []struct {
		name    string
		op      vm.OpCode
		stack   []uint256.Int
		readErr error
	}{
		{"SLOAD", vm.SLOAD, []uint256.Int{*new(uint256.Int).SetBytes(slot[:])}, nil},
		{"SLOAD read error", vm.SLOAD, []uint256.Int{*new(uint256.Int).SetBytes(slot[:])}, readErr},
		{"EXTCODESIZE", vm.EXTCODESIZE, []uint256.Int{*new(uint256.Int).SetBytes(target[:])}, nil},
		{"EXTCODESIZE read error", vm.EXTCODESIZE, []uint256.Int{*new(uint256.Int).SetBytes(target[:])}, readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
			tracer.OnTxStart(&tracing.VMContext{TransactionState: &postTxIBS{err: tc.readErr}}, types.NewTransaction(0, target, nil, 100_000, nil, nil), accounts.ZeroAddress)
			tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.InternAddress(target), false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
			tracer.OnOpcodeV2(0, byte(tc.op), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{stack: tc.stack}, nil, 1, nil)
			tracer.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
			res, err := tracer.GetResult()
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
				require.Nil(t, res)
				// A stopped tracer keeps nothing more.
				size := tracer.tracedBytes
				tracer.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
				require.Equal(t, size, tracer.tracedBytes)
				return
			}
			require.NoError(t, err)
			if tc.op == vm.SLOAD {
				require.Equal(t, map[common.Hash]common.Hash{slot: {}}, tracer.callstack[0].AccessedSlots.Reads, string(res))
			} else {
				require.Equal(t, map[common.Address]contractSizeWithOpcode{target: {Opcode: vm.EXTCODESIZE}}, tracer.callstack[0].ContractSize, string(res))
			}
		})
	}
}

// The trace counts every item it keeps before keeping it, and keccak preimages as the keccak256 tracer does, without
// the hash.
func TestErc7562TracerTracedBytes(t *testing.T) {
	t.Parallel()
	tracer := &erc7562Tracer{keccak: make(map[string]struct{}), config: erc7562TracerConfig{WithLog: true}}
	tracer.ignored[vm.PUSH1] = true
	tracer.OnTxStart(&tracing.VMContext{TransactionState: &postTxIBS{}}, types.NewTransaction(0, common.Address{}, nil, 100_000, nil, nil), accounts.ZeroAddress)
	enter := func(depth int, input []byte) {
		tracer.OnEnterV2(depth, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{}, uint256.Int{}, nil)
	}
	exit := func(depth int, output []byte, err error, reverted bool) {
		tracer.OnExitV2(depth, output, mdgas.MdGasUsage{Execution: 1, StateSpill: 2}, err, reverted)
	}
	opcode := func(op vm.OpCode, memory []byte, err error, stack ...uint64) {
		scope := &fakeOpContext{memory: memory}
		for _, v := range stack {
			scope.stack = append(scope.stack, *uint256.NewInt(v))
		}
		tracer.OnOpcodeV2(0, byte(op), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, err)
	}
	failed := errors.New("out of gas")
	logSize := opcodeLogSize + 2*3 + 2*(hexutil.QuotedLen(length.Hash)+1)
	for _, step := range []struct {
		name string
		run  func()
		size int
	}{
		{"root input", func() { enter(0, []byte{1, 2, 3}) }, opcodeFrameSize + 6},
		{"call input", func() { enter(1, []byte{1, 2}) }, opcodeFrameSize + 4},
		{"output", func() { exit(1, []byte{1, 2, 3, 4}, nil, true) }, 8},
		{"empty input", func() { enter(1, nil) }, opcodeFrameSize},
		{"revert output with the Error(string) selector", func() { exit(1, []byte{0x08, 0xc3, 0x79, 0xa0, 5}, vm.ErrExecutionReverted, true) }, 40},
		{"empty input", func() { enter(1, nil) }, opcodeFrameSize},
		{"short revert output", func() { exit(1, []byte{1, 2, 3}, vm.ErrExecutionReverted, true) }, 6},
		{"empty input", func() { enter(1, nil) }, opcodeFrameSize},
		{"output of a failed call is dropped", func() { exit(1, []byte{1, 2, 3}, vm.ErrOutOfGas, true) }, 0},
		{"empty input", func() { enter(1, nil) }, opcodeFrameSize},
		{"output of a call that did not revert", func() { exit(1, []byte{1, 2, 3}, vm.ErrCodeStoreOutOfGas, false) }, 6},
		{"new preimage in memory and new opcode", func() { opcode(vm.KECCAK256, []byte{1, 2, 3, 4}, nil, 4, 0) }, 8*usedOpcodeSize + keccakEntrySize + 13},
		{"same preimage in memory", func() { opcode(vm.KECCAK256, []byte{1, 2, 3, 4}, nil, 4, 0) }, 0},
		{"new padded preimage of a failed operation", func() { opcode(vm.KECCAK256, nil, failed, 8, 0) }, keccakEntrySize + 21},
		{"same padded preimage of a failed operation", func() { opcode(vm.KECCAK256, nil, failed, 8, 0) }, 8},
		{"ignored opcode", func() { opcode(vm.PUSH1, nil, nil) }, 0},
		{"new slot read", func() { opcode(vm.SLOAD, nil, nil, 1) }, usedOpcodeSize + 8*2*slotSize},
		{"same slot read", func() { opcode(vm.SLOAD, nil, nil, 1) }, 0},
		{"new slot write", func() { opcode(vm.SSTORE, nil, nil, 0, 2) }, usedOpcodeSize + 8*countedSlotSize},
		{"same slot write", func() { opcode(vm.SSTORE, nil, nil, 0, 2) }, 0},
		{"read of a written slot", func() { opcode(vm.SLOAD, nil, nil, 2) }, 0},
		{"new transient read", func() { opcode(vm.TLOAD, nil, nil, 1) }, usedOpcodeSize + 8*countedSlotSize},
		{"same transient read", func() { opcode(vm.TLOAD, nil, nil, 1) }, 0},
		{"new transient write", func() { opcode(vm.TSTORE, nil, nil, 0, 1) }, usedOpcodeSize + 8*countedSlotSize},
		{"second transient write", func() { opcode(vm.TSTORE, nil, nil, 0, 2) }, countedSlotSize},
		{"same transient write", func() { opcode(vm.TSTORE, nil, nil, 0, 1) }, 0},
		{"new contract size", func() { opcode(vm.EXTCODEHASH, nil, nil, 1) }, usedOpcodeSize + 8*contractSizeSize},
		{"second contract size", func() { opcode(vm.EXTCODESIZE, nil, nil, 2) }, usedOpcodeSize + contractSizeSize + hexutil.QuotedLen(length.Addr) + 1},
		{"code access and same contract size", func() { opcode(vm.EXTCODEHASH, nil, nil, 1) }, hexutil.QuotedLen(length.Addr) + 1},
		{"second slot read", func() { opcode(vm.SLOAD, nil, nil, 3) }, 2*slotSize + hexutil.QuotedLen(length.Addr) + 1},
		{"GAS", func() { opcode(vm.GAS, nil, nil) }, 0},
		{"GAS not followed by a call", func() { opcode(vm.STOP, nil, nil) }, 2 * usedOpcodeSize},
		{"log", func() { tracer.OnLog(&types.Log{Data: []byte{1, 2, 3}, Topics: []common.Hash{{}, {}}}) }, logSize},
		{"root output", func() { exit(0, []byte{1, 2}, nil, false) }, 4},
	} {
		before := tracer.tracedBytes
		step.run()
		require.Equal(t, step.size, tracer.tracedBytes-before, step.name)
	}
	require.Nil(t, tracer.reason.Load())
	require.Equal(t, map[string]struct{}{"\x01\x02\x03\x04": {}, string(make([]byte, 8)): {}}, tracer.keccak)
	root := tracer.callstack[0]
	require.Len(t, root.Calls, 5)
	require.Equal(t, hexutil.Uint64(3), root.Calls[0].GasUsed)
	// A failure that did not revert, a pre-Homestead out of gas storing the code, keeps the output and no error.
	require.Empty(t, root.Calls[4].Error)
	require.Equal(t, hexutil.Bytes{1, 2, 3}, root.Calls[4].Output)
	require.Equal(t, []common.Address{{19: 1}, {19: 2}, {19: 1}}, root.ExtCodeAccessInfo)
	require.Len(t, root.Logs, 1)
	require.Equal(t, map[vm.OpCode]uint64{
		vm.KECCAK256: 4, vm.SLOAD: 4, vm.SSTORE: 2, vm.TLOAD: 2, vm.TSTORE: 3, vm.EXTCODEHASH: 2, vm.EXTCODESIZE: 1,
		vm.GAS: 1, vm.STOP: 1,
	}, root.UsedOpcodes)

	// A count of exactly the limit is kept, and the next byte stops the tracer. A later stop, such as the request
	// deadline, keeps that reason.
	tracer.tracedBytes = maxTraceBytes - opcodeFrameSize - 2
	enter(1, []byte{1})
	require.Nil(t, tracer.reason.Load())
	exit(1, []byte{1}, nil, true)
	require.Len(t, tracer.callstack[0].Calls, 5)
	tracer.Stop(errors.New("execution timeout"))
	_, err := tracer.GetResult()
	require.ErrorIs(t, err, errTraceLimit)
}

// A counted slot fits the size counted for it in the result, with its count.
func TestErc7562TracerSlotCountsFitCountedSize(t *testing.T) {
	t.Parallel()
	tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
	tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	for _, op := range []vm.OpCode{vm.SSTORE, vm.TLOAD, vm.TSTORE} {
		for slot := range uint64(10_000) {
			scope := &fakeOpContext{stack: []uint256.Int{{}, *uint256.NewInt(slot)}}
			for range 10 {
				tracer.OnOpcodeV2(0, byte(op), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, nil)
			}
		}
	}
	tracer.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	res, err := tracer.GetResult()
	require.NoError(t, err)
	require.LessOrEqual(t, len(res), tracer.tracedBytes)
}

// emptyCallLoop calls an empty account until out of gas, about 130 gas a call.
const emptyCallLoop = "5b" + "5f5f5f5f5f60ff5af150" + "5f56"

// childLargeInputLoop grows memory to 1 MiB, then calls an empty account with all of it as input until out of gas.
const childLargeInputLoop = "6001620fffff53" + "5b" + "5f5f621000005f5f60ff5ff150" + "600756"

func TestErc7562TracerLimit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    string
		gas     uint64
		stopped bool
	}{
		// Each frame counts opcodeFrameSize, so about 95,000 empty calls pass the limit.
		{"empty calls", emptyCallLoop, 14_000_000, true},
		{"empty calls under the limit", emptyCallLoop, 9_000_000, false},
		// Each call input of 1 MiB counts 2 MiB, so the 33rd call passes the limit.
		{"large call inputs", childLargeInputLoop, 2_300_000, true},
		// The zero padding of a failed KECCAK256 counts on every call.
		{"same padded preimage repeated", childOOGKeccakSameSize, 60_000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
			runErc7562Tracer(t, tracer, tc.code, tc.gas)
			require.LessOrEqual(t, tracer.tracedBytes, maxTraceBytes)
			res, err := tracer.GetResult()
			if !tc.stopped {
				require.NoError(t, err)
				require.Less(t, len(res), maxTraceBytes)
				return
			}
			require.ErrorIs(t, err, errTraceLimit)
		})
	}
}

// usedOpcodes keys are sorted as text, as geth writes them.
func TestErc7562TracerUsedOpcodesOrder(t *testing.T) {
	t.Parallel()
	tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
	tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	for _, op := range []vm.OpCode{vm.MUL, vm.ADD, vm.LT, vm.ADD} {
		tracer.OnOpcodeV2(0, byte(op), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{}, nil, 1, nil)
	}
	tracer.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	res, err := tracer.GetResult()
	require.NoError(t, err)
	require.Contains(t, string(res), `"usedOpcodes":{"0x1":2,"0x10":1,"0x2":1}`)
}

// A custom error keeps only its hex in the frame, so it counts two bytes for each byte.
func TestErc7562TracerCountsCustomErrorRevertAsHex(t *testing.T) {
	revert := append([]byte{0xde, 0xad, 0xbe, 0xef}, make([]byte, 1<<10)...)
	tracer := &erc7562Tracer{keccak: make(map[string]struct{})}
	// Room for the root, the child and the hex of its output, not for eight bytes per output byte.
	tracer.tracedBytes = maxTraceBytes - 2*opcodeFrameSize - 2*len(revert)
	tracer.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.OnExitV2(1, revert, mdgas.MdGasUsage{}, vm.ErrExecutionReverted, true)
	tracer.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	_, err := tracer.GetResult()
	require.NoError(t, err)
	require.Empty(t, tracer.callstack[0].Calls[0].Revertal)
}
