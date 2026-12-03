// Copyright 2016 The go-ethereum Authors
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
	"bytes"
	"encoding/json"
	"math/big"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/runtime"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestStoreCapture(t *testing.T) {
	//c := vm.NewJumpDestCache(128)
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	ibs.AddRefund(1337)

	var (
		logger   = NewStructLogger(nil)
		evm      = vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, vm.Config{Tracer: logger.Hooks()})
		contract = *vm.NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	)
	contract.Code = []byte{byte(vm.PUSH1), 0x1, byte(vm.PUSH1), 0x0, byte(vm.SSTORE)}
	var index common.Hash
	logger.OnTxStart(evm.GetVMContext(), nil, accounts.ZeroAddress)
	_, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet}, []byte{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(logger.storage[contract.Address()]) == 0 {
		t.Fatalf("expected exactly 1 changed value on address %x, got %d", contract.Address(),
			len(logger.storage[contract.Address()]))
	}
	exp := common.BigToHash(big.NewInt(1))
	if logger.storage[contract.Address()][index] != exp {
		t.Errorf("expected %x, got %x", exp, logger.storage[contract.Address()][index])
	}
	encoded, err := json.Marshal(FormatLogs(logger.StructLogs()))
	require.NoError(t, err)
	var logs []map[string]any
	require.NoError(t, json.Unmarshal(encoded, &logs))
	require.EqualValues(t, params.StateGasPerStorageSet, logs[2]["stateGasReservoir"])
	require.EqualValues(t, params.StateGasPerStorageSet, logs[2]["stateGasCost"])
	require.NotContains(t, logs[0], "stateGasCost")

	contract.Code[1] = 0
	_, _, _, err = evm.Run(contract, mdgas.MdGas{Execution: 200_000}, nil, false)
	require.NoError(t, err)
	encoded, err = json.Marshal(FormatLogs(logger.StructLogs()))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(encoded, &logs))
	require.EqualValues(t, -int64(params.StateGasPerStorageSet), logs[6]["stateGasCost"])
}

func TestStructLoggerHaltedStorageStepIsNotRecorded(t *testing.T) {
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()

	var (
		logger   = NewStructLogger(nil)
		evm      = vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, vm.Config{Tracer: logger.Hooks()})
		contract = *vm.NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	)
	contract.Code = []byte{byte(vm.PUSH1), 0x1, byte(vm.PUSH1), 0x0, byte(vm.SSTORE)}
	logger.OnTxStart(evm.GetVMContext(), nil, accounts.ZeroAddress)

	_, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 200_000}, nil, true)
	require.ErrorIs(t, err, vm.ErrWriteProtection)
	_, _, _, err = evm.Run(contract, mdgas.MdGas{Execution: 6 + params.SstoreSentryGasEIP2200}, nil, false)
	require.ErrorIs(t, err, vm.ErrOutOfGas)

	logs := logger.StructLogs()
	require.Len(t, logs, 6)
	for _, i := range []int{2, 5} {
		require.Equal(t, vm.SSTORE, logs[i].Op)
		require.Error(t, logs[i].Err)
		require.Empty(t, logs[i].Storage)
	}
	require.Empty(t, logger.storage[contract.Address()])
}

// The struct logger records a halted step like the RPC logger does: the error and no cost on the
// step's own entry, and the state from before the opcode.
func TestStructLoggerHaltedStepHasErrorAndNoCost(t *testing.T) {
	for _, tc := range haltedStepCases {
		t.Run(tc.name, func(t *testing.T) {
			l := NewStructLogger(&LogConfig{Limit: tc.limit, DisableStorage: true, EnableMemory: true, EnableReturnData: true})
			ibs := &mockIBS{}
			l.env = &tracing.VMContext{TransactionState: ibs}
			runHaltedStep(l, ibs, tc)
			l.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)

			logs := l.StructLogs()
			require.Len(t, logs, tc.wantLogs)
			require.Equal(t, mdgas.MdGasCost{Execution: 3}, logs[0].GasCost)
			require.EqualValues(t, 4, logs[0].RefundCounter)
			require.NoError(t, logs[0].Err)
			if tc.wantLogs == 1 {
				return
			}
			step := logs[1]
			require.EqualValues(t, 7, step.RefundCounter)
			require.Equal(t, []uint256.Int{*uint256.NewInt(5)}, step.Stack)
			require.Equal(t, bytes.Repeat([]byte{0x11}, 32), step.Memory)
			require.Equal(t, []byte{0x22}, step.ReturnData)
			require.EqualValues(t, 50, step.Gas.State)
			if want := tc.wantErr(); want != nil {
				require.EqualError(t, step.Err, want.Error())
				require.Zero(t, step.GasCost)
				return
			}
			require.NoError(t, step.Err)
			require.Equal(t, mdgas.MdGasCost{Execution: 8, State: 20}, step.GasCost)
		})
	}
}

// loggedStep is what every logger records of a step.
type loggedStep struct {
	pc           uint64
	op           string
	gasCost      uint64
	stateGasCost int64
	err          string
}

// The RPC logger, the JSON logger and the struct logger record the steps of the same
// execution alike. On the step that halts its frame, each has the error and no cost.
func TestLoggersRecordHaltedStepsAlike(t *testing.T) {
	overflow := bytes.Repeat([]byte{byte(vm.PUSH0)}, 1025)
	// CREATE with the init code INVALID, then STOP in the parent.
	createInvalid := []byte{
		byte(vm.PUSH1), byte(vm.INVALID), byte(vm.PUSH0), byte(vm.MSTORE8),
		byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.CREATE), byte(vm.POP), byte(vm.STOP),
	}
	for _, tc := range []struct {
		name   string
		code   []byte
		gas    uint64
		failOp string // the opcode of the one step that halts; empty if no step halts
	}{
		{name: "halt in a child frame", code: createInvalid, gas: 1_000_000, failOp: "INVALID"},
		{name: "invalid jump", code: []byte{byte(vm.PUSH1), 5, byte(vm.JUMP)}, gas: 100_000, failOp: "JUMP"},
		{name: "invalid opcode", code: []byte{byte(vm.INVALID)}, gas: 100_000, failOp: "INVALID"},
		{name: "undefined opcode", code: []byte{0x0c}, gas: 100_000, failOp: "opcode 0xc not defined"},
		{name: "stack underflow", code: []byte{byte(vm.ADD)}, gas: 100_000, failOp: "ADD"},
		{name: "stack overflow", code: overflow, gas: 100_000, failOp: "PUSH0"},
		{name: "constant gas out of gas", code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 1, byte(vm.ADD)}, gas: 8, failOp: "ADD"},
		{name: "memory out of gas", code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH4), 0x0f, 0xff, 0xff, 0xff, byte(vm.MSTORE)}, gas: 100_000, failOp: "MSTORE"},
		{name: "return data out of bounds", code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.RETURNDATACOPY)}, gas: 100_000, failOp: "RETURNDATACOPY"},
		{name: "state gas out of gas", code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.SSTORE)}, gas: 30_000, failOp: "SSTORE"},
		{name: "completed REVERT", code: []byte{byte(vm.PUSH1), 0x20, byte(vm.PUSH0), byte(vm.REVERT)}, gas: 100_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(hooks *tracing.Hooks) {
				_, _, _ = runtime.Execute(tc.code, nil, &runtime.Config{ChainConfig: chain.AllProtocolChanges, GasLimit: tc.gas, EVMConfig: vm.Config{Tracer: hooks}})
			}
			byLogger := map[string][]loggedStep{}

			var rpcOut bytes.Buffer
			stream := jsonstream.New(&rpcOut)
			rpc := NewJsonStreamLogger(&LogConfig{DisableStorage: true}, t.Context(), stream)
			run(rpc.Tracer().Hooks)
			closeStreamLikeCaller(rpc, stream)
			require.NoError(t, stream.Flush())
			var rpcResult struct {
				StructLogs []struct {
					Pc           uint64 `json:"pc"`
					Op           string `json:"op"`
					GasCost      uint64 `json:"gasCost"`
					StateGasCost int64  `json:"stateGasCost"`
					Error        string `json:"error"`
				} `json:"structLogs"`
			}
			require.NoError(t, json.Unmarshal(rpcOut.Bytes(), &rpcResult), "output: %s", rpcOut.Bytes())
			for _, s := range rpcResult.StructLogs {
				byLogger["rpc"] = append(byLogger["rpc"], loggedStep{s.Pc, s.Op, s.GasCost, s.StateGasCost, s.Error})
			}

			var jsonOut bytes.Buffer
			run(NewJSONLogger(&LogConfig{DisableStack: true}, &jsonOut).Tracer().Hooks)
			for line := range strings.Lines(jsonOut.String()) {
				var s struct {
					Pc           *uint64             `json:"pc"`
					OpName       string              `json:"opName"`
					GasCost      math.HexOrDecimal64 `json:"gasCost"`
					StateGasCost int64               `json:"stateGasCost"`
					Error        string              `json:"error"`
				}
				require.NoError(t, json.Unmarshal([]byte(line), &s), "line: %s", line)
				if s.Pc != nil {
					byLogger["json"] = append(byLogger["json"], loggedStep{*s.Pc, s.OpName, uint64(s.GasCost), s.StateGasCost, s.Error})
				}
			}

			structLogger := NewStructLogger(&LogConfig{DisableStack: true, DisableStorage: true})
			run(structLogger.Hooks())
			for _, s := range structLogger.StructLogs() {
				var msg string
				if s.Err != nil {
					msg = s.Err.Error()
				}
				byLogger["struct"] = append(byLogger["struct"], loggedStep{s.Pc, s.Op.String(), s.GasCost.Execution, s.GasCost.State, msg})
			}

			steps := byLogger["rpc"]
			require.NotEmpty(t, steps)
			require.Equal(t, steps, byLogger["json"], "the JSON logger differs from the RPC logger")
			require.Equal(t, steps, byLogger["struct"], "the struct logger differs from the RPC logger")
			var halted []loggedStep
			for _, s := range steps {
				if s.err != "" {
					halted = append(halted, s)
				}
			}
			if tc.failOp == "" {
				require.Empty(t, halted)
				require.NotZero(t, steps[len(steps)-1].gasCost)
				return
			}
			require.Len(t, halted, 1)
			require.Equal(t, tc.failOp, halted[0].op)
			require.Zero(t, halted[0].gasCost)
			require.Zero(t, halted[0].stateGasCost)
		})
	}
}

// A loop runs the same JUMP twice and the limit stops the recording after the first, valid one.
// The halt of the second one must not reach the entry of the first.
func TestHaltPastTheLimitLeavesTheRecordedStep(t *testing.T) {
	code := []byte{
		byte(vm.PUSH1), 5, // the second target: not a JUMPDEST
		byte(vm.PUSH1), 10, // the first target
		byte(vm.JUMPDEST), // 4: the loop
		byte(vm.JUMP),     // 5
		0, 0, 0, 0,        // 6..9
		byte(vm.JUMPDEST),                // 10
		byte(vm.PUSH1), 4, byte(vm.JUMP), // back to the loop
	}
	run := func(hooks *tracing.Hooks) {
		_, _, err := runtime.Execute(code, nil, &runtime.Config{ChainConfig: chain.AllProtocolChanges, GasLimit: 100_000, EVMConfig: vm.Config{Tracer: hooks}})
		require.ErrorIs(t, err, vm.ErrInvalidJump)
	}
	cfg := &LogConfig{Limit: 4, DisableStorage: true}

	structLogger := NewStructLogger(cfg)
	run(structLogger.Hooks())
	logs := structLogger.StructLogs()
	require.Len(t, logs, 4)
	require.Equal(t, vm.JUMP, logs[3].Op)
	for _, s := range logs {
		require.NoError(t, s.Err)
	}

	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	rpc := NewJsonStreamLogger(cfg, t.Context(), stream)
	run(rpc.Tracer().Hooks)
	closeStreamLikeCaller(rpc, stream)
	require.NoError(t, stream.Flush())
	var result struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result), "output: %s", buf.Bytes())
	require.Len(t, result.StructLogs, 4)
	for _, s := range result.StructLogs {
		require.NotContains(t, s, "error")
	}
}

func TestStructLoggerTxEndError(t *testing.T) {
	logger := NewStructLogger(nil)
	logger.Hooks().EmitTxEnd(nil, mdgas.TxnGasUsage{}, vm.ErrInsufficientBalance)
	require.ErrorIs(t, logger.Error(), vm.ErrInsufficientBalance)
}

func TestJSONLoggerOnSystemCallStartSetsEnv(t *testing.T) {
	var buf bytes.Buffer
	logger := NewJSONLogger(nil, &buf)
	logger.OnSystemCallStartV2(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: true}, TransactionState: &mockIBS{}})

	scope := &mockOpContext{}
	logger.OnOpcodeV2(0, byte(vm.SSTORE), mdgas.MdGas{Execution: 100, State: 200}, mdgas.MdGasCost{Execution: 10, State: -30}, scope, nil, 0, nil)
	logger.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false) // a child frame ends, which writes the step

	var entry map[string]json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("failed to decode json logger output: %v", err)
	}
	if _, ok := entry["refund"]; !ok {
		t.Fatal("expected json logger to emit opcode output after system call start")
	}
	var stateGas uint64
	require.NoError(t, json.Unmarshal(entry["stateGasReservoir"], &stateGas))
	require.EqualValues(t, 200, stateGas)
	require.Contains(t, entry, "stateGasCost")
	require.JSONEq(t, `-30`, string(entry["stateGasCost"]))
	buf.Reset()
	logger.OnExitV2(0, nil, mdgas.MdGasUsage{Execution: 10}, nil, false)
	require.JSONEq(t, `{"output":"","gasUsed":"0xa","stateGasUsed":0}`, buf.String())
}

//func TestStoreCapture(t *testing.T) {
//	c := vm.NewJumpDestCache()
//	var (
//		logger   = NewStructLogger(nil)
//		env      = vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, &dummyStatedb{}, chain.AllProtocolChanges, vm.Config{Tracer: logger.Hooks()})
//		mem      = vm.NewMemory()
//		stack    = vm.New()
//		contract = vm.NewContract(&dummyContractRef{}, accounts.ZeroAddress, new(uint256.Int), 0, c)
//	)
//	stack.push(uint256.NewInt(1))
//	stack.push(uint256.NewInt(0))
//	var index common.Hash
//	logger.OnTxStart(env.GetVMContext(), nil, accounts.ZeroAddress)
//	logger.OnOpcode(0, byte(vm.SSTORE), 0, 0, &vm.ScopeContext{
//		Memory:   mem,
//		Stack:    stack,
//		Contract: contract,
//	}, nil, 0, nil)
//
//	if len(logger.storage[contract.Address()]) == 0 {
//		t.Fatalf("expected exactly 1 changed value on address %x, got %d", contract.Address(), len(logger.storage[contract.Address()]))
//	}
//	exp := common.BigToHash(big.NewInt(1))
//	if logger.storage[contract.Address()][index] != exp {
//		t.Errorf("expected %x, got %x", exp, logger.storage[contract.Address()][index])
//	}
//}
