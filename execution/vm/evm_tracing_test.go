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

package vm

import (
	"bytes"
	"math/big"
	"slices"
	"strconv"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type gasChange struct {
	old    mdgas.MdGas
	new    mdgas.MdGas
	reason tracing.GasChangeReason
}

func TestFrameV2Gas(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  OpCode
	}{
		{name: "call", typ: CALLCODE},
		{name: "create", typ: CREATE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			var entered []mdgas.MdGas
			var exited []mdgas.MdGasUsage
			hooks := &tracing.Hooks{
				OnEnter: func(_ int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
					t.Fatal("V2 must take precedence")
				},
				OnEnterV2: func(depth int, typ byte, _, _ accounts.Address, _ bool, _ []byte, gas mdgas.MdGas, _ uint256.Int, _ []byte) {
					require.Zero(t, depth)
					require.Equal(t, byte(tc.typ), typ)
					entered = append(entered, gas)
				},
				OnExit: func(_ int, _ []byte, _ uint64, _ error, _ bool) {
					t.Fatal("V2 must take precedence")
				},
				OnExitV2: func(depth int, _ []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
					require.Zero(t, depth)
					require.NoError(t, err)
					require.False(t, reverted)
					exited = append(exited, gasUsed)
				},
			}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
			initial := mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet / 2}
			code := []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE), byte(STOP)}
			var remaining mdgas.MdGas
			var used mdgas.MdGasUsage
			var err error
			if tc.typ == CREATE {
				_, _, remaining, used, err = evm.Create(accounts.ZeroAddress, code, initial, uint256.Int{}, nil, false)
			} else {
				address := accounts.InternAddress(common.HexToAddress("0x1000"))
				require.NoError(t, ts.SetCode(address, code, tracing.CodeChangeUnspecified))
				_, remaining, used, err = evm.CallCode(accounts.ZeroAddress, address, nil, initial, uint256.Int{})
			}
			require.NoError(t, err)
			require.Equal(t, []mdgas.MdGas{initial}, entered)
			require.Equal(t, mdgas.MdGasUsage{Execution: 12_106, State: params.StateGasPerStorageSet, StateSpill: params.StateGasPerStorageSet / 2}, used)
			require.Equal(t, []mdgas.MdGasUsage{used}, exited)
			require.Equal(t, initial.Execution-remaining.Execution, used.Execution+used.StateSpill)
			require.Zero(t, remaining.State)
		})
	}
}

func TestFrameV2Selfdestruct(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config *chain.Config
	}{
		{name: "before EIP-6780", config: chain.TestChainBerlinConfig},
		{name: "Amsterdam", config: chain.AllProtocolChanges},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			var enters int
			var exits int
			hooks := &tracing.Hooks{
				OnEnterV2: func(depth int, typ byte, _, _ accounts.Address, _ bool, _ []byte, gas mdgas.MdGas, _ uint256.Int, _ []byte) {
					if OpCode(typ) == SELFDESTRUCT {
						enters++
						require.Equal(t, 1, depth)
						require.Equal(t, mdgas.MdGas{}, gas)
					}
				},
				OnExitV2: func(depth int, _ []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
					if depth == 1 {
						exits++
						require.Equal(t, mdgas.MdGasUsage{}, gasUsed)
						require.NoError(t, err)
						require.False(t, reverted)
					}
				},
			}
			address := accounts.InternAddress(common.HexToAddress("0x1000"))
			require.NoError(t, ts.SetCode(address, []byte{byte(PUSH1), 0xff, byte(SELFDESTRUCT)}, tracing.CodeChangeUnspecified))
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, tc.config, Config{Tracer: hooks})
			_, _, _, err := evm.CallCode(address, address, nil, mdgas.MdGas{Execution: 200_000}, uint256.Int{})
			require.NoError(t, err)
			require.Equal(t, 1, enters)
			require.Equal(t, 1, exits)
		})
	}
}

func TestOpcodeV2StateGas(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	type step struct {
		pc   uint64
		op   OpCode
		gas  mdgas.MdGas
		cost mdgas.MdGasCost
	}
	var steps []step
	hooks := &tracing.Hooks{OnOpcodeV2: func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, _ []byte, depth int, err error) {
		require.NoError(t, err)
		require.Equal(t, 1, depth)
		require.NotNil(t, scope)
		steps = append(steps, step{pc: pc, op: OpCode(op), gas: gas, cost: cost})
	}}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE), byte(STOP)}
	initial := mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet}
	_, remaining, _, err := evm.Run(contract, initial, nil, false)
	require.NoError(t, err)
	require.Equal(t, []step{
		{pc: 0, op: PUSH1, gas: initial, cost: mdgas.MdGasCost{Execution: 3}},
		{pc: 2, op: PUSH1, gas: mdgas.MdGas{Execution: initial.Execution - 3, State: initial.State}, cost: mdgas.MdGasCost{Execution: 3}},
		{pc: 4, op: SSTORE, gas: mdgas.MdGas{Execution: initial.Execution - 6, State: initial.State}, cost: mdgas.MdGasCost{Execution: params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038, State: params.StateGasPerStorageSet}},
		{pc: 5, op: STOP, gas: remaining},
	}, steps)
}

func TestOpcodeV2StateRefill(t *testing.T) {
	for _, reservoir := range []uint64{0, params.StateGasPerStorageSet / 2, params.StateGasPerStorageSet} {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		var costs []int64
		hooks := &tracing.Hooks{OnOpcodeV2: func(_ uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, err error) {
			require.NoError(t, err)
			if OpCode(op) == SSTORE {
				costs = append(costs, cost.State)
			}
		}}
		evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
		contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
		contract.Code = []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE), byte(PUSH1), 0, byte(PUSH1), 0, byte(SSTORE)}
		initial := mdgas.MdGas{Execution: 200_000, State: reservoir}
		_, remaining, used, err := evm.Run(contract, initial, nil, false)
		require.NoError(t, err)
		require.Equal(t, []int64{params.StateGasPerStorageSet, -params.StateGasPerStorageSet}, costs)
		require.Equal(t, initial.State, remaining.State)
		require.EqualValues(t, 12+params.ColdStorageAccessCostEIP8038+params.StorageWriteCostEIP8038+params.WarmStorageReadCostEIP2929, initial.Execution-remaining.Execution)
		require.Zero(t, used.State)
		require.Zero(t, used.StateSpill)
	}
}

func TestOpcodeV2ChargeFailure(t *testing.T) {
	sstoreCost := mdgas.MdGasCost{Execution: params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038, State: params.StateGasPerStorageSet}
	for _, tc := range []struct {
		name    string
		code    []byte
		initial mdgas.MdGas
		pc      uint64
		gas     mdgas.MdGas
		cost    mdgas.MdGasCost
	}{
		{
			name: "constant execution cost", code: []byte{byte(PUSH1), 1},
			initial: mdgas.MdGas{Execution: 2, State: 50},
			gas:     mdgas.MdGas{Execution: 2, State: 50}, cost: mdgas.MdGasCost{Execution: 3},
		},
		{
			name: "dynamic execution cost", code: []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE)},
			initial: mdgas.MdGas{Execution: 11, State: 50}, pc: 4,
			gas: mdgas.MdGas{Execution: 5, State: 50}, cost: mdgas.MdGasCost{Execution: 6},
		},
		{
			name: "state cost", code: []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE)},
			initial: mdgas.MdGas{Execution: 6 + sstoreCost.Execution + 10, State: uint64(sstoreCost.State) - 11}, pc: 4,
			gas: mdgas.MdGas{Execution: sstoreCost.Execution + 10, State: uint64(sstoreCost.State) - 11}, cost: sstoreCost,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			var failures int
			hooks := &tracing.Hooks{
				OnOpcodeV2: func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, err error) {
					if err == nil {
						return
					}
					failures++
					require.ErrorIs(t, err, ErrOutOfGas)
					require.Equal(t, tc.pc, pc)
					require.Equal(t, tc.code[tc.pc], op)
					require.Equal(t, tc.gas, gas)
					require.Equal(t, tc.cost, cost)
				},
				OnFaultV2: func(_ uint64, _ byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, _ int, _ error) {
					t.Fatal("charging failures must use the opcode hook")
				},
			}
			evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
			contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
			contract.Code = tc.code
			_, _, _, err := evm.Run(contract, tc.initial, nil, false)
			require.ErrorIs(t, err, ErrOutOfGas)
			require.Equal(t, 1, failures)
		})
	}
}

func TestFaultV2(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	var faults int
	hooks := &tracing.Hooks{
		OnOpcode: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, _ int, err error) {
			require.NoError(t, err)
		},
		OnFault: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ int, _ error) {
			t.Fatal("V2 must take precedence")
		},
		OnFaultV2: func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, depth int, err error) {
			faults++
			require.Equal(t, uint64(2), pc)
			require.Equal(t, byte(JUMP), op)
			require.Equal(t, mdgas.MdGas{Execution: 97, State: 50}, gas)
			require.Equal(t, mdgas.MdGasCost{Execution: 8}, cost)
			require.NotNil(t, scope)
			require.Equal(t, 1, depth)
			require.ErrorIs(t, err, ErrInvalidJump)
		},
	}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH1), 0xff, byte(JUMP)}
	_, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 100, State: 50}, nil, false)
	require.ErrorIs(t, err, ErrInvalidJump)
	require.Equal(t, 1, faults)
}

func TestGasChangeV2FailedOpcodeCharge(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	var changes []gasChange
	hooks := &tracing.Hooks{OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
		changes = append(changes, gasChange{old: old, new: new, reason: reason})
	}}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE)}
	_, remaining, _, err := evm.Run(contract, mdgas.MdGas{Execution: 11}, nil, false)
	require.ErrorIs(t, err, ErrOutOfGas)
	require.Equal(t, mdgas.MdGas{Execution: 2}, remaining)
	require.Equal(t, []gasChange{
		{old: mdgas.MdGas{Execution: 11}, new: mdgas.MdGas{Execution: 8}, reason: tracing.GasChangeCallOpCode},
		{old: mdgas.MdGas{Execution: 8}, new: mdgas.MdGas{Execution: 5}, reason: tracing.GasChangeCallOpCode},
	}, changes)
}

func TestGasChangeV2StateCharge(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	var changes []gasChange
	hooks := &tracing.Hooks{OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
		changes = append(changes, gasChange{old: old, new: new, reason: reason})
	}}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE), byte(STOP)}
	initial := mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet}
	_, remaining, used, err := evm.Run(contract, initial, nil, false)
	require.NoError(t, err)
	require.Len(t, changes, 4)
	previous := initial
	for _, change := range changes {
		require.Equal(t, tracing.GasChangeCallOpCode, change.reason)
		require.Equal(t, previous, change.old)
		previous = change.new
	}
	require.Equal(t, remaining, previous)
	require.Zero(t, remaining.State)
	require.EqualValues(t, params.StateGasPerStorageSet, used.State)
}

func TestGasChangeV2Revert(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	address := accounts.InternAddress(common.HexToAddress("0x1000"))
	code := []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE), byte(PUSH0), byte(PUSH0), byte(REVERT)}
	require.NoError(t, ts.SetCode(address, code, tracing.CodeChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	initial := mdgas.MdGas{Execution: 200_000, State: 50_000}
	_, remaining, _, err := evm.CallCode(accounts.ZeroAddress, address, nil, initial, uint256.Int{})
	require.ErrorIs(t, err, ErrExecutionReverted)
	require.Equal(t, initial.State, remaining.State)
	require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
		return change.reason == tracing.GasChangeRefundRevertedState && change.new.Total() == change.old.Total()+params.StateGasPerStorageSet
	}))
}

func TestGasChangeV2NestedCall(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	parent := accounts.InternAddress(common.HexToAddress("0x1000"))
	child := accounts.InternAddress(common.HexToAddress("0x1001"))
	code := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 1, byte(GAS), byte(DELEGATECALL), byte(STOP)}
	require.NoError(t, ts.SetCode(parent, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(child, []byte{byte(PUSH1), 1, byte(PUSH0), byte(SSTORE)}, tracing.CodeChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	initial := mdgas.MdGas{Execution: 200_000, State: 50_000}
	_, remaining, used, err := evm.CallCode(accounts.ZeroAddress, parent, nil, initial, uint256.Int{})
	require.NoError(t, err)
	require.EqualValues(t, params.StateGasPerStorageSet, used.State)
	var totalUsed int64
	for _, change := range recorder.changes[1:] {
		switch change.reason {
		case tracing.GasChangeCallOpCode:
			totalUsed += int64(change.old.Total() - change.new.Total())
		case tracing.GasChangeCallInitialBalance:
			totalUsed -= int64(change.new.Execution)
		}
	}
	require.Equal(t, int64(initial.Total()-remaining.Total()), totalUsed)
}

func TestGasChangeV2OpcodeReportsCurrentBalance(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	var scope *CallContext
	var opcodeGasChanges int
	hooks := &tracing.Hooks{
		OnOpcode: func(_ uint64, _ byte, _ uint64, _ uint64, context tracing.OpContext, _ []byte, _ int, _ error) {
			require.Equal(t, 1, opcodeGasChanges)
			opcodeGasChanges = 0
			scope = context.(*CallContext)
		},
		OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
			if reason == tracing.GasChangeCallOpCode {
				opcodeGasChanges++
				if scope != nil {
					require.Equal(t, scope.Gas(), new)
				}
			}
		},
	}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 1, byte(GAS), byte(DELEGATECALL)}
	_, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 200_000, State: 50_000}, nil, false)
	require.NoError(t, err)
}

type gasTraceRecorder struct {
	t        *testing.T
	balances []mdgas.MdGas
	changes  []gasChange
}

func TestGasChangeV2RestoreChildGasClearsStateGas(t *testing.T) {
	ctx := &CallContext{gas: 100, stateGas: 50}
	var changes []gasChange
	ctx.restoreChildGas(mdgas.MdGas{}, &tracing.Hooks{OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
		changes = append(changes, gasChange{old: old, new: new, reason: reason})
	}})
	require.Equal(t, mdgas.MdGas{Execution: 100}, ctx.Gas())
	require.Equal(t, []gasChange{{
		old: mdgas.MdGas{Execution: 100, State: 50}, new: mdgas.MdGas{Execution: 100},
		reason: tracing.GasChangeCallLeftOverRefunded,
	}}, changes)
}

func TestGasChangeV2Merge(t *testing.T) {
	ctx := &CallContext{gas: 100, stateGas: 50, stateGasSpill: 100}
	var changes []gasChange
	ctx.mergeChildStateGas(0, &tracing.Hooks{OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
		changes = append(changes, gasChange{old: old, new: new, reason: reason})
	}})
	require.Equal(t, []gasChange{{
		old: mdgas.MdGas{Execution: 100, State: 50}, new: mdgas.MdGas{Execution: 150},
		reason: tracing.GasChangeCallStateGasReturned,
	}}, changes)
}

func TestGasChangeV2Precompile(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		executionGas          uint64
		remainingExecutionGas uint64
		reason                tracing.GasChangeReason
		err                   error
	}{
		{
			name:                  "success",
			executionGas:          200_000,
			remainingExecutionGas: 200_000 - params.IdentityBaseGas,
			reason:                tracing.GasChangeCallPrecompiledContract,
		},
		{
			name:         "out of gas",
			executionGas: params.IdentityBaseGas - 1,
			reason:       tracing.GasChangeCallFailedExecution,
			err:          ErrOutOfGas,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
			initial := mdgas.MdGas{Execution: tc.executionGas, State: 50_000}
			_, remaining, used, err := evm.CallCode(accounts.ZeroAddress, accounts.InternAddress(common.HexToAddress("0x04")), nil, initial, uint256.Int{})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, mdgas.MdGas{Execution: tc.remainingExecutionGas, State: initial.State}, remaining)
			require.Equal(t, mdgas.MdGasUsage{Execution: tc.executionGas - tc.remainingExecutionGas}, used)
			require.Len(t, recorder.changes, 3)
			require.Equal(t, gasChange{old: initial, new: remaining, reason: tc.reason}, recorder.changes[1])
		})
	}
}

func TestGasChangeV2Ecrecover(t *testing.T) {
	tests, err := loadJson("ecRecover")
	require.NoError(t, err)
	for _, test := range tests {
		if test.Expected == "" {
			continue
		}
		t.Run(test.Name, func(t *testing.T) {
			config := chain.AllProtocolChanges.Copy()
			config.BogotaTime = new(uint64)
			input, expected := common.FromHex(test.Input), common.FromHex(test.Expected)
			signer := accounts.InternAddress(common.BytesToAddress(expected))
			precompile := accounts.InternAddress(common.HexToAddress("0x01"))
			for _, tc := range []struct {
				name    string
				code    []byte
				output  []byte
				gas     uint64
				gasUsed uint64
				warm    bool
				err     error
			}{
				{name: "base out of gas", gas: 2999, gasUsed: 2999, err: ErrOutOfGas},
				{name: "empty after base", gas: 3000, gasUsed: 3000, err: ErrOutOfGas},
				{name: "cold check out of gas", gas: 6099, gasUsed: 6099, err: ErrOutOfGas},
				{name: "empty code", output: expected, gas: 10_000, gasUsed: 6100},
				{name: "warm check out of gas", gas: 3199, gasUsed: 3199, warm: true, err: ErrOutOfGas},
				{name: "rejected code", code: []byte{byte(STOP)}, gas: 10_000, gasUsed: 3200, warm: true},
				{name: "delegation", code: types.AddressToDelegation(accounts.ZeroAddress), output: expected, gas: 10_000, gasUsed: 3200, warm: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ibs := state.New(state.NewNoopReader())
					defer ibs.Close()
					require.NoError(t, ibs.SetCode(signer, tc.code, tracing.CodeChangeUnspecified))
					if tc.warm {
						ibs.AddAddressToAccessList(signer)
					}
					recorder := &gasTraceRecorder{t: t}
					evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ibs, config, Config{Tracer: recorder.hooks()})
					initial := mdgas.MdGas{Execution: tc.gas, State: 50_000}
					output, remaining, used, err := evm.StaticCall(accounts.ZeroAddress, precompile, input, initial)
					require.ErrorIs(t, err, tc.err)
					require.Equal(t, tc.output, output)
					require.Equal(t, mdgas.MdGas{Execution: initial.Execution - tc.gasUsed, State: initial.State}, remaining)
					require.Equal(t, mdgas.MdGasUsage{Execution: tc.gasUsed}, used)
					var tracedGas uint64
					for _, change := range recorder.changes {
						if change.reason == tracing.GasChangeCallPrecompiledContract || change.reason == tracing.GasChangeCallFailedExecution {
							tracedGas += change.old.Execution - change.new.Execution
						}
					}
					require.Equal(t, tc.gasUsed, tracedGas)
				})
			}
		})
	}
}

func TestGasChangeV2CodeDeposit(t *testing.T) {
	for _, frame := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "frame"}[frame], func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(evmtypes.BlockContext{Transfer: misc.Transfer, CanTransfer: func(_ evmtypes.TransactionState, _ accounts.Address, value uint256.Int) (bool, error) {
				return value.IsZero(), nil
			}}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
			initial := mdgas.MdGas{Execution: 200_000, State: 50_000}
			if frame {
				tx := &types.FrameTransaction{Frames: []types.Frame{{Limits: initial}}}
				evm.FrameContext = ts.NewFrameContext(tx, uint256.Int{})
			}
			_, _, _, _, err := evm.Create(accounts.ZeroAddress, []byte{byte(PUSH1), 1, byte(PUSH0), byte(RETURN)},
				initial, uint256.Int{}, nil, false)
			require.NoError(t, err)
			require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
				return change.reason == tracing.GasChangeCallCodeStorage && change.old.State == change.new.State+params.CostPerStateByte
			}))
		})
	}
}

func TestGasChangeV2FailedCodeDeposit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial mdgas.MdGas
		charges []gasChange
	}{
		{
			name:    "execution gas",
			initial: mdgas.MdGas{Execution: 8, State: params.CostPerStateByte},
		},
		{
			name:    "state gas spill",
			initial: mdgas.MdGas{Execution: 20, State: params.CostPerStateByte - 7},
			charges: []gasChange{{
				old:    mdgas.MdGas{Execution: 12, State: params.CostPerStateByte - 7},
				new:    mdgas.MdGas{Execution: 6, State: params.CostPerStateByte - 7},
				reason: tracing.GasChangeCallCodeStorage,
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
			ret, _, remaining, used, err := evm.Create(accounts.ZeroAddress, []byte{byte(PUSH1), 1, byte(PUSH0), byte(RETURN)},
				tc.initial, uint256.Int{}, nil, false)
			require.ErrorIs(t, err, ErrCodeStoreOutOfGas)
			require.Empty(t, ret)
			require.Equal(t, mdgas.MdGas{State: tc.initial.State}, remaining)
			require.Equal(t, mdgas.MdGasUsage{Execution: tc.initial.Execution}, used)
			var charges []gasChange
			for _, change := range recorder.changes {
				if change.reason == tracing.GasChangeCallCodeStorage {
					charges = append(charges, change)
				}
			}
			require.Equal(t, tc.charges, charges)
		})
	}
}

func TestGasChangeV2NestedCreate(t *testing.T) {
	for _, op := range []OpCode{CREATE, CREATE2} {
		for _, reservoir := range []uint64{0, params.StateGasNewAccount / 2, params.StateGasNewAccount} {
			t.Run(op.String()+"/"+strconv.FormatUint(reservoir, 10), func(t *testing.T) {
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				address := accounts.InternAddress(common.HexToAddress("0x1000"))
				code := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0)}
				if op == CREATE2 {
					code = append(code, byte(PUSH0))
				}
				code = append(code, byte(op))
				require.NoError(t, ts.SetCode(address, code, tracing.CodeChangeUnspecified))
				recorder := &gasTraceRecorder{t: t}
				hooks := recorder.hooks()
				var costs []mdgas.MdGasCost
				hooks.OnOpcodeV2 = func(_ uint64, opcode byte, _ mdgas.MdGas, cost mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, err error) {
					if OpCode(opcode) == op {
						require.NoError(t, err)
						costs = append(costs, cost)
					}
				}
				evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
				_, _, used, err := evm.CallCode(accounts.ZeroAddress, address, nil, mdgas.MdGas{Execution: 500_000, State: reservoir}, uint256.Int{})
				require.NoError(t, err)
				require.Len(t, costs, 1)
				require.EqualValues(t, params.StateGasNewAccount, costs[0].State)
				require.EqualValues(t, params.StateGasNewAccount, used.State)
				require.EqualValues(t, params.StateGasNewAccount-reservoir, used.StateSpill)
				require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
					return change.reason == tracing.GasChangeCallOpCode && change.old.Total()-change.new.Total() == costs[0].Execution+uint64(costs[0].State)
				}))
				require.False(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
					return change.reason == tracing.GasChangeRuntimeNewAccount
				}))
			})
		}
	}
}

func gasTraceBlockContext() evmtypes.BlockContext {
	return evmtypes.BlockContext{Transfer: misc.Transfer, CanTransfer: func(ts evmtypes.TransactionState, address accounts.Address, value uint256.Int) (bool, error) {
		balance, err := ts.GetBalance(address)
		return balance.Cmp(&value) >= 0, err
	}}
}

func TestGasChangeV2CallStipend(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	parent := accounts.InternAddress(common.HexToAddress("0x1000"))
	child := accounts.InternAddress(common.HexToAddress("0x1001"))
	code := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH1), 1, byte(PUSH2), 0x10, 1, byte(GAS), byte(CALL)}
	require.NoError(t, ts.SetCode(parent, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(child, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetBalance(accounts.ZeroAddress, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	initial := mdgas.MdGas{Execution: 200_000, State: 50_000}
	_, remaining, _, err := evm.CallCode(accounts.ZeroAddress, parent, nil, initial, uint256.Int{})
	require.NoError(t, err)
	var executionUsed int64
	for _, change := range recorder.changes[1:] {
		switch change.reason {
		case tracing.GasChangeCallOpCode:
			executionUsed += int64(change.old.Total() - change.new.Total())
		case tracing.GasChangeCallInitialBalance:
			executionUsed -= int64(change.new.Execution)
		}
	}
	require.Equal(t, int64(initial.Total()-remaining.Total()), executionUsed)
}

func TestGasChangeV2FailedCreateRefund(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	address := accounts.InternAddress(common.HexToAddress("0x1000"))
	code := []byte{byte(PUSH1), byte(INVALID), byte(PUSH0), byte(MSTORE8), byte(PUSH1), 1, byte(PUSH0), byte(PUSH0), byte(CREATE)}
	require.NoError(t, ts.SetCode(address, code, tracing.CodeChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	_, remaining, _, err := evm.CallCode(accounts.ZeroAddress, address, nil, mdgas.MdGas{Execution: 200_000, State: 50_000}, uint256.Int{})
	require.NoError(t, err)
	require.EqualValues(t, 50_000, remaining.State)
	require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
		return change.reason == tracing.GasChangeRefundAccountCreation && change.new.Total() == change.old.Total()+params.StateGasNewAccount
	}))
}

// newAccountCharged stays set after a CALL charged a new account; a later failing call of
// another type in the same frame must not refund that charge.
func TestGasChangeV2FailedStaticCallRefundsNoAccount(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	empty := accounts.InternAddress(common.HexToAddress("0x2000"))
	reverter := common.HexToAddress("0x1001")
	code := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH1), 1, byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL), byte(POP),
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x01, byte(GAS), byte(STATICCALL),
		byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN), // return the STATICCALL result
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetBalance(caller, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(reverter), []byte{byte(PUSH0), byte(PUSH0), byte(REVERT)}, tracing.CodeChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	ret, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 32), ret, "the STATICCALL failed")
	balance, err := ts.GetBalance(empty)
	require.NoError(t, err)
	require.Equal(t, uint64(1), balance.Uint64(), "the CALL created the account")
	require.False(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
		return change.reason == tracing.GasChangeRefundAccountCreation
	}))
}

func TestGasChangeV2FailedCallRefundsNewAccount(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	// CALL value 1 to the empty 0x2000 without the balance for it
	code := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH1), 1, byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL), byte(POP)}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
		return change.reason == tracing.GasChangeRefundAccountCreation && change.new == mdgas.MdGas{Execution: change.old.Execution, State: change.old.State + params.StateGasNewAccount}
	}))
}

func TestGasChangeV2CreateCollision(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	address := accounts.InternAddress(types.CreateAddress(accounts.ZeroAddress.Value(), 0))
	require.NoError(t, ts.SetNonce(address, 1, tracing.NonceChangeUnspecified))
	recorder := &gasTraceRecorder{t: t}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
	initial := mdgas.MdGas{Execution: 200_000, State: 50_000}
	_, _, remaining, _, err := evm.Create(accounts.ZeroAddress, nil, initial, uint256.Int{}, nil, false)
	require.ErrorIs(t, err, ErrContractAddressCollision)
	require.Equal(t, mdgas.MdGas{State: initial.State}, remaining)
	require.Equal(t, []gasChange{
		{new: initial, reason: tracing.GasChangeCallInitialBalance},
		{old: initial, new: remaining, reason: tracing.GasChangeCallFailedExecution},
		{old: remaining, reason: tracing.GasChangeCallLeftOverReturned},
	}, recorder.changes)
}

func TestGasChangeV2ProtocolVerifierCall(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	verifier := accounts.InternAddress(types.FrameSecp256k1Verifier)
	gas := mdgas.MdGas{Execution: 10_000, State: 50}
	for _, op := range []OpCode{CALL, CALLCODE, DELEGATECALL, STATICCALL} {
		t.Run(op.String(), func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{Tracer: recorder.hooks()})
			var left mdgas.MdGas
			var err error
			switch op {
			case CALL:
				_, left, _, err = evm.Call(accounts.ZeroAddress, verifier, nil, gas, uint256.Int{}, false)
			case CALLCODE:
				_, left, _, err = evm.CallCode(accounts.ZeroAddress, verifier, nil, gas, uint256.Int{})
			case DELEGATECALL:
				_, left, _, err = evm.DelegateCall(accounts.ZeroAddress, accounts.ZeroAddress, verifier, nil, uint256.Int{}, gas)
			case STATICCALL:
				_, left, _, err = evm.StaticCall(accounts.ZeroAddress, verifier, nil, gas)
			}
			require.ErrorIs(t, err, ErrProtocolVerifierCall)
			require.Equal(t, mdgas.MdGas{State: gas.State}, left)
			require.Equal(t, []gasChange{
				{new: gas, reason: tracing.GasChangeCallInitialBalance},
				{old: gas, new: left, reason: tracing.GasChangeCallFailedExecution},
				{old: left, reason: tracing.GasChangeCallLeftOverReturned},
			}, recorder.changes)
		})
	}
}

func TestGasChangeV2ContractProof(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	target := common.HexToAddress("0x1000")
	for _, tc := range []struct {
		name    string
		code    []byte
		err     error
		unspent uint64
		reason  tracing.GasChangeReason
	}{
		{"success", []byte{byte(PUSH0), byte(STOP)}, nil, 6_998, tracing.GasChangeCallProof},
		{"exceptional halt", []byte{byte(PUSH0), byte(INVALID)}, &ErrInvalidOpCode{}, 6_998, tracing.GasChangeCallFailedExecution},
		{"empty verifier", nil, ErrExecutionReverted, 7_000, tracing.GasChangeCallFailedExecution},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(accounts.InternAddress(target), tc.code, tracing.CodeChangeUnspecified))
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{Tracer: recorder.hooks()})
			claimKey, claimMsg := common.Hash{1}, common.Hash{}
			frame := types.NewFrameClaim(target, claimKey[:], claimMsg[:]).ProofFrame(nil, 10_000)
			evm.FrameContext = ts.NewFrameContext(&types.FrameTransaction{Frames: []types.Frame{frame}}, uint256.Int{})
			_, left, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, tc.err)
			require.Zero(t, left)
			require.Equal(t, gasChange{old: frame.Limits, new: mdgas.MdGas{Execution: 7_000}, reason: tracing.GasChangeCallFrameEntry}, recorder.changes[1])
			last := recorder.changes[len(recorder.changes)-1]
			require.Equal(t, gasChange{old: mdgas.MdGas{Execution: tc.unspent}, reason: tc.reason}, last)
		})
	}
}

func TestGasChangeV2ChildRefill(t *testing.T) {
	for _, revert := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "revert"}[revert], func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			parent := accounts.InternAddress(common.HexToAddress("0x1000"))
			child := accounts.InternAddress(common.HexToAddress("0x1001"))
			code := []byte{byte(PUSH1), 1, byte(PUSH0), byte(SSTORE), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 1, byte(GAS), byte(DELEGATECALL)}
			childCode := []byte{byte(PUSH0), byte(PUSH0), byte(SSTORE)}
			if revert {
				childCode = append(childCode, byte(PUSH0), byte(PUSH0), byte(REVERT))
			}
			require.NoError(t, ts.SetCode(parent, code, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(child, childCode, tracing.CodeChangeUnspecified))
			recorder := &gasTraceRecorder{t: t}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: recorder.hooks()})
			_, _, used, err := evm.CallCode(accounts.ZeroAddress, parent, nil, mdgas.MdGas{Execution: 500_000}, uint256.Int{})
			require.NoError(t, err)
			if revert {
				require.EqualValues(t, params.StateGasPerStorageSet, used.State)
			} else {
				require.Zero(t, used.State)
			}
			require.True(t, slices.ContainsFunc(recorder.changes, func(change gasChange) bool {
				return change.reason == tracing.GasChangeCallOpCode && change.new.State == change.old.State+params.StateGasPerStorageSet
			}))
		})
	}
}

func (r *gasTraceRecorder) hooks() *tracing.Hooks {
	return &tracing.Hooks{
		OnEnter: func(_ int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
			r.balances = append(r.balances, mdgas.MdGas{})
		},
		OnExit: func(_ int, _ []byte, _ uint64, _ error, _ bool) {
			require.Zero(r.t, r.balances[len(r.balances)-1])
			r.balances = r.balances[:len(r.balances)-1]
		},
		OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
			index := len(r.balances) - 1
			require.Equal(r.t, r.balances[index], old, "%s", reason)
			r.balances[index] = new
			r.changes = append(r.changes, gasChange{old: old, new: new, reason: reason})
		},
	}
}

func TestGasChangeV2FrameBalances(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	address := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetCode(address, []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE)}, tracing.CodeChangeUnspecified))
	var balance mdgas.MdGas
	var changes []gasChange
	hooks := &tracing.Hooks{OnGasChangeV2: func(old, new mdgas.MdGas, reason tracing.GasChangeReason) {
		require.Equal(t, balance, old, "%s", reason)
		balance = new
		changes = append(changes, gasChange{old: old, new: new, reason: reason})
	}}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	initial := mdgas.MdGas{Execution: 200_000, State: 2 * params.StateGasPerStorageSet}
	_, remaining, _, err := evm.CallCode(accounts.ZeroAddress, address, nil, initial, uint256.Int{})
	require.NoError(t, err)
	require.NotEmpty(t, changes)
	require.Equal(t, gasChange{new: initial, reason: tracing.GasChangeCallInitialBalance}, changes[0])
	require.Equal(t, gasChange{old: remaining, reason: tracing.GasChangeCallLeftOverReturned}, changes[len(changes)-1])
	require.Zero(t, balance)
}

func callerOf(callee byte) []byte {
	return []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, callee, byte(GAS), byte(CALL)}
}

func creatorOf(initCode []byte) []byte {
	var code []byte
	for i, b := range initCode {
		code = append(code, byte(PUSH1), b, byte(PUSH1), byte(i), byte(MSTORE8))
	}
	return append(code, byte(PUSH1), byte(len(initCode)), byte(PUSH0), byte(PUSH0), byte(CREATE), byte(POP))
}

func TestCallHooksInstalledMidCallTraceOnlyLaterCalls(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callTwice := slices.Concat(callerOf(0x01), []byte{byte(POP)}, callerOf(0x01), []byte{byte(POP)})
	require.NoError(t, ts.SetCode(caller, callTwice, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(common.HexToAddress("0x1001")), []byte{byte(PUSH0), byte(POP)}, tracing.CodeChangeUnspecified))
	var enters, exits int
	hooks := &tracing.Hooks{}
	hooks.OnOpcode = func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
		if depth == 2 && hooks.OnExit == nil {
			hooks.OnEnter = func(int, byte, accounts.Address, accounts.Address, bool, []byte, uint64, uint256.Int, []byte) {
				enters++
			}
			hooks.OnExit = func(int, []byte, uint64, error, bool) { exits++ }
		}
	}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, 1, enters, "the second call")
	require.Equal(t, 1, exits, "the second call")
}

func TestRunFromRefundHookKeepsCallResult(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	// slot 0 = the CALL result
	require.NoError(t, ts.SetCode(caller, append(callerOf(0x01), byte(PUSH0), byte(SSTORE)), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(common.HexToAddress("0x1001")), []byte{byte(PUSH0), byte(POP)}, tracing.CodeChangeUnspecified))
	var evm *EVM
	ran := false
	hooks := &tracing.Hooks{OnGasChangeV2: func(_, _ mdgas.MdGas, reason tracing.GasChangeReason) {
		if reason != tracing.GasChangeCallLeftOverRefunded || ran {
			return
		}
		ran = true
		contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
		contract.Code = []byte{byte(PUSH1), 0x55, byte(PUSH1), 0x55, byte(PUSH1), 0x55}
		_, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 1000}, nil, false)
		require.NoError(t, err)
	}}
	evm = NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.True(t, ran)
	v, err := ts.GetState(caller, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64())
}

func TestOpcodeHookGetsNoErrorAcrossFrames(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetCode(caller, append(callerOf(0x01), byte(POP)), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(common.HexToAddress("0x1001")), []byte{byte(PUSH0), byte(PUSH0), byte(REVERT)}, tracing.CodeChangeUnspecified))
	ops := 0
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, _ int, err error) {
		ops++
		require.NoError(t, err)
	}}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Positive(t, ops)
}

func newHookTestEVM(t *testing.T, hooks *tracing.Hooks, codes map[uint16][]byte) (*EVM, *state.TransactionState) {
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	for addr, code := range codes {
		require.NoError(t, ts.SetCode(accounts.InternAddress(common.BigToAddress(new(big.Int).SetUint64(uint64(addr)))), code, tracing.CodeChangeUnspecified))
	}
	return NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks}), ts
}

func callHookTestEVM(evm *EVM) error {
	_, _, _, err := evm.Call(accounts.ZeroAddress, accounts.InternAddress(common.HexToAddress("0x1000")), nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	return err
}

func TestCallFromOpcodeHookRunsBesideTheCallee(t *testing.T) {
	callee := accounts.InternAddress(common.HexToAddress("0x1001"))
	var evm *EVM
	var hookErr error
	called := false
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
		if depth == 2 && OpCode(op) == SSTORE && !called {
			called = true
			_, _, _, hookErr = evm.StaticCall(callee, accounts.InternAddress(common.HexToAddress("0x1002")), nil, mdgas.MdGas{Execution: 10_000})
		}
	}}
	evm, ts := newHookTestEVM(t, hooks, map[uint16][]byte{
		0x1000: append(callerOf(0x01), byte(POP)),
		0x1001: {byte(PUSH1), 1, byte(PUSH0), byte(SSTORE)}, // slot 0 = 1
		0x1002: {byte(PUSH0), byte(POP)},
	})
	require.NoError(t, callHookTestEVM(evm))
	require.True(t, called)
	require.NoError(t, hookErr)
	v, err := ts.GetState(callee, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64(), "the callee's SSTORE ran after the hook's call")
}

func TestPanicReportsExitsOfOpenCalls(t *testing.T) {
	var exits []int
	hooks := &tracing.Hooks{
		OnOpcode: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
			if depth == 2 {
				panic("boom")
			}
		},
		OnExit: func(d int, _ []byte, _ uint64, _ error, _ bool) { exits = append(exits, d) },
	}
	evm, _ := newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: append(callerOf(0x01), byte(POP)), 0x1001: {byte(PUSH0), byte(POP)}})
	require.PanicsWithValue(t, "boom", func() { _ = callHookTestEVM(evm) })
	require.Equal(t, []int{1, 0}, exits)
}

func TestPanickingExitHookReportsExitsOfOpenCalls(t *testing.T) {
	var exits []int
	hooks := &tracing.Hooks{
		OnOpcode: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
			if depth == 2 {
				panic("boom")
			}
		},
		OnExit: func(d int, _ []byte, _ uint64, _ error, _ bool) {
			exits = append(exits, d)
			panic(d)
		},
	}
	evm, _ := newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: append(callerOf(0x01), byte(POP)), 0x1001: {byte(PUSH0), byte(POP)}})
	require.PanicsWithValue(t, 0, func() { _ = callHookTestEVM(evm) })
	require.Equal(t, []int{1, 0}, exits)
	require.Zero(t, evm.depth)
}

func TestRunFromRootGasHookKeepsTheRootResult(t *testing.T) {
	to := accounts.InternAddress(common.HexToAddress("0x1000"))
	returnOnes := Contract{Code: []byte{byte(PUSH0), byte(NOT), byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}}
	var evm *EVM
	var inner []byte
	hooks := &tracing.Hooks{OnGasChange: func(_, _ uint64, reason tracing.GasChangeReason) {
		if reason == tracing.GasChangeCallLeftOverReturned && inner == nil {
			var err error
			inner, _, _, err = evm.Run(returnOnes, mdgas.MdGas{Execution: 10_000}, nil, false)
			require.NoError(t, err)
		}
	}}
	evm, ts := newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: {byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}})
	prepareTx(evm, ts, to)
	ret, _, _, err := evm.Call(accounts.ZeroAddress, to, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0xff}, 32), inner)
	require.Equal(t, make([]byte, 32), ret)
}

func TestExitHookRunsAtTheCallerDepth(t *testing.T) {
	staticCall := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x01, byte(GAS), byte(STATICCALL), byte(POP)}
	var evm *EVM
	var depths []int
	var readOnly []bool
	hooks := &tracing.Hooks{OnExit: func(d int, _ []byte, _ uint64, _ error, _ bool) {
		depths, readOnly = append(depths, evm.depth), append(readOnly, evm.readOnly)
	}}
	evm, _ = newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: staticCall, 0x1001: {byte(PUSH0), byte(POP)}})
	require.NoError(t, callHookTestEVM(evm))
	require.Equal(t, []int{1, 0}, depths)
	require.Equal(t, []bool{false, false}, readOnly)
}

func TestOpcodeHookInstalledOnEnterTracesTheCallee(t *testing.T) {
	calleeOps := 0
	hooks := &tracing.Hooks{}
	hooks.OnEnter = func(d int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
		if d == 1 {
			hooks.OnOpcode = func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
				if depth == 2 {
					calleeOps++
				}
			}
		}
	}
	evm, _ := newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: append(callerOf(0x01), byte(POP)), 0x1001: {byte(PUSH0), byte(POP)}})
	require.NoError(t, callHookTestEVM(evm))
	require.Equal(t, 3, calleeOps, "PUSH0, POP and the STOP past the end")
}

func TestExitHookSnapshotSurvivesItsPanic(t *testing.T) {
	var ts *state.TransactionState
	hookSnapshot := -1
	hooks := &tracing.Hooks{OnExit: func(d int, _ []byte, _ uint64, _ error, _ bool) {
		if d == 1 {
			hookSnapshot = ts.PushSnapshot()
			panic("boom")
		}
	}}
	var evm *EVM
	evm, ts = newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: append(callerOf(0x01), byte(POP)), 0x1001: {byte(PUSH0), byte(POP)}})
	require.PanicsWithValue(t, "boom", func() { _ = callHookTestEVM(evm) })
	require.NotPanics(t, func() { ts.RevertToSnapshot(hookSnapshot, nil) })
}

// The panic must come from Go code: on Windows a nil dereference is a hardware exception that
// the OS dispatches on the goroutine stack, and a fresh test goroutine's stack can be too small for it (golang/go#81238).
func TestPanicInReadOnlyRunLeavesNoFrame(t *testing.T) {
	hooks := &tracing.Hooks{OnOpcode: func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) { panic("boom") }}
	evm, _ := newHookTestEVM(t, hooks, nil)
	contract := *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH0), byte(POP)}
	require.PanicsWithValue(t, "boom", func() { _, _, _, _ = evm.Run(contract, mdgas.MdGas{Execution: 1000}, nil, true) })
	require.Zero(t, evm.depth)
	require.False(t, evm.readOnly)
}

func TestPanickingFailureGasHookReportsTheFailedCall(t *testing.T) {
	type exit struct {
		gasUsed  uint64
		err      error
		reverted bool
	}
	exits := map[int]exit{}
	hooks := &tracing.Hooks{
		OnGasChangeV2: func(_, _ mdgas.MdGas, reason tracing.GasChangeReason) {
			if reason == tracing.GasChangeCallFailedExecution {
				panic("boom")
			}
		},
		OnExit: func(d int, _ []byte, gasUsed uint64, err error, reverted bool) {
			exits[d] = exit{gasUsed, err, reverted}
		},
	}
	evm, _ := newHookTestEVM(t, hooks, map[uint16][]byte{
		0x1000: append(callerOf(0x01), byte(POP)),
		0x1001: {byte(PUSH0), byte(PUSH0), byte(INVALID)},
	})
	require.PanicsWithValue(t, "boom", func() { _ = callHookTestEVM(evm) })
	require.Contains(t, exits, 1)
	require.Error(t, exits[1].err)
	require.True(t, exits[1].reverted)
	require.Equal(t, uint64(2*GasQuickStep), exits[1].gasUsed, "two PUSH0")
}

func TestFailureGasHookRunsInTheCallerContext(t *testing.T) {
	staticCall := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x01, byte(PUSH2), 0x27, 0x10, byte(STATICCALL), byte(POP)}
	var evm *EVM
	var depths []int
	var readOnly []bool
	hooks := &tracing.Hooks{OnGasChangeV2: func(_, _ mdgas.MdGas, reason tracing.GasChangeReason) {
		if reason == tracing.GasChangeCallFailedExecution {
			depths, readOnly = append(depths, evm.depth), append(readOnly, evm.readOnly)
		}
	}}
	evm, _ = newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: slices.Concat(staticCall, creatorOf([]byte{byte(INVALID)})), 0x1001: {byte(INVALID)}})
	require.NoError(t, callHookTestEVM(evm))
	require.Equal(t, []int{1, 1}, depths, "the STATICCALL and the CREATE")
	require.Equal(t, []bool{false, false}, readOnly)
}

func TestPanickingFailureGasHookReportsTheFailedCreate(t *testing.T) {
	var exitErr error
	var reverted bool
	hooks := &tracing.Hooks{
		OnGasChangeV2: func(_, _ mdgas.MdGas, reason tracing.GasChangeReason) {
			if reason == tracing.GasChangeCallFailedExecution {
				panic("boom")
			}
		},
		OnExit: func(d int, _ []byte, _ uint64, err error, r bool) {
			if d == 1 {
				exitErr, reverted = err, r
			}
		},
	}
	returnEF := []byte{byte(PUSH1), 0xEF, byte(PUSH0), byte(MSTORE8), byte(PUSH1), 1, byte(PUSH0), byte(RETURN)}
	evm, _ := newHookTestEVM(t, hooks, map[uint16][]byte{0x1000: creatorOf(returnEF)})
	require.PanicsWithValue(t, "boom", func() { _ = callHookTestEVM(evm) })
	require.ErrorIs(t, exitErr, ErrInvalidCode)
	require.True(t, reverted)
}
