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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"unsafe"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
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

func TestFrameGasUsageRevert(t *testing.T) {
	for _, typ := range []OpCode{CALLCODE, CREATE} {
		for _, tc := range []struct {
			name      string
			ending    []byte
			execution uint64
		}{
			{name: "revert", ending: []byte{byte(PUSH0), byte(PUSH0), byte(REVERT)}, execution: 12_110},
			{name: "exceptional halt", ending: []byte{byte(INVALID)}, execution: 200_000},
		} {
			t.Run(typ.String()+"/"+tc.name, func(t *testing.T) {
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
				initial := mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet / 2}
				code := append([]byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE)}, tc.ending...)
				var remaining mdgas.MdGas
				var used mdgas.MdGasUsage
				var err error
				if typ == CREATE {
					_, _, remaining, used, err = evm.Create(accounts.ZeroAddress, code, initial, uint256.Int{}, nil, false)
				} else {
					address := accounts.InternAddress(common.HexToAddress("0x1000"))
					require.NoError(t, ts.SetCode(address, code, tracing.CodeChangeUnspecified))
					_, remaining, used, err = evm.CallCode(accounts.ZeroAddress, address, nil, initial, uint256.Int{})
				}
				require.Error(t, err)
				require.Equal(t, mdgas.MdGas{Execution: initial.Execution - tc.execution, State: initial.State}, remaining)
				require.Equal(t, mdgas.MdGasUsage{Execution: tc.execution}, used)
			})
		}
	}
}

// TestDeriveFrameExecutionGasUsed covers the EIP-8037 cases where the formula
// Execution = (inputTotal − gasRemainingTotal) − stateGasUsed must hold,
// including the refund-heavy case where stateGas grows above the input
// because inline state-gas refunds (refillStateGas) credit the
// frame's local reservoir.
func TestDeriveFrameExecutionGasUsed(t *testing.T) {
	t.Parallel()

	const sgps = 64 * 1530 // params.StateGasPerStorageSet

	cases := []struct {
		name              string
		inputTotal        uint64
		gasRemainingTotal uint64
		stateGasUsed      int64
		want              uint64
	}{
		{
			// Plain frame: 50 execution ops, 30 state charge from a 100-unit
			// reservoir, no spillover.
			//   input = 1000 R + 100 S = 1100
			//   leftover = 950 R + 70 S = 1020
			//   stateGasUsed = 30
			name:              "charges_only_no_spillover",
			inputTotal:        1100,
			gasRemainingTotal: 1020,
			stateGasUsed:      30,
			want:              50,
		},
		{
			// Spillover: 50 execution ops + state charge 200 against a 100-unit
			// reservoir, 100 spills into execution gas.
			//   input = 1000 R + 100 S = 1100
			//   leftover = 850 R + 0 S = 850
			//   stateGasUsed = 200 (full charge, regardless of spillover)
			// Want 50 (ExecutionUsedDirect only — the spilled portion is
			// already represented in stateGasUsed).
			name:              "with_spillover",
			inputTotal:        1100,
			gasRemainingTotal: 850,
			stateGasUsed:      200,
			want:              50,
		},
		{
			// Refunds exceed the frame's own charges — typical for a
			// DELEGATECALL/CALLCODE callee that clears a slot an ancestor
			// set. The refund (sgps) credits the local reservoir directly,
			// pushing gasRemainingTotal above inputTotal.
			//   input = 100 R + 50 S = 150
			//   refund sgps grows leftover state to 50 + sgps
			//   10 execution ops → leftover execution = 90
			//   stateGasUsed = -sgps
			// Want 10 (the execution ops). A guarded uint64 subtraction would
			// see gasRemainingTotal > inputTotal and (wrongly) return 0.
			name:              "refunds_exceed_charges_intermediate_frame",
			inputTotal:        150,
			gasRemainingTotal: 90 + 50 + sgps,
			stateGasUsed:      -sgps,
			want:              10,
		},
		{
			// Pure refund frame, no execution work. Verifies signed cancellation
			// across the entire delta.
			name:              "refunds_only_no_execution_ops",
			inputTotal:        150,
			gasRemainingTotal: 150 + sgps,
			stateGasUsed:      -sgps,
			want:              0,
		},
		{
			// Gas totals are unsigned reservoir balances and are free to
			// occupy the full uint64 range. The helper must stay correct
			// when those totals sit above 2^63 — a naive int64 promotion
			// would flip the sign and break the arithmetic.
			name:              "huge_gas_totals_uint64_safe",
			inputTotal:        math.MaxUint64,
			gasRemainingTotal: math.MaxUint64 - 12345,
			stateGasUsed:      300,
			want:              12345 - 300,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := deriveFrameExecutionGasUsed(tc.inputTotal, tc.gasRemainingTotal, tc.stateGasUsed)
			if got != tc.want {
				t.Fatalf("deriveFrameExecutionGasUsed(input=%d, leftover=%d, state=%d) = %d, want %d",
					tc.inputTotal, tc.gasRemainingTotal, tc.stateGasUsed, got, tc.want)
			}
		})
	}
}

// TestEVMFitsItsSizeClass keeps EVM inside the allocation size class its field
// order was chosen for. The bound is one-sided: shrinking EVM is free, growing
// it past the class is what costs a size class per allocation.
func TestEVMFitsItsSizeClass(t *testing.T) {
	t.Parallel()

	if got := unsafe.Sizeof(EVM{}); got > evmSizeClass {
		t.Fatalf("sizeof(EVM) = %d, above the %d-byte size class: pack the new field into "+
			"existing padding, or raise evmSizeClass knowing every EVM allocation grows", got, evmSizeClass)
	}
}

func TestPrecompileGasCapFailsAboveItAndConsumesTheGas(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.BytesToAddress([]byte{9}))
	gas := mdgas.MdGas{Execution: 600_000}
	for _, call := range []struct {
		name string
		run  func(*EVM) (mdgas.MdGas, error)
	}{
		{"CALL", func(evm *EVM) (mdgas.MdGas, error) {
			_, left, _, err := evm.Call(accounts.ZeroAddress, addr, nil, gas, uint256.Int{}, false)
			return left, err
		}},
		{"STATICCALL", func(evm *EVM) (mdgas.MdGas, error) {
			_, left, _, err := evm.StaticCall(accounts.ZeroAddress, addr, nil, gas)
			return left, err
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			p := &countingPrecompile{}
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			evm.SetPrecompiles(PrecompiledContracts{addr: p})
			evm.SetPrecompileGasCap(500_000)
			for _, tc := range []struct {
				gas  uint64
				err  error
				left uint64
			}{{500_000, nil, 100_000}, {500_001, ErrOutOfGas, 0}} {
				p.gas = tc.gas
				left, err := call.run(evm)
				require.ErrorIs(t, err, tc.err, "required gas %d", tc.gas)
				require.Equal(t, tc.left, left.Execution, "required gas %d", tc.gas)
				require.Equal(t, 1, p.calls, "only the call within the cap runs, required gas %d", tc.gas)
			}
		})
	}
}

func TestIdentityReusesOutputBufferUnderPrecompileGasCap(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	const calls = 100
	code := []byte{byte(PUSH1), 1, byte(PUSH2), 0x04, 0x00, byte(MSTORE8)}
	for range calls {
		code = append(code, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH2), 0x04, 0x00, byte(PUSH1), 0, byte(PUSH1), 0x04, byte(GAS), byte(STATICCALL), byte(POP))
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	evm.SetPrecompileGasCap(500_000)

	allocs := testing.AllocsPerRun(3, func() {
		_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 10_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
	})
	require.Less(t, allocs, float64(calls))
}

func TestCachedPrecompileSharedResultIsNotTheOutputBuffer(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	hash := make([]byte, 32)
	_, err = rand.Read(hash)
	require.NoError(t, err)
	r, s, err := ecdsa.Sign(rand.Reader, key, hash)
	require.NoError(t, err)
	input := slices.Concat(hash, r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32)),
		key.X.FillBytes(make([]byte, 32)), key.Y.FillBytes(make([]byte, 32)), slices.Repeat([]byte{0xaa}, 32))

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	code := []byte{
		byte(CALLDATASIZE), byte(PUSH0), byte(PUSH0), byte(CALLDATACOPY),
		// STATICCALL(gas, 0x100, 0, 160, 0, 32): a valid P256VERIFY returns a shared 32-byte result
		byte(PUSH1), 32, byte(PUSH0), byte(PUSH1), 160, byte(PUSH0), byte(PUSH2), 1, 0, byte(GAS), byte(STATICCALL), byte(POP),
		// STATICCALL(gas, 0x04, 160, 32, 0, 0) at the same depth
		byte(PUSH0), byte(PUSH0), byte(PUSH1), 32, byte(PUSH1), 160, byte(PUSH1), 4, byte(GAS), byte(STATICCALL), byte(POP),
		byte(PUSH1), 32, byte(PUSH0), byte(RETURN),
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	// The wrapper runs also when the precompile cache is off.
	p256 := &p256Verify{eip7951: true}
	precompiles := ActivePrecompiledContracts(evm.ChainRules())
	precompiles[accounts.InternAddress(common.BytesToAddress([]byte{1, 0}))] = newCachedPrecompile(p256, precompileCacheKey(p256), [21]byte{210})
	evm.SetPrecompiles(precompiles)
	// A miss, then hits
	for range 3 {
		out, _, _, err := evm.Call(accounts.ZeroAddress, caller, input, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		require.Equal(t, common.LeftPadBytes([]byte{1}, 32), out, "P256VERIFY accepts the signature")
		require.Equal(t, common.LeftPadBytes([]byte{1}, 32), true32Byte)
	}
}

// The transaction output buffer has its own, larger bound than a nested call output buffer.
func TestTopLevelPrecompileKeepsALargeTxOutput(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	input := make([]byte, maxKeptCallOutput+1)
	var outputs [2]*byte
	for i := range outputs {
		prepareTx(evm, ts, identity)
		out, _, _, err := evm.Call(accounts.ZeroAddress, identity, input, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		require.Len(t, out, len(input))
		outputs[i] = &out[0]
	}
	require.Same(t, outputs[0], outputs[1])
}

func TestPrecompilesWriteIntoTheOutputBuffer(t *testing.T) {
	const large = 256*1024 + 1
	for _, tc := range []struct {
		addr byte
		size uint32
	}{{0x02, 213}, {0x03, 213}, {0x09, 213}, {0x02, 0}, {0x03, 0}, {0x02, large}, {0x03, large}} {
		t.Run(fmt.Sprintf("%#x/%d", tc.addr, tc.size), func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			caller := accounts.InternAddress(common.HexToAddress("0x1000"))
			const calls = 100
			// BLAKE2F input: rounds = 1 at bytes 0..3, final flag at byte 212
			code := []byte{byte(PUSH1), 1, byte(PUSH1), 3, byte(MSTORE8), byte(PUSH1), 1, byte(PUSH1), 212, byte(MSTORE8)}
			for range calls {
				// STATICCALL(gas, addr, 0, size, 256, 64): the output must not overwrite the input
				code = append(code, byte(PUSH1), 64, byte(PUSH2), 1, 0, byte(PUSH3), byte(tc.size>>16), byte(tc.size>>8), byte(tc.size), byte(PUSH1), 0, byte(PUSH1), tc.addr, byte(GAS), byte(STATICCALL), byte(POP))
			}
			require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})

			allocs := testing.AllocsPerRun(3, func() {
				_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000_000}, uint256.Int{}, false)
				require.NoError(t, err)
			})
			require.Less(t, allocs, float64(calls))
		})
	}
}

func prepareTx(evm *EVM, ts *state.TransactionState, to accounts.Address) {
	ts.Prepare(evm.ChainRules(), accounts.ZeroAddress, accounts.ZeroAddress, to, ActivePrecompiles(evm.ChainRules()), nil)
}

func TestTopLevelPrecompileOutputSurvivesLaterEntriesInOneTx(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	prepareTx(evm, ts, addr)
	gas := mdgas.MdGas{Execution: 100_000}
	first, _, _, err := evm.Call(accounts.ZeroAddress, addr, []byte("one"), gas, uint256.Int{}, false)
	require.NoError(t, err)
	_, _, _, err = evm.StaticCall(accounts.ZeroAddress, addr, []byte("two"), gas)
	require.NoError(t, err)
	require.Equal(t, []byte("one"), first)
}

func TestRunAfterTopLevelPrecompileKeepsItsOutput(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	prepareTx(evm, ts, addr)
	gas := mdgas.MdGas{Execution: 100_000}
	want := bytes.Repeat([]byte{1}, 32)
	first, _, _, err := evm.Call(accounts.ZeroAddress, addr, want, gas, uint256.Int{}, false)
	require.NoError(t, err)
	_, _, _, err = evm.Run(Contract{Code: []byte{byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}}, gas, nil, false)
	require.NoError(t, err)
	require.Equal(t, want, first)
}

// A top-level frame that writes no output does not leave the transaction output buffer to a later direct Run.
func TestRunAfterTopLevelFrameWithoutOutput(t *testing.T) {
	stop := accounts.InternAddress(common.HexToAddress("0x1000"))
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	gas := mdgas.MdGas{Execution: 100_000}
	for _, tc := range []struct {
		name  string
		enter func(evm *EVM) error
	}{
		{"call", func(evm *EVM) error {
			_, _, _, err := evm.Call(accounts.ZeroAddress, stop, nil, gas, uint256.Int{}, false)
			return err
		}},
		{"staticcall", func(evm *EVM) error { _, _, _, err := evm.StaticCall(accounts.ZeroAddress, stop, nil, gas); return err }},
		{"callcode", func(evm *EVM) error {
			_, _, _, err := evm.CallCode(accounts.ZeroAddress, stop, nil, gas, uint256.Int{})
			return err
		}},
		{"delegatecall", func(evm *EVM) error {
			_, _, _, err := evm.DelegateCall(accounts.ZeroAddress, accounts.ZeroAddress, stop, nil, uint256.Int{}, gas)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(stop, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			prepareTx(evm, ts, stop)
			require.NoError(t, tc.enter(evm))

			prepareTx(evm, ts, identity)
			kept, _, _, err := evm.Run(Contract{Code: []byte{byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}}, gas, nil, false)
			require.NoError(t, err)
			_, _, _, err = evm.Call(accounts.ZeroAddress, identity, bytes.Repeat([]byte{1}, 32), gas, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, make([]byte, 32), kept)
		})
	}
}

// A top-level identity call with empty input leaves the transaction output buffer unused.
func TestTxOutputBufferServesOneResult(t *testing.T) {
	returnZeros := Contract{Code: []byte{byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}}
	gas := mdgas.MdGas{Execution: 100_000}
	to := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	for _, sameEVM := range []bool{true, false} {
		t.Run(fmt.Sprintf("sameEVM=%t", sameEVM), func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			first := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			prepareTx(first, ts, to)
			_, _, _, err := first.Call(accounts.ZeroAddress, to, nil, gas, uint256.Int{}, false)
			require.NoError(t, err)

			second := first
			if !sameEVM {
				second = NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			}
			first.Reset(evmtypes.TxContext{}, ts)
			prepareTx(first, ts, to)
			kept, _, _, err := first.Run(returnZeros, gas, nil, false)
			require.NoError(t, err)
			_, _, _, err = second.Call(accounts.ZeroAddress, to, bytes.Repeat([]byte{1}, 32), gas, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, make([]byte, 32), kept)
		})
	}
}

func TestRunWithoutStateReturnsAFreshOutput(t *testing.T) {
	for _, tc := range []struct {
		op  OpCode
		err error
	}{{RETURN, nil}, {REVERT, ErrExecutionReverted}} {
		t.Run(tc.op.String(), func(t *testing.T) {
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
			contract := Contract{Code: []byte{byte(PUSH1), 32, byte(PUSH0), byte(tc.op)}}
			first, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 100_000}, nil, false)
			require.ErrorIs(t, err, tc.err)
			first[0] = 1
			second, _, _, err := evm.Run(contract, mdgas.MdGas{Execution: 100_000}, nil, false)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, make([]byte, 32), second)
			require.Equal(t, byte(1), first[0])
		})
	}
}

// A call without Prepare, such as a system call, must not take the buffer of a transaction that wrote no output.
func TestCallWithoutPrepareAfterAnEmptyOutput(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	stop := accounts.InternAddress(common.HexToAddress("0x1000"))
	echo := accounts.InternAddress(common.HexToAddress("0x2000"))
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	require.NoError(t, ts.SetCode(stop, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(echo, []byte{byte(CALLDATASIZE), byte(PUSH0), byte(PUSH0), byte(CALLDATACOPY), byte(CALLDATASIZE), byte(PUSH0), byte(RETURN)}, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	gas := mdgas.MdGas{Execution: 100_000}

	prepareTx(evm, ts, stop)
	_, _, _, err := evm.Call(accounts.ZeroAddress, stop, nil, gas, uint256.Int{}, false)
	require.NoError(t, err)
	kept, _, _, err := evm.Call(accounts.ZeroAddress, echo, []byte("system"), gas, uint256.Int{}, false)
	require.NoError(t, err)
	prepareTx(evm, ts, identity)
	_, _, _, err = evm.Call(accounts.ZeroAddress, identity, []byte("next tx"), gas, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, []byte("system"), kept)
}

// A prepared call that fails before its frame starts still uses up the claim on the transaction output buffer.
func TestCallWithoutPrepareAfterAFailedCodeLookup(t *testing.T) {
	target := accounts.InternAddress(common.HexToAddress("0x1000"))
	echo := accounts.InternAddress(common.HexToAddress("0x2000"))
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	boom := errors.New("account read failed")
	ts := state.New(beneficiaryErrReader{StateReader: state.NewNoopReader(), fail: target, err: boom})
	defer ts.Close()
	require.NoError(t, ts.SetCode(echo, []byte{byte(CALLDATASIZE), byte(PUSH0), byte(PUSH0), byte(CALLDATACOPY), byte(CALLDATASIZE), byte(PUSH0), byte(RETURN)}, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	gas := mdgas.MdGas{Execution: 100_000}

	prepareTx(evm, ts, target)
	_, _, _, err := evm.Call(accounts.ZeroAddress, target, nil, gas, uint256.Int{}, false)
	require.ErrorIs(t, err, boom)
	kept, _, _, err := evm.Call(accounts.ZeroAddress, echo, []byte("system"), gas, uint256.Int{}, false)
	require.NoError(t, err)
	prepareTx(evm, ts, identity)
	_, _, _, err = evm.Call(accounts.ZeroAddress, identity, []byte("next tx"), gas, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, []byte("system"), kept)
}

// Only a top-level call or creation borrows the transaction output buffer; other top-level frames get a fresh output.
func TestTopLevelFramesOtherThanCallGetAFreshOutput(t *testing.T) {
	echo := accounts.InternAddress(common.HexToAddress("0x2000"))
	gas := mdgas.MdGas{Execution: 100_000}
	first, second := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	for _, tc := range []struct {
		name  string
		enter func(evm *EVM) ([]byte, error)
	}{
		{"staticcall", func(evm *EVM) ([]byte, error) {
			ret, _, _, err := evm.StaticCall(accounts.ZeroAddress, echo, first, gas)
			return ret, err
		}},
		{"callcode", func(evm *EVM) ([]byte, error) {
			ret, _, _, err := evm.CallCode(accounts.ZeroAddress, echo, first, gas, uint256.Int{})
			return ret, err
		}},
		{"delegatecall", func(evm *EVM) ([]byte, error) {
			ret, _, _, err := evm.DelegateCall(accounts.ZeroAddress, accounts.ZeroAddress, echo, first, uint256.Int{}, gas)
			return ret, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(echo, []byte{byte(CALLDATASIZE), byte(PUSH0), byte(PUSH0), byte(CALLDATACOPY), byte(CALLDATASIZE), byte(PUSH0), byte(RETURN)}, tracing.CodeChangeUnspecified))
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			prepareTx(evm, ts, echo)
			out, err := tc.enter(evm)
			require.NoError(t, err)
			prepareTx(evm, ts, echo)
			_, _, _, err = evm.Call(accounts.ZeroAddress, echo, second, gas, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, first, out)
		})
	}
}

func TestNestedIdentityKeepsGrownOutputBuffer(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	const calls = 20
	// STATICCALL(gas, 0x04, 0, size, 0, 0): a 240 KiB result, then 250 KiB results
	identity := func(size int) []byte {
		return []byte{byte(PUSH0), byte(PUSH0), byte(PUSH3), byte(size >> 16), byte(size >> 8), byte(size), byte(PUSH0), byte(PUSH1), 4, byte(GAS), byte(STATICCALL), byte(POP)}
	}
	code := identity(240 << 10)
	for range calls {
		code = append(code, identity(250<<10)...)
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})

	allocs := testing.AllocsPerRun(3, func() {
		_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 10_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
	})
	require.Less(t, allocs, float64(calls))
}

func TestExitHookKeepsTopLevelPrecompileOutput(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	var outputs [][]byte
	hooks := &tracing.Hooks{OnExit: func(depth int, output []byte, _ uint64, _ error, _ bool) {
		outputs = append(outputs, output)
	}}
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	for _, input := range []string{"one", "two"} {
		prepareTx(evm, ts, addr)
		_, _, _, err := evm.Call(accounts.ZeroAddress, addr, []byte(input), mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
		require.NoError(t, err)
	}
	require.Equal(t, [][]byte{[]byte("one"), []byte("two")}, outputs)
}

type appendingPrecompile struct{ countingPrecompile }

func (p *appendingPrecompile) RunAppend(dst, _ []byte) ([]byte, error) {
	return append(dst, p.output...), p.err
}

func TestAppendingPrecompileReturnsRevertPayload(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.BytesToAddress([]byte{0xff}))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	p := &appendingPrecompile{countingPrecompile{output: []byte("reason"), err: ErrExecutionReverted}}
	evm.SetPrecompiles(PrecompiledContracts{addr: p})
	prepareTx(evm, ts, addr)
	evm.depth = 1 // only a nested call appends to the output buffer
	out, _, _, err := evm.Call(accounts.ZeroAddress, addr, []byte{1}, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.ErrorIs(t, err, ErrExecutionReverted)
	require.Equal(t, []byte("reason"), out)
	require.Zero(t, p.calls)
}

func TestNestedCallsReuseOneFrameContext(t *testing.T) {
	t.Parallel()

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL), byte(POP)}
	require.NoError(t, ts.SetCode(caller, append(call, call...), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(callee, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))

	var nested []*CallContext
	var parked []*CallContext
	var evm *EVM
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, _ byte, _, _ uint64, scope tracing.OpContext, _ []byte, depth int, _ error) {
		switch depth {
		case 1:
			// Between the two CALLs the returned nested context sits in the
			// spare slot; without the parking it would have gone to the pool.
			parked = append(parked, evm.spareFrame)
		case 2:
			nested = append(nested, scope.(*CallContext))
		}
	}}
	evm = NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Len(t, nested, 2)
	require.Same(t, nested[0], nested[1], "the second nested call reuses the first one's context")
	// The pool would hand the same context back too, so the spare slot is what
	// distinguishes parking from a pool round-trip.
	require.Contains(t, parked, nested[0], "the returned nested context parks on the EVM")
	require.Nil(t, evm.spareFrame, "the outermost frame returns the spare context to the pool")
	require.Nil(t, evm.callStack, "the outermost frame returns the call stack to the pool")
}

func TestOutermostFrameDropsLentOutput(t *testing.T) {
	t.Parallel()

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL), byte(POP)}
	require.NoError(t, ts.SetCode(caller, call, tracing.CodeChangeUnspecified))
	returnAboveKept := []byte{byte(PUSH3), 0x04, 0xB0, 0x00, byte(PUSH0), byte(RETURN)}
	require.NoError(t, ts.SetCode(callee, returnAboveKept, tracing.CodeChangeUnspecified))

	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.NotNil(t, evm.outputs, "the nested output was lent")
	require.Nil(t, evm.outputs.lent, "a long-lived EVM must not keep the lent memory after the transaction")
}

// TestNextFrameReadsZeroesInLentMemory pins that a frame given the memory a returned output was lent from reads
// zeroes where the earlier frame wrote.
func TestNextFrameReadsZeroesInLentMemory(t *testing.T) {
	t.Parallel()

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	returnsLarge := accounts.InternAddress(common.HexToAddress("0x2000"))
	readsWord := accounts.InternAddress(common.HexToAddress("0x3000"))
	code := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL),
		byte(PUSH1), 32, byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x30, 0x00, byte(GAS), byte(CALL),
		byte(PUSH1), 64, byte(MSTORE), byte(PUSH1), 32, byte(MSTORE),
		byte(PUSH1), 96, byte(PUSH0), byte(RETURN),
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	writeThenReturnAboveKept := []byte{byte(PUSH1), 0xff, byte(PUSH0), byte(MSTORE), byte(PUSH3), 0x04, 0xB0, 0x00, byte(PUSH0), byte(RETURN)}
	require.NoError(t, ts.SetCode(returnsLarge, writeThenReturnAboveKept, tracing.CodeChangeUnspecified))
	returnFirstWord := []byte{byte(PUSH0), byte(MLOAD), byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}
	require.NoError(t, ts.SetCode(readsWord, returnFirstWord, tracing.CodeChangeUnspecified))

	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	ret, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	want := make([]byte, 96)
	want[63], want[95] = 1, 1 // both CALLs succeed
	require.Equal(t, want, ret)
}

func TestTraceFrameRecordsEveryAddressOfEachSet(t *testing.T) {
	t.Parallel()

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	a := accounts.InternAddress(common.HexToAddress("0xa"))
	b := accounts.InternAddress(common.HexToAddress("0xb"))
	c := accounts.InternAddress(common.HexToAddress("0xc"))
	set := func(addrs ...accounts.Address) map[accounts.Address]struct{} {
		m := map[accounts.Address]struct{}{}
		for _, addr := range addrs {
			m[addr] = struct{}{}
		}
		return m
	}

	evm.RecordTraceAddresses()
	evm.TraceFrame(a, b)
	evm.TraceFrame(b, a)
	evm.TraceFrame(a, b)
	evm.TraceFrame(c, a)
	evm.TraceFrame(b, c)
	froms, tos := evm.TakeTraceAddresses()
	require.Equal(t, set(a, b, c), froms)
	require.Equal(t, set(a, b, c), tos)

	evm.RecordTraceAddresses()
	evm.TraceFrame(c, a)
	froms, tos = evm.TakeTraceAddresses()
	require.Equal(t, set(c), froms)
	require.Equal(t, set(a), tos)
}

func TestRecordTraceAddressesAllocatesOnlyTheSets(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	evm.RecordTraceAddresses()
	evm.TakeTraceAddresses()
	allocs := testing.AllocsPerRun(100, func() {
		evm.RecordTraceAddresses()
		evm.TakeTraceAddresses()
	})
	require.Equal(t, 2.0, allocs, "a transaction allocates the two sets and nothing else")
}

func TestCreate2JumpdestCache(t *testing.T) {
	original := []byte{byte(PUSH1), 3, byte(JUMP), byte(JUMPDEST), byte(STOP)}
	replacement := []byte{byte(PUSH1), 4, byte(JUMP), byte(STOP), byte(JUMPDEST), byte(PUSH1), 1, byte(PUSH0), byte(RETURN)}
	key := crypto.Keccak256Hash(original)
	jumpDestCache.Delete(key[:])
	t.Cleanup(func() { jumpDestCache.Delete(key[:]) })

	create2 := func(cfg Config) []byte {
		t.Helper()
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, cfg)
		// A pooled frame can reuse its bitmap even when the shared cache is empty.
		evm.spareFrame = &CallContext{}
		gas := mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}
		var salt uint256.Int
		ret, _, _, _, err := evm.Create(accounts.ZeroAddress, original, gas, uint256.Int{}, &salt, false)
		require.NoError(t, err)
		return ret
	}

	override := Config{OverrideInitCode: func(accounts.Address) ([]byte, bool) { return replacement, true }}
	require.Equal(t, []byte{0}, create2(override))
	_, ok := jumpDestCache.Get(key[:])
	require.False(t, ok, "replacement initcode must not populate the original hash's cache entry")

	require.Empty(t, create2(Config{}))
	bitmap, ok := jumpDestCache.Get(key[:])
	require.True(t, ok, "missing bitmap for the original initcode")
	require.Equal(t, codeBitmap(original), bitmap)
}

func TestCreateCollisionCheckOfAnAbsentAccountReadsOnlyExistence(t *testing.T) {
	t.Parallel()

	ts := state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
	defer ts.Close()
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))

	collision, err := evm.hasCreateCollision(addr)
	require.NoError(t, err)
	require.False(t, collision)
	reads := ts.Reads()
	_, nonceRead := reads.GetNonce(addr)
	_, codeHashRead := reads.GetCodeHash(addr)
	require.False(t, nonceRead || codeHashRead, "an absent account needs no nonce or code hash read")
}

func TestZeroUnpricedBaseFee(t *testing.T) {
	for _, tc := range []struct {
		name       string
		noBaseFee  bool
		gasPrice   uint64
		wantZeroed bool
	}{
		{name: "unpriced call skipping the fee checks", noBaseFee: true, gasPrice: 0, wantZeroed: true},
		{name: "priced call skipping the fee checks", noBaseFee: true, gasPrice: 3, wantZeroed: false},
		{name: "unpriced call under the fee checks", noBaseFee: false, gasPrice: 0, wantZeroed: false},
		{name: "priced call under the fee checks", noBaseFee: false, gasPrice: 3, wantZeroed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockCtx := evmtypes.BlockContext{BaseFee: *uint256.NewInt(7)}
			txCtx := evmtypes.TxContext{GasPrice: *uint256.NewInt(tc.gasPrice)}

			got := ZeroUnpricedBaseFee(blockCtx, txCtx, Config{NoBaseFee: tc.noBaseFee})

			want := uint256.NewInt(7)
			if tc.wantZeroed {
				want = uint256.NewInt(0)
			}
			require.Equal(t, want, &got.BaseFee)
		})
	}
}

// A run that reads an unfinished write is cancelled at its next jump: the loop after the read does not finish and
// the marker store after it does not run. A re-run once the write is done runs to the end.
func TestSpeculativeRunStopsAtTheJumpAfterADependency(t *testing.T) {
	t.Parallel()

	contract := accounts.InternAddress(common.HexToAddress("0xc0de"))
	other := common.HexToAddress("0x0b")
	code := append([]byte{byte(PUSH20)}, other[:]...)
	code = append(code,
		byte(BALANCE), byte(POP), // reads the unfinished write
		byte(PUSH1), 100, // loop counter
		byte(JUMPDEST), byte(PUSH1), 1, byte(SWAP1), byte(SUB), byte(DUP1), byte(PUSH1), 25, byte(JUMPI),
		byte(POP), byte(PUSH1), 1, byte(PUSH1), 1, byte(SSTORE), byte(STOP)) // marker: slot 1 = 1
	marker := accounts.InternKey(common.BigToHash(common.Big1))

	vmap := state.NewVersionMap(nil)
	vmap.WriteBalance(accounts.InternAddress(other), state.Version{TxIndex: 1}, *uint256.NewInt(7), false)

	run := func(inc state.Incarnation) (*state.TransactionState, mdgas.MdGas) {
		ts := state.NewWithVersionMap(state.NewNoopReader(), vmap)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 2)
		ts.SetVersion(inc)
		require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
		evm := NewEVM(evmtypes.BlockContext{Transfer: misc.Transfer}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
		ts.SetCancel(evm.Cancel)
		defer ts.SetCancel(nil)
		_, left, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		return ts, left
	}

	ts, leftCancelled := run(0)
	require.True(t, ts.HadInvalidRead())
	v, err := ts.GetState(contract, marker)
	require.NoError(t, err)
	require.True(t, v.IsZero(), "the cancelled run stopped before the marker store")

	vmap.WriteBalance(accounts.InternAddress(other), state.Version{TxIndex: 1}, *uint256.NewInt(7), true)
	ts, leftFull := run(1)
	require.False(t, ts.HadInvalidRead())
	v, err = ts.GetState(contract, marker)
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64(), "the re-run reaches the marker store")
	require.Greater(t, leftCancelled.Execution, leftFull.Execution, "the cancelled run used less gas")
}

func TestZeroValueCallToCodeReadsNoCalleeBalance(t *testing.T) {
	t.Parallel()

	vm := state.NewVersionMap(nil)
	callee := accounts.InternAddress(common.HexToAddress("0xc0de"))
	code := []byte{byte(STOP)}
	account := accounts.NewAccount()
	account.Nonce = 1
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	v0 := state.Version{TxIndex: 0}
	vm.WriteAddress(callee, v0, &account, true)
	vm.WriteNonce(callee, v0, 1, true)
	vm.WriteBalance(callee, v0, uint256.Int{}, true)
	vm.WriteCodeHash(callee, v0, account.CodeHash, true)
	vm.WriteCode(callee, v0, accounts.NewCode(code), true)
	vm.WriteCodeSize(callee, v0, len(code), true)

	ts := state.NewWithVersionMap(state.NewNoopReader(), vm)
	defer ts.Close()
	ts.WithTxContext(1, 1)
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	_, _, _, err := evm.Call(accounts.ZeroAddress, callee, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)

	reads := ts.Reads()
	_, balanceRead := reads.GetBalance(callee)
	require.False(t, balanceRead, "a zero-value call to an account with code depends on no balance")
}

func TestSetSelfDelegateCommitsAtFrameEnd(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	authority := accounts.InternAddress(common.Address{19: 0x20})
	wallet := accounts.InternAddress(common.Address{19: 0x21})
	next := accounts.InternAddress(common.Address{19: 0x22})
	require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(wallet), tracing.CodeChangeAuthorization))
	code := []byte{byte(PUSH1), 0x22, byte(SETSELFDELEGATE), byte(INVALID)}
	require.NoError(t, ts.SetCode(wallet, code, tracing.CodeChangeContractCreation))
	require.NoError(t, ts.SetCode(next, []byte{byte(PUSH1), 42, byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}, tracing.CodeChangeContractCreation))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{})
	call := func() []byte {
		output, _, _, err := evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
		require.NoError(t, err)
		return output
	}
	require.Empty(t, call())
	nextAddress := next.Value()
	indicator := append([]byte{0xef, 0x01, 0x01}, nextAddress[:]...)
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, indicator, got)
	require.Equal(t, common.Hash{31: 42}, common.BytesToHash(call()))
}

func TestFrameSstoreChargesItsOwnSlotInAFreshCallContext(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	account := accounts.InternAddress(common.Address{19: 0x20})
	slot := types.FrameKeySlot(0)
	require.NoError(t, ts.SetState(account, slot, *uint256.NewInt(1)))
	ts.AddSlotToAccessList(account, slot)
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	evm.FrameContext = ts.NewFrameContext(&types.FrameTransaction{Frames: []types.Frame{{}}}, uint256.Int{})
	// A context that the pool has just allocated was never reset by putCallContext.
	evm.spareFrame = &CallContext{}
	gas := uint64(10_000)
	require.NoError(t, evm.frameSstore(account, slot, *uint256.NewInt(2), &gas))
	require.Equal(t, 10_000-params.WarmStorageReadCostEIP2929, gas, "a write to a warm slot changed in this transaction pays the warm access only")
	stored, err := ts.GetState(account, slot)
	require.NoError(t, err)
	require.Equal(t, uint64(2), stored.Uint64())
}

func TestSelfDelegationBeforeActivation(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = nil
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{})
	authority := accounts.InternAddress(common.Address{19: 0x20})
	wallet := accounts.InternAddress(common.Address{19: 0x21})
	require.NoError(t, ts.SetCode(wallet, []byte{byte(PUSH1), 0x42, 0xa7}, tracing.CodeChangeContractCreation))

	for _, tc := range []struct {
		name      string
		indicator []byte
		delegated bool
		undefined OpCode
	}{
		{"EIP-7702", types.AddressToDelegation(wallet), true, SETSELFDELEGATE},
		{"EIP-7851", types.AddressToECDSADisabledDelegation(wallet), false, 0xef},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, ts.SetCode(authority, tc.indicator, tracing.CodeChangeUnspecified))
			_, delegated, err := evm.CallDelegation(authority)
			require.NoError(t, err)
			require.Equal(t, tc.delegated, delegated)

			_, _, _, err = evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
			var invalid *ErrInvalidOpCode
			require.ErrorAs(t, err, &invalid)
			require.True(t, invalid.Undefined())
			require.Equal(t, tc.undefined, invalid.opcode)
		})
	}
}

func TestSetSelfDelegateRules(t *testing.T) {
	const readGas = 3 + 100 // PUSH1 and SETSELFDELEGATE
	const writeGas = readGas + 9000
	for _, tc := range []struct {
		name          string
		ecdsaDisabled bool
		regular       bool
		static        bool
		target        byte
		gas           uint64
		wantErr       error
	}{
		{name: "disable ECDSA and change delegate", target: 0x42, gas: writeGas},
		{name: "disable ECDSA and keep delegate", target: 0x21, gas: writeGas},
		{name: "change delegate with ECDSA disabled", ecdsaDisabled: true, target: 0x42, gas: writeGas},
		{name: "keep delegate with ECDSA disabled", ecdsaDisabled: true, target: 0x21, gas: readGas},
		{name: "insufficient write gas", target: 0x42, gas: writeGas - 1, wantErr: ErrOutOfGas},
		{name: "insufficient read gas", ecdsaDisabled: true, target: 0x21, gas: readGas - 1, wantErr: ErrOutOfGas},
		{name: "regular code", regular: true, gas: readGas, wantErr: ErrSelfDelegateWithoutDelegation},
		{name: "static", static: true, gas: readGas, wantErr: ErrWriteProtection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := chain.AllProtocolChanges.Copy()
			cfg.BogotaTime = new(uint64)
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			authority := accounts.InternAddress(common.Address{19: 0x20})
			wallet := accounts.InternAddress(common.Address{19: 0x21})
			code := []byte{byte(PUSH1), tc.target, byte(SETSELFDELEGATE), byte(STOP)}
			require.NoError(t, ts.SetCode(wallet, code, tracing.CodeChangeContractCreation))
			initial := types.AddressToDelegation(wallet)
			if tc.ecdsaDisabled {
				initial = types.AddressToECDSADisabledDelegation(wallet)
			}
			if tc.regular {
				initial = code
			}
			require.NoError(t, ts.SetCode(authority, initial, tracing.CodeChangeUnspecified))
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, cfg, Config{})
			var left mdgas.MdGas
			var err error
			if tc.static {
				_, left, _, err = evm.StaticCall(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: tc.gas})
			} else {
				_, left, _, err = evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: tc.gas}, uint256.Int{}, false)
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.Zero(t, left)
			want := initial
			if tc.wantErr == nil {
				want = types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{19: tc.target}))
			}
			got, err := ts.GetCode(authority)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestCreateDoesNotReadRuntimeCode(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{})
	initcode := []byte{byte(PUSH1), 1, byte(PUSH0), byte(RETURN)}
	ret, created, _, _, err := evm.Create(accounts.ZeroAddress, initcode, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, nil, false)
	require.NoError(t, err)
	require.Equal(t, []byte{0}, ret)
	reads := ts.Reads()
	_, recorded := reads.GetCode(created)
	require.False(t, recorded, "depositing runtime code must not depend on a prior bytecode read")
}

type staticCallTouchReader struct {
	state.NoopReader
	accounts map[accounts.Address]accounts.Account
	code     map[accounts.Address][]byte
}

func (r *staticCallTouchReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	account, ok := r.accounts[addr]
	if !ok {
		return nil, nil
	}
	return &account, nil
}

func (r *staticCallTouchReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	return r.code[addr], nil
}

func (r *staticCallTouchReader) ReadAccountCodeSize(addr accounts.Address) (int, error) {
	return len(r.code[addr]), nil
}

func TestStaticCallTouch(t *testing.T) {
	absent := accounts.InternAddress(common.HexToAddress("0xabcdef"))
	empty := accounts.InternAddress(common.HexToAddress("0xe0"))
	contract := accounts.InternAddress(common.HexToAddress("0xc0"))
	code := []byte{byte(STOP)}
	contractAccount := accounts.NewAccount()
	contractAccount.Nonce = 1
	contractAccount.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))

	run := func(t *testing.T, addr accounts.Address, aura bool) (*state.TransactionState, *state.WriteSet) {
		ts := state.New(&staticCallTouchReader{
			accounts: map[accounts.Address]accounts.Account{empty: accounts.NewAccount(), contract: contractAccount},
			code:     map[accounts.Address][]byte{contract: code},
		})
		t.Cleanup(ts.Close)
		evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
		evm.ChainRules().IsAura = aura
		prepareTx(evm, ts, addr)
		_, _, _, err := evm.StaticCall(accounts.ZeroAddress, addr, nil, mdgas.MdGas{Execution: 100_000})
		require.NoError(t, err)
		writes, err := ts.FinalizedWrites(evm.ChainRules())
		require.NoError(t, err)
		return ts, writes
	}

	for _, aura := range []bool{false, true} {
		t.Run(fmt.Sprintf("absent account is not created, aura=%t", aura), func(t *testing.T) {
			ts, _ := run(t, absent, aura)
			exist, err := ts.Exist(absent)
			require.NoError(t, err)
			require.False(t, exist)
		})
	}
	t.Run("existing empty account is removed", func(t *testing.T) {
		_, writes := run(t, empty, false)
		bal, ok := writes.GetBalance(empty)
		require.True(t, ok && bal.Deletes())
	})
	t.Run("absent account is not read", func(t *testing.T) {
		ts, _ := run(t, absent, false)
		reads := ts.Reads()
		_, read := reads.GetAddress(absent)
		require.False(t, read)
	})
	t.Run("account with code is not touched", func(t *testing.T) {
		ts, _ := run(t, contract, false)
		reads := ts.Reads()
		_, read := reads.GetBalance(contract)
		require.False(t, read)
	})
	t.Run("absent AuRa system account is kept", func(t *testing.T) {
		_, writes := run(t, params.SystemAddress, true)
		_, ok := writes.GetAddress(params.SystemAddress)
		require.True(t, ok)
	})
}

func TestDelegateReadNotReportedWhenItsCodeReadFails(t *testing.T) {
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	authority := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x3000"))
	readFailed := errors.New("delegate read failed")
	ts := state.New(beneficiaryErrReader{StateReader: state.NewNoopReader(), fail: delegate, err: readFailed})
	t.Cleanup(ts.Close)
	require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(delegate), tracing.CodeChangeUnspecified))
	var reported []accounts.Address
	hooks := &tracing.Hooks{OnDelegateRead: func(addr accounts.Address) { reported = append(reported, addr) }}
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{Tracer: hooks})
	_, _, _, err := evm.Call(caller, authority, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.ErrorIs(t, err, readFailed)
	require.Empty(t, reported)
}

func TestObserveSloadsLeavesOtherEVMsAlone(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	contract := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetCode(contract, []byte{byte(PUSH0), byte(SLOAD), byte(PUSH1), 7, byte(SLOAD)}, tracing.CodeChangeUnspecified))
	observed := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	other := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	var pcs []uint64
	observed.ObserveSloads(func(pc uint64) { pcs = append(pcs, pc) })
	for _, evm := range []*EVM{observed, other} {
		_, _, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
		require.NoError(t, err)
	}
	require.Equal(t, []uint64{1, math.MaxUint64, 4, math.MaxUint64}, pcs)
}

func TestForgiveRevertsLeavesOtherEVMsAlone(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller, callee := accounts.InternAddress(common.HexToAddress("0x1000")), accounts.InternAddress(common.HexToAddress("0x2000"))
	require.NoError(t, ts.SetCode(callee, []byte{byte(PUSH0), byte(PUSH0), byte(REVERT)}, tracing.CodeChangeUnspecified))
	code := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x20, 0x00, byte(GAS), byte(CALL),
		byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN),
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	forgiving := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	other := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	forgive := true
	forgiving.ForgiveReverts(func() bool { return forgive })
	called := func(evm *EVM) byte {
		ret, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
		require.NoError(t, err)
		require.Len(t, ret, 32)
		return ret[31]
	}
	require.EqualValues(t, 1, called(forgiving))
	require.Zero(t, called(other))
	forgive = false
	require.Zero(t, called(forgiving))
}
