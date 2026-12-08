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

func TestSetCodeFromNewAuthority(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	authority := accounts.InternAddress(common.Address{19: 0x20})
	current := accounts.InternAddress(common.Address{19: 0x21})
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(current), tracing.CodeChangeAuthorization))
	adopted := accounts.NewCode([]byte{byte(STOP)})
	ts.SetPendingCode(authority, adopted)
	require.NoError(t, ts.CommitPendingCode(authority))
	code := []byte{byte(PUSH1), 0x20, byte(SETCODEFROM), byte(STOP)}
	require.NoError(t, ts.SetCode(current, code, tracing.CodeChangeUnspecified))
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, config, Config{})
	_, _, _, err := evm.Call(accounts.ZeroAddress, current, nil, mdgas.MdGas{Execution: 15_000}, uint256.Int{}, false)
	require.NoError(t, err)
	got, err := ts.GetCodeHash(current)
	require.NoError(t, err)
	require.Equal(t, adopted.Hash, got)
}

func TestCreateWithoutAdoptionDoesNotReadCode(t *testing.T) {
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

// setCodeFromEVM returns a Bogota EVM over a fresh state that holds source with code at 0x20.
func setCodeFromEVM(t *testing.T) (*EVM, *state.TransactionState, accounts.Address, []byte) {
	t.Helper()
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	source := accounts.InternAddress(common.Address{19: 0x20})
	adopted := []byte{byte(PUSH1), 0x2a, byte(POP), byte(STOP)}
	require.NoError(t, ts.SetCode(source, slices.Clone(adopted), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetNonce(source, 1, tracing.NonceChangeUnspecified))
	return NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, config, Config{}), ts, source, adopted
}

// adopt returns code that runs SETCODEFROM on the account at the one-byte address source.
func adopt(source byte) []byte {
	return []byte{byte(PUSH1), source, byte(SETCODEFROM)}
}

func TestCreateInstallsAdoptedCode(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	creator := accounts.InternAddress(common.Address{19: 0x21})
	// The initcode adopts the source code and returns no data.
	initcode := append(adopt(source.Value()[19]), byte(STOP))
	ret, created, _, _, err := evm.Create(creator, initcode, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, nil, false)
	require.NoError(t, err)
	require.Equal(t, adopted, ret)

	ret[0] = byte(STOP)
	for _, addr := range []accounts.Address{source, created} {
		code, err := ts.GetCode(addr)
		require.NoError(t, err)
		require.Equal(t, adopted, code, "stored code at %s", addr)
	}
}

func TestCreateAdoptingCodeAndReturningDataFails(t *testing.T) {
	evm, ts, source, _ := setCodeFromEVM(t)
	creator := accounts.InternAddress(common.Address{19: 0x21})
	// The initcode adopts the source code, then returns one byte.
	initcode := append(adopt(source.Value()[19]),
		byte(POP), byte(PUSH1), 0xfe, byte(PUSH0), byte(MSTORE8),
		byte(PUSH1), 1, byte(PUSH0), byte(RETURN),
	)
	gas := mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}
	ret, created, left, _, err := evm.Create(creator, initcode, gas, uint256.Int{}, nil, false)
	require.ErrorIs(t, err, ErrCodeAdoptionWithReturnData)
	require.Nil(t, ret, "the failed creation returns no output")
	require.Equal(t, VMErrorCodeCodeAdoptionWithReturnData, vmErrorCodeFromErr(err))
	require.Zero(t, left.Execution, "the failed creation consumes its gas")
	hash, err := ts.GetCodeHash(created)
	require.NoError(t, err)
	require.True(t, hash.IsEmpty())
}

func TestSetCodeFromDefersTheWrite(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	// Adopt the source code, then store the account's own EXTCODEHASH in slot 0.
	code := append(adopt(source.Value()[19]),
		byte(POP), byte(ADDRESS), byte(EXTCODEHASH), byte(PUSH0), byte(SSTORE), byte(STOP),
	)
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	before := accounts.NewCode(code).Hash
	_, _, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	// The frame still saw its own code; the top-level frame end wrote the adopted code.
	seen, err := ts.GetState(contract, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, before.Value(), common.Hash(seen.Bytes32()))
	got, err := ts.GetCode(contract)
	require.NoError(t, err)
	require.Equal(t, adopted, got)
}

func TestSetCodeFromRevertDiscardsThePendingCode(t *testing.T) {
	evm, ts, source, _ := setCodeFromEVM(t)
	outer := accounts.InternAddress(common.Address{19: 0x30})
	inner := accounts.InternAddress(common.Address{19: 0x31})
	innerCode := append(adopt(source.Value()[19]), byte(PUSH0), byte(PUSH0), byte(REVERT))
	// CALL(gas, inner, 0, 0, 0, 0, 0), then stop.
	outerCode := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0),
		byte(PUSH1), inner.Value()[19], byte(GAS), byte(CALL), byte(STOP),
	}
	require.NoError(t, ts.SetCode(inner, innerCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(outer, outerCode, tracing.CodeChangeUnspecified))
	_, _, _, err := evm.Call(accounts.ZeroAddress, outer, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	got, err := ts.GetCode(inner)
	require.NoError(t, err)
	require.Equal(t, innerCode, got)
}

func TestSetCodeFromHaltsInDelegatedCode(t *testing.T) {
	evm, ts, source, _ := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	library := accounts.InternAddress(common.Address{19: 0x31})
	libraryCode := append(adopt(source.Value()[19]), byte(STOP))
	// Store the result of DELEGATECALL(gas, library, 0, 0, 0, 0) in slot 0.
	code := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0),
		byte(PUSH1), library.Value()[19], byte(GAS), byte(DELEGATECALL),
		byte(PUSH0), byte(SSTORE), byte(STOP),
	}
	require.NoError(t, ts.SetCode(library, libraryCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetState(contract, accounts.InternKey(common.Hash{}), *uint256.NewInt(7)))
	_, _, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	result, err := ts.GetState(contract, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.True(t, result.IsZero(), "the library frame halts")
	got, err := ts.GetCode(contract)
	require.NoError(t, err)
	require.Equal(t, code, got)
}

func TestSetCodeFromWriteGasAgainstPendingCode(t *testing.T) {
	evm, ts, source, _ := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	// Adopt the source code, then the account's own code back.
	code := append(adopt(source.Value()[19]), byte(POP))
	code = append(code, adopt(contract.Value()[19])...)
	code = append(code, byte(POP), byte(STOP))
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	ts.AddAddressToAccessList(source)
	ts.AddAddressToAccessList(contract)
	_, _, used, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	// Each adoption replaces a different pending or current code hash, so each pays the write:
	// two warm accesses, a warm current access and ACCOUNT_WRITE, plus a PUSH1 and a POP.
	adoption := 3*params.WarmStorageReadCostEIP2929 + params.AccountWriteCostEIP8038
	require.Equal(t, 2*(adoption+3+2), used.Execution)
	// The pending code hash equals the account's own, so nothing is written.
	got, err := ts.GetCode(contract)
	require.NoError(t, err)
	require.Equal(t, code, got)
}

// An account under an EIP-7702 delegation adopts through the code it is delegated to.
// Its indicator stays in place until the top-level frame ends.
func TestSetCodeFromInDelegationTarget(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	authority := accounts.InternAddress(common.Address{19: 0x40})
	target := accounts.InternAddress(common.Address{19: 0x41})
	// Store the SETCODEFROM result in slot 1 and the account's own EXTCODEHASH in slot 0.
	code := append(adopt(source.Value()[19]),
		byte(PUSH1), 1, byte(SSTORE),
		byte(ADDRESS), byte(EXTCODEHASH), byte(PUSH0), byte(SSTORE), byte(STOP),
	)
	require.NoError(t, ts.SetCode(target, code, tracing.CodeChangeUnspecified))
	indicator := types.AddressToDelegation(target)
	require.NoError(t, ts.SetCode(authority, indicator, tracing.CodeChangeAuthorization))
	ts.AddAddressToAccessList(target)
	_, _, _, err := evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	// The delegated frame adopted, and it still saw the indicator.
	adoptedFlag, err := ts.GetState(authority, accounts.InternKey(common.Hash{31: 1}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), adoptedFlag.Uint64())
	seen, err := ts.GetState(authority, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, accounts.NewCode(indicator).Hash.Value(), common.Hash(seen.Bytes32()))
	// The top-level frame end replaced the indicator with the adopted code.
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, adopted, got)
}

// callAccount returns code that calls the account at the one-byte address addr with no value or data,
// then pops the result.
func callAccount(addr byte) []byte {
	return []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0),
		byte(PUSH1), addr, byte(GAS), byte(CALL), byte(POP),
	}
}

// storeCodeHash returns code that stores the EXTCODEHASH of the account at the one-byte address addr in slot.
func storeCodeHash(addr byte, slot byte) []byte {
	return []byte{byte(PUSH1), addr, byte(EXTCODEHASH), byte(PUSH1), slot, byte(SSTORE)}
}

// readSlot reads a storage slot of addr as a hash.
func readSlot(t *testing.T, ts *state.TransactionState, addr accounts.Address, key byte) common.Hash {
	t.Helper()
	value, err := ts.GetState(addr, accounts.InternKey(common.Hash{31: key}))
	require.NoError(t, err)
	return common.Hash(value.Bytes32())
}

// installAdopter gives addr code that adopts the code of source and returns that code.
func installAdopter(t *testing.T, ts *state.TransactionState, addr accounts.Address, source accounts.Address) []byte {
	t.Helper()
	code := append(adopt(source.Value()[19]), byte(POP), byte(STOP))
	require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
	return code
}

// A successful inner frame that adopts code leaves its account's code unchanged until the top-level frame
// ends: EXTCODEHASH and a second call still see the old code.
func TestSetCodeFromInnerAdopterKeepsCodeUntilTopLevelEnd(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	outer := accounts.InternAddress(common.Address{19: 0x30})
	inner := accounts.InternAddress(common.Address{19: 0x31})
	// Increment slot 0, then adopt the source code.
	innerCode := append([]byte{
		byte(PUSH0), byte(SLOAD), byte(PUSH1), 1, byte(ADD), byte(PUSH0), byte(SSTORE),
	}, adopt(source.Value()[19])...)
	innerCode = append(innerCode, byte(POP), byte(STOP))
	// Call inner twice, then store its EXTCODEHASH in slot 0.
	outerCode := append(callAccount(inner.Value()[19]), callAccount(inner.Value()[19])...)
	outerCode = append(outerCode, storeCodeHash(inner.Value()[19], 0)...)
	outerCode = append(outerCode, byte(STOP))
	require.NoError(t, ts.SetCode(inner, innerCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(outer, outerCode, tracing.CodeChangeUnspecified))
	_, _, _, err := evm.Call(accounts.ZeroAddress, outer, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, common.Hash{31: 2}, readSlot(t, ts, inner, 0), "both calls ran the old code")
	require.Equal(t, accounts.NewCode(innerCode).Hash.Value(), readSlot(t, ts, outer, 0), "EXTCODEHASH saw the old code")
	got, err := ts.GetCode(inner)
	require.NoError(t, err)
	require.Equal(t, adopted, got, "the top-level frame end wrote the adopted code")
}

// A contract-creation transaction whose initcode calls an adopter writes that adoption at its end,
// whether the created account deploys returned code or adopts code itself. A failed creation discards it.
func TestCreateWithInnerAdopter(t *testing.T) {
	// The initcode calls the adopter and stores its EXTCODEHASH in slot 0, then ends with the ending.
	for _, tc := range []struct {
		name     string
		ending   func(source byte) []byte
		err      error
		deployed func(adopted []byte) []byte
	}{
		{
			name:     "deployment",
			ending:   func(byte) []byte { return []byte{byte(PUSH1), 1, byte(PUSH0), byte(RETURN)} },
			deployed: func([]byte) []byte { return []byte{0x00} },
		},
		{
			name:     "own adoption",
			ending:   func(source byte) []byte { return append(adopt(source), byte(POP), byte(STOP)) },
			deployed: func(adopted []byte) []byte { return adopted },
		},
		{
			name:   "revert",
			ending: func(byte) []byte { return []byte{byte(PUSH0), byte(PUSH0), byte(REVERT)} },
			err:    ErrExecutionReverted,
		},
		{
			name: "own adoption with return data",
			ending: func(source byte) []byte {
				return append(adopt(source), byte(POP), byte(PUSH1), 1, byte(PUSH0), byte(RETURN))
			},
			err: ErrCodeAdoptionWithReturnData,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, ts, source, adopted := setCodeFromEVM(t)
			creator := accounts.InternAddress(common.Address{19: 0x21})
			adopter := accounts.InternAddress(common.Address{19: 0x31})
			adopterCode := installAdopter(t, ts, adopter, source)
			initcode := append(callAccount(adopter.Value()[19]), storeCodeHash(adopter.Value()[19], 0)...)
			initcode = append(initcode, tc.ending(source.Value()[19])...)
			_, created, _, _, err := evm.Create(creator, initcode, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, nil, false)
			_, pending := ts.PendingCode(adopter)
			require.False(t, pending, "no pending code survives the top-level frame")
			got, codeErr := ts.GetCode(adopter)
			require.NoError(t, codeErr)
			deployed, codeErr := ts.GetCode(created)
			require.NoError(t, codeErr)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				require.Equal(t, adopterCode, got, "the failed creation discarded the adoption")
				require.Empty(t, deployed)
				return
			}
			require.NoError(t, err)
			require.Equal(t, accounts.NewCode(adopterCode).Hash.Value(), readSlot(t, ts, created, 0), "the initcode saw the old code")
			require.Equal(t, adopted, got, "the end of the creation wrote the adoption")
			require.Equal(t, tc.deployed(adopted), deployed)
		})
	}
}

// createInit returns code that runs init, at most 32 bytes, through CREATE with no value.
func createInit(init []byte) []byte {
	code := append([]byte{byte(PUSH1) + byte(len(init)) - 1}, init...)
	return append(code, byte(PUSH0), byte(MSTORE), byte(PUSH1), byte(len(init)), byte(PUSH1), byte(32-len(init)),
		byte(PUSH0), byte(CREATE))
}

// A nested CREATE writes the adoption of the created account when the creation completes, but an adoption
// by another account that its initcode calls waits for the end of the top-level frame.
func TestNestedCreateWritesOnlyItsOwnAdoption(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	outer := accounts.InternAddress(common.Address{19: 0x30})
	adopter := accounts.InternAddress(common.Address{19: 0x31})
	adopterCode := installAdopter(t, ts, adopter, source)
	// The initcode calls the adopter, then adopts the source code itself.
	initcode := append(callAccount(adopter.Value()[19]), adopt(source.Value()[19])...)
	initcode = append(initcode, byte(POP), byte(STOP))
	// After CREATE, store the EXTCODEHASH of the created account in slot 0, the account in slot 2,
	// and the EXTCODEHASH of the adopter in slot 1.
	code := append(createInit(initcode),
		byte(DUP1), byte(EXTCODEHASH), byte(PUSH0), byte(SSTORE), byte(PUSH1), 2, byte(SSTORE))
	code = append(code, storeCodeHash(adopter.Value()[19], 1)...)
	code = append(code, byte(STOP))
	require.NoError(t, ts.SetCode(outer, code, tracing.CodeChangeUnspecified))
	_, _, _, err := evm.Call(accounts.ZeroAddress, outer, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	created := readSlot(t, ts, outer, 2)
	require.NotEqual(t, common.Hash{}, created, "the creation succeeded")
	adoptedHash := accounts.NewCode(adopted).Hash.Value()
	require.Equal(t, adoptedHash, readSlot(t, ts, outer, 0), "the created account's adoption was visible after CREATE")
	require.Equal(t, accounts.NewCode(adopterCode).Hash.Value(), readSlot(t, ts, outer, 1), "the adopter's was not")
	got, err := ts.GetCode(adopter)
	require.NoError(t, err)
	require.Equal(t, adopted, got, "the top-level frame end wrote the adopter's adoption")
}

// delegateCallAndStore returns code that stores the result of DELEGATECALL or CALLCODE to the
// one-byte address addr in slot 0.
func delegateCallAndStore(op OpCode, addr byte) []byte {
	code := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0)}
	if op == CALLCODE {
		code = append(code, byte(PUSH0))
	}
	return append(code, byte(PUSH1), addr, byte(GAS), byte(op), byte(PUSH0), byte(SSTORE), byte(STOP))
}

// An account under an EIP-7702 delegation owns the code of its delegate only: a library that the
// delegate runs through DELEGATECALL or CALLCODE cannot adopt for the account.
func TestSetCodeFromHaltsInLibraryOfDelegationTarget(t *testing.T) {
	for _, op := range []OpCode{DELEGATECALL, CALLCODE} {
		t.Run(op.String(), func(t *testing.T) {
			evm, ts, source, _ := setCodeFromEVM(t)
			authority := accounts.InternAddress(common.Address{19: 0x40})
			target := accounts.InternAddress(common.Address{19: 0x41})
			library := accounts.InternAddress(common.Address{19: 0x42})
			require.NoError(t, ts.SetCode(library, append(adopt(source.Value()[19]), byte(STOP)), tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(target, delegateCallAndStore(op, library.Value()[19]), tracing.CodeChangeUnspecified))
			indicator := types.AddressToDelegation(target)
			require.NoError(t, ts.SetCode(authority, indicator, tracing.CodeChangeAuthorization))
			require.NoError(t, ts.SetState(authority, accounts.InternKey(common.Hash{}), *uint256.NewInt(7)))
			ts.StartAccessRecording()
			_, _, _, err := evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, common.Hash{}, readSlot(t, ts, authority, 0), "the library frame halts")
			require.False(t, ts.AccessedAddr(source), "the halt comes before the source is accessed")
			got, err := ts.GetCode(authority)
			require.NoError(t, err)
			require.Equal(t, indicator, got)
		})
	}
}

// Code is compared by hash: a frame entered by DELEGATECALL or CALLCODE runs the account's own code
// when its target holds the same code.
func TestSetCodeFromThroughDelegateCallIntoSameCode(t *testing.T) {
	for _, op := range []OpCode{DELEGATECALL, CALLCODE} {
		t.Run(op.String(), func(t *testing.T) {
			evm, ts, source, adopted := setCodeFromEVM(t)
			contract := accounts.InternAddress(common.Address{19: 0x30})
			twin := accounts.InternAddress(common.Address{19: 0x31})
			// With call data the code adopts; without, it calls its twin with one byte of call data and
			// stores the result in slot 0.
			inner := append(adopt(source.Value()[19]), byte(STOP))
			outer := []byte{byte(PUSH0), byte(PUSH0), byte(PUSH1), 1, byte(PUSH0)}
			if op == CALLCODE {
				outer = append(outer, byte(PUSH0))
			}
			outer = append(outer, byte(PUSH1), twin.Value()[19], byte(GAS), byte(op), byte(PUSH0), byte(SSTORE), byte(STOP))
			// CALLDATASIZE, PUSH1 <inner offset>, JUMPI, outer..., JUMPDEST, inner...
			code := []byte{byte(CALLDATASIZE), byte(PUSH1), byte(4 + len(outer)), byte(JUMPI)}
			code = append(code, outer...)
			code = append(code, byte(JUMPDEST))
			code = append(code, inner...)
			require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(twin, code, tracing.CodeChangeUnspecified))
			_, _, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, common.Hash{31: 1}, readSlot(t, ts, contract, 0), "the frame entered through the twin adopted")
			got, err := ts.GetCode(contract)
			require.NoError(t, err)
			require.Equal(t, adopted, got)
			twinCode, err := ts.GetCode(twin)
			require.NoError(t, err)
			require.Equal(t, code, twinCode, "the twin keeps its code")
		})
	}
}

// An account under construction owns only its initcode: a helper that the initcode runs through
// DELEGATECALL or CALLCODE cannot adopt for it, and the creation then deploys what the initcode returns.
func TestSetCodeFromHaltsInHelperOfInitcode(t *testing.T) {
	for _, op := range []OpCode{DELEGATECALL, CALLCODE} {
		t.Run(op.String(), func(t *testing.T) {
			evm, ts, source, _ := setCodeFromEVM(t)
			creator := accounts.InternAddress(common.Address{19: 0x21})
			helper := accounts.InternAddress(common.Address{19: 0x32})
			require.NoError(t, ts.SetCode(helper, append(adopt(source.Value()[19]), byte(STOP)), tracing.CodeChangeUnspecified))
			initcode := delegateCallAndStore(op, helper.Value()[19])
			initcode = initcode[:len(initcode)-1] // drop STOP
			initcode = append(initcode, byte(PUSH1), 1, byte(PUSH0), byte(RETURN))
			ret, created, _, _, err := evm.Create(creator, initcode, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, nil, false)
			require.NoError(t, err)
			require.Equal(t, []byte{0}, ret)
			require.Equal(t, common.Hash{}, readSlot(t, ts, created, 0), "the helper frame halts")
			_, pending := ts.PendingCode(created)
			require.False(t, pending)
			got, err := ts.GetCode(created)
			require.NoError(t, err)
			require.Equal(t, []byte{0}, got)
		})
	}
}

// A nested creation that deploys the code its initcode returns writes no pending code: the adoption
// that its creator recorded before the CREATE still waits for the end of the top-level frame.
func TestNestedCreateKeepsTheCreatorsPendingCode(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	creator := accounts.InternAddress(common.Address{19: 0x30})
	// Adopt the source code, create a contract whose initcode returns one byte, then store the
	// creator's own EXTCODEHASH in slot 0.
	code := append(adopt(source.Value()[19]), byte(POP))
	code = append(code, createInit([]byte{byte(PUSH1), 1, byte(PUSH0), byte(RETURN)})...)
	code = append(code, byte(POP), byte(ADDRESS), byte(EXTCODEHASH), byte(PUSH0), byte(SSTORE), byte(STOP))
	require.NoError(t, ts.SetCode(creator, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetNonce(creator, 1, tracing.NonceChangeUnspecified))
	_, _, _, err := evm.Call(accounts.ZeroAddress, creator, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	child := accounts.InternAddress(types.CreateAddress(creator.Value(), 1))
	childCode, err := ts.GetCode(child)
	require.NoError(t, err)
	require.Equal(t, []byte{byte(STOP)}, childCode, "the nested CREATE deployed its runtime code")
	require.Equal(t, accounts.NewCode(code).Hash.Value(), readSlot(t, ts, creator, 0), "the creation did not write the creator's pending code")
	got, err := ts.GetCode(creator)
	require.NoError(t, err)
	require.Equal(t, adopted, got, "the top-level frame end wrote it")
}

// A recording that names the code hash the account already holds, or the hash that is already
// pending, pays no ACCOUNT_WRITE.
func TestSetCodeFromSameHashPaysNoWriteGas(t *testing.T) {
	evm, ts, source, _ := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	twin := accounts.InternAddress(common.Address{19: 0x31})
	// Adopt the twin's code, which is the code the account holds, then the source code twice.
	code := append(adopt(twin.Value()[19]), byte(POP))
	code = append(code, adopt(source.Value()[19])...)
	code = append(code, byte(POP))
	code = append(code, adopt(source.Value()[19])...)
	code = append(code, byte(POP), byte(STOP))
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(twin, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetNonce(twin, 1, tracing.NonceChangeUnspecified))
	ts.AddAddressToAccessList(source)
	ts.AddAddressToAccessList(twin)
	_, _, used, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	// Two warm accesses and a warm current access each time, plus a PUSH1 and a POP.
	// Only the second recording replaces a different hash and pays the write.
	unchanged := 3*params.WarmStorageReadCostEIP2929 + 3 + 2
	require.Equal(t, 3*unchanged+params.AccountWriteCostEIP8038, used.Execution)
}

func TestSetCodeFromInvalidSourceAfterValidOne(t *testing.T) {
	evm, ts, source, adopted := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	// Store both results. Give slot 2 a nonzero initial value so a missing store is visible.
	code := append(adopt(source.Value()[19]), byte(PUSH1), 1, byte(SSTORE))
	code = append(code, adopt(0x99)...)
	code = append(code, byte(PUSH1), 2, byte(SSTORE), byte(STOP))
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetState(contract, accounts.InternKey(common.Hash{31: 2}), *uint256.NewInt(7)))
	_, _, _, err := evm.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, common.Hash{31: 1}, readSlot(t, ts, contract, 1))
	require.Equal(t, common.Hash{}, readSlot(t, ts, contract, 2), "the invalid source pushes 0")
	got, err := ts.GetCode(contract)
	require.NoError(t, err)
	require.Equal(t, adopted, got, "the first adoption is written")
}
