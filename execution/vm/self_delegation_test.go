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

package vm_test

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/execution/vm/runtime"
)

func selfDelegationEVM(t *testing.T) (*state.TransactionState, *vm.EVM) {
	t.Helper()
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	return ts, runtime.NewEnv(&runtime.Config{ChainConfig: config, Difficulty: new(uint256.Int), State: ts})
}

func TestSetSelfDelegateUsesLowAddressBits(t *testing.T) {
	authority := accounts.InternAddress(common.HexToAddress("0x20"))
	wallet := accounts.InternAddress(common.HexToAddress("0x21"))
	for _, low := range []byte{0, 0x31} {
		ts, evm := selfDelegationEVM(t)
		word := common.Hash{0: 0xff, 31: low}
		code := program.New().Push(word).Op(vm.SETSELFDELEGATE)
		require.NoError(t, ts.SetCode(wallet, code.Bytes(), tracing.CodeChangeContractCreation))
		wantCode := types.AddressToDelegation(wallet)
		require.NoError(t, ts.SetCode(authority, wantCode, tracing.CodeChangeAuthorization))
		output, left, _, err := evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
		if low == 0 {
			require.ErrorIs(t, err, vm.ErrSelfDelegateToZeroAddress)
			require.Zero(t, left)
		} else {
			require.NoError(t, err)
			wantCode = types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{19: low}))
		}
		require.Empty(t, output)
		got, err := ts.GetCode(authority)
		require.NoError(t, err)
		require.Equal(t, wantCode, got)
	}
}

func TestSetSelfDelegatePendingWriteGas(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	authority := accounts.InternAddress(common.HexToAddress("0x20"))
	wallet := accounts.InternAddress(common.HexToAddress("0x21"))
	next := accounts.InternAddress(common.HexToAddress("0x22"))
	rotate := common.HexToAddress("0x30")
	restore := common.HexToAddress("0x31")
	for helper, target := range map[common.Address]accounts.Address{rotate: next, restore: wallet} {
		code := program.New().Push(target.Value()).Op(vm.SETSELFDELEGATE)
		require.NoError(t, ts.SetCode(accounts.InternAddress(helper), code.Bytes(), tracing.CodeChangeContractCreation))
	}
	const readGas = 3 + 100 // PUSH1 and SETSELFDELEGATE
	const writeGas = readGas + 9000
	code := program.New().
		DelegateCall(uint256.NewInt(writeGas), rotate, 0, 0, 0, 0).AssertEq(1).
		DelegateCall(uint256.NewInt(readGas), rotate, 0, 0, 0, 0).AssertEq(1).
		DelegateCall(uint256.NewInt(writeGas-1), restore, 0, 0, 0, 0).AssertEq(0).
		DelegateCall(uint256.NewInt(readGas), rotate, 0, 0, 0, 0).AssertEq(1).
		DelegateCall(uint256.NewInt(writeGas), restore, 0, 0, 0, 0).AssertEq(1)
	require.NoError(t, ts.SetCode(wallet, code.Bytes(), tracing.CodeChangeContractCreation))
	indicator := types.AddressToECDSADisabledDelegation(wallet)
	require.NoError(t, ts.SetCode(authority, indicator, tracing.CodeChangeUnspecified))
	_, _, _, err := evm.Call(accounts.ZeroAddress, authority, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.False(t, ts.AddressInAccessList(next))
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, indicator, got)
}

func TestSetSelfDelegateWaitsForTopLevelFrame(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	caller := accounts.InternAddress(common.HexToAddress("0x50"))
	authority := accounts.InternAddress(common.HexToAddress("0x20"))
	wallet := accounts.InternAddress(common.HexToAddress("0x21"))
	next := accounts.InternAddress(common.HexToAddress("0x31"))
	oldCode := types.AddressToDelegation(wallet)
	require.NoError(t, ts.SetCode(authority, oldCode, tracing.CodeChangeAuthorization))
	walletCode := program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE)
	require.NoError(t, ts.SetCode(wallet, walletCode.Bytes(), tracing.CodeChangeContractCreation))
	require.NoError(t, ts.SetCode(next, []byte{byte(vm.INVALID)}, tracing.CodeChangeContractCreation))

	// Successful nested calls and creations must leave the delegation pending.
	code := program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).AssertEq(1).
		Push0().Push0().Push0().Op(vm.CREATE, vm.ISZERO).AssertEq(0).
		Call(nil, authority.Value(), 0, 0, 0, 0, 0).AssertEq(1).
		Push(authority.Value()).Op(vm.EXTCODEHASH).Push0().Op(vm.MSTORE).Return(0, 32)
	require.NoError(t, ts.SetCode(caller, code.Bytes(), tracing.CodeChangeContractCreation))
	output, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 500_000, State: 500_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, crypto.Keccak256(oldCode), output)
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(next), got)
}

func TestFailedCallDropsItsPendingDelegation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ending  *program.Program
		success byte
	}{
		{"revert", program.New().Push0().Push0().Op(vm.REVERT), 0},
		{"exceptional halt", program.New().Op(vm.INVALID), 0},
		{"success", program.New().Op(vm.STOP), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts, evm := selfDelegationEVM(t)
			caller := accounts.InternAddress(common.HexToAddress("0x50"))
			authority := accounts.InternAddress(common.HexToAddress("0x20"))
			wallet := accounts.InternAddress(common.HexToAddress("0x21"))
			next := accounts.InternAddress(common.HexToAddress("0x31"))
			helper := accounts.InternAddress(common.HexToAddress("0x30"))
			rotate := program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE)
			require.NoError(t, ts.SetCode(helper, rotate.Bytes(), tracing.CodeChangeContractCreation))
			code := program.New().DelegateCall(nil, helper.Value(), 0, 0, 0, 0).AssertEq(1).Append(tc.ending.Bytes())
			require.NoError(t, ts.SetCode(wallet, code.Bytes(), tracing.CodeChangeContractCreation))
			want := types.AddressToDelegation(wallet)
			require.NoError(t, ts.SetCode(authority, want, tracing.CodeChangeAuthorization))
			outer := program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).Push0().Op(vm.MSTORE).Return(0, 32)
			require.NoError(t, ts.SetCode(caller, outer.Bytes(), tracing.CodeChangeContractCreation))
			output, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
			require.NoError(t, err)
			result := common.Hash{31: tc.success}
			require.Equal(t, result[:], output)
			if tc.success == 1 {
				want = types.AddressToECDSADisabledDelegation(next)
			}
			got, err := ts.GetCode(authority)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestECDSADisabledDelegationRunsLikeEIP7702(t *testing.T) {
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL} {
		t.Run(op.String(), func(t *testing.T) {
			run := func(indicator func(accounts.Address) []byte) ([]byte, uint64) {
				ts, evm := selfDelegationEVM(t)
				caller := accounts.InternAddress(common.HexToAddress("0x50"))
				authority := accounts.InternAddress(common.HexToAddress("0x20"))
				wallet := accounts.InternAddress(common.HexToAddress("0x21"))
				require.NoError(t, ts.SetCode(wallet, program.New().ReturnData([]byte{42}).Bytes(), tracing.CodeChangeContractCreation))
				require.NoError(t, ts.SetCode(authority, indicator(wallet), tracing.CodeChangeAuthorization))
				call := program.New().Push(1).Push0().Push0().Push0()
				if op == vm.CALL || op == vm.CALLCODE {
					call.Push0()
				}
				call.Push(authority.Value()).Op(vm.GAS, op).AssertEq(1).Return(0, 1)
				require.NoError(t, ts.SetCode(caller, call.Bytes(), tracing.CodeChangeContractCreation))
				output, left, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
				require.NoError(t, err)
				return output, left.Execution
			}
			output, left := run(types.AddressToDelegation)
			require.Equal(t, []byte{42}, output)
			disabledOutput, disabledLeft := run(types.AddressToECDSADisabledDelegation)
			require.Equal(t, output, disabledOutput)
			require.Equal(t, left, disabledLeft)
		})
	}
}

func TestCreationCommitsPendingDelegations(t *testing.T) {
	for _, tc := range []struct {
		name    string
		runtime byte
		wantErr error
	}{
		{"deposit succeeds", byte(vm.STOP), nil},
		{"deposit fails", 0xef, vm.ErrInvalidCode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts, evm := selfDelegationEVM(t)
			wallet := accounts.InternAddress(common.HexToAddress("0x21"))
			next := accounts.InternAddress(common.HexToAddress("0x31"))
			require.NoError(t, ts.SetCode(wallet, program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes(), tracing.CodeChangeContractCreation))
			authorities := []accounts.Address{accounts.InternAddress(common.HexToAddress("0x20")), accounts.InternAddress(common.HexToAddress("0x22"))}
			oldCode := types.AddressToDelegation(wallet)
			initcode := program.New()
			for _, authority := range authorities {
				require.NoError(t, ts.SetCode(authority, oldCode, tracing.CodeChangeAuthorization))
				initcode.Call(nil, authority.Value(), 0, 0, 0, 0, 0).AssertEq(1)
			}
			initcode.ReturnData([]byte{tc.runtime})
			_, _, _, _, err := evm.Create(accounts.ZeroAddress, initcode.Bytes(), mdgas.MdGas{Execution: 500_000, State: 500_000}, uint256.Int{}, nil, false)
			require.ErrorIs(t, err, tc.wantErr)
			want := oldCode
			if tc.wantErr == nil {
				want = types.AddressToECDSADisabledDelegation(next)
			}
			for _, authority := range authorities {
				code, err := ts.GetCode(authority)
				require.NoError(t, err)
				require.Equal(t, want, code)
			}
		})
	}
}

func TestSetSelfDelegateInInitcodeDeposits(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	delegate := accounts.InternAddress(common.HexToAddress("0x31"))
	initcode := program.New().Push(delegate.Value()).Op(vm.SETSELFDELEGATE)
	budget := mdgas.MdGas{Execution: 500_000, State: 500_000}
	_, created, left, _, err := evm.Create(accounts.ZeroAddress, initcode.Bytes(), budget, uint256.Int{}, nil, false)
	require.NoError(t, err)
	code, err := ts.GetCode(created)
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(delegate), code)
	// Being created, SETSELFDELEGATE costs only the access gas (no ACCOUNT_WRITE);
	// the 23-byte indicator is charged once as a one-word code deposit.
	const push = 3
	wantExecution := budget.Execution - push - params.WarmStorageReadCostEIP2929 - params.Keccak256WordGas
	require.Equal(t, wantExecution, left.Execution)
}

func TestSetSelfDelegateInInitcodeViaDelegateCall(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	delegate := accounts.InternAddress(common.HexToAddress("0x31"))
	lib := accounts.InternAddress(common.HexToAddress("0x40"))
	require.NoError(t, ts.SetCode(lib, program.New().Push(delegate.Value()).Op(vm.SETSELFDELEGATE).Bytes(), tracing.CodeChangeContractCreation))
	initcode := program.New().DelegateCall(nil, lib.Value(), 0, 0, 0, 0)
	_, created, _, _, err := evm.Create(accounts.ZeroAddress, initcode.Bytes(), mdgas.MdGas{Execution: 500_000, State: 500_000}, uint256.Int{}, nil, false)
	require.NoError(t, err)
	code, err := ts.GetCode(created)
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(delegate), code)
}

func TestSetSelfDelegateInInitcodeReturnDataFails(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	delegate := accounts.InternAddress(common.HexToAddress("0x31"))
	lib := accounts.InternAddress(common.HexToAddress("0x40"))
	require.NoError(t, ts.SetCode(lib, program.New().Push(delegate.Value()).Op(vm.SETSELFDELEGATE).Bytes(), tracing.CodeChangeContractCreation))
	initcode := program.New().DelegateCall(nil, lib.Value(), 0, 0, 0, 0).AssertEq(1).ReturnData([]byte{0x01})
	_, created, _, _, err := evm.Create(accounts.ZeroAddress, initcode.Bytes(), mdgas.MdGas{Execution: 500_000, State: 500_000}, uint256.Int{}, nil, false)
	require.ErrorIs(t, err, vm.ErrInvalidCode)
	code, err := ts.GetCode(created)
	require.NoError(t, err)
	require.Empty(t, code)
}

func TestSetSelfDelegateInInitcodeZeroDelegateHalts(t *testing.T) {
	ts, evm := selfDelegationEVM(t)
	initcode := program.New().Push0().Op(vm.SETSELFDELEGATE)
	_, created, _, _, err := evm.Create(accounts.ZeroAddress, initcode.Bytes(), mdgas.MdGas{Execution: 500_000, State: 500_000}, uint256.Int{}, nil, false)
	require.ErrorIs(t, err, vm.ErrSelfDelegateToZeroAddress)
	code, err := ts.GetCode(created)
	require.NoError(t, err)
	require.Empty(t, code)
}
