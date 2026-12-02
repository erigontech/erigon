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
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

// EIP-7702: a delegation to a precompile runs empty code, even when the state holds code at the
// precompile address. A precompile not active at the fork, or a movePrecompileToAddress
// destination, is an ordinary account, and a delegation to it runs the account code.
func TestDelegationToPrecompileRunsEmptyCode(t *testing.T) {
	prague := chain.TestChainOsakaConfig.Copy()
	prague.OsakaTime = nil
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	authority := accounts.InternAddress(common.HexToAddress("0x2000"))
	moveDest := accounts.InternAddress(common.HexToAddress("0x3000"))
	sha256Addr := accounts.InternAddress(common.BytesToAddress([]byte{0x02}))
	p256Addr := accounts.InternAddress(common.BytesToAddress([]byte{0x01, 0x00}))
	accountCode := program.New().Push(0x2a).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes()
	childGas := uint256.NewInt(0x10000)
	calls := map[string]*program.Program{
		"CALL":         program.New().Call(childGas, authority.Value(), 0, 0, 0, 0, 32),
		"CALLCODE":     program.New().CallCode(childGas, authority.Value(), 0, 0, 0, 0, 32),
		"DELEGATECALL": program.New().DelegateCall(childGas, authority.Value(), 0, 0, 0, 32),
		"STATICCALL":   program.New().StaticCall(childGas, authority.Value(), 0, 0, 0, 32),
		"CALL+value":   program.New().Call(childGas, authority.Value(), 1, 0, 0, 0, 32),
	}
	for _, tc := range []struct {
		name   string
		config *chain.Config
		target accounts.Address
		move   bool // move sha256 to target, as a movePrecompileToAddress override does
		empty  bool
	}{
		{"active precompile", chain.TestChainOsakaConfig, sha256Addr, false, true},
		{"active precompile on Amsterdam", chain.AllProtocolChanges, sha256Addr, false, true},
		{"P256VERIFY before Osaka", prague, p256Addr, false, false},
		{"move destination", chain.TestChainOsakaConfig, moveDest, true, false},
	} {
		for op, call := range calls {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				ibs := state.New(state.NewNoopReader())
				defer ibs.Close()
				callerCode := program.New().Append(call.Bytes()).Push(32).Op(vm.MSTORE).Return(0, 64).Bytes()
				require.NoError(t, ibs.SetCode(caller, callerCode, tracing.CodeChangeUnspecified))
				require.NoError(t, ibs.SetBalance(caller, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
				require.NoError(t, ibs.SetCode(authority, types.AddressToDelegation(tc.target), tracing.CodeChangeUnspecified))
				require.NoError(t, ibs.SetCode(tc.target, accountCode, tracing.CodeChangeUnspecified))
				var entered bool
				var enterCode []byte
				hooks := &tracing.Hooks{OnEnter: func(depth int, _ byte, _, to accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, code []byte) {
					if depth == 1 {
						require.Equal(t, authority, to)
						entered, enterCode = true, code
					}
				}}
				blockCtx := evmtypes.BlockContext{Transfer: misc.Transfer, CanTransfer: func(ibs evmtypes.IntraBlockState, addr accounts.Address, value uint256.Int) (bool, error) {
					balance, err := ibs.GetBalance(addr)
					return balance.Cmp(&value) >= 0, err
				}}
				evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ibs, tc.config, vm.Config{Tracer: hooks})
				if tc.move {
					precompiles := vm.ActivePrecompiledContracts(evm.ChainRules())
					precompiles[moveDest] = precompiles[sha256Addr]
					delete(precompiles, sha256Addr)
					evm.SetPrecompiles(precompiles)
				}
				ret, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
				require.NoError(t, err)
				wantRet := common.LeftPadBytes([]byte{0x2a}, 32)
				if tc.empty {
					wantRet = make([]byte, 32)
				}
				require.Len(t, ret, 64)
				require.Equal(t, wantRet, ret[:32], "return data")
				require.Equal(t, common.LeftPadBytes([]byte{1}, 32), ret[32:], "call success")
				require.True(t, entered)
				if tc.empty {
					require.Empty(t, enterCode)
				} else {
					require.Equal(t, accountCode, enterCode)
				}
				if op == "CALL+value" {
					authorityBalance, err := ibs.GetBalance(authority)
					require.NoError(t, err)
					targetBalance, err := ibs.GetBalance(tc.target)
					require.NoError(t, err)
					require.Equal(t, uint64(1), authorityBalance.Uint64())
					require.True(t, targetBalance.IsZero())
				}
			})
		}
	}
}
