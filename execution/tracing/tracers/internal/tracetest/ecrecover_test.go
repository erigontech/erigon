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

package tracetest

import (
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	debugtracer "github.com/erigontech/erigon/execution/tracing/tracers/debug"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func ecrecoverInput(t *testing.T) ([]byte, accounts.Address) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	hash := crypto.Keccak256Hash([]byte("ecrecover tracing"))
	signature, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	input := make([]byte, 128)
	copy(input, hash[:])
	input[63] = signature[64] + 27
	copy(input[64:], signature[:64])
	return input, accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
}

func callEcrecover(ibs *state.TransactionState, hooks *tracing.Hooks, input []byte, gas uint64) ([]byte, error) {
	from := accounts.InternAddress(common.HexToAddress("0x1000"))
	to := accounts.InternAddress(common.HexToAddress("0x01"))
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	blockCtx := evmtypes.BlockContext{
		Transfer: misc.Transfer,
		Coinbase: accounts.InternAddress(common.HexToAddress("0x2000")),
	}
	evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ibs, config, vm.Config{Tracer: hooks})
	if hooks != nil && hooks.OnTxStart != nil {
		tx := types.NewTransaction(0, to.Value(), new(uint256.Int), 100_000, new(uint256.Int), input)
		hooks.OnTxStart(evm.GetVMContext(), tx, from)
	}
	output, remaining, used, err := evm.Call(from, to, input, mdgas.MdGas{Execution: gas}, uint256.Int{}, false)
	hooks.EmitTxEnd(&types.Receipt{GasUsed: gas - remaining.Execution}, mdgas.TxnGasUsage{BlockExecutionGasUsed: used.Execution}, nil)
	return output, err
}

func TestEcrecoverPrestate(t *testing.T) {
	input, signer := ecrecoverInput(t)
	for _, wrapper := range []string{"direct", "mux", "debug", "legacy"} {
		t.Run(wrapper, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				input    []byte
				gas      uint64
				warm     bool
				wantRead bool
				err      error
			}{
				{name: "cold", input: input, gas: 6100, wantRead: true},
				{name: "cold out of gas", input: input, gas: 6099, err: vm.ErrOutOfGas},
				{name: "warm", input: input, gas: 3200, warm: true, wantRead: true},
				{name: "warm out of gas", input: input, gas: 3199, warm: true, err: vm.ErrOutOfGas},
				{name: "invalid signature", gas: 3000},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ibs := state.New(state.NewNoopReader())
					defer ibs.Close()
					require.NoError(t, ibs.SetNonce(accounts.InternAddress(common.HexToAddress("0x1000")), 1, tracing.NonceChangeUnspecified))
					require.NoError(t, ibs.SetCode(signer, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
					if tc.warm {
						ibs.AddAddressToAccessList(signer)
					}
					name := "prestateTracer"
					var config json.RawMessage
					if wrapper == "mux" {
						name, config = "muxTracer", json.RawMessage(`{"prestateTracer":{}}`)
					} else if wrapper == "legacy" {
						name = "prestateTracerLegacy"
					}
					tracer, err := tracers.New(name, nil, config)
					require.NoError(t, err)
					if wrapper == "debug" {
						tracer = debugtracer.New(t.TempDir(), debugtracer.WithWrappedTracer(tracer))
					}
					output, err := callEcrecover(ibs, tracer.Hooks, tc.input, tc.gas)
					require.ErrorIs(t, err, tc.err)
					require.Empty(t, output)
					result, err := tracer.GetResult()
					require.NoError(t, err)
					if wrapper == "mux" {
						var results map[string]json.RawMessage
						require.NoError(t, json.Unmarshal(result, &results))
						result = results["prestateTracer"]
					}
					var pre prestateTrace
					require.NoError(t, json.Unmarshal(result, &pre))
					if !tc.wantRead {
						require.NotContains(t, pre, signer)
						return
					}
					require.Contains(t, pre, signer)
					require.Equal(t, "0x00", pre[signer].Code)
				})
			}
		})
	}
}

func TestEcrecoverLegacyPrestateReplay(t *testing.T) {
	input, signer := ecrecoverInput(t)
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	require.NoError(t, ibs.SetNonce(accounts.InternAddress(common.HexToAddress("0x1000")), 1, tracing.NonceChangeUnspecified))
	require.NoError(t, ibs.SetCode(signer, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	tracer, err := tracers.New("prestateTracerLegacy", nil, nil)
	require.NoError(t, err)
	output, err := callEcrecover(ibs, tracer.Hooks, input, 6100)
	require.NoError(t, err)
	require.Empty(t, output)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	var pre prestateTrace
	require.NoError(t, json.Unmarshal(result, &pre))

	replay := state.New(state.NewNoopReader())
	defer replay.Close()
	for addr, acc := range pre {
		balance, err := uint256.FromHex(acc.Balance)
		require.NoError(t, err)
		require.NoError(t, replay.SetBalance(addr, *balance, tracing.BalanceChangeUnspecified))
		require.NoError(t, replay.SetNonce(addr, acc.Nonce, tracing.NonceChangeUnspecified))
		require.NoError(t, replay.SetCode(addr, common.FromHex(acc.Code), tracing.CodeChangeUnspecified))
		require.Empty(t, acc.Storage)
	}
	replayOutput, err := callEcrecover(replay, nil, input, 6100)
	require.NoError(t, err)
	require.Equal(t, output, replayOutput)
}

func TestEcrecoverPrestateSenderBalance(t *testing.T) {
	input, signer := ecrecoverInput(t)
	precompile := accounts.InternAddress(common.HexToAddress("0x01"))
	contract := accounts.InternAddress(common.HexToAddress("0x2000"))
	code := []byte{
		byte(vm.PUSH1), 128, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.CALLDATACOPY),
		byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.PUSH1), 128, byte(vm.PUSH0), byte(vm.PUSH1), 1, byte(vm.GAS), byte(vm.STATICCALL), byte(vm.POP),
		byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.RETURN),
	}
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	blockCtx := evmtypes.BlockContext{
		CanTransfer: protocol.CanTransfer,
		Transfer:    misc.Transfer,
		Coinbase:    accounts.InternAddress(common.HexToAddress("0x3000")),
		GasLimit:    30_000_000,
		BaseFee:     *uint256.NewInt(1_000_000_000),
	}
	const gasLimit = uint64(200_000)
	initialBalance := uint256.NewInt(1_000_000_000_000_000_000)
	for _, tc := range []struct {
		name string
		to   accounts.Address
		from accounts.Address
	}{
		{name: "direct/sender", to: precompile, from: signer},
		{name: "contract/sender", to: contract, from: signer},
		{name: "direct/third party", to: precompile, from: accounts.InternAddress(common.HexToAddress("0x1000"))},
		{name: "contract/third party", to: contract, from: accounts.InternAddress(common.HexToAddress("0x1000"))},
	} {
		for _, tracerName := range []string{"prestateTracer", "prestateTracerLegacy"} {
			t.Run(tc.name+"/"+tracerName, func(t *testing.T) {
				ibs := state.New(state.NewNoopReader())
				defer ibs.Close()
				require.NoError(t, ibs.SetBalance(precompile, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
				require.NoError(t, ibs.SetBalance(signer, *initialBalance, tracing.BalanceChangeUnspecified))
				require.NoError(t, ibs.SetBalance(tc.from, *initialBalance, tracing.BalanceChangeUnspecified))
				require.NoError(t, ibs.SetNonce(tc.from, 7, tracing.NonceChangeUnspecified))
				require.NoError(t, ibs.SetCode(contract, code, tracing.CodeChangeUnspecified))
				tx := types.NewTransaction(7, tc.to.Value(), uint256.NewInt(123), gasLimit, uint256.NewInt(2_000_000_000), input)
				tx.SetSender(tc.from)
				msg, err := tx.AsMessage(*types.MakeSigner(config, blockCtx.BlockNumber, blockCtx.Time), &blockCtx.BaseFee, blockCtx.Rules(config))
				require.NoError(t, err)
				tracer, err := tracers.New(tracerName, nil, nil)
				require.NoError(t, err)
				ibs.SetHooks(tracer.Hooks)
				evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), ibs, config, vm.Config{Tracer: tracer.Hooks})
				tracer.OnTxStart(evm.GetVMContext(), tx, tc.from)
				result, err := protocol.NewTxnExecutor(evm, msg, protocol.NewGasPool(gasLimit, 0)).Execute(true, false)
				require.NoError(t, err)
				require.NoError(t, result.Err)
				require.Equal(t, signer.Value(), common.BytesToAddress(result.ReturnData))
				require.Less(t, result.ReceiptGasUsed, gasLimit, "the sender must receive a refund for unused gas")
				tracer.EmitTxEnd(&types.Receipt{GasUsed: result.ReceiptGasUsed}, result.TxnGasUsage, nil)
				trace, err := tracer.GetResult()
				require.NoError(t, err)
				var pre prestateTrace
				require.NoError(t, json.Unmarshal(trace, &pre))
				require.Contains(t, pre, signer)
				require.Contains(t, pre, tc.from)
				require.Equal(t, initialBalance.Hex(), pre[tc.from].Balance)
				require.Equal(t, uint64(7), pre[tc.from].Nonce)
			})
		}
	}
}

func TestEcrecoverAccessList(t *testing.T) {
	input, signer := ecrecoverInput(t)
	for _, tc := range []struct {
		name       string
		input      []byte
		gas        uint64
		warm       bool
		wantAccess bool
		err        error
	}{
		{name: "cold", input: input, gas: 6100, wantAccess: true},
		{name: "cold out of gas", input: input, gas: 6099, wantAccess: true, err: vm.ErrOutOfGas},
		{name: "warm", input: input, gas: 3200, warm: true, wantAccess: true},
		{name: "warm out of gas", input: input, gas: 3199, warm: true, wantAccess: true, err: vm.ErrOutOfGas},
		{name: "invalid signature", gas: 3000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ibs := state.New(state.NewNoopReader())
			defer ibs.Close()
			require.NoError(t, ibs.SetCode(signer, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			if tc.warm {
				ibs.AddAddressToAccessList(signer)
			}
			tracer := logger.NewAccessListTracer(nil, nil, ibs)
			output, err := callEcrecover(ibs, tracer.Hooks(), tc.input, tc.gas)
			require.ErrorIs(t, err, tc.err)
			require.Empty(t, output)
			list := tracer.AccessList()
			if !tc.wantAccess {
				require.Empty(t, list)
				return
			}
			require.Len(t, list, 1)
			require.Equal(t, signer.Value(), list[0].Address)
			require.Empty(t, list[0].StorageKeys)
		})
	}
}

func TestEcrecoverPrestateDelegation(t *testing.T) {
	input, signer := ecrecoverInput(t)
	target := accounts.InternAddress(common.HexToAddress("0x3000"))
	code := types.AddressToDelegation(target)
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	require.NoError(t, ibs.SetCode(target, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.SetCode(signer, code, tracing.CodeChangeUnspecified))
	tracer, err := tracers.New("prestateTracer", nil, nil)
	require.NoError(t, err)
	snapshot := ibs.PushSnapshot()
	output, err := callEcrecover(ibs, tracer.Hooks, input, 6100)
	require.NoError(t, err)
	require.Equal(t, signer.Value(), common.BytesToAddress(output))
	ibs.RevertToSnapshot(snapshot, nil)
	ibs.PopSnapshot(snapshot)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	var pre prestateTrace
	require.NoError(t, json.Unmarshal(result, &pre))
	require.Contains(t, pre, signer)
	require.Equal(t, hexutil.Encode(code), pre[signer].Code)
	require.NotContains(t, pre, target)
}
