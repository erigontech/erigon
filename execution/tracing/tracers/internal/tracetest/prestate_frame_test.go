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
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

func pragueConfig() *chain.Config {
	config := chain.TestChainOsakaConfig.Copy()
	config.OsakaTime = nil
	return config
}

func bogotaConfig() *chain.Config {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	return config
}

func traceDelegatedTransaction(t *testing.T, config *chain.Config, ts *state.TransactionState, tx types.Transaction) (prestateTrace, *evmtypes.ExecutionResult) {
	t.Helper()
	block := evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer, GasLimit: 30_000_000}
	msg, err := tx.AsMessage(*types.MakeSigner(config, block.BlockNumber, block.Time), &block.BaseFee, block.Rules(config))
	require.NoError(t, err)
	tracer, err := tracers.New("prestateTracer", new(tracers.Context), json.RawMessage("{}"))
	require.NoError(t, err)
	ts.SetHooks(tracer.Hooks)
	evm := vm.NewEVM(block, protocol.NewEVMTxContext(msg), ts, config, vm.Config{NoBaseFee: true, Tracer: tracer.Hooks})
	tracer.OnTxStart(evm.GetVMContext(), tx, msg.From())
	result, err := protocol.ApplyMessage(evm, msg, protocol.NewGasPool(block.GasLimit, 10_000_000), true, false, nil)
	require.NoError(t, err)
	tracer.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
	out, err := tracer.GetResult()
	require.NoError(t, err)
	var pre prestateTrace
	require.NoError(t, json.Unmarshal(out, &pre))
	return pre, result
}

func traceAuthorizedCall(t *testing.T, config *chain.Config, ts *state.TransactionState, authority common.Address, auth types.Authorization, gasLimit uint64) (prestateTrace, *evmtypes.ExecutionResult) {
	t.Helper()
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	tx := &types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: gasLimit, To: &authority},
			ChainID:  *config.ChainID,
			FeeCap:   *uint256.NewInt(2),
		},
		Authorizations: []types.Authorization{auth},
	}
	tx.SetSender(sender)
	return traceDelegatedTransaction(t, config, ts, tx)
}

func TestPrestateTracerListsDelegateInstalledByAuthorization(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(key.PublicKey)
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	run := func(t *testing.T, config *chain.Config, walletCode []byte) *state.TransactionState {
		t.Helper()
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetCode(wallet, walletCode, tracing.CodeChangeUnspecified))
		auth, err := types.SignAuthorization(key, *config.ChainID, wallet.Value(), 0)
		require.NoError(t, err)
		pre, result := traceAuthorizedCall(t, config, ts, authority, auth, 1_000_000)
		require.NoError(t, result.Err)
		require.Contains(t, pre, wallet)
		require.Equal(t, walletCode, common.FromHex(pre[wallet].Code))
		return ts
	}

	t.Run("Prague", func(t *testing.T) {
		ts := run(t, pragueConfig(), program.New().Sstore(0, 42).Bytes())
		stored, err := ts.GetState(accounts.InternAddress(authority), accounts.InternKey(common.Hash{}))
		require.NoError(t, err)
		require.Equal(t, uint64(42), stored.Uint64())
	})
	t.Run("Bogota", func(t *testing.T) {
		next := accounts.InternAddress(common.HexToAddress("0x4000"))
		ts := run(t, bogotaConfig(), program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes())
		code, err := ts.GetCode(accounts.InternAddress(authority))
		require.NoError(t, err)
		require.Equal(t, types.AddressToECDSADisabledDelegation(next), code)
	})
}

func TestPrestateTracerListsDelegateAfterReauthorization(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	oldWallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	newWallet := accounts.InternAddress(common.HexToAddress("0x4000"))
	original := types.AddressToDelegation(oldWallet)
	for fork, config := range map[string]*chain.Config{"Prague": pragueConfig(), "Bogota": bogotaConfig()} {
		for _, tc := range []struct {
			name       string
			target     common.Address
			nonce      uint64
			wantWallet accounts.Address
			wantStored uint64
		}{
			{"replace", newWallet.Value(), 0, newWallet, 42},
			{"clear", common.Address{}, 0, accounts.NilAddress, 0},
			{"invalid nonce", newWallet.Value(), 1, oldWallet, 11},
		} {
			t.Run(fork+"/"+tc.name, func(t *testing.T) {
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				require.NoError(t, ts.SetCode(authority, original, tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(oldWallet, program.New().Sstore(0, 11).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(newWallet, program.New().Sstore(0, 42).Bytes(), tracing.CodeChangeUnspecified))
				auth, err := types.SignAuthorization(key, *config.ChainID, tc.target, tc.nonce)
				require.NoError(t, err)

				pre, result := traceAuthorizedCall(t, config, ts, authority.Value(), auth, 1_000_000)
				require.NoError(t, result.Err)
				stored, err := ts.GetState(authority, accounts.InternKey(common.Hash{}))
				require.NoError(t, err)
				require.Equal(t, tc.wantStored, stored.Uint64())
				require.Contains(t, pre, authority)
				require.Equal(t, original, common.FromHex(pre[authority].Code))
				require.Equal(t, tc.wantWallet == oldWallet, pre[oldWallet] != nil, "old wallet in prestate")
				require.Equal(t, tc.wantWallet == newWallet, pre[newWallet] != nil, "new wallet in prestate")
			})
		}
	}
}

func TestPrestateTracerSetCodeCallEntry(t *testing.T) {
	const authorizationGas = params.TxBaseEIP2780 + params.ColdAccountAccessEIP2780 + params.PerAuthExecutionCostEIP8038
	const callGas = authorizationGas + params.ColdAccountAccessCostEIP8038
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	oldWallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	newWallet := accounts.InternAddress(common.HexToAddress("0x4000"))
	original := types.AddressToDelegation(oldWallet)
	stop := []byte{byte(vm.STOP)}
	for fork, config := range map[string]*chain.Config{"Amsterdam": chain.AllProtocolChanges, "Bogota": bogotaConfig()} {
		auth, err := types.SignAuthorization(key, *config.ChainID, newWallet.Value(), 0)
		require.NoError(t, err)
		for _, tc := range []struct {
			name     string
			gasLimit uint64
			code     []byte
			wantErr  error
		}{
			{"out of gas writing authorization", authorizationGas - 1, stop, vm.ErrRuntimeOutOfGas},
			{"out of gas accessing delegate", callGas - 1, stop, vm.ErrRuntimeOutOfGas},
			{"exact gas", callGas, stop, nil},
			{"exact gas without code", callGas, nil, nil},
		} {
			t.Run(fork+"/"+tc.name, func(t *testing.T) {
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				require.NoError(t, ts.SetCode(authority, original, tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(oldWallet, stop, tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetBalance(newWallet, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
				require.NoError(t, ts.SetCode(newWallet, tc.code, tracing.CodeChangeUnspecified))

				pre, result := traceAuthorizedCall(t, config, ts, authority.Value(), auth, tc.gasLimit)
				require.ErrorIs(t, result.Err, tc.wantErr)
				require.Contains(t, pre, authority)
				require.Equal(t, original, common.FromHex(pre[authority].Code))
				require.NotContains(t, pre, oldWallet)
				require.Equal(t, tc.wantErr == nil, pre[newWallet] != nil, "new wallet in prestate")
			})
		}
	}
}

func TestPrestateTracerListsDelegateOfVerifyFrame(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	approve := program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes()
	for name, designation := range map[string][]byte{
		"ECDSA enabled":  types.AddressToDelegation(wallet),
		"ECDSA disabled": types.AddressToECDSADisabledDelegation(wallet),
	} {
		t.Run(name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetCode(sender, designation, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(wallet, approve, tracing.CodeChangeUnspecified))
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 50_000}},
			}}
			pre, result := traceDelegatedTransaction(t, bogotaConfig(), ts, tx)
			require.NoError(t, result.Err)
			require.Contains(t, pre, wallet)
			require.Equal(t, approve, common.FromHex(pre[wallet].Code))
		})
	}
}

func TestPrestateTracerListsDelegateChosenByEarlierFrame(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	authority := common.HexToAddress("0x2000")
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	next := accounts.InternAddress(common.HexToAddress("0x4000"))
	reverter := common.HexToAddress("0x5000")
	nextCode := program.New().Sstore(0, 42).Bytes()
	budget := mdgas.MdGas{Execution: 50_000, State: params.StateGasPerStorageSet}
	call := types.Frame{Mode: types.FrameSender, Target: &authority, Limits: budget}
	lowGas := call
	lowGas.Limits.Execution = 50
	revert := types.Frame{Mode: types.FrameSender, Target: &reverter, Flags: types.FrameAtomicBatch, Limits: budget}
	for _, tc := range []struct {
		name       string
		rotate     bool
		code       []byte
		frames     []types.Frame
		wantErr    error
		wantStatus uint64
	}{
		{"executed", true, nextCode, []types.Frame{call}, nil, types.ReceiptStatusSuccessful},
		{"funded without code", true, nil, []types.Frame{call}, nil, types.ReceiptStatusSuccessful},
		{"skipped after rotation", true, nextCode, []types.Frame{revert, call}, vm.ErrExecutionReverted, types.ReceiptStatusSkipped},
		{"out of gas after rotation", true, nextCode, []types.Frame{lowGas}, vm.ErrOutOfGas, types.ReceiptStatusFailed},
		{"skipped", false, nextCode, []types.Frame{revert, call}, vm.ErrExecutionReverted, types.ReceiptStatusSkipped},
		{"out of gas at entry", false, nextCode, []types.Frame{lowGas}, vm.ErrOutOfGas, types.ReceiptStatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetBalance(next, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
			for addr, code := range map[accounts.Address][]byte{
				sender:                            program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(),
				accounts.InternAddress(authority): types.AddressToDelegation(wallet),
				wallet:                            program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes(),
				next:                              tc.code,
				accounts.InternAddress(reverter):  program.New().Push0().Push0().Op(vm.REVERT).Bytes(),
			} {
				require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
			}
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
			}}
			if tc.rotate {
				tx.Frames = append(tx.Frames, call)
			}
			tx.Frames = append(tx.Frames, tc.frames...)
			pre, result := traceDelegatedTransaction(t, bogotaConfig(), ts, tx)
			require.ErrorIs(t, result.Err, tc.wantErr)
			require.Equal(t, tc.wantStatus, result.FrameReceipts[len(tx.Frames)-1].Status)
			if !tc.rotate {
				require.NotContains(t, pre, wallet)
				return
			}
			code, err := ts.GetCode(accounts.InternAddress(authority))
			require.NoError(t, err)
			require.Equal(t, types.AddressToECDSADisabledDelegation(next), code)
			require.Contains(t, pre, wallet)
			if tc.wantStatus != types.ReceiptStatusSuccessful {
				require.NotContains(t, pre, next)
				return
			}
			require.Contains(t, pre, next)
			if len(tc.code) > 0 {
				require.Equal(t, tc.code, common.FromHex(pre[next].Code))
				stored, err := ts.GetState(accounts.InternAddress(authority), accounts.InternKey(common.Hash{}))
				require.NoError(t, err)
				require.Equal(t, uint64(42), stored.Uint64())
			}
		})
	}
}

func TestPrestateTracerListsDelegateOfECDSADisabledCallee(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	caller := accounts.InternAddress(common.HexToAddress("0x2000"))
	authority := accounts.InternAddress(common.HexToAddress("0x3000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x4000"))
	callerWallet := accounts.InternAddress(common.HexToAddress("0x5000"))
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(caller, types.AddressToDelegation(callerWallet), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(callerWallet, program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(authority, types.AddressToECDSADisabledDelegation(delegate), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(delegate, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	tx := types.NewTransaction(0, caller.Value(), nil, 200_000, uint256.NewInt(2), nil)
	tx.SetSender(sender)
	pre, result := traceDelegatedTransaction(t, bogotaConfig(), ts, tx)
	require.NoError(t, result.Err)
	require.Contains(t, pre, callerWallet)
	require.Contains(t, pre, authority)
	require.Contains(t, pre, delegate)
}
