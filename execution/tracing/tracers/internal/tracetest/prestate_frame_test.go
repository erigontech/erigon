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

func traceDelegatedTransaction(t *testing.T, ts *state.TransactionState, tx types.Transaction, sender accounts.Address) prestateTrace {
	t.Helper()
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	block := evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer, GasLimit: 30_000_000}
	msg, err := tx.AsMessage(*types.MakeSigner(config, block.BlockNumber, block.Time), &block.BaseFee, block.Rules(config))
	require.NoError(t, err)
	tracer, err := tracers.New("prestateTracer", new(tracers.Context), json.RawMessage("{}"))
	require.NoError(t, err)
	ts.SetHooks(tracer.Hooks)
	evm := vm.NewEVM(block, protocol.NewEVMTxContext(msg), ts, config, vm.Config{NoBaseFee: true, Tracer: tracer.Hooks})
	tracer.OnTxStart(evm.GetVMContext(), tx, sender)
	result, err := protocol.ApplyMessage(evm, msg, protocol.NewGasPool(block.GasLimit, 10_000_000), true, false, nil)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	tracer.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
	out, err := tracer.GetResult()
	require.NoError(t, err)
	var pre prestateTrace
	require.NoError(t, json.Unmarshal(out, &pre))
	return pre
}

func TestPrestateTracerListsDelegateInstalledByAuthorization(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(key.PublicKey)
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	next := accounts.InternAddress(common.HexToAddress("0x4000"))
	walletCode := program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes()
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(wallet, walletCode, tracing.CodeChangeUnspecified))

	chainID := *chain.AllProtocolChanges.ChainID
	auth, err := types.SignAuthorization(key, chainID, wallet.Value(), 0)
	require.NoError(t, err)
	tx := &types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: 1_000_000, To: &authority},
			ChainID:  chainID,
			FeeCap:   *uint256.NewInt(2),
		},
		Authorizations: []types.Authorization{auth},
	}
	tx.SetSender(sender)
	pre := traceDelegatedTransaction(t, ts, tx, sender)
	code, err := ts.GetCode(accounts.InternAddress(authority))
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(next), code, "the authorized wallet ran and changed the delegate")
	require.Contains(t, pre, wallet)
	require.Equal(t, walletCode, common.FromHex(pre[wallet].Code))
}

func TestPrestateTracerListsDelegateChosenByEarlierFrame(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	authority := common.HexToAddress("0x2000")
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	next := accounts.InternAddress(common.HexToAddress("0x4000"))
	nextCode := program.New().Sstore(0, 42).Bytes()
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	for addr, code := range map[accounts.Address][]byte{
		sender:                            program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(),
		accounts.InternAddress(authority): types.AddressToDelegation(wallet),
		wallet:                            program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes(),
		next:                              nextCode,
	} {
		require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	budget := mdgas.MdGas{Execution: 50_000, State: params.StateGasPerStorageSet}
	tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Target: &authority, Limits: budget},
		{Mode: types.FrameSender, Target: &authority, Limits: budget},
	}}
	pre := traceDelegatedTransaction(t, ts, tx, sender)
	stored, err := ts.GetState(accounts.InternAddress(authority), accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(42), stored.Uint64(), "the second frame ran the new delegate's code")
	require.Contains(t, pre, wallet)
	require.Contains(t, pre, next)
	require.Equal(t, nextCode, common.FromHex(pre[next].Code))
}

func TestPrestateTracerListsDelegateOfECDSADisabledCallee(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	caller := accounts.InternAddress(common.HexToAddress("0x2000"))
	authority := accounts.InternAddress(common.HexToAddress("0x3000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x4000"))
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(caller, program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(authority, types.AddressToECDSADisabledDelegation(delegate), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(delegate, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	tx := types.NewTransaction(0, caller.Value(), nil, 200_000, uint256.NewInt(2), nil)
	tx.SetSender(sender)
	pre := traceDelegatedTransaction(t, ts, tx, sender)
	require.Contains(t, pre, authority)
	require.Contains(t, pre, delegate)
}
