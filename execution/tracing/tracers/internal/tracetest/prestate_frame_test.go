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
	"bytes"
	"crypto/ecdsa"
	"encoding/json"
	"maps"
	"math/big"
	"slices"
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
	debugtracer "github.com/erigontech/erigon/execution/tracing/tracers/debug"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

func traceDelegatedTransaction(t *testing.T, ts *state.TransactionState, tx types.Transaction, sender accounts.Address) prestateTrace {
	t.Helper()
	return tracePrestateWith(t, "prestateTracer", ts, tx, sender)
}

func tracePrestateWith(t *testing.T, tracerName string, ts *state.TransactionState, tx types.Transaction, sender accounts.Address) prestateTrace {
	t.Helper()
	var pre prestateTrace
	require.NoError(t, json.Unmarshal(traceTransaction(t, ts, tx, sender, newTracer(t, tracerName, "{}"), false), &pre))
	return pre
}

func tracePrestate(t *testing.T, ts *state.TransactionState, tx types.Transaction, sender accounts.Address, tracerConfig string, frameFails bool) json.RawMessage {
	t.Helper()
	return traceTransaction(t, ts, tx, sender, newTracer(t, "prestateTracer", tracerConfig), frameFails)
}

func newTracer(t *testing.T, name, config string) *tracers.Tracer {
	t.Helper()
	tracer, err := tracers.New(name, new(tracers.Context), json.RawMessage(config))
	require.NoError(t, err)
	return tracer
}

func traceTransaction(t *testing.T, ts *state.TransactionState, tx types.Transaction, sender accounts.Address, tracer *tracers.Tracer, frameFails bool) json.RawMessage {
	t.Helper()
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	return traceTransactionOn(t, config, ts, tx, sender, tracer, frameFails)
}

func traceTransactionOn(t *testing.T, config *chain.Config, ts *state.TransactionState, tx types.Transaction, sender accounts.Address, tracer *tracers.Tracer, frameFails bool) json.RawMessage {
	t.Helper()
	block := evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer, GasLimit: 30_000_000}
	msg, err := tx.AsMessage(*types.MakeSigner(config, block.BlockNumber, block.Time), &block.BaseFee, block.Rules(config))
	require.NoError(t, err)
	ts.SetHooks(tracer.Hooks)
	evm := vm.NewEVM(block, protocol.NewEVMTxContext(msg), ts, config, vm.Config{NoBaseFee: true, Tracer: tracer.Hooks})
	tracer.OnTxStart(evm.GetVMContext(), tx, sender)
	result, err := protocol.ApplyMessage(evm, msg, protocol.NewGasPool(block.GasLimit, 10_000_000), true, false, nil)
	require.NoError(t, err)
	require.Equal(t, frameFails, result.Err != nil, result.Err)
	tracer.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
	out, err := tracer.GetResult()
	require.NoError(t, err)
	return out
}

func TestPrestateTracerListsDelegateChosenByEarlierFrame(t *testing.T) {
	for _, tracerName := range []string{"prestateTracer", "prestateTracerLegacy"} {
		t.Run(tracerName, func(t *testing.T) { testDelegateChosenByEarlierFrame(t, tracerName) })
	}
}

func testDelegateChosenByEarlierFrame(t *testing.T, tracerName string) {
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
	pre := tracePrestateWith(t, tracerName, ts, tx, sender)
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

func TestPrestateTracerListsKeyOfKeyedAccount(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	oldVerifier, newVerifier := common.HexToAddress("0x2000"), common.HexToAddress("0x3000")
	oldKey, newKey := bytes.Repeat([]byte{5}, 32), bytes.Repeat([]byte{7}, 64)
	keyedState := func(t *testing.T) *state.TransactionState {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(100_000_000), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetCode(sender, types.FrameKeyedAccountCode, tracing.CodeChangeUnspecified))
		for i, word := range types.EncodeFrameAccountKey(oldVerifier, oldKey) {
			require.NoError(t, ts.SetState(sender, types.FrameKeySlot(i), word))
		}
		for _, verifier := range []common.Address{oldVerifier, newVerifier} {
			require.NoError(t, ts.SetCode(accounts.InternAddress(verifier), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		}
		return ts
	}
	storage := func(verifier common.Address, key []byte) map[common.Hash]common.Hash {
		words := map[common.Hash]common.Hash{}
		for i, word := range types.EncodeFrameAccountKey(verifier, key) {
			words[types.FrameKeySlot(i).Value()] = word.Bytes32()
		}
		return words
	}
	sigHash := make([]byte, 32)
	frames := []types.Frame{
		types.NewFrameClaim(oldVerifier, oldKey, sigHash).ProofFrame(nil, 10_000),
		types.NewFrameClaim(newVerifier, newKey, sigHash).ProofFrame(nil, 10_000),
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}},
	}

	t.Run("read by a VERIFY frame", func(t *testing.T) {
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: frames}
		pre := traceDelegatedTransaction(t, keyedState(t), tx, sender)
		require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
	})

	t.Run("read by a VERIFY frame under a tracer that forwards to the prestate tracer", func(t *testing.T) {
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: frames}
		t.Run("mux tracer", func(t *testing.T) {
			var mux struct{ PrestateTracer prestateTrace }
			tracer := newTracer(t, "muxTracer", `{"prestateTracer":{}}`)
			require.NoError(t, json.Unmarshal(traceTransaction(t, keyedState(t), tx, sender, tracer, false), &mux))
			require.Equal(t, storage(oldVerifier, oldKey), mux.PrestateTracer[sender].Storage)
		})
		t.Run("debug tracer", func(t *testing.T) {
			var pre prestateTrace
			tracer := debugtracer.New(t.TempDir(), debugtracer.WithWrappedTracer(newTracer(t, "prestateTracer", "{}")))
			require.NoError(t, json.Unmarshal(traceTransaction(t, keyedState(t), tx, sender, tracer, false), &pre))
			require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
		})
	})

	setKey := types.Frame{
		Mode:   types.FrameSender,
		Data:   append(append([]byte{1}, newVerifier[:]...), newKey...),
		Limits: mdgas.MdGas{Execution: 100_000, State: 3 * params.StateGasPerStorageSet},
	}
	failing := common.HexToAddress("0x5000")
	batch := types.Frame{Mode: types.FrameSender, Target: &failing, Flags: types.FrameAtomicBatch, Limits: mdgas.MdGas{Execution: 10_000}}
	// The sender starts with a wallet that calls APPROVE without calldata and
	// makes the account keyed with calldata.
	walletState := func(t *testing.T) *state.TransactionState {
		ts := keyedState(t)
		wallet := accounts.InternAddress(common.HexToAddress("0x6000"))
		walletCode := program.New().Op(vm.CALLDATASIZE).Push(9).Op(vm.JUMPI).
			Push(3).Push0().Push0().Op(vm.APPROVE).
			Op(vm.JUMPDEST).Push(types.FrameDefaultAccount).Op(vm.SETSELFDELEGATE).Bytes()
		require.NoError(t, ts.SetCode(wallet, walletCode, tracing.CodeChangeUnspecified))
		require.NoError(t, ts.SetCode(sender, types.AddressToDelegation(wallet), tracing.CodeChangeUnspecified))
		require.NoError(t, ts.SetCode(accounts.InternAddress(failing), []byte{byte(vm.INVALID)}, tracing.CodeChangeUnspecified))
		return ts
	}
	becomeKeyed := types.Frame{Mode: types.FrameSender, Data: []byte{1, 1}, Limits: mdgas.MdGas{Execution: 50_000, State: params.StateGasAuthBase}}

	t.Run("under the legacy JS prestate tracer", func(t *testing.T) {
		afterSetKey := storage(oldVerifier, oldKey)
		afterSetKey[types.FrameKeySlot(2).Value()] = common.Hash{}
		for name, tc := range map[string]struct {
			body []types.Frame
			want map[common.Hash]common.Hash
		}{
			"read by a VERIFY frame": {want: storage(oldVerifier, oldKey)},
			"written by set-key":     {body: []types.Frame{setKey}, want: afterSetKey},
		} {
			t.Run(name, func(t *testing.T) {
				tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), tc.body...)}
				var pre prestateTrace
				require.NoError(t, json.Unmarshal(traceTransaction(t, keyedState(t), tx, sender, newTracer(t, "prestateTracerLegacy", "{}"), false), &pre))
				require.Equal(t, tc.want, pre[sender].Storage)
				require.Equal(t, "0x5f5e100", pre[sender].Balance, "the sender's balance before the transaction")
				require.Zero(t, pre[sender].Nonce)
			})
		}
		t.Run("contract frames after the keyed account is read", func(t *testing.T) {
			ts := keyedState(t)
			withStorage, withoutStorage := common.HexToAddress("0x7000"), common.HexToAddress("0x8000")
			slot := accounts.InternKey(common.BigToHash(common.Big1))
			codes := map[common.Address][]byte{
				withStorage:    program.New().Sstore(1, 42).Bytes(),
				withoutStorage: {byte(vm.PUSH0), byte(vm.STOP)},
			}
			body := slices.Clone(frames)
			for _, addr := range []common.Address{withStorage, withoutStorage} {
				require.NoError(t, ts.SetCode(accounts.InternAddress(addr), codes[addr], tracing.CodeChangeUnspecified))
				body = append(body, types.Frame{Mode: types.FrameSender, Target: &addr, Limits: mdgas.MdGas{Execution: 50_000, State: params.StateGasPerStorageSet}})
			}
			require.NoError(t, ts.SetState(accounts.InternAddress(withStorage), slot, *uint256.NewInt(7)))
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: body}
			var pre prestateTrace
			require.NoError(t, json.Unmarshal(traceTransaction(t, ts, tx, sender, newTracer(t, "prestateTracerLegacy", "{}"), false), &pre))
			require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
			require.Equal(t, map[common.Hash]common.Hash{slot.Value(): common.BigToHash(big.NewInt(7))}, pre[accounts.InternAddress(withStorage)].Storage)
			for addr, code := range codes {
				require.Equal(t, code, common.FromHex(pre[accounts.InternAddress(addr)].Code))
			}
		})
	})

	t.Run("written by set-key", func(t *testing.T) {
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), setKey)}
		var diff struct{ Pre, Post prestateTrace }
		require.NoError(t, json.Unmarshal(tracePrestate(t, keyedState(t), tx, sender, `{"diffMode":true}`, false), &diff))
		require.Equal(t, storage(oldVerifier, oldKey), diff.Pre[sender].Storage)
		require.Equal(t, storage(newVerifier, newKey), diff.Post[sender].Storage)
	})

	t.Run("set-key frame that loads no word of the new key", func(t *testing.T) {
		for name, body := range map[string][]types.Frame{
			"skipped with its atomic batch": {frames[0], frames[1], frames[2], batch, setKey},
			"new key is not proven":         {frames[0], frames[2], setKey},
		} {
			t.Run(name, func(t *testing.T) {
				ts := keyedState(t)
				require.NoError(t, ts.SetCode(accounts.InternAddress(failing), []byte{byte(vm.INVALID)}, tracing.CodeChangeUnspecified))
				tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: body}
				var pre prestateTrace
				require.NoError(t, json.Unmarshal(tracePrestate(t, ts, tx, sender, "{}", true), &pre))
				require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
				code, err := ts.GetCode(sender)
				require.NoError(t, err)
				third, err := ts.GetState(sender, types.FrameKeySlot(2))
				require.NoError(t, err)
				require.True(t, third.IsZero() && bytes.Equal(code, types.FrameKeyedAccountCode), "the key is unchanged")
			})
		}
	})

	t.Run("set-key before a frame that reverts", func(t *testing.T) {
		ts := keyedState(t)
		reverting := common.HexToAddress("0x5000")
		require.NoError(t, ts.SetCode(accounts.InternAddress(reverting), []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)}, tracing.CodeChangeUnspecified))
		revert := types.Frame{Mode: types.FrameSender, Target: &reverting, Limits: mdgas.MdGas{Execution: 10_000}}
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), setKey, revert)}
		want := storage(oldVerifier, oldKey)
		want[types.FrameKeySlot(2).Value()] = common.Hash{}
		var pre prestateTrace
		require.NoError(t, json.Unmarshal(tracePrestate(t, ts, tx, sender, "{}", true), &pre))
		require.Equal(t, want, pre[sender].Storage)
	})

	t.Run("set-key reverts after it loads the current key", func(t *testing.T) {
		ts := walletState(t)
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{frames[0], frames[2], becomeKeyed, setKey}}
		var pre prestateTrace
		require.NoError(t, json.Unmarshal(tracePrestate(t, ts, tx, sender, "{}", true), &pre))
		code, err := ts.GetCode(sender)
		require.NoError(t, err)
		require.Equal(t, types.FrameKeyedAccountCode, code)
		require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
	})

	t.Run("frame that loads no key slot of an account keyed by an earlier frame", func(t *testing.T) {
		setDelegate := func(data ...byte) types.Frame {
			return types.Frame{Mode: types.FrameSender, Data: data, Limits: mdgas.MdGas{Execution: 50_000}}
		}
		toWallet := setDelegate(append(make([]byte, 19), 0x70, 0)...)
		valueSenderLacks := func(frame types.Frame) types.Frame {
			frame.Value = *uint256.NewInt(1_000_000_000_000_000_000)
			return frame
		}
		noAccessGas := toWallet
		noAccessGas.Limits.Execution = 50
		for name, body := range map[string][]types.Frame{
			"set-key skipped with its atomic batch":          {batch, setKey},
			"set-delegate with data of the wrong length":     {setDelegate(0, 1)},
			"set-delegate to the zero address":               {setDelegate(make([]byte, 21)...)},
			"set-delegate to the default account":            {setDelegate(append([]byte{0}, types.FrameDefaultAccount[:]...)...)},
			"set-delegate with a value the sender lacks":     {valueSenderLacks(toWallet)},
			"set-key with a value the sender lacks":          {valueSenderLacks(setKey)},
			"set-delegate without gas for the target access": {noAccessGas},
		} {
			t.Run(name, func(t *testing.T) {
				ts := walletState(t)
				tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append([]types.Frame{frames[2], becomeKeyed}, body...)}
				var pre prestateTrace
				require.NoError(t, json.Unmarshal(tracePrestate(t, ts, tx, sender, "{}", true), &pre))
				code, err := ts.GetCode(sender)
				require.NoError(t, err)
				require.Equal(t, types.FrameKeyedAccountCode, code)
				require.Empty(t, pre[sender].Storage)
			})
		}
	})

	t.Run("set-key runs out of gas", func(t *testing.T) {
		outOfGas := func(execution uint64) types.Frame {
			frame := setKey
			frame.Limits.Execution = execution
			return frame
		}
		const entry, warmRead, coldRead = 100, params.WarmStorageReadCostEIP2929, params.ColdStorageAccessCostEIP8038
		t.Run("at the first word it writes", func(t *testing.T) {
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), outOfGas(entry+2*warmRead+100))}
			var pre prestateTrace
			require.NoError(t, json.Unmarshal(tracePrestate(t, keyedState(t), tx, sender, "{}", true), &pre))
			require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
		})
		t.Run("at the third word it writes", func(t *testing.T) {
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), outOfGas(entry+4*warmRead+5_000))}
			var pre prestateTrace
			require.NoError(t, json.Unmarshal(tracePrestate(t, keyedState(t), tx, sender, "{}", true), &pre))
			require.Equal(t, storage(oldVerifier, oldKey), pre[sender].Storage)
		})
		t.Run("at the second word of the current key", func(t *testing.T) {
			tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{frames[2], becomeKeyed, outOfGas(entry + coldRead + 50)}}
			var pre prestateTrace
			require.NoError(t, json.Unmarshal(tracePrestate(t, walletState(t), tx, sender, "{}", true), &pre))
			first := types.FrameKeySlot(0).Value()
			require.Equal(t, map[common.Hash]common.Hash{first: storage(oldVerifier, oldKey)[first]}, pre[sender].Storage)
		})
	})

	t.Run("set-key data in a frame that the entry point sends to itself", func(t *testing.T) {
		entryPoint := vm.FrameEntryPoint.Value()
		toEntryPoint := types.Frame{Mode: types.FrameDefault, Target: &entryPoint, Data: setKey.Data, Limits: mdgas.MdGas{Execution: 50_000}}
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), toEntryPoint)}
		ts := keyedState(t)
		require.NoError(t, ts.SetBalance(vm.FrameEntryPoint, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
		pre := traceDelegatedTransaction(t, ts, tx, sender)
		require.Contains(t, pre, vm.FrameEntryPoint)
		require.Empty(t, pre[vm.FrameEntryPoint].Storage)
	})

	t.Run("set-key reverts after an earlier set-key loaded the third word", func(t *testing.T) {
		oldKeyAgain := setKey
		oldKeyAgain.Data = append(append([]byte{1}, oldVerifier[:]...), oldKey...)
		keyWithoutProof := setKey
		keyWithoutProof.Data = append(append([]byte{1}, newVerifier[:]...), bytes.Repeat([]byte{9}, 64)...)
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), setKey, oldKeyAgain, keyWithoutProof)}
		want := storage(oldVerifier, oldKey)
		want[types.FrameKeySlot(2).Value()] = common.Hash{}
		var pre prestateTrace
		require.NoError(t, json.Unmarshal(tracePrestate(t, keyedState(t), tx, sender, "{}", true), &pre))
		require.Equal(t, want, pre[sender].Storage)
	})

	t.Run("third word left by an older key", func(t *testing.T) {
		ts := keyedState(t)
		want := storage(newVerifier, newKey)
		third := types.FrameKeySlot(2)
		stale := want[third.Value()]
		require.NoError(t, ts.SetState(sender, third, *new(uint256.Int).SetBytes32(stale[:])))
		maps.Copy(want, storage(oldVerifier, oldKey))
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: append(slices.Clone(frames), setKey)}
		require.Equal(t, want, traceDelegatedTransaction(t, ts, tx, sender)[sender].Storage)
	})
}

func TestPrestateTracerKeyedAccountThatNoFrameAuthenticates(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	keyed := accounts.InternAddress(common.HexToAddress("0x2000"))
	caller := accounts.InternAddress(common.HexToAddress("0x3000"))
	defaultAccount := accounts.InternAddress(types.FrameDefaultAccount)
	trace := func(t *testing.T, tracerName string, target accounts.Address) prestateTrace {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetBalance(defaultAccount, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
		for addr, code := range map[accounts.Address][]byte{
			sender: program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(),
			keyed:  types.FrameKeyedAccountCode,
			caller: program.New().Call(nil, keyed.Value(), 0, 0, 0, 0, 0).Bytes(),
		} {
			require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
		}
		for i, word := range types.EncodeFrameAccountKey(common.HexToAddress("0x4000"), bytes.Repeat([]byte{5}, 32)) {
			require.NoError(t, ts.SetState(keyed, types.FrameKeySlot(i), word))
		}
		to := target.Value()
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
			{Mode: types.FrameSender, Target: &to, Limits: mdgas.MdGas{Execution: 50_000}},
		}}
		return tracePrestateWith(t, tracerName, ts, tx, sender)
	}

	for _, name := range []string{"prestateTracer", "prestateTracerLegacy"} {
		t.Run(name+"/target of a SENDER frame", func(t *testing.T) {
			pre := trace(t, name, keyed)
			require.Contains(t, pre, keyed)
			require.Empty(t, pre[keyed].Storage)
			require.NotContains(t, pre, defaultAccount)
		})

		t.Run(name+"/called by a contract", func(t *testing.T) {
			pre := trace(t, name, caller)
			require.Contains(t, pre, keyed)
			require.Empty(t, pre[keyed].Storage)
			require.Contains(t, pre, defaultAccount)
		})
	}
}

// Default code changes the sender's code without executing an opcode, so the
// legacy JS prestate tracer must keep the code the sender had before the change.
func TestPrestateTracerLegacyKeepsSenderCodeChangedByDefaultCode(t *testing.T) {
	verifier := common.HexToAddress("0x2000")
	key := bytes.Repeat([]byte{7}, 32)
	keyClaim := types.NewFrameClaim(verifier, key, make([]byte, 32)).ProofFrame(nil, 10_000)
	approve := types.Frame{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}
	setKey := types.Frame{
		Mode:   types.FrameSender,
		Data:   append(append([]byte{1}, verifier[:]...), key...),
		Limits: mdgas.MdGas{Execution: 100_000, State: params.StateGasAuthBase + 2*params.StateGasPerStorageSet},
	}
	wallet := common.HexToAddress("0x7000")
	setDelegate := types.Frame{Mode: types.FrameSender, Data: append([]byte{0}, wallet[:]...), Limits: mdgas.MdGas{Execution: 50_000}}
	delegated := types.AddressToECDSADisabledDelegation(accounts.InternAddress(wallet))
	newState := func(t *testing.T, sender accounts.Address) *state.TransactionState {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(100_000_000), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetCode(accounts.InternAddress(verifier), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		return ts
	}
	trace := func(t *testing.T, ts *state.TransactionState, tx *types.FrameTransaction, sender accounts.Address, wantPre, wantPost []byte) {
		t.Helper()
		var pre prestateTrace
		require.NoError(t, json.Unmarshal(traceTransaction(t, ts, tx, sender, newTracer(t, "prestateTracerLegacy", "{}"), false), &pre))
		code, err := ts.GetCode(sender)
		require.NoError(t, err)
		require.Equal(t, wantPost, code)
		require.Equal(t, wantPre, common.FromHex(pre[sender].Code))
	}
	newSender := func(t *testing.T) (accounts.Address, *ecdsa.PrivateKey) {
		privateKey, err := crypto.GenerateKey()
		require.NoError(t, err)
		return accounts.InternAddress(crypto.PubkeyToAddress(privateKey.PublicKey)), privateKey
	}

	t.Run("first set-key", func(t *testing.T) {
		sender, privateKey := newSender(t)
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{keyClaim, approve, setKey}}
		prependSenderProof(t, tx, privateKey)
		trace(t, newState(t, sender), tx, sender, []byte{}, types.FrameKeyedAccountCode)
	})

	t.Run("set-delegate after a keyed VERIFY frame", func(t *testing.T) {
		sender := accounts.InternAddress(common.HexToAddress("0x1000"))
		ts := newState(t, sender)
		require.NoError(t, ts.SetCode(sender, types.FrameKeyedAccountCode, tracing.CodeChangeUnspecified))
		for i, word := range types.EncodeFrameAccountKey(verifier, key) {
			require.NoError(t, ts.SetState(sender, types.FrameKeySlot(i), word))
		}
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{keyClaim, approve, setDelegate}}
		trace(t, ts, tx, sender, types.FrameKeyedAccountCode, delegated)
	})

	t.Run("set-key then set-delegate", func(t *testing.T) {
		sender, privateKey := newSender(t)
		tx := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(), Frames: []types.Frame{keyClaim, approve, setKey, setDelegate}}
		prependSenderProof(t, tx, privateKey)
		trace(t, newState(t, sender), tx, sender, []byte{}, delegated)
	})
}

func TestPrestateTracerLegacySenderSignsItsOwnAuthorization(t *testing.T) {
	senderKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(senderKey.PublicKey))
	delegate, to := common.HexToAddress("0x7000"), common.HexToAddress("0x8000")
	sign := func(t *testing.T, address common.Address, nonce uint64) types.Authorization {
		auth, err := types.SignAuthorization(senderKey, *chain.AllProtocolChanges.ChainID, address, nonce)
		require.NoError(t, err)
		return auth
	}

	// The sender's nonce is increased before the authorizations are checked.
	for _, tt := range []struct {
		name      string
		auths     func(t *testing.T) []types.Authorization
		wantNonce uint64
	}{
		{"delegate", func(t *testing.T) []types.Authorization { return []types.Authorization{sign(t, delegate, 6)} }, 7},
		// Clearing empty code changes no code, but it still increases the nonce.
		{"clear empty code, then delegate", func(t *testing.T) []types.Authorization {
			return []types.Authorization{sign(t, common.Address{}, 6), sign(t, delegate, 7)}
		}, 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			t.Cleanup(ts.Close)
			require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(1_000_000_000), tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetNonce(sender, 5, tracing.NonceChangeUnspecified))
			require.NoError(t, ts.SetCode(accounts.InternAddress(to), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			tx := &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: 5, GasLimit: 1_000_000, To: &to}, ChainID: *chain.AllProtocolChanges.ChainID,
			}, Authorizations: tt.auths(t)}
			tx.SetSender(sender)

			var pre prestateTrace
			require.NoError(t, json.Unmarshal(traceTransaction(t, ts, tx, sender, newTracer(t, "prestateTracerLegacy", "{}"), false), &pre))
			code, err := ts.GetCode(sender)
			require.NoError(t, err)
			require.Equal(t, types.AddressToDelegation(accounts.InternAddress(delegate)), code)
			nonce, err := ts.GetNonce(sender)
			require.NoError(t, err)
			require.Equal(t, tt.wantNonce, nonce)
			require.Empty(t, common.FromHex(pre[sender].Code))
			require.Equal(t, uint64(5), pre[sender].Nonce)
		})
	}
}

func prependSenderProof(t *testing.T, tx *types.FrameTransaction, key *ecdsa.PrivateKey) {
	t.Helper()
	claimKey := common.BytesToHash(tx.SenderAddress[:])
	claim := types.NewFrameClaim(types.FrameSecp256k1Verifier, claimKey[:], make([]byte, 32))
	tx.Frames = append([]types.Frame{claim.ProofFrame(make([]byte, crypto.SignatureLength), 3_100)}, tx.Frames...)
	hash := tx.SigningHash(nil)
	sig, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	witness := tx.Frames[0].Data[types.FrameClaim32Size:]
	witness[0] = sig[crypto.RecoveryIDOffset]
	copy(witness[1:], sig[:crypto.RecoveryIDOffset])
}
