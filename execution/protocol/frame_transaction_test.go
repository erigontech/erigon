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

package protocol

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/leansphincs"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestFrameTransactionDefaultTransfer(t *testing.T) {
	t.Parallel()
	cfg := chain.AllProtocolChanges.Copy()
	fork := uint64(0)
	cfg.BogotaTime = &fork
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := newTestEVM(ts, cfg, 30_000_000)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	recipient := common.HexToAddress("0x1234")
	from := accounts.InternAddress(sender)
	to := accounts.InternAddress(recipient)
	require.NoError(t, ts.SetBalance(from, *uint256.NewInt(1_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetBalance(to, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	tx := &types.FrameTransaction{
		ChainID: *cfg.ChainID, SenderAddress: sender,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
			{Mode: types.FrameSender, Target: &recipient, Limits: mdgas.MdGas{Execution: 10_000}, Value: *uint256.NewInt(123)},
		},
	}
	prependSenderProof(t, tx, key)
	_, err = ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)

	var initialFrameGas []mdgas.MdGas
	config := evm.Config()
	config.Tracer = &tracing.Hooks{OnGasChangeV2: func(_, gas mdgas.MdGas, reason tracing.GasChangeReason) {
		if reason == tracing.GasChangeCallInitialBalance {
			initialFrameGas = append(initialFrameGas, gas)
		}
	}}
	evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, config, evm.ChainRules())

	msg, err := tx.AsMessage(types.Signer{}, nil, evm.ChainRules())
	require.NoError(t, err)
	gp := NewGasPool(30_000_000, 0)
	result, err := ApplyMessage(evm, msg, gp, true, false, nil)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, []mdgas.MdGas{tx.Frames[0].Limits, tx.Frames[1].Limits, tx.Frames[2].Limits}, initialFrameGas,
		"a gas-only tracer should receive one initial balance per frame")
	balance, err := ts.GetBalance(to)
	require.NoError(t, err)
	require.Equal(t, uint256.NewInt(124), &balance)
	nonce, err := ts.GetNonce(from)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)
	require.Equal(t, uint64(0), result.BlockStateGasUsed)
	require.False(t, ts.AccessedAddr(accounts.InternAddress(types.FrameSecp256k1Verifier)), "native proofs read no account state")
}

func hb(h common.Hash) []byte { return h[:] }

func setKeyedAccount(t testing.TB, ts *state.TransactionState, account accounts.Address, verifier common.Address, key []byte) {
	t.Helper()
	require.NoError(t, ts.SetCode(account, types.FrameKeyedAccountCode, tracing.CodeChangeUnspecified))
	for i, word := range types.EncodeFrameAccountKey(verifier, key) {
		require.NoError(t, ts.SetState(account, types.FrameKeySlot(i), word))
	}
}

func setKeyInput(verifier common.Address, key []byte) []byte {
	return append(append([]byte{1}, verifier[:]...), key...)
}

func frameTestEnv(t testing.TB) (*vm.EVM, *types.FrameTransaction) {
	t.Helper()
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	evm := newTestEVM(ts, cfg, 30_000_000)
	sender := common.HexToAddress("0x1000")
	require.NoError(t, ts.SetBalance(accounts.InternAddress(sender), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	return evm, &types.FrameTransaction{ChainID: *cfg.ChainID, SenderAddress: sender}
}

func TestDefaultPayerVerification(t *testing.T) {
	sender, payer := common.HexToAddress("0xbeef"), common.HexToAddress("0xcafe")
	for _, tc := range []struct {
		name     string
		claimFor common.Address
		data     []byte
		accept   bool
	}{
		{"payer claim", payer, nil, true},
		{"sender claim", sender, nil, false},
		{"missing claim", common.Address{}, nil, false},
		{"unexpected calldata", payer, []byte{1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			tx.SenderAddress = sender
			tx.Frames = []types.Frame{{
				Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &payer, Data: tc.data,
				Limits: mdgas.MdGas{Execution: 5000, State: params.StateGasNewAccount},
			}}
			ts := evm.TransactionState()
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			ctx.SenderApproved = true
			if tc.claimFor != (common.Address{}) {
				c := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: hb(common.BytesToHash(tc.claimFor[:])), Message: hb(ctx.SigningHash())}
				ctx.RecordClaim(c.Verifier, c.ClaimBytes(common.Hash{}))
			}
			_, _, err := evm.ExecuteTransactionFrame()
			if tc.accept {
				require.NoError(t, err)
				require.Equal(t, accounts.InternAddress(payer), ctx.Payer)
				senderNonce, err := ts.GetNonce(accounts.InternAddress(sender))
				require.NoError(t, err)
				require.Equal(t, uint64(1), senderNonce)
				payerNonce, err := ts.GetNonce(ctx.Payer)
				require.NoError(t, err)
				require.Zero(t, payerNonce)
			} else {
				require.ErrorIs(t, err, vm.ErrExecutionReverted)
			}
		})
	}
}

func setDelegateInput(wallet common.Address) []byte {
	return append([]byte{0x00}, wallet[:]...)
}

func TestDefaultSetDelegate(t *testing.T) {
	wallet := common.HexToAddress("0x2222")
	setDelegate := setDelegateInput(wallet)
	const writeGas = 9000
	const entryGas = 100
	fundedSenderBudget := mdgas.MdGas{Execution: entryGas + writeGas, State: params.StateGasAuthBase}
	emptySenderBudget := mdgas.MdGas{Execution: entryGas + writeGas, State: params.StateGasAuthBase + params.StateGasNewAccount}
	revertBudget := mdgas.MdGas{Execution: 20_000}

	for _, tc := range []struct {
		name         string
		data         []byte
		wrongHash    bool
		newAccount   bool
		emptyAccount bool
		budget       mdgas.MdGas
		wantErr      error
	}{
		{name: "first delegation", data: setDelegate, budget: fundedSenderBudget},
		{name: "new sender", newAccount: true, data: setDelegate, budget: emptySenderBudget},
		{name: "existing empty sender", emptyAccount: true, data: setDelegate, budget: emptySenderBudget},
		{name: "sender signed another message", wrongHash: true, data: setDelegate, budget: revertBudget, wantErr: vm.ErrExecutionReverted},
		{name: "selector without address", data: setDelegate[:4], budget: revertBudget, wantErr: vm.ErrExecutionReverted},
		{name: "address followed by another byte", data: append(setDelegateInput(wallet), 0), budget: revertBudget, wantErr: vm.ErrExecutionReverted},
		{name: "zero delegate", data: setDelegateInput(common.Address{}), budget: revertBudget, wantErr: vm.ErrExecutionReverted},
		{
			name: "insufficient execution gas", data: setDelegate,
			budget:  mdgas.MdGas{Execution: fundedSenderBudget.Execution - 1, State: fundedSenderBudget.State},
			wantErr: vm.ErrOutOfGas,
		},
		{
			name: "insufficient state gas", newAccount: true, data: setDelegate,
			budget:  mdgas.MdGas{Execution: 20_000, State: emptySenderBudget.State - 1},
			wantErr: vm.ErrOutOfGas,
		},
		{
			name: "existing empty sender without account gas", emptyAccount: true, data: setDelegate,
			budget:  mdgas.MdGas{Execution: 20_000, State: params.StateGasAuthBase},
			wantErr: vm.ErrOutOfGas,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			if tc.newAccount || tc.emptyAccount {
				tx.SenderAddress = common.HexToAddress("0x3333")
			}
			sender := accounts.InternAddress(tx.SenderAddress)
			tx.Frames = []types.Frame{{Mode: types.FrameSender, Data: tc.data, Limits: tc.budget}}
			ts := evm.TransactionState()
			if tc.emptyAccount {
				require.NoError(t, ts.CreateAccount(sender, false))
				exists, err := ts.Exist(sender)
				require.NoError(t, err)
				require.True(t, exists)
			}
			ts.AddAddressToAccessList(sender)
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			ctx.SenderApproved = true
			message := ctx.SigningHash()
			if tc.wrongHash {
				message[0] ^= 1
			}
			c := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: hb(tx.SenderAddress.Hash()), Message: hb(message)}
			ctx.RecordClaim(c.Verifier, c.ClaimBytes(common.Hash{}))
			out, left, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, tc.wantErr)
			require.Empty(t, out)
			code, err := ts.GetCode(sender)
			require.NoError(t, err)
			if tc.wantErr == nil {
				require.Equal(t, types.AddressToECDSADisabledDelegation(accounts.InternAddress(wallet)), code)
				require.Zero(t, ctx.StateGasLeft())
			} else {
				require.Empty(t, code)
			}
			if errors.Is(tc.wantErr, vm.ErrExecutionReverted) {
				require.Equal(t, tc.budget.Execution-entryGas, left)
			} else {
				require.Zero(t, left)
			}
			require.False(t, ts.AccessedAddr(accounts.InternAddress(wallet)))
			require.False(t, ts.AddressInAccessList(accounts.InternAddress(wallet)))
		})
	}
}

func TestDefaultSetDelegateDispatch(t *testing.T) {
	wallet := common.HexToAddress("0x2222")
	other := common.HexToAddress("0x4444")
	setDelegate := setDelegateInput(wallet)
	anotherSelector := setDelegateInput(wallet)
	anotherSelector[0] = 0xff
	budget := mdgas.MdGas{Execution: 20_000, State: params.StateGasNewAccount + params.StateGasAuthBase}
	for _, tc := range []struct {
		name       string
		target     *common.Address
		data       []byte
		senderCode []byte
	}{
		{name: "another account without code", target: &other, data: setDelegate},
		{name: "another selector", data: anotherSelector},
		{name: "sender with an EIP-7702 delegation", data: setDelegate, senderCode: types.AddressToDelegation(accounts.InternAddress(other))},
		{name: "sender with an ECDSA-disabled delegation", data: setDelegate, senderCode: types.AddressToECDSADisabledDelegation(accounts.InternAddress(other))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			if tc.senderCode != nil {
				require.NoError(t, ts.SetCode(sender, tc.senderCode, tracing.CodeChangeUnspecified))
			}
			tx.Frames = []types.Frame{{Mode: types.FrameSender, Target: tc.target, Data: tc.data, Limits: budget}}
			ts.AddAddressToAccessList(sender)
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			ctx.SenderApproved = true
			for _, account := range []common.Address{tx.SenderAddress, other} {
				c := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: hb(account.Hash()), Message: hb(ctx.SigningHash())}
				ctx.RecordClaim(c.Verifier, c.ClaimBytes(common.Hash{}))
			}
			_, _, err := evm.ExecuteTransactionFrame()
			require.NoError(t, err, "the frame runs the target's code, or empty code")
			code, err := ts.GetCode(sender)
			require.NoError(t, err)
			if tc.senderCode == nil {
				require.Empty(t, code)
			} else {
				require.Equal(t, tc.senderCode, code)
			}
			code, err = ts.GetCode(accounts.InternAddress(other))
			require.NoError(t, err)
			require.Empty(t, code)
			require.Equal(t, budget.State, ctx.StateGasLeft())
		})
	}
}

func TestFrameTransactionRollsBackFirstDelegation(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	tx.SenderAddress = crypto.PubkeyToAddress(key.PublicKey)
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	wallet := common.HexToAddress("0x2222")
	revert := program.New().Push0().Push0().Op(vm.REVERT)
	require.NoError(t, ts.SetCode(accounts.InternAddress(wallet), revert.Bytes(), tracing.CodeChangeContractCreation))
	data := setDelegateInput(wallet)
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
		{Mode: types.FrameDefault, Data: data, Limits: mdgas.MdGas{Execution: 100}},
		{Mode: types.FrameSender, Data: data, Flags: types.FrameAtomicBatch, Limits: mdgas.MdGas{Execution: 9_100, State: params.StateGasAuthBase}},
		{Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: 10_000}},
	}
	prependSenderProof(t, tx, key)
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrExecutionReverted)
	require.EqualValues(t, types.ReceiptStatusSuccessful, result.FrameReceipts[2].Status, "DEFAULT ignores the selector")
	write := result.FrameReceipts[3]
	require.EqualValues(t, types.ReceiptStatusSuccessful, write.Status)
	require.Equal(t, mdgas.MdGas{Execution: 9_100}, write.GasUsed, "batch rollback restores the state gas")
	require.EqualValues(t, types.ReceiptStatusFailed, result.FrameReceipts[4].Status, "the next frame ran the new wallet")
	code, err := ts.GetCode(sender)
	require.NoError(t, err)
	require.Empty(t, code)
}

func applyFrameTest(t testing.TB, evm *vm.EVM, tx *types.FrameTransaction) (*evmtypes.ExecutionResult, error) {
	t.Helper()
	msg, err := tx.AsMessage(types.Signer{}, &evm.Context.BaseFee, evm.ChainRules())
	require.NoError(t, err)
	return ApplyMessage(evm, msg, NewGasPool(30_000_000, 10_000_000), true, false, nil)
}

func TestContractProof(t *testing.T) {
	verifier := common.HexToAddress("0x81a2")
	key := common.HexToHash("0x1234")
	for _, tc := range []struct {
		name    string
		message common.Hash
	}{
		{"signing hash", common.Hash{}},
		{"explicit message", common.HexToHash("0x4567")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			proof := (types.FrameClaim{Verifier: verifier, Key: hb(key), Message: hb(tc.message)}).ProofFrame([]byte{0xaa}, 15_000)
			tx.Frames = []types.Frame{proof, {Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 12_000}}}
			wantMessage := tc.message
			if wantMessage == (common.Hash{}) {
				wantMessage = tx.SigningHash(nil)
			}
			// The verifier receives the resolved claim (two length bytes, key, message)
			// followed by the proof. Its return bytes do not affect validity.
			verifierCode := program.New().Op(vm.GAS, vm.POP, vm.CALLDATASIZE).AssertEq(uint64(types.FrameClaim32Size)+1).
				Push(2).Op(vm.CALLDATALOAD).Push(key).Op(vm.EQ).AssertEq(1).
				Push(34).Op(vm.CALLDATALOAD).Push(wantMessage).Op(vm.EQ).AssertEq(1).
				Push(66).Op(vm.CALLDATALOAD).Push(248).Op(vm.SHR).AssertEq(0xaa).
				StaticCall(uint256.NewInt(500), common.HexToAddress("0x04"), 0, 0, 0, 0).AssertEq(1).Return(0, 32).Bytes()
			state := evm.TransactionState()
			require.NoError(t, state.SetCode(accounts.InternAddress(verifier), verifierCode, tracing.CodeChangeUnspecified))
			wantClaim := (types.FrameClaim{Verifier: verifier, Key: hb(key), Message: hb(wantMessage)}).ClaimBytes(common.Hash{})
			otherKey := common.HexToHash("0xbeef")
			otherClaim := types.ClaimBytesRaw(otherKey[:], wantMessage[:])
			authorize := program.New().Mstore(wantClaim, 0).Push(len(wantClaim)).Push(0).Push(verifier).Op(vm.HASCLAIM).AssertEq(1).
				Mstore(otherClaim, 0).Push(len(otherClaim)).Push(0).Push(verifier).Op(vm.HASCLAIM).AssertEq(0).
				Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes()
			require.NoError(t, state.SetCode(accounts.InternAddress(tx.SenderAddress), authorize, tracing.CodeChangeUnspecified))
			_, err := ValidateFrameTransaction(evm, tx)
			require.ErrorIs(t, err, errFrameValidationPrefix)
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.EqualValues(t, types.ReceiptStatusSuccessful, result.FrameReceipts[0].Status)
			require.Equal(t, proof.Limits, result.FrameReceipts[0].GasUsed)
			require.False(t, state.AddressInAccessList(accounts.InternAddress(verifier)))
			require.True(t, state.AccessedAddr(accounts.InternAddress(verifier)))
			require.True(t, state.AccessedAddr(accounts.InternAddress(common.HexToAddress("0x04"))))
		})
	}
}

func TestLeanSphincsProof(t *testing.T) {
	input, err := os.ReadFile("../../common/crypto/leansphincs/testdata/top-leaf.bin")
	require.NoError(t, err)
	require.Len(t, input, leansphincs.MessageSize+leansphincs.PublicKeySize+leansphincs.SignatureSize)
	message, witness := input[:leansphincs.MessageSize], input[leansphincs.MessageSize:]
	pubkey := witness[:leansphincs.PublicKeySize]
	signature := witness[leansphincs.PublicKeySize:]
	// A leanSPHINCS claim carries the raw 40-byte public key and 40-byte message.
	claimBytes := types.ClaimBytesRaw(pubkey, message)
	evm, tx := frameTestEnv(t)
	ibs := evm.TransactionState()
	authorize := program.New().Mstore(claimBytes, 0).Push(len(claimBytes)).Push(0).Push(types.FrameLeanSphincsVerifier).Op(vm.HASCLAIM).AssertEq(1).
		Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, ibs.SetCode(accounts.InternAddress(tx.SenderAddress), authorize, tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		types.ProofFrameBytes(types.FrameLeanSphincsVerifier, pubkey, message, signature, 23_600),
		{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Limits: mdgas.MdGas{Execution: 5000}, Data: []byte{0, 0, 0, 0, 0, 0, 0, 42}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1000}},
	}
	validation, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.EqualValues(t, 42, validation.Deadline)
	require.NotContains(t, validation.Dependencies, types.FrameLeanSphincsVerifier)
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, tx.Frames[0].Limits, result.FrameReceipts[0].GasUsed)

	claimLen := len(claimBytes)
	tx.Frames[0].Limits.Execution--
	require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: insufficient execution gas")
	tx.Frames[0].Limits.Execution++
	tx.Frames[0].Data[2] ^= 1 // flip a public-key byte
	_, err = ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "verification frame 0 failed: invalid native proof")
	tx.Frames[0].Data[2] ^= 1
	proof := tx.Frames[0].Data[claimLen:]
	for _, i := range []int{0, len(proof) - 1} {
		proof[i] ^= 1
		require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
		proof[i] ^= 1
	}
	// A cached proof must not authorize a shorter or longer witness.
	for _, changed := range [][]byte{signature[:len(signature)-1], append(signature, 0)} {
		tx.Frames[0] = types.ProofFrameBytes(types.FrameLeanSphincsVerifier, pubkey, message, changed, 23_600)
		require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof", "witness length %d", len(changed))
	}
	tx.Frames[0] = types.ProofFrameBytes(types.FrameLeanSphincsVerifier, pubkey, message, signature, 23_600)
	require.NoError(t, tx.Validate())
}

func TestProofRestrictions(t *testing.T) {
	contract := common.HexToAddress("0x4545")
	for _, tc := range []struct {
		name   string
		target common.Address
		code   []byte
		gas    uint64
	}{
		{"missing verifier", contract, nil, 10_000},
		{"precompile", common.HexToAddress("0x04"), nil, 10_000},
		{"delegation", contract, types.AddressToDelegation(accounts.InternAddress(types.FrameSecp256k1Verifier)), 10_000},
		{"cold entry even for sender", common.HexToAddress("0x1000"), []byte{byte(vm.STOP)}, params.ColdAccountAccessCostEIP8038 - 1},
		{"execution after cold entry", contract, []byte{byte(vm.PUSH0)}, params.ColdAccountAccessCostEIP8038 + 1},
		{"revert", contract, program.New().Push0().Push0().Op(vm.REVERT).Bytes(), 10_000},
		{"read storage", contract, program.New().Push0().Op(vm.SLOAD).Bytes(), 10_000},
		{"caller", contract, []byte{byte(vm.CALLER)}, 10_000},
		{"transaction parameter", contract, program.New().Push0().Op(vm.TXPARAM).Bytes(), 10_000},
		{"static call to contract", contract, program.New().StaticCall(nil, contract, 0, 0, 0, 0).Bytes(), 10_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			if tc.code != nil {
				require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tc.target), tc.code, tracing.CodeChangeUnspecified))
			}
			tx.Frames = []types.Frame{(types.FrameClaim{Verifier: tc.target, Key: hb(common.Hash{1})}).ProofFrame(nil, tc.gas)}
			_, err := applyFrameTest(t, evm, tx)
			require.ErrorContains(t, err, "verification frame 0 failed")
		})
	}
}

func TestProofRejectsEcrecover(t *testing.T) {
	evm, tx := frameTestEnv(t)
	verifier := common.HexToAddress("0x4545")
	// Ignoring the call result distinguishes an opcode halt from a failed precompile call.
	code := program.New().StaticCall(uint256.NewInt(50_000), 1, 0, 0, 0, 0).Op(vm.POP, vm.STOP).Bytes()
	approve := program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes()
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(verifier), code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), approve, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		(types.FrameClaim{Verifier: verifier, Key: hb(common.Hash{1})}).ProofFrame(nil, 60_000),
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1000}},
	}

	_, err := applyFrameTest(t, evm, tx)
	require.ErrorIs(t, err, vm.ErrProofStaticCallTarget)
}

func TestProofContextInstructions(t *testing.T) {
	for _, group := range []struct {
		ops     []vm.OpCode
		allowed bool
	}{
		{[]vm.OpCode{vm.GAS, vm.MCOPY, vm.RETURNDATACOPY, vm.DUPN, vm.KECCAK256}, true},
		{[]vm.OpCode{vm.TIMESTAMP, vm.SELFBALANCE, vm.ORIGIN, vm.HASCLAIM, vm.ADDRESS, vm.BLOBHASH, vm.EXTCODESIZE, vm.DELEGATECALL, vm.FRAMEDATALOAD}, false},
	} {
		for _, op := range group.ops {
			t.Run(op.String(), func(t *testing.T) {
				evm, tx := frameTestEnv(t)
				code := program.New()
				// DUPN 17 needs the deepest stack. Zero operands keep memory accesses in bounds.
				for range 17 {
					code.Push0()
				}
				code.Op(op)
				if op == vm.DUPN {
					code.Append([]byte{0x80}) // DUPN 17
				}
				ibs := evm.TransactionState()
				require.NoError(t, ibs.SetCode(accounts.InternAddress(tx.SenderAddress), code.Bytes(), tracing.CodeChangeUnspecified))
				claim := types.FrameClaim{Verifier: tx.SenderAddress, Key: hb(common.Hash{1}), Message: hb(common.Hash{2})}
				tx.Frames = []types.Frame{claim.ProofFrame(nil, 10_000)}
				tx.Frames[0].Target = nil // An omitted verifier resolves to the sender.
				evm.FrameContext = ibs.NewFrameContext(tx, uint256.Int{})
				_, _, err := evm.ExecuteTransactionFrame()
				if group.allowed {
					require.NoError(t, err)
					require.True(t, evm.FrameContext.HasClaim(claim.Verifier, claim.ClaimBytes(evm.FrameContext.SigningHash())))
				} else {
					require.ErrorIs(t, err, &vm.ErrInvalidOpCode{})
				}
			})
		}
	}
}

func TestProtocolVerifierCalls(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ibs := evm.TransactionState()
	from := accounts.InternAddress(tx.SenderAddress)
	reserved := accounts.InternAddress(types.FrameSecp256k1Verifier)
	delegating := accounts.InternAddress(common.HexToAddress("0xabcd"))
	// Ordinary calls must ignore any code at the reserved address.
	require.NoError(t, ibs.SetCode(reserved, program.New().Push(42).Push0().Op(vm.MSTORE).Return(0, 32).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.SetCode(delegating, types.AddressToDelegation(reserved), tracing.CodeChangeUnspecified))
	gas := mdgas.MdGas{Execution: 8000}
	_, left, _, err := evm.Call(from, reserved, nil, gas, uint256.Int{1}, false)
	require.ErrorIs(t, err, vm.ErrProtocolVerifierCall)
	require.Zero(t, left.Execution)
	_, left, _, err = evm.StaticCall(from, reserved, nil, gas)
	require.ErrorIs(t, err, vm.ErrProtocolVerifierCall)
	require.Zero(t, left.Execution)
	balance, err := ibs.GetBalance(reserved)
	require.NoError(t, err)
	require.True(t, balance.IsZero())
	ret, left, _, err := evm.StaticCall(from, delegating, nil, gas)
	require.NoError(t, err)
	require.Empty(t, ret)
	require.Equal(t, gas, left)

	ordinary := accounts.InternAddress(common.HexToAddress("0x81a2"))
	require.NoError(t, ibs.SetCode(ordinary, program.New().ReturnData([]byte{42}).Bytes(), tracing.CodeChangeUnspecified))
	ret, _, _, err = evm.StaticCall(from, ordinary, nil, gas)
	require.NoError(t, err)
	require.Equal(t, []byte{42}, ret)
}

func TestProtocolVerifierBeforeBogota(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = nil
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	evm := newTestEVM(ibs, config, 30_000_000)
	address := accounts.InternAddress(types.FrameSecp256k1Verifier)
	require.NoError(t, ibs.SetCode(address, program.New().ReturnData([]byte{42}).Bytes(), tracing.CodeChangeUnspecified))
	ret, _, _, err := evm.StaticCall(accounts.ZeroAddress, address, nil, mdgas.MdGas{Execution: 1000})
	require.NoError(t, err)
	require.Equal(t, []byte{42}, ret)
}

func TestSenderFrameToProtocolVerifier(t *testing.T) {
	evm, tx := frameTestEnv(t)
	tx.Frames = []types.Frame{{Mode: types.FrameSender, Target: &types.FrameLeanSphincsVerifier, Limits: mdgas.MdGas{Execution: 5000}}}
	evm.FrameContext = evm.TransactionState().NewFrameContext(tx, uint256.Int{})
	_, left, err := evm.ExecuteTransactionFrame()
	require.ErrorIs(t, err, vm.ErrProtocolVerifierCall)
	require.Zero(t, left)
}

func TestDelegationToProtocolVerifierRecordsAccess(t *testing.T) {
	for _, verifier := range []common.Address{types.FrameSecp256k1Verifier, types.FrameLeanSphincsVerifier} {
		t.Run(verifier.Hex(), func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ibs := evm.TransactionState()
			target := accounts.InternAddress(verifier)
			caller := accounts.InternAddress(tx.SenderAddress)
			account := accounts.InternAddress(common.HexToAddress("0xabcd"))
			require.NoError(t, ibs.SetCode(account, types.AddressToDelegation(target), tracing.CodeChangeUnspecified))
			ibs.Prepare(evm.ChainRules(), caller, accounts.ZeroAddress, account, nil, nil)
			output, _, _, err := evm.StaticCall(caller, account, nil, mdgas.MdGas{Execution: 8000})
			require.NoError(t, err)
			require.Empty(t, output)
			require.True(t, ibs.AccessedAddr(account))
			require.True(t, ibs.AccessedAddr(target))
		})
	}
}

func TestProtocolVerifierIgnoresStoredDelegation(t *testing.T) {
	verifier := accounts.InternAddress(types.FrameLeanSphincsVerifier)
	delegate := accounts.InternAddress(common.HexToAddress("0x1234"))
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL} {
		t.Run(op.String(), func(t *testing.T) {
			run := func(code []byte) uint64 {
				evm, tx := frameTestEnv(t)
				ibs := evm.TransactionState()
				require.NoError(t, ibs.SetCode(verifier, code, tracing.CodeChangeUnspecified))
				p := program.New().Push0().Push0().Push0().Push0()
				if op == vm.CALL || op == vm.CALLCODE {
					p.Push0()
				}
				p.Push(verifier.Value()).Push(1000).Op(op).AssertEq(0)
				caller := accounts.InternAddress(tx.SenderAddress)
				require.NoError(t, ibs.SetCode(caller, p.Bytes(), tracing.CodeChangeUnspecified))
				ibs.Prepare(evm.ChainRules(), caller, accounts.ZeroAddress, caller, nil, nil)
				_, left, _, err := evm.Call(caller, caller, nil, mdgas.MdGas{Execution: 40_000}, uint256.Int{}, false)
				require.NoError(t, err)
				require.True(t, ibs.AddressInAccessList(verifier))
				require.False(t, ibs.AddressInAccessList(delegate))
				return left.Execution
			}
			require.Equal(t, run(nil), run(types.AddressToDelegation(delegate)))
		})
	}
	t.Run("transaction destination", func(t *testing.T) {
		evm, tx := frameTestEnv(t)
		ibs := evm.TransactionState()
		require.NoError(t, ibs.SetCode(verifier, types.AddressToDelegation(delegate), tracing.CodeChangeUnspecified))
		ibs.Prepare(evm.ChainRules(), accounts.InternAddress(tx.SenderAddress), accounts.ZeroAddress, verifier, nil, nil)
		gas := mdgas.MdGas{Execution: 1}
		left, used, err := HandleRuntimeCall(evm, verifier, uint256.Int{}, gas)
		require.NoError(t, err)
		require.Equal(t, gas, left)
		require.Zero(t, used)
		require.False(t, ibs.AddressInAccessList(delegate))
	})
}

func TestProofDataIsPrivate(t *testing.T) {
	for _, op := range []vm.OpCode{vm.FRAMEDATALOAD, vm.FRAMEDATACOPY} {
		t.Run(op.String(), func(t *testing.T) {
			code := program.New().Push0().Push0().Push0().Push0().Op(op).Bytes()
			evm, tx := introspectionEnv(t, code)
			tx.Frames[0] = (types.FrameClaim{Verifier: common.Address{1}, Key: hb(common.Hash{1})}).ProofFrame([]byte{1}, 5000)
			_, _, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, vm.ErrFrameParameter)
		})
	}
}

func TestFrameTargetWithECDSADisabledDelegationIsChargedLikeEIP7702(t *testing.T) {
	used := func(code func(accounts.Address) []byte) uint64 {
		evm, tx := frameTestEnv(t)
		ts := evm.TransactionState()
		target := common.HexToAddress("0x2000")
		wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
		require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeContractCreation))
		require.NoError(t, ts.SetCode(wallet, []byte{byte(vm.STOP)}, tracing.CodeChangeContractCreation))
		if code != nil {
			require.NoError(t, ts.SetCode(accounts.InternAddress(target), code(wallet), tracing.CodeChangeAuthorization))
		}
		tx.Frames = []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
			{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 50_000}},
		}
		result, err := applyFrameTest(t, evm, tx)
		require.NoError(t, err)
		require.Len(t, result.FrameReceipts, 2)
		require.EqualValues(t, 1, result.FrameReceipts[1].Status)
		return result.FrameReceipts[1].GasUsed.Execution
	}
	enabled := used(types.AddressToDelegation)
	require.Equal(t, used(nil)+params.ColdAccountAccessCostEIP8038, enabled, "the delegate's access is charged")
	require.Equal(t, enabled, used(types.AddressToECDSADisabledDelegation))
}

func TestFrameTransactionCommitsSelfDelegationBetweenFrames(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	authority := common.HexToAddress("0x2000")
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	next := accounts.InternAddress(common.HexToAddress("0x4000"))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeContractCreation))
	require.NoError(t, ts.SetCode(accounts.InternAddress(authority), types.AddressToDelegation(wallet), tracing.CodeChangeAuthorization))
	require.NoError(t, ts.SetCode(wallet, program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE).Bytes(), tracing.CodeChangeContractCreation))
	require.NoError(t, ts.SetCode(next, program.New().Sstore(0, 42).Bytes(), tracing.CodeChangeContractCreation))
	budget := mdgas.MdGas{Execution: 50_000, State: params.StateGasPerStorageSet}
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Target: &authority, Limits: budget},
		{Mode: types.FrameSender, Target: &authority, Limits: budget},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.Len(t, result.FrameReceipts, 3)
	for _, receipt := range result.FrameReceipts {
		require.EqualValues(t, 1, receipt.Status)
	}
	stored, err := ts.GetState(accounts.InternAddress(authority), accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(42), stored.Uint64())
}

func TestFrameTransactionRollsBackSelfDelegation(t *testing.T) {
	authority := common.HexToAddress("0x2000")
	wallet := accounts.InternAddress(common.HexToAddress("0x3000"))
	next := accounts.InternAddress(common.HexToAddress("0x4000"))
	finish := common.HexToAddress("0x5000")
	budget := mdgas.MdGas{Execution: 50_000}
	verify := types.Frame{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}
	call := types.Frame{Mode: types.FrameSender, Target: &authority, Limits: budget}
	batchCall := call
	batchCall.Flags = types.FrameAtomicBatch
	last := types.Frame{Mode: types.FrameSender, Target: &finish, Limits: budget}
	revert := program.New().Push0().Push0().Op(vm.REVERT).Bytes()

	for _, tc := range []struct {
		name         string
		walletEnding []byte
		frames       []types.Frame
		wantStatus   []uint64
	}{
		{"reverted frame", revert, []types.Frame{verify, call, last}, []uint64{1, 0, 1}},
		{"reverted atomic batch", nil, []types.Frame{verify, batchCall, call, last}, []uint64{1, 1, 0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			original := types.AddressToDelegation(wallet)
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeContractCreation))
			require.NoError(t, ts.SetCode(accounts.InternAddress(authority), original, tracing.CodeChangeAuthorization))
			helper := accounts.InternAddress(common.HexToAddress("0x6000"))
			rotate := program.New().Push(next.Value()).Op(vm.SETSELFDELEGATE)
			require.NoError(t, ts.SetCode(helper, rotate.Bytes(), tracing.CodeChangeContractCreation))
			code := program.New().DelegateCall(nil, helper.Value(), 0, 0, 0, 0).AssertEq(1).Append(tc.walletEnding)
			require.NoError(t, ts.SetCode(wallet, code.Bytes(), tracing.CodeChangeContractCreation))
			// A delegation visible to later frames still rolls back with its atomic batch.
			require.NoError(t, ts.SetCode(next, revert, tracing.CodeChangeContractCreation))
			require.NoError(t, ts.SetCode(accounts.InternAddress(finish), []byte{byte(vm.STOP)}, tracing.CodeChangeContractCreation))

			tx.Frames = tc.frames
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.ErrorIs(t, result.Err, vm.ErrExecutionReverted)
			require.Len(t, result.FrameReceipts, len(tc.wantStatus))
			for i, status := range tc.wantStatus {
				require.Equal(t, status, result.FrameReceipts[i].Status, "frame %d", i)
			}
			got, err := ts.GetCode(accounts.InternAddress(authority))
			require.NoError(t, err)
			require.Equal(t, original, got, "the last successful frame must not commit the reverted change")
		})
	}
}

func TestFrameTransactionRequiredFeeOverflow(t *testing.T) {
	evm, tx := frameTestEnv(t)
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	// The largest fee the 128-bit cap allows; the uncapped base fee still overflows the required fee.
	tx.Fees.MaxFee.SetAllOne()
	tx.Fees.MaxFee.Rsh(&tx.Fees.MaxFee, 128)
	evm.Context.BaseFee.SetAllOne()
	_, err := applyFrameTest(t, evm, tx)
	require.ErrorIs(t, err, types.ErrFrameFeeBudget)
}

func TestFrameTransactionContractApproval(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, evm.TransactionState().SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, &tx.SenderAddress, result.Payer)
	require.Equal(t, uint64(107), result.FrameReceipts[0].GasUsed.Execution)
	nonce, err := evm.TransactionState().GetNonce(sender)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)
}

func TestFrameTransactionStaticCallSelfBalance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		depth  int
		revert bool
	}{
		{name: "direct", depth: 1},
		{name: "nested", depth: 3},
		{name: "reverted approval", depth: 2, revert: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			tx.Fees.TipCap.SetUint64(1)
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 50_000}}}
			tx.Fees.MaxFee.SetUint64(tx.GetGasLimit())
			// Calldata length selects the call depth and the initial approval.
			code := program.New().Op(vm.CALLDATASIZE).Push(tc.depth).Op(vm.EQ)
			approveJump := code.Size()
			code.Push(0).Op(vm.JUMPI, vm.SELFBALANCE, vm.POP).
				Push0().Push0().Op(vm.CALLDATASIZE).Push(1).Op(vm.ADD).Push0().Op(vm.ADDRESS, vm.GAS, vm.STATICCALL, vm.POP).
				Op(vm.SELFBALANCE).Push0().Op(vm.MSTORE).
				Op(vm.ADDRESS, vm.BALANCE).Push(32).Op(vm.MSTORE)
			if tc.revert {
				// Revert the inner approval, then approve again in the outermost call.
				code.Op(vm.CALLDATASIZE)
				revertJump := code.Size()
				code.Push(0).Op(vm.JUMPI).Push(types.FrameApproveBoth).Push(64).Push0().Op(vm.APPROVE)
				_, revertPC := code.Jumpdest()
				require.Less(t, revertPC, uint64(256))
				code.Bytes()[revertJump+1] = byte(revertPC)
				code.Push(64).Push0().Op(vm.REVERT)
			} else {
				code.Return(0, 64)
			}
			_, approvePC := code.Jumpdest()
			require.Less(t, approvePC, uint64(256))
			code.Bytes()[approveJump+1] = byte(approvePC)
			code.Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE)
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, evm.TransactionState().SetCode(sender, code.Bytes(), tracing.CodeChangeUnspecified))
			observations := 0
			config := evm.Config()
			config.Tracer = &tracing.Hooks{OnExitV2: func(depth int, output []byte, _ mdgas.MdGasUsage, err error, reverted bool) {
				if len(output) != 64 {
					return
				}
				observations++
				want := uint64(10_000_000) - tx.GetGasLimit()
				if tc.revert && depth == 1 {
					want = 10_000_000
				}
				if tc.revert && depth == 2 {
					require.ErrorIs(t, err, vm.ErrExecutionReverted)
					require.True(t, reverted)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, uint256.NewInt(want), new(uint256.Int).SetBytes(output[32:]), "BALANCE at depth %d", depth)
				require.Equal(t, uint256.NewInt(want), new(uint256.Int).SetBytes(output[:32]), "SELFBALANCE at depth %d", depth)
			}}
			evm.ResetBetweenBlocks(evm.Context, evm.TxContext, evm.TransactionState(), config, evm.ChainRules())
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.Equal(t, tc.depth, observations)
			nonce, err := evm.TransactionState().GetNonce(sender)
			require.NoError(t, err)
			require.Equal(t, uint64(1), nonce)
		})
	}
}

func TestFrameTransactionFeeBudget(t *testing.T) {
	for _, test := range []struct {
		name     string
		headroom uint64
	}{
		{"base fees only", 0},
		{"partial tip", 1_000},
		{"full tip", 100_000},
	} {
		t.Run(test.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			evm.Context.BaseFee.SetUint64(2)
			tx.Fees.TipCap.SetUint64(3)
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, evm.TransactionState().SetCode(sender, program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
			maxGas := tx.GetGasLimit()
			maxFee := maxGas*2 + test.headroom
			tx.Fees.MaxFee.SetUint64(maxFee)
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			maxCost := maxGas*2 + min(3*maxGas, test.headroom)
			baseFeePaid := result.ReceiptGasUsed * 2
			tipPaid := min(3*result.ReceiptGasUsed, maxCost-baseFeePaid)
			balance, err := evm.TransactionState().GetBalance(sender)
			require.NoError(t, err)
			require.Equal(t, uint256.Int{10_000_000 - baseFeePaid - tipPaid}, balance)
			require.Equal(t, uint256.Int{tipPaid}, result.FeeTipped)
			require.Equal(t, uint256.Int{2 + min(3*maxGas, test.headroom)/maxGas}, evm.GasPrice)
		})
	}
}

func TestFrameTransactionRPCNonceCheck(t *testing.T) {
	for _, checkNonce := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkNonce=%t", checkNonce), func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, ts.SetCode(sender, program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetNonce(sender, 5, tracing.NonceChangeUnspecified))
			tx.Nonce = 3
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
			msg, err := tx.AsMessage(types.Signer{}, &evm.Context.BaseFee, evm.ChainRules())
			require.NoError(t, err)
			msg.SetCheckNonce(checkNonce)
			result, err := ApplyMessage(evm, msg, NewGasPool(30_000_000, 0), true, false, nil)
			if checkNonce {
				require.ErrorIs(t, err, ErrNonceTooLow)
				return
			}
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestFrameTransactionRPCFeeChecks(t *testing.T) {
	for _, test := range []struct {
		name      string
		noBaseFee bool
		service   bool
		feeCap    uint64
		wantErr   error
	}{
		{name: "normal validation", wantErr: types.ErrFrameFeeBudget},
		{name: "unpriced call", noBaseFee: true},
		{name: "priced call", noBaseFee: true, feeCap: 1, wantErr: types.ErrFrameFeeBudget},
		{name: "AuRa service transaction", service: true, wantErr: types.ErrTxTypeNotSupported},
	} {
		t.Run(test.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, ts.SetCode(sender, program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
			tx.Fees.MaxFee.SetUint64(test.feeCap)
			blockCtx, config := evm.Context, evm.Config()
			blockCtx.BaseFee.SetUint64(100)
			config.NoBaseFee = test.noBaseFee
			if test.service {
				evm.ChainConfig().Aura = &chain.AuRaConfig{}
			}
			evm.ResetBetweenBlocks(blockCtx, evm.TxContext, ts, config, blockCtx.Rules(evm.ChainConfig()))
			msg, err := tx.AsMessage(types.Signer{}, &evm.Context.BaseFee, evm.ChainRules())
			require.NoError(t, err)
			result, err := ApplyMessage(evm, msg, NewGasPool(30_000_000, 0), true, false, &serviceTxEngine{service: test.service})
			if test.wantErr != nil {
				require.ErrorIs(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.True(t, msg.GasPrice().IsZero())
			balance, err := ts.GetBalance(sender)
			require.NoError(t, err)
			require.Equal(t, uint256.Int{10_000_000}, balance)
		})
	}
}

func TestFrameTransactionInsufficientPayerBalance(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	payer := common.HexToAddress("0x2000")
	payerAddress := accounts.InternAddress(payer)
	require.NoError(t, ts.SetCode(sender, program.New().Push(types.FrameApproveExecution).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(payerAddress, program.New().Push(types.FrameApprovePayment).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	tx.Fees.MaxFee.SetUint64(100_000)
	tx.Fees.TipCap.SetUint64(1)
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &payer, Limits: mdgas.MdGas{Execution: 5_000}},
	}
	_, err := applyFrameTest(t, evm, tx)
	require.ErrorIs(t, err, vm.ErrExecutionReverted)
}

func TestFrameTransactionValueTransfer(t *testing.T) {
	for _, balance := range []uint64{0, 20} {
		t.Run(fmt.Sprintf("balance=%d", balance), func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			target := common.HexToAddress("0x2000")
			require.NoError(t, ts.SetBalance(sender, uint256.Int{balance}, tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetBalance(accounts.InternAddress(target), uint256.Int{1}, tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetCode(sender, program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &target, Value: uint256.Int{10}, Limits: mdgas.MdGas{Execution: 10_000}},
			}
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			if balance < 10 {
				require.ErrorIs(t, result.Err, vm.ErrExecutionReverted)
				return
			}
			require.NoError(t, result.Err)
			got, err := ts.GetBalance(accounts.InternAddress(target))
			require.NoError(t, err)
			require.Equal(t, uint256.Int{11}, got)
			got, err = ts.GetBalance(sender)
			require.NoError(t, err)
			require.Equal(t, uint256.Int{balance - 10}, got)
		})
	}
}

func TestFrameTransactionGasRefund(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	target := common.HexToAddress("0x2000")
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(target), program.New().Sstore(0, 1).Sstore(0, 0).Op(vm.STOP).Bytes(), tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 100_000, State: params.StateGasPerStorageSet}},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.NotZero(t, ts.GetRefund())
	require.NotZero(t, result.GasRefund)
}

func TestFrameTransactionRPCBlobFeeCheck(t *testing.T) {
	for _, test := range []struct {
		name      string
		noBaseFee bool
		maxFee    uint64
		wantError bool
	}{
		{name: "normal validation", wantError: true},
		{name: "unpriced blobs", noBaseFee: true},
		{name: "priced blobs", noBaseFee: true, maxFee: 1, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
			tx.BlobVersionedHashes = []common.Hash{{1}}
			blockCtx, config := evm.Context, evm.Config()
			blockCtx.BlobBaseFee.SetUint64(2)
			tx.Fees.MaxFee.SetUint64(test.maxFee)
			config.NoBaseFee = test.noBaseFee
			evm.ResetBetweenBlocks(blockCtx, evm.TxContext, ts, config, evm.ChainRules())
			result, err := applyFrameTest(t, evm, tx)
			if test.wantError {
				require.ErrorIs(t, err, types.ErrFrameFeeBudget)
				return
			}
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestFrameTransactionTraceGas(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	target := common.HexToAddress("0x2000")
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(target), program.New().Sstore(0, 1).Op(vm.STOP).Bytes(), tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 100_000, State: params.StateGasPerStorageSet}},
	}
	var rootGas mdgas.MdGasUsage
	config := evm.Config()
	config.Tracer = &tracing.Hooks{OnExitV2: func(depth int, _ []byte, gas mdgas.MdGasUsage, _ error, _ bool) {
		if depth == 0 {
			rootGas = gas
		}
	}}
	evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, config, evm.ChainRules())
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.NotZero(t, result.BlockStateGasUsed)
	require.Equal(t, result.ReceiptGasUsed, rootGas.Total())
	require.EqualValues(t, result.BlockStateGasUsed, rootGas.State)
}

func TestFrameTransactionStateBudget(t *testing.T) {
	t.Parallel()
	for _, stateGas := range []uint64{0, params.StateGasPerStorageSet} {
		t.Run(fmt.Sprint(stateGas), func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			target := common.HexToAddress("0x2000")
			addr := accounts.InternAddress(target)
			require.NoError(t, ts.SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(addr, []byte{0x60, 1, 0x5f, 0x55, 0x00}, tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 200_000, State: stateGas}},
			}
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			stored, err := ts.GetState(addr, accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			if stateGas == 0 {
				require.ErrorIs(t, result.Err, vm.ErrOutOfGas)
				require.True(t, stored.IsZero())
				require.Equal(t, uint64(200_000), result.FrameReceipts[1].GasUsed.Execution)
			} else {
				require.NoError(t, result.Err)
				require.Equal(t, uint256.NewInt(1), &stored)
				require.Equal(t, stateGas, result.FrameReceipts[1].GasUsed.State)
				require.Equal(t, stateGas, result.BlockStateGasUsed)
			}
		})
	}
}

func TestFrameTransactionSameFrameRefill(t *testing.T) {
	t.Parallel()
	for _, traced := range []bool{false, true} {
		t.Run(fmt.Sprint(traced), func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			target := common.HexToAddress("0x2000")
			addr := accounts.InternAddress(target)
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(addr, program.New().Sstore(0, 1).Sstore(0, 0).Sstore(1, 1).Op(vm.STOP).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet}},
			}
			var stateCosts []int64
			if traced {
				config := evm.Config()
				config.Tracer = &tracing.Hooks{OnOpcodeV2: func(_ uint64, op byte, _ mdgas.MdGas, cost mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, _ error) {
					if op == byte(vm.SSTORE) {
						stateCosts = append(stateCosts, cost.State)
					}
				}}
				evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, config, evm.ChainRules())
			}
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.EqualValues(t, params.StateGasPerStorageSet, result.FrameReceipts[1].GasUsed.State)
			require.EqualValues(t, params.StateGasPerStorageSet, result.BlockStateGasUsed)
			for key, want := range []uint256.Int{{}, {1}} {
				stored, err := ts.GetState(addr, accounts.InternKey(common.Hash{31: byte(key)}))
				require.NoError(t, err)
				require.Equal(t, want, stored)
			}
			if traced {
				require.Equal(t, []int64{params.StateGasPerStorageSet, -params.StateGasPerStorageSet, params.StateGasPerStorageSet}, stateCosts)
			}
		})
	}
}

func TestFrameTransactionCrossFrameRefill(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"none", "revert", "out of gas"} {
		t.Run(failure, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			target := common.HexToAddress("0x2000")
			addr := accounts.InternAddress(target)
			require.NoError(t, ts.SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
			code := []byte{0x5f, 0x35, 0x5f, 0x55, 0x60, 32, 0x35, 0x60, 11, 0x57, 0, 0x5b}
			wantErr := vm.ErrExecutionReverted
			if failure == "out of gas" {
				code = append(code, program.New().Sstore(1, 1).Bytes()...)
				wantErr = vm.ErrOutOfGas
			} else {
				code = append(code, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT))
			}
			require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
			var clearData []byte
			if failure != "none" {
				clearData = make([]byte, 33)
				clearData[32] = 1
			}
			tx.Frames = []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 200_000, State: params.StateGasPerStorageSet}, Data: []byte{1}},
				{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 200_000}, Data: clearData},
			}
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			if failure != "none" {
				require.ErrorIs(t, result.Err, wantErr)
				require.EqualValues(t, params.StateGasPerStorageSet, result.FrameReceipts[1].GasUsed.State)
			} else {
				require.NoError(t, result.Err)
				require.Zero(t, result.FrameReceipts[1].GasUsed.State)
			}
			require.Zero(t, result.FrameReceipts[2].GasUsed.State)
		})
	}
}

func TestFrameTransactionAtomicBatch(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	target := common.HexToAddress("0x2000")
	failure := common.HexToAddress("0x3000")
	end := common.HexToAddress("0x4000")
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	code := program.New().Sstore(0, 1).Push0().Push0().Op(vm.LOG0).Bytes()
	require.NoError(t, ts.SetCode(accounts.InternAddress(target), code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(failure), []byte{0x5f, 0x5f, 0xfd}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(end), code, tracing.CodeChangeUnspecified))
	budget := mdgas.MdGas{Execution: 20_000, State: params.StateGasPerStorageSet}
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Flags: types.FrameAtomicBatch, Target: &target, Limits: budget},
		{Mode: types.FrameSender, Flags: types.FrameAtomicBatch, Target: &failure, Limits: budget},
		{Mode: types.FrameSender, Target: &target, Limits: budget},
		{Mode: types.FrameSender, Target: &end, Limits: budget},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrExecutionReverted)
	require.Equal(t, []uint64{1, 1, 0, 2, 1}, []uint64{
		result.FrameReceipts[0].Status, result.FrameReceipts[1].Status, result.FrameReceipts[2].Status,
		result.FrameReceipts[3].Status, result.FrameReceipts[4].Status,
	})
	require.Zero(t, result.FrameReceipts[1].GasUsed.State)
	require.Empty(t, result.FrameReceipts[1].Logs)
	require.Zero(t, result.FrameReceipts[3].GasUsed)
	require.EqualValues(t, params.StateGasPerStorageSet, result.BlockStateGasUsed)
	stored, err := ts.GetState(accounts.InternAddress(target), accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.True(t, stored.IsZero())
	require.Len(t, ts.GetRawLogs(ts.TxIndex()), 1)
}

func TestFrameTransactionTransientStorage(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	target := common.HexToAddress("0x2000")
	addr := accounts.InternAddress(target)
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(addr, []byte{0x5f, 0x5c, 0x5f, 0x55, 0x5f, 0x35, 0x5f, 0x5d, 0}, tracing.CodeChangeUnspecified))
	budget := mdgas.MdGas{Execution: 20_000, State: params.StateGasPerStorageSet}
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Target: &target, Limits: budget, Data: []byte{1}},
		{Mode: types.FrameSender, Target: &target, Limits: budget},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Zero(t, result.BlockStateGasUsed)
	stored, err := ts.GetState(addr, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.True(t, stored.IsZero())
}

func signedEcrecoverInput(t testing.TB, key *ecdsa.PrivateKey, digest common.Hash) []byte {
	t.Helper()
	sig, err := crypto.Sign(digest[:], key)
	require.NoError(t, err)
	input := make([]byte, 128)
	copy(input, digest[:])
	input[63] = sig[crypto.RecoveryIDOffset] + 27
	copy(input[64:], sig[:crypto.RecoveryIDOffset])
	return input
}

func TestFrameTransactionEcrecoverVouchLifetime(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := crypto.PubkeyToAddress(key.PublicKey)
	input := signedEcrecoverInput(t, key, common.Hash{})
	slot := crypto.Keccak256(input)

	// Both frames use the same contract to call ECRECOVER and log its exact output.
	reader := common.HexToAddress("0x2000")
	recoverAndLog := program.New().Mstore(input, 0).
		StaticCall(nil, 1, 0, len(input), 0, 32).AssertEq(1).
		Op(vm.RETURNDATASIZE).Push0().Op(vm.LOG0)
	vouchAndCall := program.New().Vouch(slot, 1).Call(nil, reader, 0, 0, 0, 0, 0).AssertEq(1)
	approve := program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(reader), recoverAndLog.Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(signer), vouchAndCall.Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), approve.Bytes(), tracing.CodeChangeUnspecified))

	budget := mdgas.MdGas{Execution: 50_000}
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1000}},
		{Mode: types.FrameSender, Target: &signer, Limits: budget},
		{Mode: types.FrameSender, Target: &reader, Limits: budget},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Len(t, result.FrameReceipts[1].Logs, 1)
	require.EqualValues(t, common.LeftPadBytes(signer[:], 32), result.FrameReceipts[1].Logs[0].Data, "the vouch must apply in the frame that wrote it")
	require.Len(t, result.FrameReceipts[2].Logs, 1)
	require.EqualValues(t, common.LeftPadBytes(signer[:], 32), result.FrameReceipts[2].Logs[0].Data, "the vouch is tx-scoped and must still apply in a later frame")
}

func TestFrameTransactionCodeDepositBudget(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	initCode := program.New().Push(1).Push0().Op(vm.RETURN).Bytes()
	code := program.New().Create2(initCode, 0).Push0().Op(vm.MSTORE).Push(32).Push0().Op(vm.RETURN).Bytes()
	require.NoError(t, ts.SetCode(sender, code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Limits: mdgas.MdGas{Execution: 1_000_000, State: params.StateGasNewAccount}}}
	ctx := ts.NewFrameContext(tx, uint256.Int{})
	evm.FrameContext = ctx
	ret, _, err := evm.ExecuteTransactionFrame()
	require.NoError(t, err)
	require.Equal(t, make([]byte, 32), ret, "code deposit must not spend execution gas when the state budget is empty")
	require.Zero(t, ctx.Receipts[0].GasUsed.State, "failed creation must roll back its account charge")
}

func TestFrameTransactionMakeReceipt(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	receipt := MakeReceipt(uint256.NewInt(1), common.Hash{}, tx, result.ReceiptGasUsed, result, evm.TransactionState(), evm)
	require.Equal(t, result.Payer, receipt.Payer)
	require.Equal(t, result.FrameReceipts, receipt.FrameReceipts)
	require.Zero(t, receipt.ContractAddress)
}

func TestFrameBlockGasLimits(t *testing.T) {
	tx := &types.FrameTransaction{Frames: []types.Frame{{Limits: mdgas.MdGas{Execution: 10_000, State: 50_000}}}}
	limits, err := TransactionGasLimits(tx, true)
	require.NoError(t, err)
	require.Equal(t, mdgas.MdGas{Execution: 22_475, State: 50_000}, limits)
	require.NoError(t, CheckBlockGasInclusion(NewBlockGasPool(22_475, 50_000, 0), limits.Execution, limits.State, 0))
}

func TestFrameTransactionStateFailureIsFatal(t *testing.T) {
	evm, tx := frameTestEnv(t)
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, evm.TransactionState().SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}, {Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: 10_000}, Value: *uint256.NewInt(1)}}
	readErr := errors.New("state read failed")
	evm.Context.CanTransfer = func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return false, readErr }
	_, err := applyFrameTest(t, evm, tx)
	require.ErrorIs(t, err, readErr)
	nonce, err := evm.TransactionState().GetNonce(sender)
	require.NoError(t, err)
	require.Zero(t, nonce)
}

func TestFrameTransactionCancellation(t *testing.T) {
	evm, tx := frameTestEnv(t)
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, evm.TransactionState().SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	evm.Cancel()
	_, err := applyFrameTest(t, evm, tx)
	require.Error(t, err)
}

func TestFrameTransactionFeeSettlement(t *testing.T) {
	t.Parallel()
	// With three frames and empty calldata, intrinsic gas is 12,000 + 3*475 = 13,425.
	// The approvals use 107 and 3,007 gas. Each Sstore emits two PUSH1s.
	for _, test := range []struct {
		name                       string
		code                       []byte
		dataLen                    int
		blob                       bool
		wantBlockGas               mdgas.MdGas
		wantReceiptGas, wantRefund uint64
		wantPayerBalance           uint64
		wantCoinbaseBalance        uint64
		wantBurnBalance            uint64
		wantBlobGas                uint64
	}{
		{
			name: "unused budgets", code: program.New().Op(vm.STOP).Bytes(),
			wantBlockGas: mdgas.MdGas{Execution: 19_539}, wantReceiptGas: 19_539,
			wantPayerBalance: 9_902_305, wantCoinbaseBalance: 58_617, wantBurnBalance: 39_078,
		},
		{
			name: "capped storage refund", code: program.New().Sstore(0, 1).Sstore(0, 0).Op(vm.STOP).Bytes(),
			wantBlockGas: mdgas.MdGas{Execution: 31_751}, wantReceiptGas: 25_401, wantRefund: 6_350,
			wantPayerBalance: 9_872_995, wantCoinbaseBalance: 76_203, wantBurnBalance: 50_802,
		},
		{
			name: "encoded frame floor plus state gas", dataLen: 512,
			code:         program.New().Sstore(0, 1).Sstore(0, 0).Sstore(1, 1).Op(vm.STOP).Bytes(),
			wantBlockGas: mdgas.MdGas{Execution: 49_952, State: 97_920}, wantReceiptGas: 147_872, wantRefund: 10_000,
			wantPayerBalance: 9_260_640, wantCoinbaseBalance: 443_616, wantBurnBalance: 295_744,
		},
		{
			name: "blob fee survives storage refund", blob: true,
			code:         program.New().Sstore(0, 1).Sstore(0, 0).Op(vm.STOP).Bytes(),
			wantBlockGas: mdgas.MdGas{Execution: 31_751}, wantReceiptGas: 25_401, wantRefund: 6_350,
			wantPayerBalance: 8_955_491, wantCoinbaseBalance: 76_203, wantBurnBalance: 50_802, wantBlobGas: 131_072,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			payer, target := common.HexToAddress("0x2000"), common.HexToAddress("0x3000")
			coinbase, burn := common.HexToAddress("0x4000"), common.HexToAddress("0x5000")
			require.NoError(t, ts.SetBalance(accounts.InternAddress(payer), uint256.Int{10_000_000}, tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetCode(sender, program.New().Push(types.FrameApproveExecution).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(accounts.InternAddress(payer), program.New().Push(types.FrameApprovePayment).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(accounts.InternAddress(target), test.code, tracing.CodeChangeUnspecified))
			evm.ChainConfig().BurntContract = map[string]common.Address{"0": burn}
			blockCtx, config := evm.Context, evm.Config()
			blockCtx.BaseFee.SetUint64(2)
			blockCtx.BlobBaseFee.SetUint64(7)
			blockCtx.Coinbase = accounts.InternAddress(coinbase)
			config.NoBaseFee = false
			evm.ResetBetweenBlocks(blockCtx, evm.TxContext, ts, config, evm.ChainRules())
			tx.Fees.TipCap.SetUint64(3)
			tx.Frames = []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &payer, Limits: mdgas.MdGas{Execution: 5_000}},
				{Mode: types.FrameSender, Target: &target, Data: make([]byte, test.dataLen), Limits: mdgas.MdGas{Execution: 100_000, State: 200_000}},
			}
			if test.blob {
				tx.BlobVersionedHashes = []common.Hash{{1}}
			}
			tx.Fees.MaxFee.SetUint64(tx.GetGasLimit()*11 + tx.GetBlobGas()*13)
			msg, err := tx.AsMessage(types.Signer{}, &evm.Context.BaseFee, evm.ChainRules())
			require.NoError(t, err)
			const blockGas, blockBlobGas = 30_000_000, 262_144
			gp := NewGasPool(blockGas, blockBlobGas)
			result, err := ApplyMessage(evm, msg, gp, true, false, nil)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.Equal(t, &payer, result.Payer)
			require.Equal(t, test.wantReceiptGas, result.ReceiptGasUsed)
			require.Equal(t, test.wantRefund, result.GasRefund)
			require.Equal(t, test.wantBlockGas.Execution, result.BlockExecutionGasUsed)
			require.Equal(t, test.wantBlockGas.State, result.BlockStateGasUsed)
			require.Equal(t, test.wantBlockGas.Total(), result.MaxGasUsed)
			require.Equal(t, blockGas-test.wantBlockGas.Execution, gp.ExecutionGasAvailable())
			require.Equal(t, blockGas-test.wantBlockGas.State, gp.StateGasAvailable())
			require.Equal(t, blockBlobGas-test.wantBlobGas, gp.BlobGas())
			for _, account := range []struct {
				address common.Address
				balance uint64
			}{
				{tx.SenderAddress, 10_000_000},
				{payer, test.wantPayerBalance},
				{coinbase, test.wantCoinbaseBalance},
				{burn, test.wantBurnBalance},
			} {
				balance, err := ts.GetBalance(accounts.InternAddress(account.address))
				require.NoError(t, err)
				require.Equal(t, uint256.Int{account.balance}, balance, "balance of %s", account.address)
			}
		})
	}
}

func TestFrameTransactionFeeSettlementHook(t *testing.T) {
	evm, tx := frameTestEnv(t)
	sender := accounts.InternAddress(tx.SenderAddress)
	burn := common.Address{9}
	evm.ChainConfig().BurntContract = map[string]common.Address{"0": burn}
	evm.Context.BaseFee.SetUint64(1)
	tx.Fees.TipCap.SetUint64(1)
	require.NoError(t, evm.TransactionState().SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit() * 3)
	called := false
	evm.Context.PostApplyMessage = func(_ evmtypes.TransactionState, from, _ accounts.Address, _ *evmtypes.ExecutionResult, _ *chain.Rules) {
		called = true
		require.Equal(t, sender, from)
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.True(t, called)
	balance, err := evm.TransactionState().GetBalance(accounts.InternAddress(burn))
	require.NoError(t, err)
	require.Equal(t, result.ReceiptGasUsed, balance.Uint64())
	balance, err = evm.TransactionState().GetBalance(sender)
	require.NoError(t, err)
	require.Equal(t, 10_000_000-result.ReceiptGasUsed*2, balance.Uint64())
}

type frameStorageFailure struct {
	state.StateReader
	err error
}

func (r frameStorageFailure) ReadAccountStorage(accounts.Address, accounts.StorageKey) (uint256.Int, bool, error) {
	return uint256.Int{}, false, r.err
}

func TestFrameTransactionOpcodeStateFailureIsFatal(t *testing.T) {
	evm, tx := frameTestEnv(t)
	readErr := errors.New("storage read failed")
	ts := state.New(frameStorageFailure{state.NewNoopReader(), readErr})
	defer ts.Close()
	evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, evm.Config(), evm.ChainRules())
	sender := accounts.InternAddress(tx.SenderAddress)
	target := common.HexToAddress("0x2000")
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(target), []byte{0x5f, 0x54}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}, {Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 10_000}}}
	_, err := applyFrameTest(t, evm, tx)
	require.ErrorIs(t, err, readErr)
}

// The trace index records the same addresses as an enter hook, including the native proof,
// default EOA verification, a skipped frame and a frame that fails before its EVM call.
func TestFrameTransactionRecordsTraceAddresses(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	failure, skipped, starved := common.HexToAddress("0x3000"), common.HexToAddress("0x4000"), common.HexToAddress("0x5000")
	run := func(hooks *tracing.Hooks) (froms, tos map[accounts.Address]struct{}) {
		evm, tx := frameTestEnv(t)
		ts := evm.TransactionState()
		tx.SenderAddress = sender
		require.NoError(t, ts.SetBalance(accounts.InternAddress(sender), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetCode(accounts.InternAddress(failure), []byte{0x5f, 0x5f, 0xfd}, tracing.CodeChangeUnspecified))
		tx.Frames = []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
			{Mode: types.FrameSender, Flags: types.FrameAtomicBatch, Target: &failure, Limits: mdgas.MdGas{Execution: 10_000}},
			{Mode: types.FrameSender, Target: &skipped, Limits: mdgas.MdGas{Execution: 10_000}},
			{Mode: types.FrameSender, Target: &starved, Limits: mdgas.MdGas{Execution: 1}},
		}
		prependSenderProof(t, tx, key)
		config := evm.Config()
		config.Tracer = hooks
		evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, config, evm.ChainRules())
		evm.RecordTraceAddresses()
		result, err := applyFrameTest(t, evm, tx)
		require.NoError(t, err)
		statuses := make([]uint64, len(result.FrameReceipts))
		for i, receipt := range result.FrameReceipts {
			statuses[i] = receipt.Status
		}
		require.Equal(t, []uint64{1, 1, 0, 2, 0}, statuses)
		return evm.TakeTraceAddresses()
	}
	froms, tos := map[accounts.Address]struct{}{}, map[accounts.Address]struct{}{}
	withHooksFroms, withHooksTos := run(&tracing.Hooks{OnEnterV2: func(_ int, _ byte, from, to accounts.Address, _ bool, _ []byte, _ mdgas.MdGas, _ uint256.Int, _ []byte) {
		froms[from], tos[to] = struct{}{}, struct{}{}
	}})
	for _, a := range []accounts.Address{vm.FrameEntryPoint, accounts.InternAddress(types.FrameSecp256k1Verifier), accounts.InternAddress(sender), accounts.InternAddress(failure), accounts.InternAddress(skipped), accounts.InternAddress(starved)} {
		require.Contains(t, tos, a)
	}
	require.Equal(t, froms, withHooksFroms)
	require.Equal(t, tos, withHooksTos)
	withoutHooksFroms, withoutHooksTos := run(nil)
	require.Equal(t, froms, withoutHooksFroms)
	require.Equal(t, tos, withoutHooksTos)
}

func prependSenderProof(t *testing.T, tx *types.FrameTransaction, key *ecdsa.PrivateKey) {
	t.Helper()
	claim := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: hb(common.BytesToHash(tx.SenderAddress[:]))}
	proof := claim.ProofFrame(make([]byte, crypto.SignatureLength), 3_100)
	tx.Frames = append([]types.Frame{proof}, tx.Frames...)
	hash := tx.SigningHash(nil)
	sig, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	witness := tx.Frames[0].Data[types.FrameClaim32Size:]
	witness[0] = sig[crypto.RecoveryIDOffset]
	copy(witness[1:], sig[:crypto.RecoveryIDOffset])
}

func TestFrameTransactionGasOnlyTracerSeesFramesWithoutCall(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	starved := common.HexToAddress("0x5000")
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	tx.SenderAddress = sender
	require.NoError(t, ts.SetBalance(accounts.InternAddress(sender), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
		{Mode: types.FrameSender, Target: &starved, Limits: mdgas.MdGas{Execution: 1}},
		{Mode: types.FrameSender, Data: setDelegateInput(starved), Limits: mdgas.MdGas{Execution: 9_100, State: params.StateGasAuthBase}},
	}
	prependSenderProof(t, tx, key)
	type change struct {
		old, new uint64
		reason   tracing.GasChangeReason
	}
	var changes []change
	config := evm.Config()
	config.Tracer = &tracing.Hooks{OnGasChange: func(old, new uint64, reason tracing.GasChangeReason) {
		changes = append(changes, change{old, new, reason})
	}}
	evm.ResetBetweenBlocks(evm.Context, evm.TxContext, ts, config, evm.ChainRules())
	_, err = applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.Contains(t, changes, change{3_100, 3_000, tracing.GasChangeCallFrameEntry})
	require.Contains(t, changes, change{3_000, 0, tracing.GasChangeCallProof})
	require.Contains(t, changes, change{0, 100, tracing.GasChangeCallInitialBalance})
	require.Contains(t, changes, change{100, 0, tracing.GasChangeCallFrameEntry})
	require.Contains(t, changes, change{0, 1, tracing.GasChangeCallInitialBalance})
	require.Contains(t, changes, change{1, 0, tracing.GasChangeCallFailedExecution})
	require.Contains(t, changes, change{9_000, 0, tracing.GasChangeCallCodeStorage})
}

func TestKeyedAccountSetDelegate(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	verifier, key := common.HexToAddress("0x9999"), bytes.Repeat([]byte{7}, 32)
	wallet := common.HexToAddress("0x2222")
	setKeyedAccount(t, ts, sender, verifier, key)
	const entryGas = 100
	execution := entryGas + 2*params.ColdStorageAccessCostEIP8038 + params.AccountWriteCostEIP8038
	tx.Frames = []types.Frame{{Mode: types.FrameSender, Data: setDelegateInput(wallet), Limits: mdgas.MdGas{Execution: execution}}}
	ts.AddAddressToAccessList(sender)
	ctx := ts.NewFrameContext(tx, uint256.Int{})
	evm.FrameContext = ctx
	ctx.SenderApproved = true
	hash := ctx.SigningHash()
	ctx.RecordClaim(verifier, types.ClaimBytesRaw(key, hash[:]))
	_, left, err := evm.ExecuteTransactionFrame()
	require.NoError(t, err, "replacing the indicator of a keyed account charges no state gas")
	require.Zero(t, left)
	code, err := ts.GetCode(sender)
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(accounts.InternAddress(wallet)), code)
}

func TestFrameAtKeyedAccountLoadsNothingFromDefaultAccount(t *testing.T) {
	keyed, caller := common.HexToAddress("0x2000"), common.HexToAddress("0x3000")
	defaultAccount := accounts.InternAddress(types.FrameDefaultAccount)
	for _, tc := range []struct {
		name       string
		mode       uint8
		target     common.Address
		gas        uint64
		wantLoaded bool
	}{
		{name: "DEFAULT frame", mode: types.FrameDefault, target: keyed, gas: params.ColdAccountAccessCostEIP8038},
		{name: "SENDER frame", mode: types.FrameSender, target: keyed, gas: params.ColdAccountAccessCostEIP8038},
		{name: "call from a contract", mode: types.FrameSender, target: caller, gas: 50_000, wantLoaded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			setKeyedAccount(t, ts, accounts.InternAddress(keyed), common.HexToAddress("0x9999"), bytes.Repeat([]byte{7}, 32))
			require.NoError(t, ts.SetCode(accounts.InternAddress(caller), program.New().Call(nil, keyed, 0, 0, 0, 0, 0).Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: tc.mode, Target: &tc.target, Limits: mdgas.MdGas{Execution: tc.gas}}}
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			ctx.SenderApproved = true
			_, _, err := evm.ExecuteTransactionFrame()
			require.NoError(t, err)
			require.Equal(t, tc.wantLoaded, ts.AddressInAccessList(defaultAccount))
			reads := ts.Reads()
			_, codeRead := reads.GetCode(defaultAccount)
			require.Equal(t, tc.wantLoaded, codeRead)
		})
	}
}

func TestCallOutsideFrameLoadsDelegateOfKeyedAccount(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	keyed := accounts.InternAddress(common.HexToAddress("0x2000"))
	setKeyedAccount(t, ts, keyed, common.HexToAddress("0x9999"), bytes.Repeat([]byte{7}, 32))
	_, _, _, err := evm.Call(accounts.InternAddress(tx.SenderAddress), keyed, nil, mdgas.MdGas{Execution: 50_000}, uint256.Int{}, false)
	require.NoError(t, err)
	reads := ts.Reads()
	_, codeRead := reads.GetCode(accounts.InternAddress(types.FrameDefaultAccount))
	require.True(t, codeRead)
}

func TestKeyedAccountVerification(t *testing.T) {
	const entryGas = 100
	coldSload := params.ColdStorageAccessCostEIP8038
	contractVerifier := common.HexToAddress("0x9999")
	key := func(n int) []byte { return bytes.Repeat([]byte{7}, n) }
	for _, tc := range []struct {
		name       string
		verifier   common.Address
		stored     []byte // key in the account's storage
		claimed    []byte // key of the recorded claim; nil records a secp256k1 claim for the address
		wide       bool   // the claim's msg is the 40-byte signature hash
		code       []byte
		gas        uint64
		wantErr    error
		wantSloads uint64
	}{
		{name: "32-byte key", verifier: types.FrameSecp256k1Verifier, stored: key(32), claimed: key(32), wantSloads: 2},
		{name: "leanSPHINCS key and wide hash", verifier: types.FrameLeanSphincsVerifier, stored: key(40), claimed: key(40), wide: true, wantSloads: 2},
		{name: "43-byte key fits two words", verifier: contractVerifier, stored: key(43), claimed: key(43), wantSloads: 2},
		{name: "44-byte key needs three words", verifier: contractVerifier, stored: key(44), claimed: key(44), wantSloads: 3},
		{name: "64-byte key", verifier: contractVerifier, stored: key(64), claimed: key(64), wantSloads: 3},
		{name: "claim for another key", verifier: contractVerifier, stored: key(32), claimed: key(33), wantErr: vm.ErrExecutionReverted, wantSloads: 2},
		{name: "ECDSA key is off", verifier: contractVerifier, stored: key(32), wantErr: vm.ErrExecutionReverted, wantSloads: 2},
		{name: "stored key too short", verifier: contractVerifier, stored: key(31), claimed: key(31), wantErr: vm.ErrExecutionReverted, wantSloads: 2},
		{name: "stored key too long", verifier: contractVerifier, stored: key(65), claimed: key(65), wantErr: vm.ErrExecutionReverted, wantSloads: 2},
		{name: "no stored key", verifier: common.Address{}, wantErr: vm.ErrExecutionReverted, wantSloads: 2},
		{name: "gas below the key reads", verifier: contractVerifier, stored: key(44), claimed: key(44), gas: entryGas + 3*coldSload - 1, wantErr: vm.ErrOutOfGas},
		{
			name: "EIP-7702 delegation to the default account", verifier: contractVerifier, stored: key(32), claimed: key(32),
			code: types.AddressToDelegation(accounts.InternAddress(types.FrameDefaultAccount)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			setKeyedAccount(t, ts, sender, tc.verifier, tc.stored)
			if tc.code != nil {
				require.NoError(t, ts.SetCode(sender, tc.code, tracing.CodeChangeUnspecified))
			}
			gas := tc.gas
			if gas == 0 {
				gas = 50_000
			}
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: gas}}}
			ts.AddAddressToAccessList(sender)
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			wide := ctx.SigHash40()
			msg := wide[:32]
			if tc.wide {
				msg = wide[:]
			}
			if tc.claimed != nil {
				ctx.RecordClaim(tc.verifier, types.ClaimBytesRaw(tc.claimed, msg))
			} else {
				address := tx.SenderAddress.Hash()
				ctx.RecordClaim(types.FrameSecp256k1Verifier, types.ClaimBytesRaw(address[:], msg))
			}
			_, left, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, tc.wantErr)
			// An EIP-7702 delegation runs the empty code at the default account, which does not call APPROVE.
			require.Equal(t, tc.wantErr == nil && tc.code == nil, ctx.SenderApproved)
			if errors.Is(tc.wantErr, vm.ErrOutOfGas) {
				require.Zero(t, left)
			} else if tc.code == nil {
				require.Equal(t, gas-entryGas-tc.wantSloads*coldSload, left)
			}
		})
	}
}

func TestDefaultSetKey(t *testing.T) {
	const entryGas = 100
	const indicatorGas = 9000
	coldSload := params.ColdStorageAccessCostEIP8038
	warmRead := params.WarmStorageReadCostEIP2929
	slotWrite := params.StorageWriteCostEIP8038
	newVerifier := types.FrameLeanSphincsVerifier
	oldVerifier := common.HexToAddress("0x9999")
	key := func(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }
	oldKey, newKey := key(5, 32), key(7, 40)

	for _, tc := range []struct {
		name          string
		keyed         bool   // the sender is a keyed account under oldVerifier and oldKey
		empty         bool   // the sender has no balance, nonce or code
		data          []byte // nil means set-key to newVerifier and newKey
		newKey        []byte
		noCurrentKey  bool // no claim for the current key
		noNewKey      bool // no claim for the new key
		budget        mdgas.MdGas
		wantErr       error
		wantCause     string
		wantExecution uint64 // execution gas the frame spends
		wantState     uint64
	}{
		{
			name:          "account without code becomes keyed",
			wantExecution: entryGas + indicatorGas + 2*(coldSload+slotWrite),
			wantState:     params.StateGasAuthBase + 2*params.StateGasPerStorageSet,
		},
		{
			name: "empty account becomes keyed", empty: true,
			wantExecution: entryGas + indicatorGas + 2*(coldSload+slotWrite),
			wantState:     params.StateGasNewAccount + params.StateGasAuthBase + 2*params.StateGasPerStorageSet,
		},
		// The old key is written in this transaction, so replacing a word is a
		// dirty SSTORE: it pays the warm access only.
		{
			name: "keyed account replaces its key", keyed: true,
			wantExecution: entryGas + 2*coldSload + 2*warmRead,
		},
		{
			name: "longer key takes a third word", keyed: true, newKey: key(7, 44),
			wantExecution: entryGas + 2*coldSload + 2*warmRead + coldSload + slotWrite,
			wantState:     params.StateGasPerStorageSet,
		},
		{name: "new key is not proven", noNewKey: true, wantErr: vm.ErrExecutionReverted, wantExecution: entryGas},
		{name: "current key is not proven", noCurrentKey: true, wantErr: vm.ErrExecutionReverted, wantExecution: entryGas},
		{name: "current stored key is not proven", keyed: true, noCurrentKey: true, wantErr: vm.ErrExecutionReverted, wantExecution: entryGas + 2*coldSload},
		{name: "key of 31 bytes", data: setKeyInput(newVerifier, key(7, 31)), wantErr: vm.ErrExecutionReverted, wantExecution: entryGas},
		{name: "key of 65 bytes", data: setKeyInput(newVerifier, key(7, 65)), wantErr: vm.ErrExecutionReverted, wantExecution: entryGas},
		{
			name:    "execution gas below the second key word",
			budget:  mdgas.MdGas{Execution: entryGas + indicatorGas + 2*(coldSload+slotWrite) - 1, State: 1_000_000},
			wantErr: vm.ErrOutOfGas,
		},
		{
			name:    "state gas below the second key word",
			budget:  mdgas.MdGas{Execution: 100_000, State: params.StateGasAuthBase + 2*params.StateGasPerStorageSet - 1},
			wantErr: vm.ErrOutOfGas,
		},
		{
			name: "execution gas at the SSTORE sentry", keyed: true,
			budget:  mdgas.MdGas{Execution: entryGas + 2*coldSload + params.SstoreSentryGasEIP2200, State: 1_000_000},
			wantErr: vm.ErrOutOfGas, wantCause: "reentrancy sentry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			if tc.keyed {
				setKeyedAccount(t, ts, sender, oldVerifier, oldKey)
			}
			if tc.empty {
				require.NoError(t, ts.SetBalance(sender, uint256.Int{}, tracing.BalanceChangeUnspecified))
			}
			wantKey := newKey
			if tc.newKey != nil {
				wantKey = tc.newKey
			}
			data := tc.data
			if data == nil {
				data = setKeyInput(newVerifier, wantKey)
			}
			budget := tc.budget
			if budget == (mdgas.MdGas{}) {
				budget = mdgas.MdGas{Execution: 100_000, State: 1_000_000}
			}
			tx.Frames = []types.Frame{{Mode: types.FrameSender, Data: data, Limits: budget}}
			ts.AddAddressToAccessList(sender)
			ctx := ts.NewFrameContext(tx, uint256.Int{})
			evm.FrameContext = ctx
			ctx.SenderApproved = true
			hash := ctx.SigningHash()
			if !tc.noCurrentKey {
				if tc.keyed {
					ctx.RecordClaim(oldVerifier, types.ClaimBytesRaw(oldKey, hash[:]))
				} else {
					address := tx.SenderAddress.Hash()
					ctx.RecordClaim(types.FrameSecp256k1Verifier, types.ClaimBytesRaw(address[:], hash[:]))
				}
			}
			if !tc.noNewKey {
				ctx.RecordClaim(newVerifier, types.ClaimBytesRaw(wantKey, hash[:]))
			}
			snapshot := ts.PushSnapshot()
			out, left, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantCause != "" {
				require.ErrorContains(t, err, tc.wantCause)
			}
			require.Empty(t, out)
			if tc.wantErr != nil {
				ts.RevertToSnapshot(snapshot, err)
			}
			ts.PopSnapshot(snapshot)
			if errors.Is(tc.wantErr, vm.ErrOutOfGas) {
				require.Zero(t, left)
			} else {
				require.Equal(t, budget.Execution-tc.wantExecution, left)
				require.Equal(t, budget.State-tc.wantState, ctx.StateGasLeft())
			}
			code, err := ts.GetCode(sender)
			require.NoError(t, err)
			wantVerifier, wantStored := newVerifier, wantKey
			if tc.wantErr != nil {
				wantVerifier, wantStored = oldVerifier, oldKey
				if !tc.keyed {
					require.Empty(t, code)
					return
				}
			}
			require.Equal(t, types.FrameKeyedAccountCode, code)
			for i, want := range types.EncodeFrameAccountKey(wantVerifier, wantStored) {
				got, err := ts.GetState(sender, types.FrameKeySlot(i))
				require.NoError(t, err)
				require.Equal(t, want, got, "key word %d", i)
			}
		})
	}
}

func TestFrameApproveHaltsInStaticCallOutsideVerify(t *testing.T) {
	t.Parallel()
	const innerGas = 5_000
	// With calldata the code calls APPROVE; without, it calls itself with STATICCALL.
	code := program.New().Op(vm.CALLDATASIZE)
	approveJump := code.Size()
	code.Push(0).Op(vm.JUMPI).
		Push0().Push0().Push(1).Push0().Op(vm.ADDRESS).Push(innerGas).Op(vm.STATICCALL, vm.STOP)
	_, approvePC := code.Jumpdest()
	code.Bytes()[approveJump+1] = byte(approvePC)
	code.Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE)
	for _, tc := range []struct {
		name     string
		mode     uint8
		wantHalt bool
	}{
		{"default frame", types.FrameDefault, true},
		{"verify frame", types.FrameVerify, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, evm.TransactionState().SetCode(sender, code.Bytes(), tracing.CodeChangeUnspecified))
			var innerErr error
			config := evm.Config()
			config.Tracer = &tracing.Hooks{OnExitV2: func(depth int, _ []byte, _ mdgas.MdGasUsage, err error, _ bool) {
				if depth == 2 {
					innerErr = err
				}
			}}
			evm.ResetBetweenBlocks(evm.Context, evm.TxContext, evm.TransactionState(), config, evm.ChainRules())
			tx.Frames = []types.Frame{{Mode: tc.mode, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 50_000}}}
			_, err := applyFrameTest(t, evm, tx)
			if tc.wantHalt {
				require.ErrorIs(t, innerErr, vm.ErrWriteProtection)
				require.Error(t, err)
			} else {
				require.NoError(t, innerErr)
				require.NoError(t, err)
			}
		})
	}
}

func TestMixedSignatureProofs(t *testing.T) {
	// The EIP's mixed-signature vector proves a secp256k1 claim over the 32-byte signature
	// hash and a 160-bit leanSPHINCS claim over the 40-byte one, then lets the sender's
	// code approve if both claims hold.
	data, err := os.ReadFile("../types/testdata/frame-mixed-signatures.json")
	require.NoError(t, err)
	var vector struct {
		RawTransaction hexutil.Bytes
		ResolvedClaims []hexutil.Bytes
	}
	require.NoError(t, json.Unmarshal(data, &vector))
	decoded, err := types.DecodeTransaction(vector.RawTransaction)
	require.NoError(t, err)
	tx := decoded.(*types.FrameTransaction)
	require.Equal(t, types.FrameLeanSphincsVerifier, *tx.Frames[1].Target)

	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	cfg.ChainID = &tx.ChainID
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	evm := newTestEVM(ts, cfg, 30_000_000)
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, ts.SetNonce(sender, tx.Nonce, tracing.NonceChangeUnspecified))
	require.NoError(t, ts.SetBalance(sender, *new(uint256.Int).Lsh(uint256.NewInt(1), 100), tracing.BalanceChangeUnspecified))
	authorize := program.New()
	for i, claim := range vector.ResolvedClaims {
		authorize.Mstore(claim, 0).Push(len(claim)).Push0().Push(*tx.Frames[i].Target).Op(vm.HASCLAIM).AssertEq(1)
	}
	authorize.Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE)
	require.NoError(t, ts.SetCode(sender, authorize.Bytes(), tracing.CodeChangeUnspecified))

	validation, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.NotContains(t, validation.Dependencies, types.FrameLeanSphincsVerifier)
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	for i := range 3 {
		require.EqualValues(t, types.ReceiptStatusSuccessful, result.FrameReceipts[i].Status, "frame %d", i)
	}
	require.Equal(t, tx.Frames[1].Limits, result.FrameReceipts[1].GasUsed)

	// The proof bytes are not signed: changing one invalidates only the leanSPHINCS proof.
	// The claim and the proof length are signed, so changing either invalidates both proofs.
	lean := &tx.Frames[1]
	for _, tc := range []struct {
		offset int
		frame  string
	}{
		{2 + 2*leansphincs.MessageSize, "verification frame 1"},
		{len(lean.Data) - 1, "verification frame 1"},
		{2, "verification frame 0"},
		{2 + 2*leansphincs.MessageSize - 1, "verification frame 0"},
	} {
		lean.Data[tc.offset] ^= 1
		require.ErrorContains(t, tx.Validate(), tc.frame+" failed: invalid native proof", "byte %d", tc.offset)
		lean.Data[tc.offset] ^= 1
	}
	require.NoError(t, tx.Validate())

	// A cached proof must not authorize a shorter or longer one. A literal msg keeps the
	// claim independent of the signature hash, so only the proof length changes.
	claim := vector.ResolvedClaims[1]
	literal := &types.FrameTransaction{ChainID: tx.ChainID, Frames: []types.Frame{*lean}}
	literal.Frames[0].Data = append(slices.Clone(claim), lean.Data[len(claim):]...)
	require.NoError(t, literal.Validate())
	full := literal.Frames[0].Data
	for _, changed := range [][]byte{full[:len(full)-1], append(slices.Clone(full), 0)} {
		literal.Frames[0].Data = changed
		require.ErrorContains(t, literal.Validate(), "verification frame 0 failed: invalid native proof", "length %d", len(changed))
	}

	// The verifier needs its full cost after the access charge, checked before verification.
	short := &types.FrameTransaction{ChainID: tx.ChainID, Frames: []types.Frame{*lean}}
	short.Frames[0].Limits.Execution = params.WarmStorageReadCostEIP2929 + params.LeanSphincsVerifyGas - 1
	require.ErrorContains(t, short.Validate(), "verification frame 0 failed: insufficient execution gas")
	short.Frames[0].Limits.Execution++
	require.ErrorContains(t, short.Validate(), "verification frame 0 failed: invalid native proof")
}
