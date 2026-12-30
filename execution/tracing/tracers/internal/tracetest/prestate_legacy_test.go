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
	"crypto/ecdsa"
	"encoding/json"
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
)

func TestPrestateTracerLegacyReadsSenderAndRecipientBeforeTheTx(t *testing.T) {
	senderKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	recipientKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(senderKey.PublicKey))
	recipient := accounts.InternAddress(crypto.PubkeyToAddress(recipientKey.PublicKey))
	contract := accounts.InternAddress(common.HexToAddress("0x8000"))
	delegate := common.HexToAddress("0x7000")
	chainID := *chain.AllProtocolChanges.ChainID
	sign := func(t *testing.T, key *ecdsa.PrivateKey, nonce uint64) types.Authorization {
		t.Helper()
		auth, err := types.SignAuthorization(key, chainID, delegate, nonce)
		require.NoError(t, err)
		return auth
	}
	setCodeTx := func(to accounts.Address, auths ...types.Authorization) types.Transaction {
		toValue := to.Value()
		return &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 5, GasLimit: 1_000_000, To: &toValue}, ChainID: chainID,
			TipCap: *uint256.NewInt(10), FeeCap: *uint256.NewInt(10),
		}, Authorizations: auths}
	}
	legacyTx := func(to accounts.Address, value uint64) types.Transaction {
		return types.NewTransaction(5, to.Value(), uint256.NewInt(value), 1_000_000, uint256.NewInt(10), nil)
	}

	frameTx := func(target accounts.Address) func(t *testing.T) types.Transaction {
		return func(t *testing.T) types.Transaction {
			to := target.Value()
			return &types.FrameTransaction{ChainID: chainID, SenderAddress: sender.Value(), Nonce: 5, Frames: []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &to, Value: *uint256.NewInt(1000), Limits: mdgas.MdGas{Execution: 50_000, State: params.StateGasNewAccount}},
			}}
		}
	}
	approveCode := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetCode(sender, program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	}

	setDelegateCode := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetCode(accounts.InternAddress(delegate), []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	}
	delegateRecipient := func(t *testing.T, ts *state.TransactionState) {
		setDelegateCode(t, ts)
		require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
	}
	recipientSignsAt3 := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetNonce(recipient, 3, tracing.NonceChangeUnspecified))
		setDelegateCode(t, ts)
	}
	created := accounts.InternAddress(types.CreateAddress(sender.Value(), 5))
	cancun := chain.AllProtocolChanges.Copy()
	cancun.PragueTime, cancun.OsakaTime, cancun.AmsterdamTime = nil, nil, nil
	verifier := accounts.InternAddress(types.FrameSecp256k1Verifier)

	for _, tt := range []struct {
		name   string
		code   []byte // the code of contract
		setup  func(t *testing.T, ts *state.TransactionState)
		tx     func(t *testing.T) types.Transaction
		read   []accounts.Address
		sload  []accounts.Address // accounts whose slot 0 the tx reads
		absent []accounts.Address
		fails  bool
		config *chain.Config // Bogota when nil
	}{
		{
			name:  "a call with value reverts",
			code:  []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)},
			tx:    func(t *testing.T) types.Transaction { return legacyTx(contract, 1000) },
			read:  []accounts.Address{sender, contract},
			fails: true,
		},
		{
			name: "a contract reads the sender's balance",
			code: []byte{byte(vm.CALLER), byte(vm.BALANCE), byte(vm.POP), byte(vm.STOP)},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 1000) },
			read: []accounts.Address{sender, contract},
		},
		{
			name: "the sender sends value to itself",
			tx:   func(t *testing.T) types.Transaction { return legacyTx(sender, 1000) },
			read: []accounts.Address{sender},
		},
		{
			name: "the recipient signs an authorization",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetNonce(recipient, 3, tracing.NonceChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 3)) },
			read: []accounts.Address{sender, recipient},
		},
		{
			name:  "a frame sends value to a contract",
			code:  []byte{byte(vm.STOP)},
			setup: approveCode,
			tx:    frameTx(contract),
			read:  []accounts.Address{sender, contract},
		},
		{
			name:  "a frame sends value to an account without code",
			setup: approveCode,
			tx:    frameTx(recipient),
			read:  []accounts.Address{sender, recipient},
		},
		{
			name:  "a call to a delegated account",
			setup: delegateRecipient,
			tx:    func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:  []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			sload: []accounts.Address{recipient},
		},
		{
			name: "a call to an account delegated to a funded account without code",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(accounts.InternAddress(delegate), *uint256.NewInt(9), tracing.BalanceChangeUnspecified))
				require.NoError(t, ts.SetNonce(accounts.InternAddress(delegate), 2, tracing.NonceChangeUnspecified))
				require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read: []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
		},
		{
			name: "an ECDSA-disabled delegation before Bogota is code, not a delegation",
			setup: func(t *testing.T, ts *state.TransactionState) {
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(recipient, types.AddressToECDSADisabledDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the EVM runs the marker as code
			config: chain.AllProtocolChanges,
		},
		{
			name:   "a delegation before Prague is code, not a delegation",
			setup:  delegateRecipient,
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the EVM runs the designator as code
			config: cancun,
		},
		{
			name:  "a failed charge for the delegate's access runs no delegate",
			setup: delegateRecipient,
			tx: func(t *testing.T) types.Transaction {
				return types.NewTransaction(5, recipient.Value(), uint256.NewInt(0), 16_000, uint256.NewInt(10), nil)
			},
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the gas left after the intrinsic 15,000 cannot pay the delegate's access
		},
		{
			name: "a call to a protocol verifier ignores its stored delegation",
			code: program.New().Call(nil, verifier.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(verifier, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:   []accounts.Address{sender, contract},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "the frame transaction root runs no delegate",
			setup: func(t *testing.T, ts *state.TransactionState) {
				approveCode(t, ts)
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(vm.FrameEntryPoint, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     frameTx(contract),
			read:   []accounts.Address{sender},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "a skipped frame runs no delegate",
			code: []byte{byte(vm.INVALID)},
			setup: func(t *testing.T, ts *state.TransactionState) {
				approveCode(t, ts)
				delegateRecipient(t, ts)
			},
			tx: func(t *testing.T) types.Transaction {
				failing, skipped := contract.Value(), recipient.Value()
				return &types.FrameTransaction{ChainID: chainID, SenderAddress: sender.Value(), Nonce: 5, Frames: []types.Frame{
					{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
					{Mode: types.FrameSender, Target: &failing, Flags: types.FrameAtomicBatch, Limits: mdgas.MdGas{Execution: 10_000}},
					{Mode: types.FrameSender, Target: &skipped, Limits: mdgas.MdGas{Execution: 10_000}},
				}}
			},
			read:   []accounts.Address{sender},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true,
		},
		{
			name:  "a contract calls a delegated account",
			code:  program.New().Call(nil, recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: delegateRecipient,
			tx:    func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:  []accounts.Address{sender, contract, recipient, accounts.InternAddress(delegate)},
		},
		{
			name: "a creation at an address that holds a balance",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(created, *uint256.NewInt(9), tracing.BalanceChangeUnspecified))
			},
			tx: func(t *testing.T) types.Transaction {
				return types.NewContractCreation(5, uint256.NewInt(0), 1_000_000, uint256.NewInt(10), []byte{byte(vm.SELFBALANCE), byte(vm.POP), byte(vm.STOP)})
			},
			read: []accounts.Address{sender, created},
		},
		{
			name:  "the recipient signs an authorization and runs the new delegate",
			setup: recipientSignsAt3,
			tx:    func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 3)) },
			read:  []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			sload: []accounts.Address{recipient},
		},
		{
			name:   "an authorization with a stale nonce installs no delegate",
			setup:  recipientSignsAt3,
			tx:     func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 2)) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "a delegation to a delegation is followed one hop",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(accounts.InternAddress(delegate), types.AddressToDelegation(contract), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			absent: []accounts.Address{contract},
			fails:  true, // the EVM runs the delegate's designator as code
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			t.Cleanup(ts.Close)
			require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(1_000_000_000), tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetNonce(sender, 5, tracing.NonceChangeUnspecified))
			require.NoError(t, ts.SetBalance(contract, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
			if tt.code != nil {
				require.NoError(t, ts.SetCode(contract, tt.code, tracing.CodeChangeUnspecified))
			}
			if tt.setup != nil {
				tt.setup(t, ts)
			}
			before := map[accounts.Address]account{}
			for _, addr := range tt.read {
				balance, err := ts.GetBalance(addr)
				require.NoError(t, err)
				nonce, err := ts.GetNonce(addr)
				require.NoError(t, err)
				code, err := ts.GetCode(addr)
				require.NoError(t, err)
				before[addr] = account{Balance: balance.Hex(), Nonce: nonce, Code: common.Bytes2Hex(code)}
			}
			tx := tt.tx(t)
			tx.SetSender(sender)

			var pre prestateTrace
			tracer := newTracer(t, "prestateTracerLegacy", "{}")
			var out json.RawMessage
			if tt.config != nil {
				out = traceTransactionOn(t, tt.config, ts, tx, sender, tracer, tt.fails)
			} else {
				out = traceTransaction(t, ts, tx, sender, tracer, tt.fails)
			}
			require.NoError(t, json.Unmarshal(out, &pre))
			for _, addr := range tt.absent {
				require.NotContains(t, pre, addr)
			}
			for _, addr := range tt.sload {
				require.Contains(t, pre[addr].Storage, common.Hash{}, "%x", addr)
			}
			for addr, want := range before {
				got := pre[addr]
				require.NotNil(t, got, "%x", addr)
				require.Equal(t, want, account{Balance: got.Balance, Nonce: got.Nonce, Code: common.Bytes2Hex(common.FromHex(got.Code))}, "%x", addr)
			}
		})
	}
}
