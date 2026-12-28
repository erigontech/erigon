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
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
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

	for _, tt := range []struct {
		name  string
		code  []byte // the code of contract
		setup func(t *testing.T, ts *state.TransactionState)
		tx    func(t *testing.T) types.Transaction
		read  []accounts.Address
		fails bool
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
			name: "the sender sets the same delegation again",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(sender, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return setCodeTx(contract, sign(t, senderKey, 6)) },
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
			require.NoError(t, json.Unmarshal(traceTransaction(t, ts, tx, sender, newTracer(t, "prestateTracerLegacy", "{}"), tt.fails), &pre))
			for addr, want := range before {
				got := pre[addr]
				require.NotNil(t, got, "%x", addr)
				require.Equal(t, want, account{Balance: got.Balance, Nonce: got.Nonce, Code: common.Bytes2Hex(common.FromHex(got.Code))}, "%x", addr)
			}
		})
	}
}
