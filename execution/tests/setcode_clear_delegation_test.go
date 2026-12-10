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

package executiontests

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

// TestSetCodeClearDelegationPurgesCodeDomain verifies the account/code invariant
// across the EIP-7702 delegation lifecycle: setting a delegation stores its
// designator in CodeDomain, while clearing it deletes the entry and restores
// the authority's empty code hash.
func TestSetCodeClearDelegationPurgesCodeDomain(t *testing.T) {
	senderKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	authorityKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)
	delegate := common.HexToAddress("0x000000000000000000000000000000000000cafe")

	pragueConfig := chain.TestChainOsakaConfig.Copy()
	pragueConfig.OsakaTime = nil
	setAuth, err := types.SignAuthorization(authorityKey, *pragueConfig.ChainID, delegate, 0)
	require.NoError(t, err)
	clearAuth, err := types.SignAuthorization(authorityKey, *pragueConfig.ChainID, common.Address{}, 1)
	require.NoError(t, err)
	gspec := &types.Genesis{
		Config: pragueConfig,
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(1_000_000_000_000_000_000)},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(senderKey))

	signer := types.LatestSignerForChainID(pragueConfig.ChainID)
	mkSetCodeTx := func(nonce uint64, auth types.Authorization) types.Transaction {
		to := common.HexToAddress("0x000000000000000000000000000000000000beef")
		txn := &types.SetCodeTransaction{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 500_000, To: &to},
				ChainID:  *pragueConfig.ChainID,
				TipCap:   *uint256.NewInt(1_000_000_000),
				FeeCap:   *uint256.NewInt(10_000_000_000),
			},
			Authorizations: []types.Authorization{auth},
		}
		signed, err := types.SignTx(txn, *signer, senderKey)
		require.NoError(t, err)
		return signed
	}

	chainPack, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		switch i {
		case 0:
			b.AddTx(mkSetCodeTx(b.TxNonce(sender), setAuth))
		case 1:
			b.AddTx(mkSetCodeTx(b.TxNonce(sender), clearAuth))
		}
	})
	require.NoError(t, err)

	readAuthority := func() (accounts.Account, []byte) {
		var acc accounts.Account
		var code []byte
		require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
			accEnc, _, err := tx.GetLatest(kv.AccountsDomain, authority[:], kv.GetLatestOptions{})
			if err != nil {
				return err
			}
			if len(accEnc) > 0 {
				if err := accounts.DeserialiseV3(&acc, accEnc); err != nil {
					return err
				}
			}
			codeVal, _, err := tx.GetLatest(kv.CodeDomain, authority[:], kv.GetLatestOptions{})
			if err != nil {
				return err
			}
			// GetLatest can hand back tx-owned bytes, and the tx is closed
			// before the assertions run.
			code = bytes.Clone(codeVal)
			return nil
		}))
		return acc, code
	}

	require.NoError(t, m.InsertChain(chainPack.Slice(0, 1)))
	acc, code := readAuthority()
	require.Equal(t, uint64(1), acc.Nonce, "set authorization must have been applied")
	require.Equal(t, types.AddressToDelegation(accounts.InternAddress(delegate)), code)
	require.False(t, acc.IsEmptyCodeHash())

	require.NoError(t, m.InsertChain(chainPack.Slice(1, 2)))
	acc, code = readAuthority()
	require.Equal(t, uint64(2), acc.Nonce, "clear authorization must have been applied")
	require.True(t, acc.IsEmptyCodeHash(), "account code hash must be empty after delegation clear")
	require.Empty(t, code, "CodeDomain must not retain the delegation designator after clear")
}

// TestSetCodeDelegateAndClearInOneTx covers an authority absent before the tx
// that is delegated and cleared by the same tx's authorization list: it must
// exist with an empty code hash for the rest of the tx.
func TestSetCodeDelegateAndClearInOneTx(t *testing.T) {
	senderKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	authorityKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)
	observer := common.HexToAddress("0xbeef")

	// SSTORE(0, EXTCODEHASH(authority))
	observerCode := append(append([]byte{byte(vm.PUSH20)}, authority[:]...),
		byte(vm.EXTCODEHASH), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP))

	config := chain.TestChainOsakaConfig
	setAuth, err := types.SignAuthorization(authorityKey, *config.ChainID, common.HexToAddress("0xcafe"), 0)
	require.NoError(t, err)
	clearAuth, err := types.SignAuthorization(authorityKey, *config.ChainID, common.Address{}, 1)
	require.NoError(t, err)
	gspec := &types.Genesis{
		Config: config,
		Alloc: types.GenesisAlloc{
			sender:   {Balance: big.NewInt(1_000_000_000_000_000_000)},
			observer: {Code: observerCode},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(senderKey))

	txn := &types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: 500_000, To: &observer},
			ChainID:  *config.ChainID,
			FeeCap:   *uint256.NewInt(10_000_000_000),
		},
		Authorizations: []types.Authorization{setAuth, clearAuth},
	}
	signed, err := types.SignTx(txn, *types.LatestSignerForChainID(config.ChainID), senderKey)
	require.NoError(t, err)

	chainPack, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) { b.AddTx(signed) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))

	require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		slot0, _, err := tx.GetLatest(kv.StorageDomain, append(observer[:], make([]byte, 32)...), kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Equal(t, accounts.EmptyCodeHash.Value(), common.BytesToHash(slot0))
		return nil
	}))
}

func TestSelfdestructPreservesSelfDelegatedAuthority(t *testing.T) {
	senderKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	authorityKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)
	delegate := common.HexToAddress("0xd0d0")
	nextDelegate := common.HexToAddress("0x2020")
	beneficiary := common.HexToAddress("0xb0b0")
	helper := common.HexToAddress("0xa0a0")
	rotate := program.New().Push(nextDelegate).Op(vm.SETSELFDELEGATE).Bytes()
	delegateCode := program.New().Sstore(0, 1).DelegateCall(nil, helper, 0, 0, 0, 0).AssertEq(1).
		Push(beneficiary).Op(vm.SELFDESTRUCT).Bytes()

	for _, tc := range []struct {
		name           string
		initialBalance uint64
	}{
		{name: "new authority"},
		{name: "existing authority", initialBalance: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := chain.TestChainOsakaConfig.Copy()
			config.AmsterdamTime, config.BogotaTime = common.NewUint64(0), common.NewUint64(0)
			auth, err := types.SignAuthorization(authorityKey, *config.ChainID, delegate, 0)
			require.NoError(t, err)
			alloc := types.GenesisAlloc{
				sender:       {Balance: big.NewInt(1_000_000_000_000_000_000)},
				delegate:     {Code: delegateCode},
				helper:       {Code: rotate},
				nextDelegate: {Code: []byte{byte(vm.STOP)}},
				beneficiary:  {Code: []byte{byte(vm.STOP)}},
			}
			if tc.initialBalance != 0 {
				alloc[authority] = types.GenesisAccount{Balance: new(big.Int).SetUint64(tc.initialBalance)}
			}
			genesis := &types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: alloc}
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(senderKey))
			txn := &types.SetCodeTransaction{
				DynamicFeeTransaction: types.DynamicFeeTransaction{
					CommonTx: types.CommonTx{GasLimit: 1_000_000, To: &authority},
					ChainID:  *config.ChainID,
					FeeCap:   *uint256.NewInt(10_000_000_000),
				},
				Authorizations: []types.Authorization{auth},
			}
			signed, err := types.SignTx(txn, *types.LatestSignerForChainID(config.ChainID), senderKey)
			require.NoError(t, err)
			chainPack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(signed) })
			require.NoError(t, err)
			require.Equal(t, uint64(types.ReceiptStatusSuccessful), chainPack.Receipts[0][0].Status)
			importInParallel(t, genesis, senderKey, chainPack, func(t *testing.T, st *state.TransactionState) {
				addr := accounts.InternAddress(authority)
				nonce, err := st.GetNonce(addr)
				require.NoError(t, err)
				require.EqualValues(t, 1, nonce)
				code, err := st.GetCode(addr)
				require.NoError(t, err)
				require.Equal(t, types.AddressToDisabledDelegation(accounts.InternAddress(nextDelegate)), code)
				require.Equal(t, uint256.Int{1}, storageAt(t, st, authority, 0))
				balance, err := st.GetBalance(addr)
				require.NoError(t, err)
				require.Equal(t, uint256.Int{}, balance)
				balance, err = st.GetBalance(accounts.InternAddress(beneficiary))
				require.NoError(t, err)
				require.Equal(t, uint256.Int{tc.initialBalance}, balance)
			})
		})
	}
}
