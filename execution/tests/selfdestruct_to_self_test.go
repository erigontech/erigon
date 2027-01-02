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
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

// EIP-4758 (devnet-1) replaces SELFDESTRUCT with SENDALL: it sends the balance
// to the beneficiary and halts without destroying the account, even in the
// transaction that created it. Sending to self leaves the balance unchanged and
// keeps the contract's code, nonce and storage.
func TestBogotaSelfdestructToSelfKeepsContract(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	factory := common.HexToAddress("0xfac7")
	child := types.CreateAddress(factory, 1)
	runtime := program.New().Sstore(0, 1).Op(vm.ADDRESS, vm.SELFDESTRUCT).Bytes()
	initCode := program.New().ReturnViaCodeCopy(runtime).Bytes()
	factoryCode := program.New().Mstore(initCode, 0).
		Push(len(initCode)).Push(0).Push(7).Op(vm.CREATE, vm.POP).
		Call(nil, child, 0, 0, 0, 0, 0).Op(vm.STOP).Bytes()
	config := chain.TestChainOsakaConfig.Copy()
	config.AmsterdamTime, config.BogotaTime = common.NewUint64(0), common.NewUint64(0)
	genesis := &types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: types.GenesisAlloc{
		sender:  {Balance: big.NewInt(1_000_000_000_000_000_000)},
		factory: {Code: factoryCode, Nonce: 1},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
	signer := types.LatestSignerForChainID(config.ChainID)
	chainPack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		txn := types.NewTransaction(b.TxNonce(sender), factory, uint256.NewInt(7), 1_000_000, uint256.NewInt(10_000_000_000), nil)
		signed, err := types.SignTx(txn, *signer, key)
		require.NoError(t, err)
		b.AddTx(signed)
	})
	require.NoError(t, err)
	require.Equal(t, uint64(types.ReceiptStatusSuccessful), chainPack.Receipts[0][0].Status)
	importInParallel(t, genesis, key, chainPack, func(t *testing.T, st *state.TransactionState) {
		addr := accounts.InternAddress(child)
		code, err := st.GetCode(addr)
		require.NoError(t, err)
		assert.Equal(t, runtime, code)
		nonce, err := st.GetNonce(addr)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), nonce)
		assert.Equal(t, uint256.Int{1}, storageAt(t, st, child, 0))
		balance, err := st.GetBalance(addr)
		require.NoError(t, err)
		assert.Equal(t, uint256.Int{7}, balance)
	})
}
