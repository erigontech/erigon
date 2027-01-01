// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestGetTransactionBySenderAndNonce(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewOtterscanAPI(NewBaseApi(nil, nil, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), m.DB, 25)

	addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
	expectCreator := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	expectCredByTx := common.HexToHash("0x6e25f89e24254ba3eb460291393a4715fd3c33d805334cbd05c1b2efe1080f18")
	_, _, _ = addr, expectCreator, expectCredByTx
	t.Run("valid input", func(t *testing.T) {
		require := require.New(t)
		reply, err := api.GetTransactionBySenderAndNonce(m.Ctx, expectCreator, 0)
		require.NoError(err)
		expectTxHash := common.HexToHash("0x3f3cb8a0e13ed2481f97f53f7095b9cbc78b6ffb779f2d3e565146371a8830ea")
		require.Equal(&expectTxHash, reply)

		reply, err = api.GetTransactionBySenderAndNonce(m.Ctx, expectCreator, 1)
		require.NoError(err)
		expectTxHash = common.HexToHash("0xcdc63ba35b09f6667f179e271ece766a6ec00a07673c0cf1e7d4e8feb1697566")
		require.Equal(&expectTxHash, reply)

		// skip others...

		reply, err = api.GetTransactionBySenderAndNonce(m.Ctx, expectCreator, 38)
		require.NoError(err)
		expectTxHash = common.HexToHash("0xb6449d8e167a8826d050afe4c9f07095236ff769a985f02649b1023c2ded2059")
		require.Equal(&expectTxHash, reply)

		//reply, err = api.GetTransactionBySenderAndNonce(m.Ctx, expectCreator, 39)
		//require.NoError(err)
		//require.Nil(reply)
	})
	t.Run("pruned transactions", func(t *testing.T) {
		base := newBaseApiForTest(m)
		base._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.KeepAllBlocksPruneMode, Blocks: prune.Distance(1)})
		api := NewOtterscanAPI(base, m.DB, 25)

		result, err := api.GetTransactionBySenderAndNonce(m.Ctx, expectCreator, 0)
		require.ErrorIs(t, err, state.ErrPruned)
		require.Nil(t, result)
	})
	t.Run("not existing addr", func(t *testing.T) {
		require := require.New(t)
		results, err := api.GetContractCreator(m.Ctx, common.HexToAddress("0x1234"))
		require.NoError(err)
		require.Nil(results)
	})
	t.Run("pass creator as addr", func(t *testing.T) {
		require := require.New(t)
		results, err := api.GetContractCreator(m.Ctx, expectCreator)
		require.NoError(err)
		require.Nil(results)
	})
}

func TestGetTransactionBySenderAndNonceIgnoresTxnsFromOtherSenders(t *testing.T) {
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	recipient := common.HexToAddress("0x000000000000000000000000000000000000beef")
	signer := types.LatestSignerForChainID(nil)
	var sent []common.Hash
	c, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), recipient, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
		sent = append(sent, txn.Hash())
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	api := NewOtterscanAPI(newBaseApiForTest(m), m.DB, 25)

	reply, err := api.GetTransactionBySenderAndNonce(m.Ctx, testAddr, 1)
	require.NoError(t, err)
	require.Equal(t, &sent[1], reply)

	for nonce := range uint64(2) {
		reply, err = api.GetTransactionBySenderAndNonce(m.Ctx, recipient, nonce)
		require.NoError(t, err)
		require.Nil(t, reply, "nonce %d", nonce)
	}
}

func TestGetTransactionBySenderAndNonceWhenLastChangeIsProbed(t *testing.T) {
	for _, tt := range []struct {
		name        string
		alloc       types.GenesisAlloc
		gasPrice    uint64
		blocks      int
		txnsInBlock int
		changes     int
	}{
		{name: "only change", blocks: 1, txnsInBlock: 1, changes: 1},
		{name: "change 4097", alloc: types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000_000)}}, gasPrice: 1, blocks: 4, txnsInBlock: 1024, changes: 4097},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := execmoduletester.New(
				t,
				execmoduletester.WithGenesisSpec(&types.Genesis{
					Config:   chain.TestChainBerlinConfig,
					GasLimit: 30_000_000,
					Alloc:    tt.alloc,
				}),
				execmoduletester.WithKey(testKey),
			)
			recipient := common.HexToAddress("0x000000000000000000000000000000000000beef")
			signer := types.LatestSignerForChainID(nil)
			var sent []common.Hash
			c, err := m.GenerateChain(tt.blocks, func(_ int, block *blockgen.BlockGen) {
				for range tt.txnsInBlock {
					txn, err := types.SignTx(types.NewTransaction(uint64(len(sent)), recipient, uint256.NewInt(0), 21_000, uint256.NewInt(tt.gasPrice), nil), *signer, testKey)
					require.NoError(t, err)
					block.AddTx(txn)
					sent = append(sent, txn.Hash())
				}
			})
			require.NoError(t, err)
			require.NoError(t, m.InsertChain(c))

			tx, err := m.DB.BeginTemporalRo(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			it, err := tx.IndexRange(kv.AccountsHistoryIdx, testAddr[:], -1, -1, order.Asc, kv.Unlim)
			require.NoError(t, err)
			defer it.Close()
			changes, err := stream.CountU64(it)
			require.NoError(t, err)
			require.Equal(t, tt.changes, changes)

			api := NewOtterscanAPI(newBaseApiForTest(m), m.DB, 25)
			newest := len(sent) - 1

			reply, err := api.GetTransactionBySenderAndNonce(m.Ctx, testAddr, uint64(newest))
			require.NoError(t, err)
			require.Equal(t, &sent[newest], reply)

			reply, err = api.GetTransactionBySenderAndNonce(m.Ctx, testAddr, uint64(newest+1))
			require.NoError(t, err)
			require.Nil(t, reply)
		})
	}
}

func TestGetTransactionBySenderAndNonceWithOneRetainedChange(t *testing.T) {
	t.Parallel()
	otherKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	other := crypto.PubkeyToAddress(otherKey.PublicKey)
	var sent []common.Hash
	var otherNonce uint64
	apis, _ := setupPhysicallyPrunedHistory(t, prunedHistoryConfig{
		mode: prune.Mode{Initialised: true, History: prunedHistoryDistance, Blocks: prune.KeepAllBlocksPruneMode},
		generateBlock: func(m *execmoduletester.ExecModuleTester, block *blockgen.BlockGen) {
			signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
			gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64())
			number := block.Number().Uint64()
			if number <= 4 || number == prunedHistoryChainLen-2 {
				txn, err := types.SignTx(types.NewTransaction(uint64(len(sent)), other, uint256.NewInt(common.Ether/10), 500_000, gasPrice, nil), *signer, m.Key)
				require.NoError(t, err)
				block.AddTx(txn)
				sent = append(sent, txn.Hash())
				return
			}
			txn, err := types.SignTx(types.NewTransaction(otherNonce, other, uint256.NewInt(0), 21_000, gasPrice, nil), *signer, otherKey)
			require.NoError(t, err)
			block.AddTx(txn)
			otherNonce++
		},
	})
	sender := apis.tester.Address
	tx, err := apis.ots.db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	it, err := tx.IndexRange(kv.AccountsHistoryIdx, sender[:], -1, -1, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()
	changes, err := stream.CountU64(it)
	require.NoError(t, err)
	require.Equal(t, 1, changes)

	newest := len(sent) - 1
	reply, err := apis.ots.GetTransactionBySenderAndNonce(t.Context(), sender, uint64(newest))
	require.NoError(t, err)
	require.Equal(t, &sent[newest], reply)
}
