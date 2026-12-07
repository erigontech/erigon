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

package jsonrpc

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

func TestGetTransactionByHashMatchesHashReference(t *testing.T) {
	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewOtterscanAPI(newBaseApiForTest(m), m.DB, 25)

	block := chain.Blocks[5]
	require.GreaterOrEqual(t, len(block.Transactions()), 3)

	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	targets := []struct {
		name  string
		index int
	}{
		{name: "first", index: 0},
		{name: "middle", index: len(block.Transactions()) / 2},
		{name: "last", index: len(block.Transactions()) - 1},
	}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			want := block.Transactions()[target.index]
			blockNum, txNum, ok, err := api.txnLookup(t.Context(), tx, want.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, block.NumberU64(), blockNum)
			wantIndex := slices.IndexFunc(block.Transactions(), func(transaction types.Transaction) bool {
				return transaction.Hash() == want.Hash()
			})
			require.Equal(t, target.index, wantIndex)
			derivedIndex, err := api.txnIndexInBlock(t.Context(), tx, blockNum, txNum)
			require.NoError(t, err)
			require.Equal(t, wantIndex, derivedIndex)

			gotTxn, gotBlock, gotBlockHash, gotBlockNum, resultIndex, err := api.getTransactionByHash(t.Context(), tx, want.Hash())
			require.NoError(t, err)
			require.NotNil(t, gotTxn)
			require.NotNil(t, gotBlock)
			require.Equal(t, want.Hash(), gotTxn.Hash())
			require.Equal(t, block.Hash(), gotBlock.Hash())
			require.Equal(t, block.Hash(), gotBlockHash)
			require.Equal(t, block.NumberU64(), gotBlockNum)
			require.Equal(t, wantIndex, int(resultIndex))
		})
	}

	gotTxn, gotBlock, gotBlockHash, gotBlockNum, gotIndex, err := api.getTransactionByHash(t.Context(), tx, common.Hash{0xff})
	require.NoError(t, err)
	require.Nil(t, gotTxn)
	require.Nil(t, gotBlock)
	require.Zero(t, gotBlockHash)
	require.Zero(t, gotBlockNum)
	require.Zero(t, gotIndex)
}

func TestOtterscanLookupWithoutParentMaxTxNum(t *testing.T) {
	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := t.Context()
	block := chain.Blocks[1]
	want := block.Transactions()[0]
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Delete(kv.MaxTxNum, hexutil.EncodeTs(block.NumberU64()-1))
	}))
	api := NewOtterscanAPI(newBaseApiForTest(m), m.DB, 25)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	got, _, _, _, _, err := api.getTransactionByHash(ctx, tx, want.Hash())
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, want.Hash(), got.Hash())
}

func TestOtterscanLookupAfterRemoteHeadAdvances(t *testing.T) {
	m, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	require.NoError(t, m.InsertChain(chain.Slice(0, 4)))
	ctx := t.Context()
	db, _ := remoteHistoryDB(t, m.DB)
	api := NewOtterscanAPI(NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, nil), db, 25)
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, m.InsertChain(chain.Slice(4, 6)))

	block := chain.Blocks[5]
	want := block.Transactions()[0]
	got, _, _, _, index, err := api.getTransactionByHash(ctx, tx, want.Hash())
	require.NoError(t, err)
	require.NotNil(t, got, "block %d contains the requested hash at index 0", block.NumberU64())
	require.Equal(t, want.Hash(), got.Hash())
	require.Zero(t, index)
}

type reorgAfterOtterscanLookup struct {
	dbservices.TxnReader
	reorg func()
}

func (r reorgAfterOtterscanLookup) TxnLookup(ctx context.Context, tx kv.Tx, hash common.Hash) (uint64, uint64, bool, error) {
	block, num, ok, err := r.TxnReader.TxnLookup(ctx, tx, hash)
	r.reorg()
	return block, num, ok, err
}

func TestOtterscanLookupAcrossRemoteReorg(t *testing.T) {
	m, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	a := chain.Blocks[0].Transactions()[0]
	b := chain.Blocks[3].Transactions()[0]
	before, err := m.GenerateChain(1, func(_ int, block *blockgen.BlockGen) {
		block.AddTx(a)
		block.AddTx(b)
	})
	require.NoError(t, err)
	after, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		if i == 0 {
			block.AddTx(b)
			block.AddTx(a)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(before))
	ctx := t.Context()
	db, _ := remoteHistoryDB(t, m.DB)
	api := NewOtterscanAPI(NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, nil), db, 25)
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	cached, err := api.blockByNumberWithSenders(ctx, tx, 1)
	require.NoError(t, err)
	require.Equal(t, before.Blocks[0].Hash(), cached.Hash())
	api._txnReader = reorgAfterOtterscanLookup{api._txnReader, func() {
		require.NoError(t, m.InsertChain(after))
	}}
	got, _, blockHash, _, index, err := api.getTransactionByHash(ctx, tx, a.Hash())
	require.NoError(t, err)
	require.NotNil(t, got, "replacement block contains the requested hash at index 1")
	require.Equal(t, a.Hash(), got.Hash())
	require.Equal(t, after.Blocks[0].Hash(), blockHash)
	require.EqualValues(t, 1, index)
}
