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

package rawdb_test

import (
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

func fixtureTxn(nonce uint64) types.Transaction {
	return types.NewTransaction(nonce, common.HexToAddress("0x1234"), uint256.NewInt(100), 21_000, uint256.NewInt(1_000_000_000), nil)
}

// A body whose kv.EthTx rows are gone must not read as the next block's
// transactions. The walk is positioned by a seek, so an absent range is
// indistinguishable from a present one unless the keys are checked: it lands
// on the first surviving key above the hole and returns a full count of
// another block's transactions, which the caller then treats as this block's.
func TestCanonicalTransactionsRefusesAnAbsentRange(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	gapped, later := common.HexToHash("0x90a9"), common.HexToHash("0x1a7e9")
	require.NoError(t, rawdb.WriteBody(tx, gapped, 10, &types.Body{
		Transactions: []types.Transaction{fixtureTxn(1), fixtureTxn(2), fixtureTxn(3)},
	}))
	require.NoError(t, rawdb.WriteBody(tx, later, 20, &types.Body{
		Transactions: []types.Transaction{fixtureTxn(101), fixtureTxn(102), fixtureTxn(103)},
	}))

	body, firstUnsafeTxNum, txCount := rawdb.ReadBody(tx, gapped, 10)
	require.NotNil(t, body)
	require.Equal(t, uint32(3), txCount)

	key := make([]byte, 8)
	for id := firstUnsafeTxNum; id < firstUnsafeTxNum+types.UnsafeTxNum(txCount); id++ {
		binary.BigEndian.PutUint64(key, id.U64())
		require.NoError(t, tx.Delete(kv.EthTx, key))
	}

	txns, err := rawdb.CanonicalTransactions(tx, firstUnsafeTxNum, txCount)
	require.Error(t, err)
	// Pre-fix this returned block 20's three transactions, nonces 101-103,
	// with a nil error and a full count.
	for _, txn := range txns {
		require.Less(t, txn.GetNonce(), uint64(100), "returned a transaction belonging to another block")
	}
}

// The same hole read through the body accessor the engine API and the BAL
// regenerator use.
func TestReadBodyWithTransactionsRefusesAnAbsentRange(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	gapped, later := common.HexToHash("0x90a9"), common.HexToHash("0x1a7e9")
	require.NoError(t, rawdb.WriteBody(tx, gapped, 10, &types.Body{
		Transactions: []types.Transaction{fixtureTxn(1), fixtureTxn(2), fixtureTxn(3)},
	}))
	require.NoError(t, rawdb.WriteBody(tx, later, 20, &types.Body{
		Transactions: []types.Transaction{fixtureTxn(101), fixtureTxn(102), fixtureTxn(103)},
	}))

	_, firstUnsafeTxNum, txCount := rawdb.ReadBody(tx, gapped, 10)
	key := make([]byte, 8)
	for id := firstUnsafeTxNum; id < firstUnsafeTxNum+types.UnsafeTxNum(txCount); id++ {
		binary.BigEndian.PutUint64(key, id.U64())
		require.NoError(t, tx.Delete(kv.EthTx, key))
	}

	got, err := rawdb.ReadBodyWithTransactions(tx, gapped, 10)
	require.Error(t, err)
	require.Nil(t, got)
}
