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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

func displacedTxn(nonce uint64) types.Transaction {
	return types.NewTransaction(nonce, common.HexToAddress("0xd1"), uint256.NewInt(1), 21_000, uint256.NewInt(1_000_000_000), nil)
}

func displacedHash(n uint64) common.Hash {
	var h common.Hash
	h[0], h[1] = 0xd1, byte(n)
	return h
}

// Seeds three canonical blocks of one transaction each and leaves block 2's
// rows out, the way a sweep bounded below a live body does. A reader of block 2
// is then positioned by a seek onto block 3's transaction.
func seedDisplacedRange(t *testing.T) kv.RwTx {
	t.Helper()
	_, tx := mdbxtest.NewTestTx(t)
	require.NoError(t, rawdb.WriteBodyForStorage(tx, displacedHash(0), 0, &types.BodyForStorage{BaseUnsafeTxNum: 0, TxCount: 2}))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, displacedHash(0), 0))
	for n, base := range map[uint64]uint64{1: 2, 2: 5, 3: 8} {
		require.NoError(t, rawdb.WriteBodyForStorage(tx, displacedHash(n), n, &types.BodyForStorage{
			BaseUnsafeTxNum: types.UnsafeTxNum(base), TxCount: 3,
		}))
		require.NoError(t, rawdb.WriteCanonicalHash(tx, displacedHash(n), n))
	}
	for _, base := range []uint64{2, 8} {
		require.NoError(t, rawdb.WriteTransactions(tx, []types.Transaction{displacedTxn(base)}, types.UnsafeTxNum(base)))
	}
	return tx
}

// Every reader that takes a count of rows from kv.EthTx must refuse a range the
// table does not hold at those keys. ForAmount positions by a seek, so without
// the check each returns a full count of another block's transactions, which
// nothing downstream can tell from the real ones.
func TestEveryRangeReaderRefusesADisplacedRange(t *testing.T) {
	t.Parallel()
	tx := seedDisplacedRange(t)

	t.Run("CanonicalTransactions", func(t *testing.T) {
		_, err := rawdb.CanonicalTransactions(tx, 6, 1)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("ReadRawBody", func(t *testing.T) {
		_, err := rawdb.ReadRawBody(tx, displacedHash(2), 2)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("RawTransactionsRange", func(t *testing.T) {
		_, err := rawdb.RawTransactionsRange(tx, 2, 2)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("ReadBodyWithTransactions", func(t *testing.T) {
		_, err := rawdb.ReadBodyWithTransactions(tx, displacedHash(2), 2)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
}

// The same readers must serve a block whose rows are all present.
func TestTheRangeReadersServeAnIntactBlock(t *testing.T) {
	t.Parallel()
	tx := seedDisplacedRange(t)

	txns, err := rawdb.CanonicalTransactions(tx, 3, 1)
	require.NoError(t, err)
	require.Len(t, txns, 1)

	raw, err := rawdb.ReadRawBody(tx, displacedHash(1), 1)
	require.NoError(t, err)
	require.Len(t, raw.Transactions, 1)

	ranged, err := rawdb.RawTransactionsRange(tx, 1, 1)
	require.NoError(t, err)
	require.Len(t, ranged, 1)
}
