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
	"context"
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

func truncTestHash(n uint64) common.Hash {
	var h common.Hash
	h[0], h[1] = 0x7a, byte(n)
	return h
}

// Seeds a canonical block carrying one transaction, taking its identifiers from
// the sequence the way the bodies stage does.
func truncSeedBlock(t *testing.T, tx kv.RwTx, blockNum uint64) {
	t.Helper()
	hash := truncTestHash(blockNum)
	require.NoError(t, rawdb.WriteHeaderNumber(tx, hash, blockNum))
	require.NoError(t, rawdb.WriteBody(tx, hash, blockNum, &types.Body{
		Transactions: []types.Transaction{
			types.NewTransaction(blockNum, common.HexToAddress("0x1234"), uint256.NewInt(1), 21_000, uint256.NewInt(1_000_000_000), nil),
		},
	}))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, blockNum))
	headerKey := make([]byte, 8+length.Hash)
	binary.BigEndian.PutUint64(headerKey[:8], blockNum)
	copy(headerKey[8:], hash[:])
	require.NoError(t, tx.Put(kv.Headers, headerKey, []byte{0x80}))
}

func truncBody(t *testing.T, tx kv.Tx, blockNum uint64) *types.BodyForStorage {
	t.Helper()
	body, err := rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(blockNum, truncTestHash(blockNum)))
	require.NoError(t, err)
	require.NotNil(t, body)
	return body
}

func truncBodyEnd(t *testing.T, tx kv.Tx, blockNum uint64) types.UnsafeTxNum {
	t.Helper()
	body := truncBody(t, tx, blockNum)
	return body.BaseUnsafeTxNum.LastSystemTx(body.TxCount)
}

// Both halves are one job: the rows above the surviving chain go, and the
// assignment point comes back to the first identifier the chain leaves free.
func TestTruncateEthTxRestoresTheAssignmentPoint(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	ctx := context.Background()

	const toBlock = uint64(5)
	require.NoError(t, tx.ResetSequence(kv.EthTx, 1000))
	for n := uint64(1); n <= 10; n++ {
		truncSeedBlock(t, tx, n)
	}
	want := truncBodyEnd(t, tx, toBlock)

	require.NoError(t, rawdb.TruncateBlocks(ctx, tx, toBlock+1))
	require.NoError(t, rawdb.TruncateEthTxToSurvivingBodies(ctx, tx))

	got, err := tx.ReadSequence(kv.EthTx)
	require.NoError(t, err)
	require.Equal(t, (want + 1).U64(), got,
		"the sequence must sit on the first number no surviving block uses")
}

// The drift stated as the thing that goes wrong: a block written after the
// unwind takes the identifiers the chain leaves free, not ones an unwound span
// above them.
func TestABlockWrittenAfterAnUnwindContinuesTheChainsUnsafeTxNums(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	ctx := context.Background()

	const toBlock = uint64(5)
	require.NoError(t, tx.ResetSequence(kv.EthTx, 1000))
	for n := uint64(1); n <= 10; n++ {
		truncSeedBlock(t, tx, n)
	}
	want := truncBodyEnd(t, tx, toBlock)

	require.NoError(t, rawdb.TruncateBlocks(ctx, tx, toBlock+1))
	require.NoError(t, rawdb.TruncateEthTxToSurvivingBodies(ctx, tx))
	truncSeedBlock(t, tx, 6)

	require.Equal(t, want+1, truncBody(t, tx, 6).BaseUnsafeTxNum,
		"the replacement block continues the surviving chain's numbers")
}

// A bound taken from the txNums falls under every row once a body has held
// identifiers the canonical chain stopped counting. The body is the authority.
func TestTruncateEthTxBoundsByTheBodiesNotTheTxNums(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	ctx := context.Background()

	// The identifiers carry on from 1000 while the txNums, a dense count over
	// the surviving chain, start from 0.
	require.NoError(t, tx.ResetSequence(kv.EthTx, 1000))
	const toBlock = uint64(5)
	for n := uint64(1); n <= 10; n++ {
		truncSeedBlock(t, tx, n)
	}
	require.NoError(t, rawdbv3.TxNums.Append(tx, 1, 2))
	for n := uint64(2); n <= 10; n++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, n, n*3-1))
	}

	lastTxNum, err := rawdbv3.TxNums.Max(ctx, tx, toBlock)
	require.NoError(t, err)
	bodyEnd := truncBodyEnd(t, tx, toBlock)
	require.Greater(t, bodyEnd, lastTxNum,
		"the identifiers sit above the txNums once the two have come apart")

	require.NoError(t, rawdb.TruncateBlocks(ctx, tx, toBlock+1))
	require.NoError(t, rawdb.TruncateEthTxToSurvivingBodies(ctx, tx))

	txns, err := rawdb.CanonicalTransactions(tx, 1001, 1)
	require.NoError(t, err, "block 1's transaction must survive a truncate bounded by the body")
	require.Len(t, txns, 1)
}

func truncSideHash(n uint64) common.Hash {
	var h common.Hash
	h[0], h[1] = 0x5d, byte(n)
	return h
}

// Seeds a block at blockNum that never becomes canonical, taking a fresh span
// of identifiers the way a competing body written late does.
func truncSeedSideBlock(t *testing.T, tx kv.RwTx, blockNum uint64) *types.BodyForStorage {
	t.Helper()
	hash := truncSideHash(blockNum)
	require.NoError(t, rawdb.WriteHeaderNumber(tx, hash, blockNum))
	require.NoError(t, rawdb.WriteBody(tx, hash, blockNum, &types.Body{
		Transactions: []types.Transaction{
			types.NewTransaction(blockNum, common.HexToAddress("0x5678"), uint256.NewInt(2), 21_000, uint256.NewInt(1_000_000_000), nil),
		},
	}))
	headerKey := make([]byte, 8+length.Hash)
	binary.BigEndian.PutUint64(headerKey[:8], blockNum)
	copy(headerKey[8:], hash[:])
	require.NoError(t, tx.Put(kv.Headers, headerKey, []byte{0x80}))
	body, err := rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(blockNum, hash))
	require.NoError(t, err)
	require.NotNil(t, body)
	return body
}

// A body below the unwind target can hold identifiers above the target's,
// because the span a body gets follows the order it was written and not its
// height. The bound must come from every body that survives, or the rollback
// hands the next block identifiers a live body already owns.
func TestTruncateEthTxKeepsASurvivingBodyBelowTheTarget(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	ctx := context.Background()

	const toBlock = uint64(5)
	require.NoError(t, tx.ResetSequence(kv.EthTx, 1000))
	for n := uint64(1); n <= 10; n++ {
		truncSeedBlock(t, tx, n)
	}
	side := truncSeedSideBlock(t, tx, 3)
	require.Greater(t, side.BaseUnsafeTxNum.U64(), truncBodyEnd(t, tx, toBlock),
		"the side body must sit above the target's span for this to test anything")

	require.NoError(t, rawdb.TruncateBlocks(ctx, tx, toBlock+1))
	require.NoError(t, rawdb.TruncateEthTxToSurvivingBodies(ctx, tx))

	txns, err := rawdb.CanonicalTransactions(tx, side.BaseUnsafeTxNum.First(), 1)
	require.NoError(t, err, "a surviving body keeps its transactions")
	require.Len(t, txns, 1)

	got, err := tx.ReadSequence(kv.EthTx)
	require.NoError(t, err)
	require.Greater(t, got, side.BaseUnsafeTxNum.LastSystemTx(side.TxCount),
		"the next block must not be handed identifiers a surviving body owns")
}
