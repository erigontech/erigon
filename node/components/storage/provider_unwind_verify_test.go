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

package storage

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	dbcfg "github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

// seedTxNums writes TxNums entries [blockFrom, blockTo] each mapping
// blockNum to txNum = blockNum * 10 (just a deterministic value).
// Helper for the post-unwind verifier tests which need TxNums.Last to
// return a specific block.
func seedTxNums(t *testing.T, tx kv.RwTx, blockFrom, blockTo uint64) {
	t.Helper()
	for bn := blockFrom; bn <= blockTo; bn++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, bn, bn*10))
	}
}

// seedBlockTableEntry writes a single (blockNum, hash, value) row to a
// block-keyed table (kv.Headers / kv.BlockBody / kv.HeaderTD /
// kv.Senders). Helper for the post-unwind verifier tests.
func seedBlockTableEntry(t *testing.T, tx kv.RwTx, table string, blockNum uint64, hashFirstByte byte) {
	t.Helper()
	key := make([]byte, 8+length.Hash)
	binary.BigEndian.PutUint64(key[:8], blockNum)
	key[8] = hashFirstByte
	require.NoError(t, tx.Put(table, key, []byte{0xab}))
}

func TestVerifyPostUnwindDBImage_CleanState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)

	// TxNums [0..toBlock]: Append requires the last entry's blockNum,
	// not arbitrary. Seed by appending toBlock at lastTxNum (a single
	// entry is enough — TxNums.Last just returns the highest blockNum).
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	// kv.Headers / BlockBody / Senders: a row at toBlock and one a
	// few blocks below — all within range. kv.HeaderTD is NOT checked
	// by the verifier (see provider_unwind_db_reset.go for the
	// preservation rule); seed a past-toBlock row there to confirm it
	// does not trip the verifier.
	for _, table := range []string{kv.Headers, kv.Senders} {
		seedBlockTableEntry(t, tx, table, toBlock-100, 0x11)
		seedBlockTableEntry(t, tx, table, toBlock, 0x22)
	}
	seedBlockTableEntry(t, tx, kv.HeaderTD, toBlock+5, 0x77)

	// The bodies say which identifiers are live, so they have to be
	// decodable: the verifier takes its kv.EthTx bound from them.
	seedBody(t, tx, toBlock-100, 0x11, lastTxNum-3, 2)
	seedBody(t, tx, toBlock, 0x22, lastTxNum-1, 2)
	seedEthTxRange(t, tx, lastTxNum-3, 4)

	// Stage progress: all at toBlock.
	for _, s := range []stages.SyncStage{stages.Headers, stages.BlockHashes, stages.Bodies, stages.Senders, stages.Execution, stages.TxLookup, stages.Finish} {
		require.NoError(t, stages.SaveStageProgress(tx, s, toBlock))
	}

	require.NoError(t, verifyPostUnwindDBImage(ctx, tx, toBlock))
}

func TestVerifyPostUnwindDBImage_TxNumsLastWrong(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	// TxNums.Last returns toBlock+1 — wipe didn't truncate cleanly.
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock+1, lastTxNum+10))

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "TxNums.Last=")
}

func TestVerifyPostUnwindDBImage_HeadersOrphan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	// kv.Headers has an entry at toBlock+5 — wipe missed it.
	seedBlockTableEntry(t, tx, kv.Headers, toBlock+5, 0x33)

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), kv.Headers)
	require.Contains(t, err.Error(), "last blockNum=")
}

func TestVerifyPostUnwindDBImage_EthTxOrphan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	// A row above every surviving body's span — the sweep didn't finish.
	seedBody(t, tx, toBlock, 0x22, lastTxNum+1, 2)
	seedEthTxRange(t, tx, lastTxNum+1, 2)
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], lastTxNum+100)
	require.NoError(t, tx.Put(kv.EthTx, k[:], []byte{0xab}))

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "EthTx last unsafe txNum=")
}

func TestVerifyPostUnwindDBImage_StagePastToBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	// Execution stage progress is at toBlock+50 — stage wasn't reset.
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, toBlock+50))

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stage Execution progress=")
}

func TestVerifyPostUnwindDBImage_MultipleFailuresCombined(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	// Multiple violations — verifier should surface all in one error.
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock+1, lastTxNum+10))
	seedBody(t, tx, toBlock+5, 0x44, lastTxNum+1, 2)
	require.NoError(t, stages.SaveStageProgress(tx, stages.Finish, toBlock+50))

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "TxNums.Last=")
	require.Contains(t, err.Error(), kv.BlockBody)
	require.Contains(t, err.Error(), "stage Finish progress=")
}

// seedBody writes a decodable body at (blockNum, hash) holding the identifier
// span [base, base+txCount-1]. Helper for the post-unwind verifier tests, which
// need the bodies to say which identifiers are live.
func seedBody(t *testing.T, tx kv.RwTx, blockNum uint64, hashFirstByte byte, base uint64, txCount uint32) {
	t.Helper()
	var hash common.Hash
	hash[0] = hashFirstByte
	require.NoError(t, rawdb.WriteBodyForStorage(tx, hash, blockNum, &types.BodyForStorage{
		BaseUnsafeTxNum: types.UnsafeTxNum(base),
		TxCount:         txCount,
	}))
}

// seedEthTxRange writes the rows a body of that span owns.
func seedEthTxRange(t *testing.T, tx kv.RwTx, base uint64, txCount uint32) {
	t.Helper()
	for id := base; id < base+uint64(txCount); id++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], id)
		require.NoError(t, tx.Put(kv.EthTx, k[:], []byte{0xcd}))
	}
	require.NoError(t, tx.ResetSequence(kv.EthTx, base+uint64(txCount)))
}

// A surviving body keeps the span it was handed, and that span can end above
// the canonical count — the gap between the two counters is the span of every
// body the chain has stopped counting, so it widens with each unwind. Bounding
// kv.EthTx by the count condemns rows a live body owns.
func TestVerifyPostUnwindDBImage_SurvivingBodyHoldsIdentifiersAboveTheCount(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	const base = lastTxNum + 1
	const txCount = uint32(6)
	seedBody(t, tx, toBlock, 0x22, base, txCount)
	seedEthTxRange(t, tx, base, txCount)

	require.NoError(t, verifyPostUnwindDBImage(ctx, tx, toBlock))
}

// A sequence below the top of a live span hands the next block identifiers a
// body already owns, so the rollback has to be refused even though every row
// in the table belongs to someone.
func TestVerifyPostUnwindDBImage_SequenceBelowALiveSpan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const toBlock = uint64(2_910_208)
	const lastTxNum = uint64(103_848_485)
	require.NoError(t, rawdbv3.TxNums.Append(tx, toBlock, lastTxNum))

	seedBody(t, tx, toBlock, 0x22, lastTxNum+1, 2)
	seedEthTxRange(t, tx, lastTxNum+1, 2)
	require.NoError(t, tx.ResetSequence(kv.EthTx, lastTxNum+1))

	err = verifyPostUnwindDBImage(ctx, tx, toBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "EthTx sequence=")
}
