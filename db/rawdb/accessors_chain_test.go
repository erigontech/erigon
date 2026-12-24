// Copyright 2025 The Erigon Authors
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
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

func newTestLegacyTx(nonce uint64, to common.Address, value uint256.Int, gasLimit uint64, gasPrice uint256.Int) *types.LegacyTx {
	toAddr := to
	return &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    nonce,
			To:       &toAddr,
			Value:    value,
			GasLimit: gasLimit,
		},
		GasPrice: gasPrice,
	}
}

type blockAccessListTrackingGetter struct {
	kv.Getter
	read bool
}

func (g *blockAccessListTrackingGetter) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.BlockAccessList {
		g.read = true
	}
	return g.Getter.GetOne(table, key)
}

func TestWriteRawTransactions(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	rawTx1 := []byte("raw_transaction_1")
	rawTx2 := []byte("raw_transaction_2")
	rawTx3 := []byte("raw_transaction_3")
	rawTxs := [][]byte{rawTx1, rawTx2, rawTx3}

	baseTxnID := types.BaseTxnID(100)

	err := rawdb.WriteRawTransactions(tx, rawTxs, baseTxnID)
	require.NoError(t, err)

	for i, expectedRawTx := range rawTxs {
		txnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, txnID)

		actualRawTx, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.Equal(t, expectedRawTx, actualRawTx)
	}
}

func TestWriteRawTransactions_EmptySlice(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	// Test with empty slice
	err := rawdb.WriteRawTransactions(tx, [][]byte{}, types.BaseTxnID(100))
	require.NoError(t, err)

	// Verify no transactions were written
	cursor, err := tx.Cursor(kv.EthTx)
	require.NoError(t, err)
	defer cursor.Close()

	k, _, err := cursor.First()
	require.NoError(t, err)
	require.Nil(t, k) // No data should be present
}

func TestWriteTransactions(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	tx1 := types.NewTransaction(0, common.HexToAddress("0x1234"), uint256.NewInt(100), 21000, uint256.NewInt(1000000000), []byte{})
	tx2 := types.NewTransaction(1, common.HexToAddress("0x5678"), uint256.NewInt(200), 21000, uint256.NewInt(2000000000), []byte{})
	tx3 := types.NewTransaction(2, common.HexToAddress("0x9abc"), uint256.NewInt(300), 21000, uint256.NewInt(3000000000), []byte{})
	txs := []types.Transaction{tx1, tx2, tx3}

	baseTxnID := types.BaseTxnID(200)

	err := rawdb.WriteTransactions(tx, txs, baseTxnID)
	require.NoError(t, err)

	for i, expectedTx := range txs {
		txnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, txnID)

		rawTxData, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.NotEmpty(t, rawTxData)

		decodedTx, err := types.DecodeTransaction(rawTxData)
		require.NoError(t, err)

		require.Equal(t, expectedTx.GetNonce(), decodedTx.GetNonce())
		require.Equal(t, expectedTx.GetTo(), decodedTx.GetTo())
		require.Equal(t, expectedTx.GetValue(), decodedTx.GetValue())
		require.Equal(t, expectedTx.GetGasLimit(), decodedTx.GetGasLimit())
		require.Equal(t, expectedTx.GetFeeCap(), decodedTx.GetFeeCap())
		require.Equal(t, expectedTx.GetData(), decodedTx.GetData())
	}
}

func TestWriteTransactions_EmptySlice(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	err := rawdb.WriteTransactions(tx, []types.Transaction{}, types.BaseTxnID(300))
	require.NoError(t, err)

	cursor, err := tx.Cursor(kv.EthTx)
	require.NoError(t, err)
	defer cursor.Close()

	k, _, err := cursor.First()
	require.NoError(t, err)
	require.Nil(t, k) // No data should be present
}

func TestWriteTransactions_WrapperBehavior(t *testing.T) {
	// This test verifies that WriteTransactions is truly a wrapper around WriteRawTransactions
	// by comparing the results of both functions with the same input

	_, tx1 := mdbxtest.NewTestTx(t)
	defer tx1.Rollback()

	_, tx2 := mdbxtest.NewTestTx(t)
	defer tx2.Rollback()

	tx := types.NewTransaction(1337, common.HexToAddress("0x1234"), uint256.NewInt(100), 21000, uint256.NewInt(1000000000), []byte{})
	txs := []types.Transaction{tx}

	baseTxnID := types.BaseTxnID(400)

	{
		err := rawdb.WriteTransactions(tx1, txs, baseTxnID)
		require.NoError(t, err)
	}

	encodedTx, err := rlp.EncodeToBytes(tx)
	require.NoError(t, err)
	rawTxs := [][]byte{encodedTx}

	err = rawdb.WriteRawTransactions(tx2, rawTxs, baseTxnID)
	require.NoError(t, err)

	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, baseTxnID.At(0))

	data1, err := tx1.GetOne(kv.EthTx, key)
	require.NoError(t, err)

	data2, err := tx2.GetOne(kv.EthTx, key)
	require.NoError(t, err)

	require.Equal(t, data1, data2, "WriteTransactions and WriteRawTransactions should produce identical results")
}

func TestWriteTransactions_SequentialTxnIDs(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	txs := make([]types.Transaction, 5)
	for i := range 5 {
		txs[i] = types.NewTransaction(uint64(i), common.HexToAddress("0x1234"), uint256.NewInt(uint64(i*100)), 21000, uint256.NewInt(1000000000), []byte{})
	}

	baseTxnID := types.BaseTxnID(500)

	err := rawdb.WriteTransactions(tx, txs, baseTxnID)
	require.NoError(t, err)

	// Verify each transaction was stored with the correct sequential ID
	for i := range 5 {
		expectedTxnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, expectedTxnID)

		rawTxData, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.NotEmpty(t, rawTxData, "Transaction %d should be stored", i)

		decodedTx, err := types.DecodeTransaction(rawTxData)
		require.NoError(t, err)
		require.Equal(t, uint64(i), decodedTx.GetNonce(), "Transaction %d should have correct nonce", i)
	}
}

func TestWriteRawTransactions_SequentialTxnIDs(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	// Create test raw transaction data
	rawTxs := [][]byte{
		[]byte("transaction_0"),
		[]byte("transaction_1"),
		[]byte("transaction_2"),
	}

	baseTxnID := types.BaseTxnID(600)

	err := rawdb.WriteRawTransactions(tx, rawTxs, baseTxnID)
	require.NoError(t, err)

	// Verify each transaction was stored with the correct sequential ID
	for i, expectedData := range rawTxs {
		expectedTxnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, expectedTxnID)

		actualData, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.Equal(t, expectedData, actualData, "Transaction %d should have correct data", i)
	}
}

func TestWriteTransactions_UniqueKeys(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	txs := make([]types.Transaction, 5)
	for i := range 5 {
		txs[i] = types.NewTransaction(uint64(i), common.HexToAddress("0x1234"), uint256.NewInt(uint64(i*100)), 21000, uint256.NewInt(1000000000), []byte{})
	}

	baseTxnID := types.BaseTxnID(700)

	err := rawdb.WriteTransactions(tx, txs, baseTxnID)
	require.NoError(t, err)

	usedKeys := make(map[string]bool)
	keysList := make([][]byte, 0, 5)

	for i := range 5 {
		expectedTxnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, expectedTxnID)

		keyStr := string(key)
		require.False(t, usedKeys[keyStr], "Key %x should be unique, but was already used for transaction %d", key, i)
		usedKeys[keyStr] = true
		keysList = append(keysList, append([]byte(nil), key...)) // Copy the key

		rawTxData, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.NotEmpty(t, rawTxData, "Transaction %d should be stored", i)
	}

	// Verify the keys are sequential (which also ensures they're unique)
	for i := 1; i < len(keysList); i++ {
		prevID := binary.BigEndian.Uint64(keysList[i-1])
		currID := binary.BigEndian.Uint64(keysList[i])
		require.Equal(t, prevID+1, currID, "Transaction IDs should be sequential (ID %d should be %d but got %d)", i, prevID+1, currID)
	}
}

func TestWriteRawTransactions_UniqueKeys(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	rawTxs := [][]byte{
		[]byte("transaction_0"),
		[]byte("transaction_1"),
		[]byte("transaction_2"),
		[]byte("transaction_3"),
	}

	baseTxnID := types.BaseTxnID(800)

	err := rawdb.WriteRawTransactions(tx, rawTxs, baseTxnID)
	require.NoError(t, err)

	usedKeys := make(map[string]bool)
	keysList := make([][]byte, 0, len(rawTxs))

	for i, expectedData := range rawTxs {
		expectedTxnID := baseTxnID.At(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, expectedTxnID)

		keyStr := string(key)
		require.False(t, usedKeys[keyStr], "Key %x should be unique, but was already used for transaction %d", key, i)
		usedKeys[keyStr] = true
		keysList = append(keysList, append([]byte(nil), key...)) // Copy the key

		actualData, err := tx.GetOne(kv.EthTx, key)
		require.NoError(t, err)
		require.Equal(t, expectedData, actualData, "Transaction %d should have correct data", i)
	}

	// Verify the keys are sequential (which also ensures they're unique)
	for i := 1; i < len(keysList); i++ {
		prevID := binary.BigEndian.Uint64(keysList[i-1])
		currID := binary.BigEndian.Uint64(keysList[i])
		require.Equal(t, prevID+1, currID, "Transaction IDs should be sequential (ID %d should be %d but got %d)", i, prevID+1, currID)
	}
}

func TestTxnRlpByIdxInBlock(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	const blockNum = uint64(1)
	blockHash := common.HexToHash("0xb10c")

	txn := types.NewTransaction(0, common.HexToAddress("0x1234"), uint256.NewInt(100), 21000, uint256.NewInt(1000000000), nil)
	err := rawdb.WriteBody(tx, blockHash, blockNum, &types.Body{Transactions: []types.Transaction{txn}})
	require.NoError(t, err)

	got, err := rawdb.TxnRlpByIdxInBlock(tx, blockHash, blockNum, 0)
	require.NoError(t, err)
	gotTxn, err := types.DecodeTransaction(got)
	require.NoError(t, err)
	require.Equal(t, txn.Hash(), gotTxn.Hash())

	got, err = rawdb.TxnRlpByIdxInBlock(tx, blockHash, blockNum, 1_000_000)
	require.NoError(t, err)
	require.Nil(t, got)

	// txn ids are global: an index past the block's end must not reach the next block's transactions
	nextTxn := types.NewTransaction(1, common.HexToAddress("0x5678"), uint256.NewInt(100), 21000, uint256.NewInt(1000000000), nil)
	require.NoError(t, rawdb.WriteBody(tx, common.HexToHash("0xb10d"), blockNum+1, &types.Body{Transactions: []types.Transaction{nextTxn}}))
	for _, i := range []int{-1, 1, 2, 3, 4} {
		got, err = rawdb.TxnRlpByIdxInBlock(tx, blockHash, blockNum, i)
		require.NoError(t, err)
		require.Nil(t, got, "index %d", i)
	}

	got, err = rawdb.TxnRlpByIdxInBlock(tx, common.HexToHash("0xdead"), blockNum, 0)
	require.NoError(t, err)
	require.Nil(t, got)
}

// Tests block header storage and retrieval operations.
// A header read by its hash keeps that hash, so Hash() does not hash the RLP again. The header is
// stored under a key that is not its RLP hash here, which only a kept hash can return.
func TestReadHeaderKeepsStoredHash(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	header := &types.Header{Number: *uint256.NewInt(42), Extra: []byte("test header")}
	enc, err := rlp.EncodeToBytes(header)
	require.NoError(t, err)
	storedUnder := common.Hash{0xab}
	require.NoError(t, tx.Put(kv.Headers, dbutils.HeaderKey(42, storedUnder), enc))

	read := rawdb.ReadHeader(tx, storedUnder, 42)
	require.NotNil(t, read)
	require.Equal(t, storedUnder, read.Hash())
}

func TestHeaderStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	ctx := m.Ctx
	br := m.BlockReader

	// Create a test header to move around the database and make sure it's really new
	header := &types.Header{Number: *uint256.NewInt(42), Extra: []byte("test header")}
	entry, err := br.Header(ctx, tx, header.Hash(), header.Number.Uint64())
	require.NoError(t, err)
	if entry != nil {
		t.Fatalf("Non existent header returned: %v", entry)
	}
	// Write and verify the header in the database
	require.NoError(t, rawdb.WriteHeader(tx, header))
	if entry, _ := br.Header(ctx, tx, header.Hash(), header.Number.Uint64()); entry == nil {
		t.Fatalf("Stored header not found")
	} else if entry.Hash() != header.Hash() {
		t.Fatalf("Retrieved header mismatch: have %v, want %v", entry, header)
	}
	if entry := rawdb.ReadHeaderRLP(tx, header.Hash(), header.Number.Uint64()); entry == nil {
		t.Fatalf("Stored header RLP not found")
	} else {
		hasher := keccak.NewFastKeccak()
		_, _ = hasher.Write(entry)

		if hash := common.BytesToHash(hasher.Sum(nil)); hash != header.Hash() {
			t.Fatalf("Retrieved RLP header mismatch: have %v, want %v", entry, header)
		}
	}
	// Delete the header and verify the execution
	rawdb.DeleteHeader(tx, header.Hash(), header.Number.Uint64())
	if entry, _ := br.Header(ctx, tx, header.Hash(), header.Number.Uint64()); entry != nil {
		t.Fatalf("Deleted header returned: %v", entry)
	}
}

// Tests block body storage and retrieval operations.
func TestBodyStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	ctx := m.Ctx
	br := m.BlockReader
	require := require.New(t)

	testKey, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	testAddr := crypto.PubkeyToAddress(testKey.PublicKey)

	mustSign := func(tx types.Transaction, s types.Signer) types.Transaction {
		r, err := types.SignTx(tx, s, testKey)
		require.NoError(err)
		return r
	}

	// prepare db so it works with our test
	signer1 := types.MakeSigner(chainspec.Mainnet.Config, 1, 0)
	body := &types.Body{
		Transactions: []types.Transaction{
			mustSign(types.NewTransaction(1, testAddr, &u256.Num1, 1, &u256.Num1, nil), *signer1),
			mustSign(types.NewTransaction(2, testAddr, &u256.Num1, 2, &u256.Num1, nil), *signer1),
		},
		Uncles: []*types.Header{{Extra: []byte("test header")}},
	}

	// Create a test body to move around the database and make sure it's really new
	hasher := keccak.NewFastKeccak()
	_ = rlp.Encode(hasher, body)
	hash := common.BytesToHash(hasher.Sum(nil))
	header := &types.Header{Number: *common.Num1}

	if entry, _ := br.BodyWithTransactions(ctx, tx, header.Hash(), 1); entry != nil {
		t.Fatalf("Non existent body returned: %v", entry)
	}
	require.NoError(rawdb.WriteCanonicalHash(tx, header.Hash(), 1))
	require.NoError(rawdb.WriteHeader(tx, header))
	require.NoError(rawdb.WriteBody(tx, header.Hash(), 1, body))
	if entry, _ := br.BodyWithTransactions(ctx, tx, header.Hash(), 1); entry == nil {
		t.Fatalf("Stored body not found")
	} else if types.DeriveSha(types.Transactions(entry.Transactions)) != types.DeriveSha(types.Transactions(body.Transactions)) || types.CalcUncleHash(entry.Uncles) != types.CalcUncleHash(body.Uncles) {
		t.Fatalf("Retrieved body mismatch: have %v, want %v", entry, body)
	}
	// Delete the body and verify the execution
	rawdb.DeleteBody(tx, hash, 1)
	if entry, _ := br.BodyWithTransactions(ctx, tx, hash, 1); entry != nil {
		t.Fatalf("Deleted body returned: %v", entry)
	}
}

// Tests block storage and retrieval operations.
func TestBlockStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	require := require.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(err)
	defer tx.Rollback()
	ctx := m.Ctx
	br, bw := m.BlocksIO()

	// Create a test block to move around the database and make sure it's really new
	block := types.NewBlockWithHeader(&types.Header{
		Number:      *common.Num1,
		Extra:       []byte("test block"),
		UncleHash:   empty.UncleHash,
		TxHash:      empty.RootHash,
		ReceiptHash: empty.RootHash,
	}, nil)
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent block returned: %v", entry)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent header returned: %v", entry)
	}
	if entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent body returned: %v", entry)
	}

	// Write and verify the block in the database
	err = rawdb.WriteBlock(tx, block)
	if err != nil {
		t.Fatalf("Could not write block: %v", err)
	}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored block not found")
	} else if entry.Hash() != block.Hash() {
		t.Fatalf("Retrieved block mismatch: have %v, want %v", entry, block)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored header not found")
	} else if entry.Hash() != block.Hash() {
		t.Fatalf("Retrieved header mismatch: have %v, want %v", entry, block.Header())
	}
	if err := rawdb.TruncateBlocks(t.Context(), tx, 2); err != nil {
		t.Fatal(err)
	}
	if entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored body not found")
	} else if types.DeriveSha(types.Transactions(entry.Transactions)) != types.DeriveSha(block.Transactions()) || types.CalcUncleHash(entry.Uncles) != types.CalcUncleHash(block.Uncles()) {
		t.Fatalf("Retrieved body mismatch: have %v, want %v", entry, block.Body())
	}
	// Delete the block and verify the execution
	if err := rawdb.TruncateBlocks(t.Context(), tx, block.NumberU64()); err != nil {
		t.Fatal(err)
	}
	//if err := DeleteBlock(tx, block.Hash(), block.NumberU64()); err != nil {
	//	t.Fatalf("Could not delete block: %v", err)
	//}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted block returned: %v", entry)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted header returned: %v", entry)
	}
	if entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted body returned: %v", entry)
	}

	// write again and delete it as old one
	require.NoError(rawdb.WriteBlock(tx, block))

	{
		// mark chain as bad
		//  - it must be not available by hash
		//  - but available by hash+num - if read num from kv.BadHeaderNumber table
		//  - prune blocks: must delete Canonical/NonCanonical/BadBlocks also
		foundBn, _ := br.BadHeaderNumber(ctx, tx, block.Hash())
		require.Nil(foundBn)
		found, _ := br.BlockByHash(ctx, tx, block.Hash())
		require.NotNil(found)

		err = rawdb.WriteCanonicalHash(tx, block.Hash(), block.NumberU64())
		require.NoError(err)
		err = rawdb.TruncateCanonicalHash(tx, block.NumberU64(), true)
		require.NoError(err)
		foundBlock, _ := br.BlockByHash(ctx, tx, block.Hash())
		require.Nil(foundBlock)

		foundBn = rawdb.ReadHeaderNumber(tx, block.Hash())
		require.Nil(foundBn)
		foundBn, _ = br.BadHeaderNumber(ctx, tx, block.Hash())
		require.NotNil(foundBn)
		foundBlock, _ = br.BlockByNumber(ctx, tx, *foundBn)
		require.Nil(foundBlock)
		foundBlock, _, _ = br.BlockWithSenders(ctx, tx, block.Hash(), *foundBn)
		require.NotNil(foundBlock)
	}

	// prune: [1: N)
	var deleted int
	deleted, err = bw.PruneBlocks(tx, 0, 1)
	require.NoError(err)
	require.Equal(0, deleted)
	entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.NotNil(entry)
	deleted, err = bw.PruneBlocks(tx, 1, 1)
	require.NoError(err)
	require.Equal(0, deleted)
	entry, _ = br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.NotNil(entry)
	deleted, err = bw.PruneBlocks(tx, 2, 1)
	require.NoError(err)
	require.Equal(1, deleted)
	entry, _ = br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.Nil(entry)
}

// Tests that partial block contents don't get reassembled into full blocks.
func TestPartialBlockStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	ctx := m.Ctx
	br := m.BlockReader

	block := types.NewBlockWithHeader(&types.Header{
		Extra:       []byte("test block"),
		UncleHash:   empty.UncleHash,
		TxHash:      empty.RootHash,
		ReceiptHash: empty.RootHash,
	}, nil)
	header := block.Header() // Not identical to struct literal above, due to other fields

	// Store a header and check that it's not recognized as a block
	if err := rawdb.WriteHeader(tx, header); err != nil {
		t.Fatal(err)
	}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent block returned: %v", entry)
	}
	rawdb.DeleteHeader(tx, block.Hash(), block.NumberU64())

	// Store a body and check that it's not recognized as a block
	if err := rawdb.WriteBody(tx, block.Hash(), block.NumberU64(), block.Body()); err != nil {
		t.Fatal(err)
	}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent block returned: %v", entry)
	}
	rawdb.DeleteBody(tx, block.Hash(), block.NumberU64())

	// Store a header and a body separately and check reassembly
	if err := rawdb.WriteHeader(tx, header); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBody(tx, block.Hash(), block.NumberU64(), block.Body()); err != nil {
		t.Fatal(err)
	}

	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored block not found")
	} else if entry.Hash() != block.Hash() {
		t.Fatalf("Retrieved block mismatch: have %v, want %v", entry, block)
	}
}

// Tests block total difficulty storage and retrieval operations.
func TestTdStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	// Create a test TD to move around the database and make sure it's really new
	hash, td := common.Hash{}, uint256.NewInt(314)
	entry, err := rawdb.ReadTd(tx, hash, 0)
	if err != nil {
		t.Fatalf("ReadTd failed: %v", err)
	}
	if entry != nil {
		t.Fatalf("Non existent TD returned: %v", entry)
	}
	// Write and verify the TD in the database
	err = rawdb.WriteTd(tx, hash, 0, *td)
	if err != nil {
		t.Fatalf("WriteTd failed: %v", err)
	}
	entry, err = rawdb.ReadTd(tx, hash, 0)
	if err != nil {
		t.Fatalf("ReadTd failed: %v", err)
	}
	if entry == nil {
		t.Fatalf("Stored TD not found")
	} else if entry.Cmp(td) != 0 {
		t.Fatalf("Retrieved TD mismatch: have %v, want %v", entry, td)
	}
	// Delete the TD and verify the execution
	err = rawdb.TruncateTd(tx, 0)
	if err != nil {
		t.Fatalf("DeleteTd failed: %v", err)
	}
	entry, err = rawdb.ReadTd(tx, hash, 0)
	if err != nil {
		t.Fatalf("ReadTd failed: %v", err)
	}
	if entry != nil {
		t.Fatalf("Deleted TD returned: %v", entry)
	}
}

// Tests that canonical numbers can be mapped to hashes and retrieved.
func TestCanonicalMappingStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	br := m.BlockReader

	// Create a test canonical number and assinged hash to move around
	hash, number := common.Hash{0: 0xff}, uint64(314)
	entry, _, err := br.CanonicalHash(m.Ctx, tx, number)
	if err != nil {
		t.Fatalf("ReadCanonicalHash failed: %v", err)
	}
	if entry != (common.Hash{}) {
		t.Fatalf("Non existent canonical mapping returned: %v", entry)
	}
	// Write and verify the TD in the database
	err = rawdb.WriteCanonicalHash(tx, hash, number)
	if err != nil {
		t.Fatalf("WriteCanonicalHash failed: %v", err)
	}
	entry, _, err = br.CanonicalHash(m.Ctx, tx, number)
	if err != nil {
		t.Fatalf("ReadCanonicalHash failed: %v", err)
	}
	if entry == (common.Hash{}) {
		t.Fatalf("Stored canonical mapping not found")
	} else if entry != hash {
		t.Fatalf("Retrieved canonical mapping mismatch: have %v, want %v", entry, hash)
	}
	// Delete the TD and verify the execution
	err = rawdb.TruncateCanonicalHash(tx, number, false)
	if err != nil {
		t.Fatalf("DeleteCanonicalHash failed: %v", err)
	}
	entry, _, err = br.CanonicalHash(m.Ctx, tx, number)
	if err != nil {
		t.Error(err)
	}
	if entry != (common.Hash{}) {
		t.Fatalf("Deleted canonical mapping returned: %v", entry)
	}
}

// Tests that head headers and head blocks can be assigned, individually.
func TestHeadStorage2(t *testing.T) {
	t.Parallel()
	_, db := mdbxtest.NewTestTx(t)

	blockHead := types.NewBlockWithHeader(&types.Header{Extra: []byte("test block header")}, nil)
	blockFull := types.NewBlockWithHeader(&types.Header{Extra: []byte("test block full")}, nil)

	// Check that no head entries are in a pristine database
	if entry := rawdb.ReadHeadHeaderHash(db); entry != (common.Hash{}) {
		t.Fatalf("Non head header entry returned: %v", entry)
	}
	if entry := rawdb.ReadHeadBlockHash(db); entry != (common.Hash{}) {
		t.Fatalf("Non head block entry returned: %v", entry)
	}
	// Assign separate entries for the head header and block
	if err := rawdb.WriteHeadHeaderHash(db, blockHead.Hash()); err != nil {
		t.Fatal(err)
	}
	rawdb.WriteHeadBlockHash(db, blockFull.Hash())

	// Check that both heads are present, and different (i.e. two heads maintained)
	if entry := rawdb.ReadHeadHeaderHash(db); entry != blockHead.Hash() {
		t.Fatalf("Head header hash mismatch: have %v, want %v", entry, blockHead.Hash())
	}
	if entry := rawdb.ReadHeadBlockHash(db); entry != blockFull.Hash() {
		t.Fatalf("Head block hash mismatch: have %v, want %v", entry, blockFull.Hash())
	}
}

// Tests that head headers and head blocks can be assigned, individually.
func TestHeadStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	blockHead := types.NewBlockWithHeader(&types.Header{Extra: []byte("test block header"), Number: *common.Num1}, nil)
	blockFull := types.NewBlockWithHeader(&types.Header{Extra: []byte("test block full"), Number: *common.Num1}, nil)

	// Assign separate entries for the head header and block
	require.NoError(t, rawdb.WriteHeadHeaderHash(tx, blockHead.Hash()))
	rawdb.WriteHeadBlockHash(tx, blockFull.Hash())

	// Check that both heads are present, and different (i.e. two heads maintained)
	if entry := rawdb.ReadHeadHeaderHash(tx); entry != blockHead.Hash() {
		t.Fatalf("Head header hash mismatch: have %v, want %v", entry, blockHead.Hash())
	}
	if entry := rawdb.ReadHeadBlockHash(tx); entry != blockFull.Hash() {
		t.Fatalf("Head block hash mismatch: have %v, want %v", entry, blockFull.Hash())
	}
}

// Tests that receipts associated with a single block can be stored and retrieved.
func TestBlockReceiptStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	br := m.BlockReader
	txNumReader := br.TxnumReader()
	require := require.New(t)
	ctx := m.Ctx

	// Create a live block since we need metadata to reconstruct the receipt
	tx1 := newTestLegacyTx(1, common.HexToAddress("0x1"), u256.Num1, 1, u256.Num1)
	tx2 := newTestLegacyTx(2, common.HexToAddress("0x2"), u256.Num2, 2, u256.Num2)

	header := &types.Header{Number: *common.Num1}
	body := &types.Body{Transactions: types.Transactions{tx1, tx2}}

	// Create the two receipts to manage afterwards
	receipt1 := &types.Receipt{
		Status:            types.ReceiptStatusFailed,
		CumulativeGasUsed: 1,
		Logs: []*types.Log{
			{Address: common.BytesToAddress([]byte{0x11})},
			{Address: common.BytesToAddress([]byte{0x01, 0x11})},
		},
		TxHash:          tx1.Hash(),
		ContractAddress: common.BytesToAddress([]byte{0x01, 0x11, 0x11}),
		GasUsed:         111111,
		BlockNumber:     &header.Number,
		BlockHash:       header.Hash(),

		TransactionIndex: 0,
	}
	receipt1.Bloom = types.CreateBloom(types.Receipts{receipt1})

	receipt2PostState := common.Hash{2}
	receipt2 := &types.Receipt{
		PostState:         receipt2PostState[:],
		CumulativeGasUsed: 2,
		Logs: []*types.Log{
			{Address: common.BytesToAddress([]byte{0x22})},
			{Address: common.BytesToAddress([]byte{0x02, 0x22})},
		},
		TxHash:           tx2.Hash(),
		ContractAddress:  common.BytesToAddress([]byte{0x02, 0x22, 0x22}),
		GasUsed:          222222,
		BlockNumber:      &header.Number,
		BlockHash:        header.Hash(),
		TransactionIndex: 1,
	}
	receipt2.Bloom = types.CreateBloom(types.Receipts{receipt2})
	receipts := types.Receipts{receipt1, receipt2}

	// Check that no receipt entries are in a pristine database
	hash := header.Hash() //common.BytesToHash([]byte{0x03, 0x14})

	require.NoError(rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()))
	require.NoError(rawdb.WriteHeader(tx, header))
	// Insert the body that corresponds to the receipts
	require.NoError(rawdb.WriteBody(tx, hash, 1, body))
	require.NoError(rawdb.AppendCanonicalTxNums(tx, 1))
	require.NoError(rawdb.WriteSenders(tx, hash, 1, body.SendersFromTxs()))

	var txNum uint64
	{
		blockNum := header.Number.Uint64()
		sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(m.DB))
		require.NoError(err)
		defer sd.Close()
		base, err := txNumReader.Min(t.Context(), tx, 1)
		require.NoError(err)
		// Insert the receipt slice into the database and check presence
		txNum = base
		require.NoError(rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, txNum))
		for i, r := range receipts {
			txNum = base + 1 + uint64(i)
			require.NoError(rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), r, txNum))
		}
		txNum = base + uint64(len(receipts)) + 1
		require.NoError(rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, txNum))

		// Compute and store the commitment
		_, err = sd.ComputeCommitment(ctx, tx, true, blockNum, txNum, "flush-commitment", nil)
		require.NoError(err)

		require.NoError(sd.Flush(ctx, tx))
	}

	b, _, err := br.BlockWithSenders(ctx, tx, hash, 1)
	require.NoError(err)
	require.NotNil(b)
	rs, err := rawdb.ReadReceiptsCacheV2(tx, b, txNumReader)
	require.NoError(err)
	require.NotEmpty(rs)
	require.NoError(checkReceiptsRLP(rs, receipts))

	// Ensure that receipts without metadata can be returned without the block body too
	rFromDB, err := rawdb.ReadReceiptsCacheV2(tx, b, txNumReader)
	require.NoError(err)
	require.NoError(checkReceiptsRLP(rFromDB, receipts))

	require.NoError(rawdb.WriteHeader(tx, header))
	// Sanity check that body alone without the receipt is a full purge
	require.NoError(rawdb.WriteBody(tx, hash, 1, body))
	b, _, err = br.BlockWithSenders(ctx, tx, hash, 1)
	require.NoError(err)
	require.NotNil(b)
}

func TestReadReceiptsCacheV2BadTxIndex(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		index  func(txNum uint64) uint
		served bool // by the single-receipt reader, with the position as its index.
	}{
		{"txNum as index", func(txNum uint64) uint { return uint(txNum) }, true},
		{"another index", func(uint64) uint { return 3_468_750_000 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
			tx, err := m.DB.BeginTemporalRw(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			br := m.BlockReader
			txNumReader := br.TxnumReader()
			ctx := m.Ctx

			tx1 := newTestLegacyTx(1, common.HexToAddress("0x1"), u256.Num1, 1, u256.Num1)
			tx2 := newTestLegacyTx(2, common.HexToAddress("0x2"), u256.Num2, 2, u256.Num2)

			header := &types.Header{Number: *common.Num1}
			hash := header.Hash()
			body := &types.Body{Transactions: types.Transactions{tx1, tx2}}
			require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, header.Number.Uint64()))
			require.NoError(t, rawdb.WriteHeader(tx, header))
			require.NoError(t, rawdb.WriteBody(tx, hash, 1, body))
			require.NoError(t, rawdb.AppendCanonicalTxNums(tx, 1))
			require.NoError(t, rawdb.WriteSenders(tx, hash, 1, body.SendersFromTxs()))

			blockNum := header.Number.Uint64()
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(m.DB))
			require.NoError(t, err)
			defer sd.Close()
			base, err := txNumReader.Min(t.Context(), tx, blockNum)
			require.NoError(t, err)
			badReceipt := &types.Receipt{
				Status:            types.ReceiptStatusSuccessful,
				CumulativeGasUsed: 1,
				GasUsed:           1,
				BlockNumber:       &header.Number,
				BlockHash:         hash,
				TransactionIndex:  tc.index(base + 1),
			}
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base))
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), badReceipt, base+1))
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base+2))
			_, err = sd.ComputeCommitment(ctx, tx, true, blockNum, base+2, "flush-commitment", nil)
			require.NoError(t, err)
			require.NoError(t, sd.Flush(ctx, tx))

			b, _, err := br.BlockWithSenders(ctx, tx, hash, 1)
			require.NoError(t, err)
			require.NotNil(t, b)
			rs, err := rawdb.ReadReceiptsCacheV2(tx, b, txNumReader)
			require.NoError(t, err)
			require.Empty(t, rs)
			r, ok, err := rawdb.ReadReceiptCacheV2(tx, rawdb.RCacheV2Query{BlockNum: blockNum, BlockHash: hash, TxnHash: tx1.Hash(), TxNum: base + 1}, 0)
			require.NoError(t, err)
			require.Equal(t, tc.served, ok)
			if !tc.served {
				require.Nil(t, r)
				return
			}
			require.Equal(t, uint(0), r.TransactionIndex)
			require.Equal(t, uint64(1), r.CumulativeGasUsed)
		})
	}
}

func TestReadReceiptsCacheV2UnorderedTxIndex(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	br := m.BlockReader
	txNumReader := br.TxnumReader()
	ctx := m.Ctx

	tx1 := newTestLegacyTx(1, common.HexToAddress("0x1"), u256.Num1, 1, u256.Num1)
	tx2 := newTestLegacyTx(2, common.HexToAddress("0x2"), u256.Num2, 2, u256.Num2)

	header := &types.Header{Number: *common.Num1}
	hash := header.Hash()
	body := &types.Body{Transactions: types.Transactions{tx1, tx2}}
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, header.Number.Uint64()))
	require.NoError(t, rawdb.WriteHeader(tx, header))
	require.NoError(t, rawdb.WriteBody(tx, hash, 1, body))
	require.NoError(t, rawdb.AppendCanonicalTxNums(tx, 1))
	require.NoError(t, rawdb.WriteSenders(tx, hash, 1, body.SendersFromTxs()))

	receipt1 := &types.Receipt{
		Status:            types.ReceiptStatusSuccessful,
		CumulativeGasUsed: 1,
		GasUsed:           1,
		BlockNumber:       &header.Number,
		BlockHash:         hash,
		TransactionIndex:  1,
	}

	blockNum := header.Number.Uint64()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(m.DB))
	require.NoError(t, err)
	defer sd.Close()
	base, err := txNumReader.Min(t.Context(), tx, blockNum)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base))
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), receipt1, base+1))
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base+2))
	_, err = sd.ComputeCommitment(ctx, tx, true, blockNum, base+2, "flush-commitment", nil)
	require.NoError(t, err)
	require.NoError(t, sd.Flush(ctx, tx))

	b, _, err := br.BlockWithSenders(ctx, tx, hash, 1)
	require.NoError(t, err)
	require.NotNil(t, b)
	rs, err := rawdb.ReadReceiptsCacheV2(tx, b, txNumReader)
	require.NoError(t, err)
	require.Empty(t, rs)
}

func TestReadReceiptsCacheV2DerivesTxHashes(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	br := m.BlockReader
	txNumReader := br.TxnumReader()
	ctx := m.Ctx

	txns := types.Transactions{
		newTestLegacyTx(1, common.HexToAddress("0x1"), u256.Num1, 1, u256.Num1),
		newTestLegacyTx(2, common.HexToAddress("0x2"), u256.Num2, 2, u256.Num2),
		newTestLegacyTx(3, common.HexToAddress("0x3"), u256.Num1, 3, u256.Num1),
	}
	header := &types.Header{Number: *common.Num1}
	hash := header.Hash()
	body := &types.Body{Transactions: txns}
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, header.Number.Uint64()))
	require.NoError(t, rawdb.WriteHeader(tx, header))
	require.NoError(t, rawdb.WriteBody(tx, hash, 1, body))
	require.NoError(t, rawdb.AppendCanonicalTxNums(tx, 1))
	require.NoError(t, rawdb.WriteSenders(tx, hash, 1, body.SendersFromTxs()))

	blockNum := header.Number.Uint64()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(m.DB))
	require.NoError(t, err)
	defer sd.Close()
	base, err := txNumReader.Min(t.Context(), tx, blockNum)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base))
	for i := range txns {
		r := &types.Receipt{
			Status:            types.ReceiptStatusSuccessful,
			CumulativeGasUsed: uint64(i + 1),
			GasUsed:           1,
			Logs:              []*types.Log{{Address: common.BytesToAddress([]byte{byte(i + 1)})}},
			TransactionIndex:  uint(i),
		}
		require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), r, base+1+uint64(i)))
	}
	last := base + uint64(len(txns)) + 1
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, last))
	_, err = sd.ComputeCommitment(ctx, tx, true, blockNum, last, "flush-commitment", nil)
	require.NoError(t, err)
	require.NoError(t, sd.Flush(ctx, tx))

	b, _, err := br.BlockWithSenders(ctx, tx, hash, 1)
	require.NoError(t, err)
	require.NotNil(t, b)
	rs, err := rawdb.ReadReceiptsCacheV2(tx, b, txNumReader)
	require.NoError(t, err)
	require.Len(t, rs, len(txns))
	for i, r := range rs {
		require.Equal(t, txns[i].Hash(), r.TxHash)
		require.Len(t, r.Logs, 1)
		require.Equal(t, txns[i].Hash(), r.Logs[0].TxHash)

		require.True(t, r.Bloom.IsEmpty())
		r.Logs[0].Address = common.Address{0xff} // a bloom derived at read time would miss this address
		want := types.CreateBloom(types.Receipts{{Logs: types.Logs{{Address: common.Address{0xff}}}}})
		require.Equal(t, want, *r.LogsBloom())
	}
}

// Tests block storage and retrieval operations with withdrawals.
func TestBlockWithdrawalsStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	require := require.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(err)
	defer tx.Rollback()
	br, bw := m.BlocksIO()
	ctx := t.Context()

	// create fake withdrawals
	w := types.Withdrawal{
		Index:     15,
		Validator: 5500,
		Address:   common.Address{0: 0xff},
		Amount:    1000,
	}

	w2 := types.Withdrawal{
		Index:     16,
		Validator: 5501,
		Address:   common.Address{0: 0xff},
		Amount:    1001,
	}

	withdrawals := []*types.Withdrawal{&w, &w2}

	// Create a test block to move around the database and make sure it's really new
	block := types.NewBlockWithHeader(&types.Header{
		Number:      *common.Num1,
		Extra:       []byte("test block"),
		UncleHash:   empty.UncleHash,
		TxHash:      empty.RootHash,
		ReceiptHash: empty.RootHash,
	}, nil)
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent block returned: %v", entry)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent header returned: %v", entry)
	}
	if entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Non existent body returned: %v", entry)
	}

	// Write withdrawals to block
	wBlock := types.NewBlockFromStorage(block.Hash(), block.Header(), block.Transactions(), block.Uncles(), withdrawals, nil)
	if err := rawdb.WriteHeader(tx, wBlock.HeaderNoCopy()); err != nil {
		t.Fatalf("Could not write body: %v", err)
	}
	if err := rawdb.WriteBody(tx, wBlock.Hash(), wBlock.NumberU64(), wBlock.Body()); err != nil {
		t.Fatalf("Could not write body: %v", err)
	}

	// Write and verify the block in the database
	err = rawdb.WriteBlock(tx, wBlock)
	if err != nil {
		t.Fatalf("Could not write block: %v", err)
	}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored block not found")
	} else if entry.Hash() != block.Hash() {
		t.Fatalf("Retrieved block mismatch: have %v, want %v", entry, block)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry == nil {
		t.Fatalf("Stored header not found")
	} else if entry.Hash() != block.Hash() {
		t.Fatalf("Retrieved header mismatch: have %v, want %v", entry, block.Header())
	}
	if err := rawdb.TruncateBlocks(t.Context(), tx, 2); err != nil {
		t.Fatal(err)
	}
	entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	if entry == nil {
		t.Fatalf("Stored body not found")
	} else if types.DeriveSha(types.Transactions(entry.Transactions)) != types.DeriveSha(block.Transactions()) || types.CalcUncleHash(entry.Uncles) != types.CalcUncleHash(block.Uncles()) {
		t.Fatalf("Retrieved body mismatch: have %v, want %v", entry, block.Body())
	}

	// Verify withdrawals on block
	readWithdrawals := entry.Withdrawals
	if len(readWithdrawals) != len(withdrawals) {
		t.Fatalf("Retrieved withdrawals mismatch: have %v, want %v", readWithdrawals, withdrawals)
	}

	rw := readWithdrawals[0]
	rw2 := readWithdrawals[1]

	require.NotNil(rw)
	require.Equal(hexutil.Uint64(15), rw.Index)
	require.Equal(hexutil.Uint64(5500), rw.Validator)
	require.Equal(common.Address{0: 0xff}, rw.Address)
	require.Equal(hexutil.Uint64(1000), rw.Amount)

	require.NotNil(rw2)
	require.Equal(hexutil.Uint64(16), rw2.Index)
	require.Equal(hexutil.Uint64(5501), rw2.Validator)
	require.Equal(common.Address{0: 0xff}, rw2.Address)
	require.Equal(hexutil.Uint64(1001), rw2.Amount)

	// Delete the block and verify the execution
	if err := rawdb.TruncateBlocks(t.Context(), tx, block.NumberU64()); err != nil {
		t.Fatal(err)
	}
	//if err := DeleteBlock(tx, block.Hash(), block.NumberU64()); err != nil {
	//	t.Fatalf("Could not delete block: %v", err)
	//}
	if entry, _, _ := br.BlockWithSenders(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted block returned: %v", entry)
	}
	if entry, _ := br.Header(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted header returned: %v", entry)
	}
	if entry, _ := br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64()); entry != nil {
		t.Fatalf("Deleted body returned: %v", entry)
	}

	// write again and delete it as old one
	if err := rawdb.WriteBlock(tx, block); err != nil {
		t.Fatalf("Could not write block: %v", err)
	}
	// prune: [1: N)
	var deleted int
	deleted, err = bw.PruneBlocks(tx, 0, 1)
	require.NoError(err)
	require.Equal(0, deleted)
	entry, _ = br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.NotNil(entry)
	deleted, err = bw.PruneBlocks(tx, 1, 1)
	require.NoError(err)
	require.Equal(0, deleted)
	entry, _ = br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.NotNil(entry)
	deleted, err = bw.PruneBlocks(tx, 2, 1)
	require.NoError(err)
	require.Equal(1, deleted)
	entry, _ = br.BodyWithTransactions(ctx, tx, block.Hash(), block.NumberU64())
	require.Nil(entry)
}

func TestReadBlockDoesNotLoadBlockAccessList(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	emptyBALHash := empty.BlockAccessListHash
	withdrawalsHash := empty.RootHash
	blobGas := uint64(0)
	parentBeaconBlockRoot := common.Hash{}
	requestsHash := common.Hash{}
	block := types.NewBlockWithHeader(&types.Header{
		Number:                *uint256.NewInt(1),
		Extra:                 []byte("test block"),
		UncleHash:             empty.UncleHash,
		TxHash:                empty.RootHash,
		ReceiptHash:           empty.RootHash,
		BaseFee:               uint256.NewInt(1),
		WithdrawalsHash:       &withdrawalsHash,
		BlobGasUsed:           &blobGas,
		ExcessBlobGas:         &blobGas,
		ParentBeaconBlockRoot: &parentBeaconBlockRoot,
		RequestsHash:          &requestsHash,
		BlockAccessListHash:   &emptyBALHash,
	}, nil)
	require.NoError(t, rawdb.WriteBlock(tx, block))
	require.NoError(t, rawdb.WriteBlockAccessListBytes(tx, block.Hash(), block.NumberU64(), []byte{0xff}))

	getter := &blockAccessListTrackingGetter{Getter: tx}
	readBlock := rawdb.ReadBlock(getter, block.Hash(), block.NumberU64())
	require.NotNil(t, readBlock)
	require.False(t, getter.read)
	require.Nil(t, readBlock.BlockAccessList())
}

func TestBlockAccessListStorage(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	block := types.NewBlockWithHeader(&types.Header{
		Number:      *uint256.NewInt(1),
		Extra:       []byte("test block"),
		UncleHash:   empty.UncleHash,
		TxHash:      empty.RootHash,
		ReceiptHash: empty.RootHash,
	}, nil)

	data, err := rawdb.ReadBlockAccessListBytes(tx, block.Hash(), block.NumberU64())
	require.NoError(t, err)
	require.Empty(t, data)

	nonEmpty := types.BlockAccessList{
		{
			Address: common.HexToAddress("0x00000000000000000000000000000000000000aa"),
		},
	}
	nonEmptyBytes, err := types.EncodeBlockAccessListBytes(nonEmpty)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteBlockAccessListBytes(tx, block.Hash(), block.NumberU64(), nonEmptyBytes))

	data, err = rawdb.ReadBlockAccessListBytes(tx, block.Hash(), block.NumberU64())
	require.NoError(t, err)
	require.Equal(t, nonEmptyBytes, data)

	decoded, err := types.DecodeBlockAccessListBytes(data)
	require.NoError(t, err)
	require.NoError(t, decoded.Validate())
	require.Equal(t, nonEmpty.Hash(), decoded.Hash())

	emptyBytes, err := types.EncodeBlockAccessListBytes(nil)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteBlockAccessListBytes(tx, block.Hash(), block.NumberU64(), emptyBytes))

	data, err = rawdb.ReadBlockAccessListBytes(tx, block.Hash(), block.NumberU64())
	require.NoError(t, err)
	require.Equal(t, emptyBytes, data)

	decoded, err = types.DecodeBlockAccessListBytes(data)
	require.NoError(t, err)
	// EIP-7928: Decoding 0xc0 (empty RLP list) should return an initialized empty slice,
	// rather than nil, to distinguish a valid empty BAL from a missing/pruned one.
	require.NotNil(t, decoded)
	require.Empty(t, decoded)
	require.NoError(t, decoded.Validate())
	require.Equal(t, empty.BlockAccessListHash, decoded.Hash())
}

// Tests pre-shanghai body to make sure withdrawals doesn't panic
func TestPreShanghaiBodyNoPanicOnWithdrawals(t *testing.T) {
	t.Parallel()
	require := require.New(t)

	const bodyRlp = "f902bef8bef85d0101019471562b71999873db5b286df957af199ec94617f701801ca023f4aad9a71341d2990012a732366c3bc8a4ce9ff54c05546a9487445ac67692a0290d3a1411c2a675a4c12c98af60e34ea4d689f0ddfe0250a9e09c0819dfe3bff85d0201029471562b71999873db5b286df957af199ec94617f701801ca0f824d7edc241758aca948ff34d3797e4e31003f76cc9e05fb9c19e967fc48113a070e1389f0fa23fe765a04b23e98f98db6d630e3a035c1c7c968142ababb85a1df901fbf901f8a00000000000000000000000000000000000000000000000000000000000000000a00000000000000000000000000000000000000000000000000000000000000000940000000000000000000000000000000000000000a00000000000000000000000000000000000000000000000000000000000000000a00000000000000000000000000000000000000000000000000000000000000000a00000000000000000000000000000000000000000000000000000000000000000b901000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000080808080808b7465737420686561646572a00000000000000000000000000000000000000000000000000000000000000000880000000000000000"
	bstring, _ := hex.DecodeString(bodyRlp)

	body := new(types.Body)
	require.NoError(rlp.DecodeBytes(bstring, body))

	require.Nil(body.Withdrawals)
	require.Len(body.Transactions, 2)
}

// Tests pre-shanghai bodyForStorage to make sure withdrawals doesn't panic
func TestPreShanghaiBodyForStorageNoPanicOnWithdrawals(t *testing.T) {
	t.Parallel()
	require := require.New(t)

	const bodyForStorageRlp = "c38002c0"
	bstring, _ := hex.DecodeString(bodyForStorageRlp)

	body := new(types.BodyForStorage)
	require.NoError(rlp.DecodeBytes(bstring, body))

	require.Nil(body.Withdrawals)
	require.Equal(uint32(2), body.TxCount)
}

// Tests shanghai bodyForStorage to make sure withdrawals are present
func TestShanghaiBodyForStorageHasWithdrawals(t *testing.T) {
	t.Parallel()
	require := require.New(t)

	const bodyForStorageRlp = "f83f8002c0f83adc0f82157c94ff000000000000000000000000000000000000008203e8dc1082157d94ff000000000000000000000000000000000000008203e9"
	bstring, _ := hex.DecodeString(bodyForStorageRlp)

	body := new(types.BodyForStorage)
	require.NoError(rlp.DecodeBytes(bstring, body))

	require.NotNil(body.Withdrawals)
	require.Len(body.Withdrawals, 2)
	require.Equal(uint32(2), body.TxCount)
}

// Tests shanghai bodyForStorage to make sure when no withdrawals the slice is empty (not nil)
func TestShanghaiBodyForStorageNoWithdrawals(t *testing.T) {
	t.Parallel()
	require := require.New(t)

	const bodyForStorageRlp = "c48002c0c0"
	bstring, _ := hex.DecodeString(bodyForStorageRlp)

	body := new(types.BodyForStorage)
	require.NoError(rlp.DecodeBytes(bstring, body))

	require.NotNil(body.Withdrawals)
	require.Empty(body.Withdrawals)
	require.Equal(uint32(2), body.TxCount)
}

func TestBadBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := execmoduletester.New(t)
	tx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	require := require.New(t)
	testKey, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	testAddr := crypto.PubkeyToAddress(testKey.PublicKey)

	mustSign := func(tx types.Transaction, s types.Signer) types.Transaction {
		r, err := types.SignTx(tx, s, testKey)
		require.NoError(err)
		return r
	}

	putBlock := func(number uint64) common.Hash {
		// prepare db so it works with our test
		signer1 := types.MakeSigner(chainspec.Mainnet.Config, number, number-1)
		body := &types.Body{
			Transactions: []types.Transaction{
				mustSign(types.NewTransaction(number, testAddr, &u256.Num1, 1, &u256.Num1, nil), *signer1),
				mustSign(types.NewTransaction(number+1, testAddr, &u256.Num1, 2, &u256.Num1, nil), *signer1),
			},
			Uncles: []*types.Header{{Extra: []byte("test header")}},
		}

		header := &types.Header{}
		header.Number.SetUint64(number)
		require.NoError(rawdb.WriteCanonicalHash(tx, header.Hash(), number))
		require.NoError(rawdb.WriteHeader(tx, header))
		require.NoError(rawdb.WriteBody(tx, header.Hash(), number, body))

		return header.Hash()
	}
	require.NoError(rawdb.ResetBadBlockCache(tx, 4))

	// put some blocks
	for i := 1; i <= 6; i++ {
		putBlock(uint64(i))
	}
	hash1 := putBlock(7)
	hash2 := putBlock(8)
	hash3 := putBlock(9)
	hash4 := putBlock(10)

	// mark some blocks as bad
	require.NoError(rawdb.TruncateCanonicalHash(tx, 7, true))
	badBlks, err := rawdb.GetLatestBadBlocks(tx)
	require.NoError(err)
	require.Len(badBlks, 4)

	require.Equal(badBlks[0].Hash(), hash4)
	require.Equal(badBlks[1].Hash(), hash3)
	require.Equal(badBlks[2].Hash(), hash2)
	require.Equal(badBlks[3].Hash(), hash1)

	// testing the "limit"
	require.NoError(rawdb.ResetBadBlockCache(tx, 2))
	badBlks, err = rawdb.GetLatestBadBlocks(tx)
	require.NoError(err)
	require.Len(badBlks, 2)
	require.Equal(badBlks[0].Hash(), hash4)
	require.Equal(badBlks[1].Hash(), hash3)

	// a reset that fails mid-load must not leave a half-filled cache installed
	require.Error(rawdb.ResetBadBlockCache(forEachErrTx{err: errors.New("read failed")}, 4))

	badBlks, err = rawdb.GetLatestBadBlocks(tx)
	require.NoError(err)
	require.Len(badBlks, 4)
	require.Equal(badBlks[0].Hash(), hash4)
}

type forEachErrTx struct {
	kv.Tx
	err error
}

func (t forEachErrTx) ForEach(string, []byte, func(k, v []byte) error) error { return t.err }

// TestGetLatestBadBlocksConcurrentWithFailingReset pins that GetLatestBadBlocks never
// panics or blows up when ResetBadBlockCache runs concurrently, including resets that
// fail mid-load and clear the shared cache out from under an in-flight reader.
func TestGetLatestBadBlocksConcurrentWithFailingReset(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	// Not t.Parallel(): bheapCache is a package-level global also touched by
	// other tests (e.g. TestBadBlocks), which also run in parallel with each
	// other. Running this one sequentially avoids cross-test interference on
	// that shared state; the concurrency under test is the goroutines below.
	m := execmoduletester.New(t)

	rwTx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	require.NoError(t, rawdb.ResetBadBlockCache(rwTx, 4))
	require.NoError(t, rwTx.Commit())

	const iterations = 200
	var wg sync.WaitGroup
	for i := range iterations {
		wg.Add(2)
		go func() {
			defer wg.Done()
			roTx, err := m.DB.BeginRo(m.Ctx)
			if err != nil {
				return
			}
			defer roTx.Rollback()
			// ErrBadBlockCacheEmptyAfterReset is the one expected outcome under this
			// test's artificially dense failure injection (see ResetBadBlockCache's
			// doc comment); anything else is a real failure.
			_, err = rawdb.GetLatestBadBlocks(roTx)
			if err != nil {
				assert.ErrorIs(t, err, rawdb.ErrBadBlockCacheEmptyAfterReset)
			}
		}()
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				roTx, err := m.DB.BeginRo(m.Ctx)
				if err != nil {
					return
				}
				defer roTx.Rollback()
				_ = rawdb.ResetBadBlockCache(roTx, 4)
			} else {
				_ = rawdb.ResetBadBlockCache(forEachErrTx{err: errors.New("boom")}, 4)
			}
		}(i)
	}
	wg.Wait()
}

// TestGetLatestBadBlocksConcurrentWithTruncateCanonicalHash pins that reading the bad-block
// cache holds the same lock TruncateCanonicalHash uses to push into it in place, so SortedValues
// never iterates the heap's backing slice while a concurrent truncate is mutating it.
func TestGetLatestBadBlocksConcurrentWithTruncateCanonicalHash(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	// Not t.Parallel(): see TestGetLatestBadBlocksConcurrentWithFailingReset.
	m := execmoduletester.New(t)

	const numCanonical = 50
	setupTx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer setupTx.Rollback()
	for i := uint64(1); i <= numCanonical; i++ {
		require.NoError(t, rawdb.WriteCanonicalHash(setupTx, common.Hash{byte(i)}, i))
	}
	require.NoError(t, rawdb.ResetBadBlockCache(setupTx, 100))
	require.NoError(t, setupTx.Commit())

	const iterations = 100
	var wg sync.WaitGroup
	for range iterations {
		wg.Add(2)
		go func() {
			defer wg.Done()
			roTx, err := m.DB.BeginRo(m.Ctx)
			if err != nil {
				return
			}
			defer roTx.Rollback()
			_, err = rawdb.GetLatestBadBlocks(roTx)
			assert.NoError(t, err)
		}()
		go func() {
			defer wg.Done()
			// Never committed, so the same numCanonical rows are still there for
			// the next goroutine's truncate to push into the live heap again.
			rwTx, err := m.DB.BeginRw(m.Ctx)
			if err != nil {
				return
			}
			defer rwTx.Rollback()
			assert.NoError(t, rawdb.TruncateCanonicalHash(rwTx, 1, true))
		}()
	}
	wg.Wait()
}

func checkReceiptsRLP(have, want types.Receipts) error {
	if len(have) != len(want) {
		return fmt.Errorf("receipts sizes mismatch: have %d, want %d", len(have), len(want))
	}
	for i := range want {
		rlpHave, err := rlp.EncodeToBytes(have[i])
		if err != nil {
			return err
		}
		rlpWant, err := rlp.EncodeToBytes(want[i])
		if err != nil {
			return err
		}
		if !bytes.Equal(rlpHave, rlpWant) {
			return fmt.Errorf("receipt #%d: receipt mismatch: have %s, want %s", i, hex.EncodeToString(rlpHave), hex.EncodeToString(rlpWant))
		}
	}
	return nil
}

// Bodies count two system txn slots that have no kv.EthTx entries, and side-chain
// blocks share the same monotonic txn-id space. A reader that seeks from the system
// slot and takes TxCount raw entries therefore drifts past its block and returns
// another chain's transactions.
func TestRawTransactionsRangeExcludesForeignTxns(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	require := require.New(t)
	genesisHash := common.Hash{0x0e}
	require.NoError(rawdb.WriteBodyForStorage(tx, genesisHash, 0, &types.BodyForStorage{BaseTxnID: 0, TxCount: 2}))
	require.NoError(rawdb.WriteCanonicalHash(tx, genesisHash, 0))
	sideHash := common.Hash{0xaa}
	txSide := []byte{0xa1}
	require.NoError(rawdb.WriteBodyForStorage(tx, sideHash, 1, &types.BodyForStorage{BaseTxnID: 2, TxCount: 3}))
	require.NoError(rawdb.WriteRawTransactions(tx, [][]byte{txSide}, 2))
	canonHash := common.Hash{0xbb}
	txCanon := []byte{0xb1}
	require.NoError(rawdb.WriteBodyForStorage(tx, canonHash, 1, &types.BodyForStorage{BaseTxnID: 5, TxCount: 3}))
	require.NoError(rawdb.WriteRawTransactions(tx, [][]byte{txCanon}, 5))
	require.NoError(rawdb.WriteCanonicalHash(tx, canonHash, 1))
	txs, err := rawdb.RawTransactionsRange(tx, 0, 1)
	require.NoError(err)
	require.Equal([][]byte{txCanon}, txs)
}

func TestRaiseCaplinBlobsArchiveFromSlotKeepsHighest(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)

	got, err := rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
	require.NoError(t, err)
	require.Zero(t, got)

	for _, slot := range []uint64{2_000_000, 1_000_000, 0} {
		require.NoError(t, rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, slot))
	}
	got, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
	require.NoError(t, err)
	require.Equal(t, uint64(2_000_000), got)

	require.NoError(t, rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, 3_000_000))
	got, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
	require.NoError(t, err)
	require.Equal(t, uint64(3_000_000), got)
}

func TestReadBlockWithSendersAndTxnHashes(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	defer tx.Rollback()

	to := common.HexToAddress("0x1234")
	txs := []types.Transaction{
		types.NewTransaction(0, to, uint256.NewInt(100), 21000, uint256.NewInt(1000000000), []byte("legacy")),
		&types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 21000, Data: []byte("dynamic fee")},
			ChainID:  u256.Num1,
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		},
	}
	block := types.NewBlock(&types.Header{Number: *common.Num1, Extra: []byte("txn hashes")}, txs, nil, nil, nil, nil)
	require.NoError(t, rawdb.WriteBlock(tx, block))

	read, _, err := rawdb.ReadBlockWithSenders(tx, block.Hash(), block.NumberU64(), true)
	require.NoError(t, err)
	require.NotNil(t, read)
	require.Len(t, read.Transactions(), len(txs))
	for i, txn := range read.Transactions() {
		require.Equal(t, txs[i].Hash(), txn.Hash(), "txn %d", i)
	}
}

func TestReadBlockReceiptsCacheV2RangeMatchesSeek(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		txns  int
		index func(i int) uint
		want  int
	}{
		{"ordered", 3, func(i int) uint { return uint(i) }, 3},
		{"bad index", 3, func(int) uint { return 7 }, 0},
		{"ordered large block", 300, func(i int) uint { return uint(i) }, 300},
		{"gap in the last receipt", 300, func(i int) uint {
			if i == 299 {
				return 0
			}
			return uint(i)
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := execmoduletester.New(t, execmoduletester.WithEnableDomain(kv.RCacheDomain))
			tx, err := m.DB.BeginTemporalRw(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			txNumReader := m.BlockReader.TxnumReader()

			txns := make(types.Transactions, tc.txns)
			for i := range txns {
				txns[i] = newTestLegacyTx(uint64(i), common.Address{byte(i), byte(i >> 8)}, u256.Num1, 1, u256.Num1)
			}
			header := &types.Header{Number: *common.Num1}
			hash := header.Hash()
			body := &types.Body{Transactions: txns}
			require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 1))
			require.NoError(t, rawdb.WriteHeader(tx, header))
			require.NoError(t, rawdb.WriteBody(tx, hash, 1, body))
			require.NoError(t, rawdb.AppendCanonicalTxNums(tx, 1))

			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(m.DB))
			require.NoError(t, err)
			defer sd.Close()
			base, err := txNumReader.Min(t.Context(), tx, 1)
			require.NoError(t, err)
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, base))
			for i := range txns {
				r := &types.Receipt{
					Status:            types.ReceiptStatusSuccessful,
					CumulativeGasUsed: uint64(i + 1),
					Logs:              types.Logs{{Address: common.Address{byte(i)}, Data: []byte{byte(i)}}},
					TransactionIndex:  tc.index(i),
				}
				require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), r, base+1+uint64(i)))
			}
			end := base + uint64(len(txns)) + 1
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, end))
			_, err = sd.ComputeCommitment(m.Ctx, tx, true, 1, end, "flush-commitment", nil)
			require.NoError(t, err)
			require.NoError(t, sd.Flush(m.Ctx, tx))

			want, err := rawdb.ReadBlockReceiptsCacheV2(m.Ctx, tx, 1, txNumReader)
			require.NoError(t, err)
			got, complete, err := rawdb.ReadBlockReceiptsCacheV2Range(m.Ctx, tx, 1, txNumReader)
			require.NoError(t, err)
			require.Len(t, want, tc.want)
			for _, r := range want {
				r.Bloom = types.CreateBloom(types.Receipts{r})
			}
			require.Equal(t, want, got)
			require.Equal(t, tc.want == len(txns), complete)
		})
	}
}
