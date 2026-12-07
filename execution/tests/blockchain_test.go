// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"context"
	"crypto/ecdsa"
	"fmt"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/rawdb"
	libchain "github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

var (
	canonicalSeed = 1
	forkSeed      = 2
	triesInMemory = 128
)

// makeBlockChain creates a deterministic chain of blocks rooted at parent.
func makeBlockChain(parent *types.Block, n int, m *execmoduletester.ExecModuleTester, seed int) *blockgen.ChainPack {
	chain, _ := m.GenerateChainFrom(parent, n, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{0: byte(seed), 19: byte(i)})
	})
	return chain
}

// newCanonical creates a chain database, and injects a deterministic canonical
// chain. Depending on the full flag, if creates either a full block chain or a
// header only chain.
func newCanonical(t *testing.T, n int) *execmoduletester.ExecModuleTester {
	m := execmoduletester.New(t)

	// Create and inject the requested chain
	if n == 0 {
		return m
	}

	// Full block-chain requested
	chain := makeBlockChain(m.Genesis, n, m, canonicalSeed)
	if err := m.InsertChain(chain); err != nil {
		t.Fatal(err)
	}
	return m
}

// Test fork of length N starting from block i
func testFork(t *testing.T, m *execmoduletester.ExecModuleTester, i, n int, comparator func(td1, td2 *uint256.Int)) {
	// Copy old chain up to #i into a new db
	canonicalMock := newCanonical(t, i)
	var err error
	ctx := context.Background()

	// Assert the chains have the same header/block at #i
	var hash1, hash2 common.Hash
	err = m.DB.View(m.Ctx, func(tx kv.Tx) error {
		if hash1, _, err = m.BlockReader.CanonicalHash(m.Ctx, tx, uint64(i)); err != nil {
			t.Fatalf("Failed to read canonical hash: %v", err)
		}
		if block1, _, _ := m.BlockReader.BlockWithSenders(ctx, tx, hash1, uint64(i)); block1 == nil {
			t.Fatalf("Did not find canonical block")
		}
		return nil
	})
	require.NoError(t, err)

	err = canonicalMock.DB.View(ctx, func(tx kv.Tx) error {
		if hash2, _, err = m.BlockReader.CanonicalHash(m.Ctx, tx, uint64(i)); err != nil {
			t.Fatalf("Failed to read canonical hash: %v", err)
		}
		if block2, _, _ := m.BlockReader.BlockWithSenders(ctx, tx, hash2, uint64(i)); block2 == nil {
			t.Fatalf("Did not find canonical block 2")
		}
		return nil
	})
	require.NoError(t, err)

	if hash1 != hash2 {
		t.Errorf("chain content mismatch at %d: have hash %v, want hash %v", i, hash2, hash1)
	}
	// Extend the newly created chain
	var blockChainB *blockgen.ChainPack
	var tdPre, tdPost *uint256.Int
	var currentBlockB *types.Block

	err = canonicalMock.DB.View(context.Background(), func(tx kv.Tx) error {
		currentBlockB, err = m.BlockReader.CurrentBlock(tx)
		return err
	})
	require.NoError(t, err)

	blockChainB = makeBlockChain(currentBlockB, n, canonicalMock, forkSeed)

	err = m.DB.View(context.Background(), func(tx kv.Tx) error {
		currentBlock, err := m.BlockReader.CurrentBlock(tx)
		if err != nil {
			return err
		}
		tdPre, err = rawdb.ReadTd(tx, currentBlock.Hash(), currentBlock.NumberU64())
		if err != nil {
			t.Fatalf("Failed to read TD for current block: %v", err)
		}
		return nil
	})
	require.NoError(t, err)

	if err = m.InsertChain(blockChainB); err != nil {
		t.Fatalf("failed to insert forking chain: %v", err)
	}
	currentBlockHash := blockChainB.TopBlock.Hash()
	err = m.DB.View(context.Background(), func(tx kv.Tx) error {
		number, err := m.BlockReader.HeaderNumber(context.Background(), tx, currentBlockHash)
		if err != nil {
			return err
		}
		currentBlock, _, _ := m.BlockReader.BlockWithSenders(ctx, tx, currentBlockHash, *number)
		tdPost, err = rawdb.ReadTd(tx, currentBlockHash, currentBlock.NumberU64())
		if err != nil {
			t.Fatalf("Failed to read TD for current header: %v", err)
		}
		return nil
	})
	require.NoError(t, err)

	// Sanity check that the forked chain can be imported into the original
	if err := canonicalMock.InsertChain(blockChainB); err != nil {
		t.Fatalf("failed to import forked block chain: %v", err)
	}
	// Compare the total difficulties of the chains
	comparator(tdPre, tdPost)
}

func TestLastBlock(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := newCanonical(t, 0)
	var err error

	chain := makeBlockChain(m.Current(nil), 1, m, 0)
	if err = m.InsertChain(chain); err != nil {
		t.Fatalf("Failed to insert block: %v", err)
	}

	tx, err := m.DB.BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	if chain.TopBlock.Hash() != rawdb.ReadHeadBlockHash(tx) {
		t.Fatalf("Write/Get HeadBlockHash failed")
	}
}

// Tests that given a starting canonical chain of a given size, it can be extended
// with various length chains.
func TestExtendCanonicalBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	length := 5

	// Make first chain starting from genesis
	m := newCanonical(t, length)

	// Define the difficulty comparator
	better := func(td1, td2 *uint256.Int) {
		if td2.Cmp(td1) <= 0 {
			t.Errorf("total difficulty mismatch: have %v, expected more than %v", td2, td1)
		}
	}
	// Start fork from current height
	testFork(t, m, length, 1, better)
	testFork(t, m, length, 2, better)
	testFork(t, m, length, 5, better)
	testFork(t, m, length, 10, better)
}

// Tests that given a starting canonical chain of a given size, creating shorter
// forks do not take canonical ownership.
func TestShorterForkBlocks(t *testing.T) {
	t.Parallel()
	t.Skip("Erigon does not insert shorter forks")
	testShorterFork(t)
}

func testShorterFork(t *testing.T) {
	t.Parallel()
	length := 10

	// Make first chain starting from genesis
	m := newCanonical(t, length)

	// Define the difficulty comparator
	worse := func(td1, td2 *uint256.Int) {
		if td2.Cmp(td1) >= 0 {
			t.Errorf("total difficulty mismatch: have %v, expected less than %v", td2, td1)
		}
	}
	// Sum of numbers must be less than `length` for this to be a shorter fork
	testFork(t, m, 0, 3, worse)
	testFork(t, m, 0, 7, worse)
	testFork(t, m, 1, 1, worse)
	testFork(t, m, 1, 7, worse)
	testFork(t, m, 5, 3, worse)
	testFork(t, m, 5, 4, worse)
}

// Tests that given a starting canonical chain of a given size, creating longer
// forks do take canonical ownership.
func TestLongerForkHeaders(t *testing.T) { testLongerFork(t) }
func TestLongerForkBlocks(t *testing.T)  { testLongerFork(t) }

func testLongerFork(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	length := 10

	// Make first chain starting from genesis
	m := newCanonical(t, length)

	// Define the difficulty comparator
	better := func(td1, td2 *uint256.Int) {
		if td2.Cmp(td1) <= 0 {
			t.Errorf("total difficulty mismatch: have %v, expected more than %v", td2, td1)
		}
	}
	// Sum of numbers must be greater than `length` for this to be a longer fork
	testFork(t, m, 5, 6, better)
	testFork(t, m, 5, 8, better)
	testFork(t, m, 1, 13, better)
	testFork(t, m, 1, 14, better)
	testFork(t, m, 0, 16, better)
	testFork(t, m, 0, 17, better)
}

// Tests that chains missing links do not get accepted by the processor.
func TestBrokenBlockChain(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	testBrokenChain(t)
}

func testBrokenChain(t *testing.T) {
	t.Parallel()
	// Make chain starting from genesis
	m := newCanonical(t, 10)

	// Create a forked chain, and try to insert with a missing link
	chain := makeBlockChain(m.Current(nil), 5, m, forkSeed)
	brokenChain := chain.Slice(1, chain.Length())

	if err := m.InsertChain(brokenChain); err == nil {
		t.Errorf("broken block chain not reported")
	}
}

// Tests that reorganising a long chain after a short one overwrites the canonical numbers and links in the database.
func TestReorgLongBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	testReorgLong(t)
}

func testReorgLong(t *testing.T) {
	t.Parallel()
	testReorg(t, []int64{0, 0, -9}, []int64{0, 0, 0, -9}, 524352)
}

// Tests that reorganising a short chain after a long one overwrites the canonical numbers and links in the database.
func TestReorgShortBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	testReorgShort(t)
}

func testReorgShort(t *testing.T) {
	t.Parallel()
	long := make([]int64, 96)
	for i := range long {
		long[i] = 60
	}
	short := make([]int64, len(long)-1)
	for i := range short {
		short[i] = -9
	}
	testReorg(t, long, short, 12746192)
}

func testReorg(t *testing.T, first, second []int64, td int64) {
	require := require.New(t)
	// Create a pristine chain and database
	m := newCanonical(t, 0)
	// Insert one chain first, then the other
	firstChain, err := m.GenerateChainWithTimeOffsets(m.Current(nil), first, nil)
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}
	secondChain, err := m.GenerateChainWithTimeOffsets(m.Current(nil), second, nil)
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}

	if err = m.InsertChain(firstChain); err != nil {
		t.Fatalf("failed to insert first chain: %v", err)
	}
	if err = m.InsertChain(secondChain); err != nil {
		t.Fatalf("failed to insert second chain: %v", err)
	}
	tx, err := m.DB.BeginRw(m.Ctx)
	if err != nil {
		fmt.Printf("beginro error: %v\n", err)
		return
	}
	defer tx.Rollback()
	// Check that the chain is valid number and link wise
	prev, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(err)
	block, err := m.BlockReader.BlockByNumber(m.Ctx, tx, rawdb.ReadCurrentHeader(tx).Number.Uint64()-1)
	if err != nil {
		t.Fatal(err)
	}

	hashPacket := make([]common.Hash, 0)
	queryNum := 0

	for block.NumberU64() != 0 {
		hashPacket = append(hashPacket, block.Hash())
		queryNum++
		if prev.ParentHash() != block.Hash() {
			t.Errorf("parent block hash mismatch: have %x, want %x", prev.ParentHash(), block.Hash())
		}
		prev = block
		block, err = m.BlockReader.BlockByNumber(m.Ctx, tx, block.NumberU64()-1)
		if err != nil {
			t.Fatal(err)
		}
	}

	b, err := rlp.EncodeToBytes(&eth.GetReceiptsPacket66{
		RequestId:         1,
		GetReceiptsPacket: hashPacket,
	})
	if err != nil {
		t.Fatal(err)
	}

	m.ReceiveWg.Add(1)
	for _, err = range m.Send(&sentryproto.InboundMessage{Id: sentryproto.MessageId_GET_RECEIPTS_66, Data: b, PeerId: m.PeerId}) {
		if err != nil {
			t.Fatal(err)
		}
	}

	m.ReceiveWg.Wait()

	msg, err := m.SentMessage(0)
	if err != nil {
		t.Fatal(err)
	}

	require.Equal(sentryproto.MessageId_RECEIPTS_66, msg.Id)

	encoded, err := rlp.EncodeToBytes(types.Receipts{})
	require.NoError(err)

	res := make([]rlp.RawValue, 0, queryNum)
	for i := 0; i < queryNum; i++ {
		res = append(res, encoded)
	}

	b, err = rlp.EncodeToBytes(&eth.ReceiptsRLPPacket66{
		RequestId:         1,
		ReceiptsRLPPacket: res,
	})
	require.NoError(err)
	require.Equal(b, msg.GetData())

	// Make sure the chain total difficulty is the correct one
	genDiff := m.Genesis.Difficulty()
	want := new(uint256.Int).AddUint64(&genDiff, uint64(td))
	have, err := rawdb.ReadTdByHash(tx, rawdb.ReadCurrentHeader(tx).Hash())
	require.NoError(err)
	if want.Cmp(have) != 0 {
		t.Errorf("total difficulty mismatch: have %v, want %v", have, want)
	}
	// Make sure the canonical chain is the correct one
	require.Equal(secondChain.TopBlock.Hash(), rawdb.ReadHeadHeaderHash(tx))
	for _, h := range secondChain.Headers {
		canon, err := rawdb.ReadCanonicalHash(tx, h.Number.Uint64())
		require.NoError(err)
		require.Equal(h.Hash(), canon)
	}
}

// Tests that chain reorganisations handle transaction removals and reinsertions.
func TestChainTxReorgs(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	var (
		key1, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		key2, _ = crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
		key3, _ = crypto.HexToECDSA("49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee")
		addr1   = crypto.PubkeyToAddress(key1.PublicKey)
		addr2   = crypto.PubkeyToAddress(key2.PublicKey)
		addr3   = crypto.PubkeyToAddress(key3.PublicKey)
		gspec   = &types.Genesis{
			Config:   libchain.TestChainBerlinConfig,
			GasLimit: 3141592,
			Alloc: types.GenesisAlloc{
				addr1: {Balance: big.NewInt(1000000)},
				addr2: {Balance: big.NewInt(1000000)},
				addr3: {Balance: big.NewInt(1000000)},
			},
		}
		signer = types.LatestSigner(gspec.Config)
	)

	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key1))
	m2 := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key1))
	defer m2.DB.Close()

	// Create two transactions shared between the chains:
	//  - postponed: transaction included at a later block in the forked chain
	//  - swapped: transaction included at the same block number in the forked chain
	postponed, _ := types.SignTx(types.NewTransaction(0, addr1, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key1)
	swapped, _ := types.SignTx(types.NewTransaction(1, addr1, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key1)

	// Create two transactions that will be dropped by the forked chain:
	//  - pastDrop: transaction dropped retroactively from a past block
	//  - freshDrop: transaction dropped exactly at the block where the reorg is detected
	var pastDrop, freshDrop types.Transaction

	// Create three transactions that will be added in the forked chain:
	//  - pastAdd:   transaction added before the reorganization is detected
	//  - freshAdd:  transaction added at the exact block the reorg is detected
	//  - futureAdd: transaction added after the reorg has already finished
	var pastAdd, freshAdd, futureAdd types.Transaction

	// Delay the third block to simulate a weaker chain.
	chain, err := m.GenerateChainWithTimeOffsets(m.Genesis, []int64{0, 0, 9}, func(i int, gen *blockgen.BlockGen) {
		switch i {
		case 0:
			pastDrop, _ = types.SignTx(types.NewTransaction(gen.TxNonce(addr2), addr2, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key2)

			gen.AddTx(pastDrop)  // This transaction will be dropped in the fork from below the split point
			gen.AddTx(postponed) // This transaction will be postponed till block #3 in the fork

		case 2:
			freshDrop, _ = types.SignTx(types.NewTransaction(gen.TxNonce(addr2), addr2, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key2)

			gen.AddTx(freshDrop) // This transaction will be dropped in the fork from exactly at the split point
			gen.AddTx(swapped)   // This transaction will be swapped out at the exact height
		}
	})
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}
	// Import the chain. This runs all block validation rules.
	if err1 := m.InsertChain(chain); err1 != nil {
		t.Fatalf("failed to insert original chain: %v", err1)
	}

	// overwrite the old chain
	chain, err = m2.GenerateChain(5, func(i int, gen *blockgen.BlockGen) {
		switch i {
		case 0:
			pastAdd, _ = types.SignTx(types.NewTransaction(gen.TxNonce(addr3), addr3, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key3)
			gen.AddTx(pastAdd) // This transaction needs to be injected during reorg

		case 2:
			gen.AddTx(postponed) // This transaction was postponed from block #1 in the original chain
			gen.AddTx(swapped)   // This transaction was swapped from the exact current spot in the original chain

			freshAdd, _ = types.SignTx(types.NewTransaction(gen.TxNonce(addr3), addr3, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key3)
			gen.AddTx(freshAdd) // This transaction will be added exactly at reorg time

		case 3:
			futureAdd, _ = types.SignTx(types.NewTransaction(gen.TxNonce(addr3), addr3, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key3)
			gen.AddTx(futureAdd) // This transaction will be added after a full reorg
		}
	})
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}

	if err := m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert forked chain: %v", err)
	}
	tx, err := m.DB.BeginTemporalRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	// removed tx
	txs := types.Transactions{pastDrop, freshDrop}
	for i, txn := range txs {
		if bn, _, _ := rawdb.ReadTxLookupEntry(tx, txn.Hash()); bn != nil {
			t.Errorf("drop %d: tx %v found while shouldn't have been", i, txn)
		}
		if rcpt, _, _, _, _ := readReceipt(tx, txn.Hash(), m); rcpt != nil {
			t.Errorf("drop %d: receipt %v found while shouldn't have been", i, rcpt)
		}
	}

	// added tx
	txs = types.Transactions{pastAdd, freshAdd, futureAdd}
	for i, txn := range txs {
		_, _, found, err := m.BlockReader.TxnLookup(m.Ctx, tx, txn.Hash())
		require.NoError(t, err)
		require.True(t, found)

		if rcpt, _, _, _, err := readReceipt(tx, txn.Hash(), m); rcpt == nil {
			t.Errorf("add %d: expected receipt to be found, err %v", i, err)
		}
	}
	// shared tx
	txs = types.Transactions{postponed, swapped}
	for i, txn := range txs {
		if bn, _, _ := rawdb.ReadTxLookupEntry(tx, txn.Hash()); bn == nil {
			t.Errorf("drop %d: tx %v found while shouldn't have been", i, txn)
		}

		if rcpt, _, _, _, _ := readReceipt(tx, txn.Hash(), m); rcpt == nil {
			t.Errorf("share %d: expected receipt to be found", i)
		}
	}
}

func readReceipt(db kv.TemporalTx, txHash common.Hash, m *execmoduletester.ExecModuleTester) (*types.Receipt, common.Hash, uint64, uint64, error) {
	// Retrieve the context of the receipt based on the transaction hash
	blockNumber, _, err := rawdb.ReadTxLookupEntry(db, txHash)
	if err != nil {
		return nil, common.Hash{}, 0, 0, err
	}
	if blockNumber == nil {
		return nil, common.Hash{}, 0, 0, nil
	}
	blockHash, _, err := m.BlockReader.CanonicalHash(context.Background(), db, *blockNumber)
	if err != nil {
		return nil, common.Hash{}, 0, 0, err
	}
	if blockHash == (common.Hash{}) {
		return nil, common.Hash{}, 0, 0, nil
	}
	b, _, err := m.BlockReader.BlockWithSenders(context.Background(), db, blockHash, *blockNumber)
	if err != nil {
		return nil, common.Hash{}, 0, 0, err
	}

	commitmentHistoryEnabled, _, err := rawdb.ReadDBCommitmentHistoryEnabled(db)
	if err != nil {
		return nil, common.Hash{}, 0, 0, err
	}
	// Read all the receipts from the block and return the one with the matching hash
	receipts, err := m.ReceiptsReader.GetReceipts(context.Background(), m.ChainConfig, db, b, eth.ReceiptsOpts{CommitmentHistoryEnabled: commitmentHistoryEnabled})
	if err != nil {
		return nil, common.Hash{}, 0, 0, err
	}
	for receiptIndex, receipt := range receipts {
		if receipt.TxHash == txHash {
			return receipt, blockHash, *blockNumber, uint64(receiptIndex), nil
		}
	}
	log.Error("Receipt not found", "number", blockNumber, "hash", blockHash, "txhash", txHash)
	return nil, common.Hash{}, 0, 0, nil
}

// Tests if the canonical block can be fetched from the database during chain insertion.
func TestCanonicalBlockRetrieval(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	m := newCanonical(t, 0)

	chain, err2 := m.GenerateChain(10, func(i int, gen *blockgen.BlockGen) {})
	if err2 != nil {
		t.Fatalf("generate chain: %v", err2)
	}
	err := m.InsertChain(chain)
	require.NoError(t, err)

	tx, err := m.DB.BeginRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	for _, block := range chain.Blocks {
		// try to retrieve a block by its canonical hash and see if the block data can be retrieved.
		ch, _, err := m.BlockReader.CanonicalHash(m.Ctx, tx, block.NumberU64())
		require.NoError(t, err)
		if err != nil {
			panic(err)
		}
		if ch == (common.Hash{}) {
			continue // busy wait for canonical hash to be written
		}
		if ch != block.Hash() {
			t.Errorf("unknown canonical hash, want %s, got %s", block.Hash().Hex(), ch.Hex())
			return
		}
		fb, _ := m.BlockReader.Header(m.Ctx, tx, ch, block.NumberU64())
		if fb == nil {
			t.Errorf("unable to retrieve block %d for canonical hash: %s", block.NumberU64(), ch.Hex())
			return
		}
		if fb.Hash() != block.Hash() {
			t.Errorf("invalid block hash for block %d, want %s, got %s", block.NumberU64(), block.Hash().Hex(), fb.Hash().Hex())
			return
		}
	}
}

func TestEIP155Transition(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	// Configure and generate a sample block chai

	var (
		key, _     = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address    = crypto.PubkeyToAddress(key.PublicKey)
		funds      = big.NewInt(1000000000)
		deleteAddr = common.Address{1}
		gspec      = &types.Genesis{
			Config: &libchain.Config{ChainID: uint256.NewInt(1), TangerineWhistleBlock: common.NewUint64(0), SpuriousDragonBlock: common.NewUint64(2), HomesteadBlock: common.NewUint64(0)},
			Alloc:  types.GenesisAlloc{address: {Balance: funds}, deleteAddr: {Balance: new(big.Int)}},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, chainErr := m.GenerateChain(4, func(i int, block *blockgen.BlockGen) {
		var (
			tx      types.Transaction
			err     error
			basicTx = func(signer types.Signer) (types.Transaction, error) {
				return types.SignTx(types.NewTransaction(block.TxNonce(address), common.Address{}, new(uint256.Int), 21000, new(uint256.Int), nil), signer, key)
			}
		)
		switch i {
		case 0:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				t.Fatal(err)
			}
			block.AddTx(tx)
		case 2:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				t.Fatal(err)
			}
			block.AddTx(tx)

			tx, err = basicTx(*types.LatestSigner(gspec.Config))
			if err != nil {
				t.Fatal(err)
			}
			block.AddTx(tx)
		case 3:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				t.Fatal(err)
			}
			block.AddTx(tx)

			tx, err = basicTx(*types.LatestSigner(gspec.Config))
			if err != nil {
				t.Fatal(err)
			}
			block.AddTx(tx)
		}
	})
	if chainErr != nil {
		t.Fatalf("generate chain: %v", chainErr)
	}

	if chainErr = m.InsertChain(chain); chainErr != nil {
		t.Fatal(chainErr)
	}
	if err := m.DB.View(context.Background(), func(tx kv.Tx) error {
		block, _ := m.BlockReader.BlockByNumber(m.Ctx, tx, 1)
		if block.Transactions()[0].Protected() {
			t.Error("Expected block[0].txs[0] to not be replay protected")
		}

		block, _ = m.BlockReader.BlockByNumber(m.Ctx, tx, 3)
		if block.Transactions()[0].Protected() {
			t.Error("Expected block[3].txs[0] to not be replay protected")
		}
		if !block.Transactions()[1].Protected() {
			t.Error("Expected block[3].txs[1] to be replay protected")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// generate an invalid chain id transaction
	config := &libchain.Config{ChainID: uint256.NewInt(2), TangerineWhistleBlock: common.NewUint64(0), SpuriousDragonBlock: common.NewUint64(2), HomesteadBlock: common.NewUint64(0)}
	chain, chainErr = m.GenerateChainWithConfig(config, chain.TopBlock, 4, func(i int, block *blockgen.BlockGen) {
		basicTx := func(signer types.Signer) (types.Transaction, error) {
			return types.SignTx(types.NewTransaction(block.TxNonce(address), common.Address{}, new(uint256.Int), 21000, new(uint256.Int), nil), signer, key)
		}
		if i == 0 {
			tx, txErr := basicTx(*types.LatestSigner(config))
			if txErr != nil {
				t.Fatal(txErr)
			}
			block.AddTx(tx)
		}
	})
	if chainErr != nil {
		t.Fatalf("generate blocks: %v", chainErr)
	}
	if err := m.InsertChain(chain); err == nil {
		t.Errorf("expected error")
	}
}

func TestModes(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	// run test on all combination of flags
	runWithModesPermuations(
		t,
		doModesTest,
	)
}

func doModesTest(t *testing.T, pm prune.Mode) error {
	fmt.Printf("h=%v\n", pm.History.Enabled())
	require := require.New(t)
	// Configure and generate a sample block chain
	var (
		key, _     = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address    = crypto.PubkeyToAddress(key.PublicKey)
		funds      = big.NewInt(1000000000)
		deleteAddr = common.Address{1}
		gspec      = &types.Genesis{
			Config: &libchain.Config{ChainID: uint256.NewInt(1), TangerineWhistleBlock: common.NewUint64(0), SpuriousDragonBlock: common.NewUint64(2), HomesteadBlock: common.NewUint64(0)},
			Alloc:  types.GenesisAlloc{address: {Balance: funds}, deleteAddr: {Balance: new(big.Int)}},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key), execmoduletester.WithPruneMode(pm))

	head := uint64(4)
	chain, err := m.GenerateChain(int(head), func(i int, block *blockgen.BlockGen) {
		var (
			tx      types.Transaction
			err     error
			basicTx = func(signer types.Signer) (types.Transaction, error) {
				return types.SignTx(types.NewTransaction(block.TxNonce(address), common.Address{}, new(uint256.Int), 21000, new(uint256.Int), nil), signer, key)
			}
		)
		switch i {
		case 0:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				panic(err)
			}
			block.AddTx(tx)
		case 2:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				panic(err)
			}
			block.AddTx(tx)

			tx, err = basicTx(*types.LatestSignerForChainID(gspec.Config.ChainID))
			if err != nil {
				panic(err)
			}
			block.AddTx(tx)
		case 3:
			tx, err = basicTx(*types.LatestSignerForChainID(nil))
			if err != nil {
				panic(err)
			}
			block.AddTx(tx)

			tx, err = basicTx(*types.LatestSignerForChainID(gspec.Config.ChainID))
			if err != nil {
				panic(err)
			}
			block.AddTx(tx)
		}
	})
	if err != nil {
		return fmt.Errorf("generate blocks: %w", err)
	}

	if err := m.InsertChain(chain); err != nil {
		return err
	}

	tx, err := m.DB.BeginRo(context.Background())
	require.NoError(err)
	defer tx.Rollback()

	//TODO: e3 not implemented Prune feature yet
	/*
		if pm.History.Enabled() {
			it, err := tx.(kv.TemporalTx).HistoryRange(temporal.AccountsHistory, 0, int(pm.History.PruneTo(head)), order.Asc, -1)
			require.NoError(err)
			count, err := iter.CountKV(it)
			require.NoError(err)
			require.Zero(count)

			it, err = tx.(kv.TemporalTx).HistoryRange(temporal.AccountsHistory, int(pm.History.PruneTo(head)), -1, order.Asc, -1)
			require.NoError(err)
			count, err = iter.CountKV(it)
			require.NoError(err)
			require.Equal(3, count)
		} else {
			it, err := tx.(kv.TemporalTx).HistoryRange(temporal.AccountsHistory, 0, -1, order.Asc, -1)
			require.NoError(err)
			count, err := iter.CountKV(it)
			require.NoError(err)
			require.Equal(3, count)
		}
	*/

	if pm.History.Enabled() {
		b, err := m.BlockReader.BlockByNumber(m.Ctx, tx, 1)
		require.NoError(err)
		for _, txn := range b.Transactions() {
			found, _, err := rawdb.ReadTxLookupEntry(tx, txn.Hash())
			require.NoError(err)
			require.Nil(found)
		}
	} else {
		b, err := m.BlockReader.BlockByNumber(m.Ctx, tx, 1)
		require.NoError(err)
		for _, txn := range b.Transactions() {
			foundBlockNum, _, found, err := m.BlockReader.TxnLookup(context.Background(), tx, txn.Hash())
			require.NoError(err)
			require.True(found)
			require.Equal(uint64(1), foundBlockNum)
		}
	}
	/*
		for bucketName, shouldBeEmpty := range map[string]bool{
			//dbutils.AccountsHistory: pm.History.Enabled(),
			dbutils.Receipts: pm.Receipts.Enabled(),
			//dbutils.TxLookup: pm.TxIndex.Enabled(),
		} {
			numberOfEntries := 0

			err := tx.ForEach(bucketName, nil, func(k, v []byte) error {
				// we ignore empty account history
				if bucketName == dbutils.AccountsHistory && len(v) == 0 {
					return nil
				}

				numberOfEntries++
				return nil
			})
			if err != nil {
				return err
			}

			if bucketName == dbutils.Receipts {
				// we will always have a receipt for genesis
				numberOfEntries--
			}

			if (shouldBeEmpty && numberOfEntries > 0) || (!shouldBeEmpty && numberOfEntries == 0) {
				return fmt.Errorf("bucket '%s' should be empty? %v (actually %d entries)", bucketName, shouldBeEmpty, numberOfEntries)
			}
			}
	*/
	return nil
}

func runWithModesPermuations(t *testing.T, testFunc func(*testing.T, prune.Mode) error) {
	err := runPermutation(t, testFunc, 0, prune.MockMode)
	if err != nil {
		t.Errorf("error while testing stuff: %v", err)
	}
}

func runPermutation(t *testing.T, testFunc func(*testing.T, prune.Mode) error, current int, pm prune.Mode) error {
	if current == 1 {
		return testFunc(t, pm)
	}
	if err := runPermutation(t, testFunc, current+1, pm); err != nil {
		return err
	}
	invert := func(a prune.BlockAmount) prune.Distance {
		if a.Enabled() {
			return math.MaxUint64
		}
		return 2
	}
	switch current {
	case 0:
		pm.History = invert(pm.History)
	default:
		panic("unexpected current item")
	}

	return runPermutation(t, testFunc, current+1, pm)
}

func TestEIP161AccountRemoval(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	// Configure and generate a sample block chain
	var (
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)
		theAddr = accounts.InternAddress(common.Address{1})
		gspec   = &types.Genesis{
			Config: &libchain.Config{
				ChainID:               uint256.NewInt(1),
				HomesteadBlock:        common.NewUint64(0),
				TangerineWhistleBlock: common.NewUint64(0),
				SpuriousDragonBlock:   common.NewUint64(2),
			},
			Alloc: types.GenesisAlloc{address: {Balance: funds}},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		var (
			txn    types.Transaction
			err    error
			signer = types.MakeFrontierSigner()
		)
		switch i {
		case 0:
			txn, err = types.SignTx(types.NewTransaction(block.TxNonce(address), theAddr.Value(), new(uint256.Int), 21000, new(uint256.Int), nil), *signer, key)
		case 1:
			txn, err = types.SignTx(types.NewTransaction(block.TxNonce(address), theAddr.Value(), new(uint256.Int), 21000, new(uint256.Int), nil), *signer, key)
		case 2:
			txn, err = types.SignTx(types.NewTransaction(block.TxNonce(address), theAddr.Value(), new(uint256.Int), 21000, new(uint256.Int), nil), *signer, key)
		}
		if err != nil {
			t.Fatal(err)
		}
		block.AddTx(txn)
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}

	// account must exist pre eip 161
	if err = m.InsertChain(chain.Slice(0, 1)); err != nil {
		t.Fatal(err)
	}
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	if err != nil {
		fmt.Printf("beginro error: %v\n", err)
		return
	}
	defer tx.Rollback()
	exist, err := state.New(m.NewStateReader(tx)).Exist(theAddr)
	if err != nil {
		t.Fatal(err)
	}
	if !exist {
		t.Error("expected account to exist")
	}
	tx.Rollback()

	// account needs to be deleted post eip 161
	if err = m.InsertChain(chain.Slice(1, 2)); err != nil {
		t.Fatal(err)
	}
	if err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		exist, err := state.New(m.NewStateReader(tx)).Exist(theAddr)
		if err != nil {
			return err
		}
		if exist {
			t.Error("account should not exist")
		}
		return nil
	}); err != nil {
		panic(err)
	}

	// account mustn't be created post eip 161
	if err = m.InsertChain(chain.Slice(2, 3)); err != nil {
		t.Fatal(err)
	}
	if err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		exist, err := state.New(m.NewStateReader(tx)).Exist(theAddr)
		if err != nil {
			return err
		}
		if exist {
			t.Error("account should not exist")
		}
		return nil
	}); err != nil {
		panic(err)
	}
}

func TestDoubleAccountRemoval(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		signer      = types.LatestSignerForChainID(nil)
		bankKey, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		bankAddress = crypto.PubkeyToAddress(bankKey.PublicKey)
		bankFunds   = big.NewInt(1e9)
		contract    = hexutil.MustDecode("0x60606040526040516102eb3803806102eb8339016040526060805160600190602001505b33600060006101000a81548173ffffffffffffffffffffffffffffffffffffffff02191690830217905550806001600050908051906020019082805482825590600052602060002090601f01602090048101928215609c579182015b82811115609b578251826000505591602001919060010190607f565b5b50905060c3919060a7565b8082111560bf576000818150600090555060010160a7565b5090565b50505b50610215806100d66000396000f30060606040526000357c01000000000000000000000000000000000000000000000000000000009004806341c0e1b51461004f578063adbd84651461005c578063cfae32171461007d5761004d565b005b61005a6004506100f6565b005b610067600450610208565b6040518082815260200191505060405180910390f35b61008860045061018a565b60405180806020018281038252838181518152602001915080519060200190808383829060006004602084601f0104600302600f01f150905090810190601f1680156100e85780820380516001836020036101000a031916815260200191505b509250505060405180910390f35b600060009054906101000a900473ffffffffffffffffffffffffffffffffffffffff1673ffffffffffffffffffffffffffffffffffffffff163373ffffffffffffffffffffffffffffffffffffffff16141561018757600060009054906101000a900473ffffffffffffffffffffffffffffffffffffffff1673ffffffffffffffffffffffffffffffffffffffff16ff5b5b565b60206040519081016040528060008152602001506001600050805480601f016020809104026020016040519081016040528092919081815260200182805480156101f957820191906000526020600020905b8154815290600101906020018083116101dc57829003601f168201915b50505050509050610205565b90565b6000439050610212565b90560000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000000d5468697320697320437972757300000000000000000000000000000000000000")
		input       = hexutil.MustDecode("0xadbd8465")
		kill        = hexutil.MustDecode("0x41c0e1b5")
		gspec       = &types.Genesis{
			Config: libchain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{bankAddress: {Balance: bankFunds}},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))

	var theAddr common.Address

	chain, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		nonce := block.TxNonce(bankAddress)
		switch i {
		case 0:
			tx, err := types.SignTx(types.NewContractCreation(nonce, new(uint256.Int), 1e6, new(uint256.Int), contract), *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(tx)
			theAddr = types.CreateAddress(bankAddress, nonce)
		case 1:
			txn, err := types.SignTx(types.NewTransaction(nonce, theAddr, new(uint256.Int), 90000, new(uint256.Int), input), *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)
		case 2:
			txn, err := types.SignTx(types.NewTransaction(nonce, theAddr, new(uint256.Int), 90000, new(uint256.Int), kill), *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)

			// sending kill messsage to an already suicided account
			txn, err = types.SignTx(types.NewTransaction(nonce+1, theAddr, new(uint256.Int), 90000, new(uint256.Int), kill), *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}

	err = m.InsertChain(chain)
	require.NoError(t, err)
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	if err != nil {
		fmt.Printf("beginro error: %v\n", err)
		return
	}
	defer tx.Rollback()

	st := state.New(m.NewStateReader(tx))
	defer st.Close()
	require.NoError(t, err)
	exist, err := st.Exist(accounts.InternAddress(theAddr))
	require.NoError(t, err)
	assert.False(t, exist, "Contract should've been removed")

	st = state.New(m.NewHistoryStateReader(1, tx))
	defer st.Close()
	require.NoError(t, err)
	exist, err = st.Exist(accounts.InternAddress(theAddr))
	require.NoError(t, err)
	assert.False(t, exist, "Contract should not exist at block #0")

	st = state.New(m.NewHistoryStateReader(2, tx))
	defer st.Close()
	require.NoError(t, err)
	exist, err = st.Exist(accounts.InternAddress(theAddr))
	require.NoError(t, err)
	assert.True(t, exist, "Contract should exist at block #1")

	st = state.New(m.NewHistoryStateReader(3, tx))
	defer st.Close()
	require.NoError(t, err)
	exist, err = st.Exist(accounts.InternAddress(theAddr))
	require.NoError(t, err)
	assert.True(t, exist, "Contract should exist at block #2")
}

// This is a regression test (i.e. as weird as it is, don't delete it ever), which
// tests that under weird reorg conditions the blockchain and its internal header-
// chain return the same latest block/header.
//
// https://github.com/ethereum/go-ethereum/pull/15941
func TestBlockchainHeaderchainReorgConsistency(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	// Generate a canonical chain to act as the main dataset
	m, m2 := execmoduletester.New(t), execmoduletester.New(t)

	chain, err := m.GenerateChain(64, func(i int, b *blockgen.BlockGen) { b.SetCoinbase(common.Address{1}) })
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}

	// Generate a bunch of fork blocks, each side forking from the canonical chain
	forks := make([]*blockgen.ChainPack, chain.Length())
	for i := range forks {
		offsets := make([]int64, i+1)
		offsets[i] = -2 // Shorten the last interval so the fork has higher difficulty.
		fork, err := m.GenerateChainWithTimeOffsets(m.Genesis, offsets, func(j int, b *blockgen.BlockGen) {
			if j == i {
				b.SetCoinbase(common.Address{2})
			} else {
				b.SetCoinbase(common.Address{1})
			}
		})
		if err != nil {
			t.Fatalf("generate fork %d: %v", i, err)
		}
		forks[i] = fork.Slice(i, i+1)
	}
	// Import the canonical and fork chain side by side, verifying the current block
	// and current header consistency
	for i := 0; i < chain.Length(); i++ {
		if err := m2.InsertChain(chain.Slice(i, i+1)); err != nil {
			t.Fatalf("block %d: failed to insert into chain: %v", i, err)
		}

		if err := m2.DB.View(m2.Ctx, func(tx kv.Tx) error {
			b, err := m.BlockReader.CurrentBlock(tx)
			if err != nil {
				return err
			}
			h := rawdb.ReadCurrentHeader(tx)
			bHash := b.Hash()
			hHash := h.Hash()
			if bHash != hHash {
				t.Errorf("block %d: current block/header mismatch: block #%d [%x…], header #%d [%x…]", i, b.Number(), bHash[:4], h.Number, hHash[:4])
			}
			if err := m2.InsertChain(forks[i]); err != nil {
				t.Fatalf(" fork %d: failed to insert into chain: %v", i, err)
			}
			b, err = m.BlockReader.CurrentBlock(tx)
			if err != nil {
				return err
			}
			h = rawdb.ReadCurrentHeader(tx)
			bHash2 := b.Hash()
			hHash2 := h.Hash()
			if bHash2 != hHash2 {
				t.Errorf(" fork %d: current block/header mismatch: block #%d [%x…], header #%d [%x…]", i, b.Number(), bHash2[:4], h.Number, hHash2[:4])
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// Tests that doing large reorgs works even if the state associated with the
// forking point is not available any more.
func TestLargeReorgTrieGC(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	// Generate the original common chain segment and the two competing forks

	// The competitor fork reorgs ~2*triesInMemory blocks deep — beyond
	// MaxReorgDepth, so the inserting node needs changesets for every block.
	m, m2 := execmoduletester.New(t), execmoduletester.New(t, execmoduletester.WithAlwaysGenerateChangesets(true))

	shared, err := m.GenerateChain(64, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
	})
	if err != nil {
		t.Fatalf("generate shared chain: %v", err)
	}
	original, err := m.GenerateChain(64+2*triesInMemory, func(i int, b *blockgen.BlockGen) {
		if i < 64 {
			b.SetCoinbase(common.Address{1})
		} else {
			b.SetCoinbase(common.Address{2})
		}
	})
	if err != nil {
		t.Fatalf("generate original chain: %v", err)
	}
	offsets := slices.Concat(make([]int64, 64), slices.Repeat([]int64{-2}, 2*triesInMemory+1))
	competitor, err := m.GenerateChainWithTimeOffsets(m.Genesis, offsets, func(i int, b *blockgen.BlockGen) {
		if i < 64 {
			b.SetCoinbase(common.Address{1})
		} else {
			b.SetCoinbase(common.Address{3})
		}
	})
	if err != nil {
		t.Fatalf("generate competitor chain: %v", err)
	}

	// Import the shared chain and the original canonical one
	if err := m2.InsertChain(shared); err != nil {
		t.Fatalf("failed to insert shared chain: %v", err)
	}
	if err := m2.InsertChain(original); err != nil {
		t.Fatalf("failed to insert original chain: %v", err)
	}
	// Import the competitor chain without exceeding the canonical's TD and ensure
	// we have not processed any of the blocks (protection against malicious blocks)
	if err := m2.InsertChain(competitor.Slice(0, competitor.Length()-2)); err != nil {
		t.Fatalf("failed to insert competitor chain: %v", err)
	}
	// Import the head of the competitor chain, triggering the reorg and ensure we
	// successfully reprocess all the stashed away blocks.
	if err := m2.InsertChain(competitor.Slice(competitor.Length()-2, competitor.Length())); err != nil {
		t.Fatalf("failed to finalize competitor chain: %v", err)
	}
}

// Tests that importing a very large side fork, which is larger than the canon chain,
// but where the difficulty per block is kept low: this means that it will not
// overtake the 'canon' chain until after it's passed canon by about 200 blocks.
//
// Details at:
//   - https://github.com/ethereum/go-ethereum/issues/18977
//   - https://github.com/ethereum/go-ethereum/pull/18988
func TestLowDiffLongChain(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	// Generate a canonical chain to act as the main dataset
	m := execmoduletester.New(t)

	// We must use a pretty long chain to ensure that the fork doesn't overtake us
	// until after at least 128 blocks post tip
	offsets := slices.Repeat([]int64{-9}, 6*triesInMemory)
	chain, err := m.GenerateChainWithTimeOffsets(m.Genesis, offsets, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Generate fork chain, starting from an early block
	const sharedBlocks = 11
	forkOffsets := slices.Concat(offsets[:sharedBlocks], make([]int64, 8*triesInMemory))
	fork, err := m.GenerateChainWithTimeOffsets(m.Genesis, forkOffsets, func(i int, b *blockgen.BlockGen) {
		if i < sharedBlocks {
			b.SetCoinbase(common.Address{1})
		} else {
			b.SetCoinbase(common.Address{2})
		}
	})
	if err != nil {
		t.Fatalf("generate fork: %v", err)
	}

	// Import the canonical chain. The fork branches at block 11 — far beyond
	// MaxReorgDepth — so the inserting node needs changesets for every block.
	m2 := execmoduletester.New(t, execmoduletester.WithAlwaysGenerateChangesets(true))

	if err := m2.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}

	// And now import the fork
	if err := m2.InsertChain(fork); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}

	if err := m2.DB.View(context.Background(), func(tx kv.Tx) error {
		head, err := m.BlockReader.CurrentBlock(tx)
		if err != nil {
			return err
		}
		if got := fork.TopBlock.Hash(); got != head.Hash() {
			t.Fatalf("head wrong, expected %x got %x", head.Hash(), got)
		}

		// Sanity check that all the canonical numbers are present
		header := rawdb.ReadCurrentHeader(tx)
		for number := head.NumberU64(); number > 0; number-- {
			hh, _ := m.BlockReader.HeaderByNumber(m.Ctx, tx, number)
			if hash := hh.Hash(); hash != header.Hash() {
				t.Fatalf("header %d: canonical hash mismatch: have %x, want %x", number, hash, header.Hash())
			}

			header, _ = m.BlockReader.Header(m.Ctx, tx, header.ParentHash, number-1)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestDeleteCreateRevert tests a weird state transition corner case that we hit
// while changing the internals of statedb. The workflow is that a contract is
// self destructed, then in a followup transaction (but same block) it's created
// again and the transaction reverted.
//
// The original statedb implementation flushed dirty objects to the tries after
// each transaction, so this works ok. The rework accumulated writes in memory
// first, but the journal wiped the entire state object on create-revert.
func TestDeleteCreateRevert(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		aa = common.HexToAddress("0x000000000000000000000000000000000000aaaa")
		bb = common.HexToAddress("0x000000000000000000000000000000000000bbbb")
		// Generate a canonical chain to act as the main dataset

		// A sender who makes transactions, has some funds
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)
		gspec   = &types.Genesis{
			Config: libchain.TestChainBerlinConfig,
			Alloc: types.GenesisAlloc{
				address: {Balance: funds},
				// The address 0xAAAAA selfdestructs if called
				aa: {
					// Code needs to just selfdestruct
					Code:    []byte{byte(vm.PC), byte(vm.SELFDESTRUCT)},
					Nonce:   1,
					Balance: big.NewInt(0),
				},
				// The address 0xBBBB send 1 wei to 0xAAAA, then reverts
				bb: {
					Code: []byte{
						byte(vm.PC),          // [0]
						byte(vm.DUP1),        // [0,0]
						byte(vm.DUP1),        // [0,0,0]
						byte(vm.DUP1),        // [0,0,0,0]
						byte(vm.PUSH1), 0x01, // [0,0,0,0,1] (value)
						byte(vm.PUSH2), 0xaa, 0xaa, // [0,0,0,0,1, 0xaaaa]
						byte(vm.GAS),
						byte(vm.CALL),
						byte(vm.REVERT),
					},
					Balance: big.NewInt(1),
				},
			},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// One transaction to AAAA
		tx, _ := types.SignTx(types.NewTransaction(0, aa,
			&u256.Num0, 50000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
		// One transaction to BBBB
		tx, _ = types.SignTx(types.NewTransaction(1, bb,
			&u256.Num0, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}

	if err := m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}
}

// TestDeleteRecreateSlots tests a state-transition that contains both deletion
// and recreation of contract state.
// Contract A exists, has slots 1 and 2 set
// txn 1: Selfdestruct A
// txn 2: Re-create A, set slots 3 and 4
// Expected outcome is that _all_ slots are cleared from A, due to the selfdestruct,
// and then the new slots exist
func TestDeleteRecreateSlots(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		// Generate a canonical chain to act as the main dataset
		// A sender who makes transactions, has some funds
		key, _    = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address   = crypto.PubkeyToAddress(key.PublicKey)
		funds     = big.NewInt(1000000000)
		bb        = common.HexToAddress("0x000000000000000000000000000000000000bbbb")
		aaStorage = make(map[common.Hash]common.Hash)          // Initial storage in AA
		aaCode    = []byte{byte(vm.PC), byte(vm.SELFDESTRUCT)} // Code for AA (simple selfdestruct)
	)
	// Populate two slots
	aaStorage[common.HexToHash("01")] = common.HexToHash("01")
	aaStorage[common.HexToHash("02")] = common.HexToHash("02")

	// The bb-code needs to CREATE2 the aa contract. It consists of
	// both initcode and deployment code
	// initcode:
	// 1. Set slots 3=3, 4=4,
	// 2. Return aaCode

	initCode := []byte{
		byte(vm.PUSH1), 0x3, // value
		byte(vm.PUSH1), 0x3, // location
		byte(vm.SSTORE),     // Set slot[3] = 3
		byte(vm.PUSH1), 0x4, // value
		byte(vm.PUSH1), 0x4, // location
		byte(vm.SSTORE), // Set slot[4] = 4
		// Slots are set, now return the code
		byte(vm.PUSH2), byte(vm.PC), byte(vm.SELFDESTRUCT), // Push code on stack
		byte(vm.PUSH1), 0x0, // memory start on stack
		byte(vm.MSTORE),
		// Code is now in memory.
		byte(vm.PUSH1), 0x2, // size
		byte(vm.PUSH1), byte(32 - 2), // offset
		byte(vm.RETURN),
	}
	if l := len(initCode); l > 32 {
		t.Fatalf("init code is too long for a pushx, need a more elaborate deployer")
	}
	bbCode := []byte{
		// Push initcode onto stack
		byte(vm.PUSH1) + byte(len(initCode)-1),
	}
	bbCode = append(bbCode, initCode...)
	bbCode = append(bbCode, []byte{
		byte(vm.PUSH1), 0x0, // memory start on stack
		byte(vm.MSTORE),
		byte(vm.PUSH1), 0x00, // salt
		byte(vm.PUSH1), byte(len(initCode)), // size
		byte(vm.PUSH1), byte(32 - len(initCode)), // offset
		byte(vm.PUSH1), 0x00, // endowment
		byte(vm.CREATE2),
	}...)

	initHash := accounts.InternCodeHash(crypto.Keccak256Hash(initCode))
	aa := accounts.InternAddress(types.CreateAddress2(bb, [32]byte{}, initHash))
	t.Logf("Destination address: %x\n", aa)

	gspec := &types.Genesis{
		Config: libchain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
			// The address 0xAAAAA selfdestructs if called
			aa.Value(): {
				// Code needs to just selfdestruct
				Code:    aaCode,
				Nonce:   1,
				Balance: big.NewInt(0),
				Storage: aaStorage,
			},
			// The contract BB recreates AA
			bb: {
				Code:    bbCode,
				Balance: big.NewInt(1),
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// One transaction to AA, to kill it
		tx, _ := types.SignTx(types.NewTransaction(0, aa.Value(),
			&u256.Num0, 50000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
		// One transaction to BB, to recreate AA
		tx, _ = types.SignTx(types.NewTransaction(1, bb,
			&u256.Num0, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Import the canonical chain
	if err := m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	statedb := state.New(m.NewHistoryStateReader(2, tx))
	defer statedb.Close()

	// If all is correct, then slot 1 and 2 are zero
	key1 := accounts.InternKey(common.HexToHash("01"))
	got, err := statedb.GetState(aa, key1)
	require.NoError(t, err)
	if !got.IsZero() {
		t.Errorf("got %d exp %d", got.Uint64(), 0)
	}
	key2 := accounts.InternKey(common.HexToHash("02"))
	got, err = statedb.GetState(aa, key2)
	require.NoError(t, err)
	if !got.IsZero() {
		t.Errorf("got %d exp %d", got.Uint64(), 0)
	}
	// Also, 3 and 4 should be set
	key3 := accounts.InternKey(common.HexToHash("03"))
	got, err = statedb.GetState(aa, key3)
	require.NoError(t, err)
	if got.Uint64() != 3 {
		t.Errorf("got %d exp %d", got.Uint64(), 3)
	}
	key4 := accounts.InternKey(common.HexToHash("04"))
	got, err = statedb.GetState(aa, key4)
	require.NoError(t, err)
	if got.Uint64() != 4 {
		t.Errorf("got %d exp %d", got.Uint64(), 4)
	}
	require.NoError(t, err)
}

func TestCVE2020_26265(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		// Generate a canonical chain to act as the main dataset
		// A sender who makes transactions, has some funds
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)

		aa        = accounts.InternAddress(common.HexToAddress("0x000000000000000000000000000000000000aaaa"))
		aaStorage = make(map[common.Hash]common.Hash) // Initial storage in AA
		aaCode    = []byte{
			byte(vm.CALLVALUE),
			byte(vm.PUSH1), 0x06, // Destination for JUMPI
			byte(vm.JUMPI),
			byte(vm.ADDRESS),
			byte(vm.SELFDESTRUCT),
			byte(vm.JUMPDEST),
			byte(vm.SELFBALANCE),
			byte(vm.PUSH1), 0x00,
			byte(vm.SSTORE),
		} // Code for AAAA (selfdestruct to itself, but only when CALLVALUE is 0)

		caller        = common.HexToAddress("0x000000000000000000000000000000000000bbbb")
		callerStorage = make(map[common.Hash]common.Hash) // Initial storage in CALLER
		callerCode    = []byte{
			byte(vm.PC),          // [0]
			byte(vm.DUP1),        // [0,0]
			byte(vm.DUP1),        // [0,0,0]
			byte(vm.DUP1),        // [0,0,0,0]
			byte(vm.PUSH1), 0x00, // [0,0,0,0,1] (value)
			byte(vm.PUSH2), 0xaa, 0xaa, // [0,0,0,0,1, 0xaaaa]
			byte(vm.GAS),
			byte(vm.CALL), // Cause self-destruct of aa

			byte(vm.PC),          // [0]
			byte(vm.DUP1),        // [0,0]
			byte(vm.DUP1),        // [0,0,0]
			byte(vm.DUP1),        // [0,0,0,0]
			byte(vm.PUSH1), 0x01, // [0,0,0,0,1] (value)
			byte(vm.PUSH2), 0xaa, 0xaa, // [0,0,0,0,1, 0xaaaa]
			byte(vm.GAS),
			byte(vm.CALL), // Send 1 wei to add

			byte(vm.RETURN),
		} // Code for CALLER
	)
	gspec := &types.Genesis{
		Config: libchain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
			// The address 0xAAAAA selfdestructs if called
			aa.Value(): {
				// Code needs to just selfdestruct
				Code:    aaCode,
				Nonce:   1,
				Balance: big.NewInt(3),
				Storage: aaStorage,
			},
			caller: {
				// Code needs to just selfdestruct
				Code:    callerCode,
				Nonce:   1,
				Balance: big.NewInt(10),
				Storage: callerStorage,
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// One transaction to AA, to kill it
		tx, _ := types.SignTx(types.NewTransaction(0, caller,
			&u256.Num0, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
		// One transaction to AA, to recreate it (but without storage
		tx, _ = types.SignTx(types.NewTransaction(1, aa.Value(),
			new(uint256.Int).SetUint64(5), 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Import the canonical chain
	if err := m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}
	err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		reader := m.NewHistoryStateReader(2, tx)
		statedb := state.New(reader)
		defer statedb.Close()

		got, err := statedb.GetBalance(aa)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Eq(new(uint256.Int).SetUint64(5)) {
			t.Errorf("got %x exp %x", got, 5)
		}
		return nil
	})
	require.NoError(t, err)
}

// TestDeleteRecreateAccount tests a state-transition that contains deletion of a
// contract with storage, and a recreate of the same contract via a
// regular value-transfer
// Expected outcome is that _all_ slots are cleared from A
func TestDeleteRecreateAccount(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		// Generate a canonical chain to act as the main dataset
		// A sender who makes transactions, has some funds
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)

		aa        = accounts.InternAddress(common.HexToAddress("0x7217d81b76bdd8707601e959454e3d776aee5f43"))
		aaStorage = make(map[common.Hash]common.Hash)          // Initial storage in AA
		aaCode    = []byte{byte(vm.PC), byte(vm.SELFDESTRUCT)} // Code for AA (simple selfdestruct)
	)
	// Populate two slots
	aaStorage[common.HexToHash("01")] = common.HexToHash("01")
	aaStorage[common.HexToHash("02")] = common.HexToHash("02")

	gspec := &types.Genesis{
		Config: libchain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
			// The address 0xAAAAA selfdestructs if called
			aa.Value(): {
				// Code needs to just selfdestruct
				Code:    aaCode,
				Nonce:   1,
				Balance: big.NewInt(0),
				Storage: aaStorage,
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// One transaction to AA, to kill it
		tx, _ := types.SignTx(types.NewTransaction(0, aa.Value(),
			&u256.Num0, 50000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
		// One transaction to AA, to recreate it (but without storage
		tx, _ = types.SignTx(types.NewTransaction(1, aa.Value(),
			&u256.Num1, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Import the canonical chain
	if err := m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}
	err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		statedb := state.New(m.NewHistoryStateReader(2, tx))
		defer statedb.Close()

		// If all is correct, then both slots are zero
		key1 := accounts.InternKey(common.HexToHash("01"))
		got, err := statedb.GetState(aa, key1)
		require.NoError(t, err)
		if !got.IsZero() {
			t.Errorf("got %x exp %x", got, 0)
		}
		key2 := accounts.InternKey(common.HexToHash("02"))
		got, err = statedb.GetState(aa, key2)
		require.NoError(t, err)
		if !got.IsZero() {
			t.Errorf("got %x exp %x", got, 0)
		}
		return nil
	})
	require.NoError(t, err)
}

// TestDeleteRecreateSlotsAcrossManyBlocks tests multiple state-transition that contains both deletion
// and recreation of contract state.
// Contract A exists, has slots 1 and 2 set
// txn 1: Selfdestruct A
// txn 2: Re-create A, set slots 3 and 4
// Expected outcome is that _all_ slots are cleared from A, due to the selfdestruct,
// and then the new slots exist
func TestDeleteRecreateSlotsAcrossManyBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	var (
		// Generate a canonical chain to act as the main dataset
		// A sender who makes transactions, has some funds
		key, _    = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address   = crypto.PubkeyToAddress(key.PublicKey)
		funds     = big.NewInt(1000000000)
		bb        = common.HexToAddress("0x000000000000000000000000000000000000bbbb")
		aaStorage = make(map[common.Hash]common.Hash)          // Initial storage in AA
		aaCode    = []byte{byte(vm.PC), byte(vm.SELFDESTRUCT)} // Code for AA (simple selfdestruct)
	)

	// Populate two slots
	aaStorage[common.HexToHash("01")] = common.HexToHash("01")
	aaStorage[common.HexToHash("02")] = common.HexToHash("02")

	// The bb-code needs to CREATE2 the aa contract. It consists of
	// both initcode and deployment code
	// initcode:
	// 1. Set slots 3=blocknum+1, 4=4,
	// 2. Return aaCode

	initCode := []byte{
		byte(vm.PUSH1), 0x1, //
		byte(vm.NUMBER),     // value = number + 1
		byte(vm.ADD),        //
		byte(vm.PUSH1), 0x3, // location
		byte(vm.SSTORE),     // Set slot[3] = number + 1
		byte(vm.PUSH1), 0x4, // value
		byte(vm.PUSH1), 0x4, // location
		byte(vm.SSTORE), // Set slot[4] = 4
		// Slots are set, now return the code
		byte(vm.PUSH2), byte(vm.PC), byte(vm.SELFDESTRUCT), // Push code on stack
		byte(vm.PUSH1), 0x0, // memory start on stack
		byte(vm.MSTORE),
		// Code is now in memory.
		byte(vm.PUSH1), 0x2, // size
		byte(vm.PUSH1), byte(32 - 2), // offset
		byte(vm.RETURN),
	}
	if l := len(initCode); l > 32 {
		t.Fatalf("init code is too long for a pushx, need a more elaborate deployer")
	}
	bbCode := []byte{
		// Push initcode onto stack
		byte(vm.PUSH1) + byte(len(initCode)-1),
	}
	bbCode = append(bbCode, initCode...)
	bbCode = append(bbCode, []byte{
		byte(vm.PUSH1), 0x0, // memory start on stack
		byte(vm.MSTORE),
		byte(vm.PUSH1), 0x00, // salt
		byte(vm.PUSH1), byte(len(initCode)), // size
		byte(vm.PUSH1), byte(32 - len(initCode)), // offset
		byte(vm.PUSH1), 0x00, // endowment
		byte(vm.CREATE2),
	}...)

	initHash := accounts.InternCodeHash(crypto.Keccak256Hash(initCode))
	aa := accounts.InternAddress(types.CreateAddress2(bb, [32]byte{}, initHash))
	t.Logf("Destination address: %x\n", aa)
	gspec := &types.Genesis{
		Config: libchain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
			// The address 0xAAAAA selfdestructs if called
			aa.Value(): {
				// Code needs to just selfdestruct
				Code:    aaCode,
				Nonce:   1,
				Balance: big.NewInt(0),
				Storage: aaStorage,
			},
			// The contract BB recreates AA
			bb: {
				Code:    bbCode,
				Balance: big.NewInt(1),
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	var nonce uint64

	type expectation struct {
		values   map[int]int
		exist    bool
		blocknum int
	}
	current := &expectation{
		exist:    true, // exists in genesis
		blocknum: 0,
		values:   map[int]int{1: 1, 2: 2},
	}
	var expectations []*expectation
	newDestruct := func(e *expectation) types.Transaction {
		tx, _ := types.SignTx(types.NewTransaction(nonce, aa.Value(),
			&u256.Num0, 50000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		nonce++
		if e.exist {
			e.exist = false
			e.values = nil
		}
		//t.Logf("block %d; adding destruct\n", e.blocknum)
		return tx
	}
	newResurrect := func(e *expectation) types.Transaction {
		tx, _ := types.SignTx(types.NewTransaction(nonce, bb,
			&u256.Num0, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		nonce++
		if !e.exist {
			e.exist = true
			e.values = map[int]int{3: e.blocknum + 1, 4: 4}
		}
		//t.Logf("block %d; adding resurrect\n", e.blocknum)
		return tx
	}

	chain, err := m.GenerateChain(150, func(i int, b *blockgen.BlockGen) {
		exp := new(expectation)
		exp.blocknum = i + 1
		exp.values = make(map[int]int)
		maps.Copy(exp.values, current.values)
		exp.exist = current.exist

		b.SetCoinbase(common.Address{1})
		if i%2 == 0 {
			b.AddTx(newDestruct(exp))
		}
		if i%3 == 0 {
			b.AddTx(newResurrect(exp))
		}
		if i%5 == 0 {
			b.AddTx(newDestruct(exp))
		}
		if i%7 == 0 {
			b.AddTx(newResurrect(exp))
		}
		expectations = append(expectations, exp)
		current = exp
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Import the canonical chain
	asHash := func(num int) common.Hash {
		return common.BytesToHash([]byte{byte(num)})
	}
	for i := range chain.Blocks {
		blockNum := i + 1
		if err := m.InsertChain(chain.Slice(i, i+1)); err != nil {
			t.Fatalf("block %d: failed to insert into chain: %v", i, err)
		}
		err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
			statedb := state.New(m.NewStateReader(tx))
			defer statedb.Close()
			// If all is correct, then slot 1 and 2 are zero
			key1 := accounts.InternKey(common.HexToHash("01"))
			got, err := statedb.GetState(aa, key1)
			require.NoError(t, err)
			if !got.IsZero() {
				t.Errorf("block %d, got %x exp %x", blockNum, got, 0)
			}
			key2 := accounts.InternKey(common.HexToHash("02"))
			got, err = statedb.GetState(aa, key2)
			require.NoError(t, err)
			if !got.IsZero() {
				t.Errorf("block %d, got %x exp %x", blockNum, got, 0)
			}
			exp := expectations[i]
			if exp.exist {
				exist, err := statedb.Exist(aa)
				if err != nil {
					t.Fatal(err)
				}
				if !exist {
					t.Fatalf("block %d, expected %x to exist, it did not", blockNum, aa)
				}
				for slot, val := range exp.values {
					key := accounts.InternKey(asHash(slot))
					gotValue, err := statedb.GetState(aa, key)
					require.NoError(t, err)
					if gotValue.Uint64() != uint64(val) {
						t.Fatalf("block %d, slot %d, got %x exp %x", blockNum, slot, gotValue, val)
					}
				}
			} else {
				exist, err := statedb.Exist(aa)
				if err != nil {
					t.Fatal(err)
				}
				if exist {
					t.Fatalf("block %d, expected %x to not exist, it did", blockNum, aa)
				}
			}
			return nil
		})
		require.NoError(t, err)
	}
}

// TestInitThenFailCreateContract tests a pretty notorious case that happened
// on mainnet over blocks 7338108, 7338110 and 7338115.
//   - Block 7338108: address e771789f5cccac282f23bb7add5690e1f6ca467c is initiated
//     with 0.001 ether (thus created but no code)
//   - Block 7338110: a CREATE2 is attempted. The CREATE2 would deploy code on
//     the same address e771789f5cccac282f23bb7add5690e1f6ca467c. However, the
//     deployment fails due to OOG during initcode execution
//   - Block 7338115: another txn checks the balance of
//     e771789f5cccac282f23bb7add5690e1f6ca467c, and the snapshotter returned it as
//     zero.
//
// The problem being that the snapshotter maintains a destructset, and adds items
// to the destructset in case something is created "onto" an existing item.
// We need to either roll back the snapDestructs, or not place it into snapDestructs
// in the first place.
func TestInitThenFailCreateContract(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		// Generate a canonical chain to act as the main dataset
		// A sender who makes transactions, has some funds
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)
		bb      = common.HexToAddress("0x000000000000000000000000000000000000bbbb")
	)

	// The bb-code needs to CREATE2 the aa contract. It consists of
	// both initcode and deployment code
	// initcode:
	// 1. If blocknum < 1, error out (e.g invalid opcode)
	// 2. else, return a snippet of code
	initCode := []byte{
		byte(vm.PUSH1), 0x1, // y (2)
		byte(vm.NUMBER), // x (number)
		byte(vm.GT),     // x > y?
		byte(vm.PUSH1), byte(0x8),
		byte(vm.JUMPI), // jump to label if number > 2
		byte(0xFE),     // illegal opcode
		byte(vm.JUMPDEST),
		byte(vm.PUSH1), 0x2, // size
		byte(vm.PUSH1), 0x0, // offset
		byte(vm.RETURN), // return 2 bytes of zero-code
	}
	if l := len(initCode); l > 32 {
		t.Fatalf("init code is too long for a pushx, need a more elaborate deployer")
	}
	bbCode := []byte{
		// Push initcode onto stack
		byte(vm.PUSH1) + byte(len(initCode)-1),
	}
	bbCode = append(bbCode, initCode...)
	bbCode = append(bbCode, []byte{
		byte(vm.PUSH1), 0x0, // memory start on stack
		byte(vm.MSTORE),
		byte(vm.PUSH1), 0x00, // salt
		byte(vm.PUSH1), byte(len(initCode)), // size
		byte(vm.PUSH1), byte(32 - len(initCode)), // offset
		byte(vm.PUSH1), 0x00, // endowment
		byte(vm.CREATE2),
	}...)

	initHash := accounts.InternCodeHash(crypto.Keccak256Hash(initCode))
	aa := accounts.InternAddress(types.CreateAddress2(bb, [32]byte{}, initHash))
	t.Logf("Destination address: %x\n", aa)

	gspec := &types.Genesis{
		Config: libchain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
			// The address aa has some funds
			aa.Value(): {Balance: big.NewInt(100000)},
			// The contract BB tries to create code onto AA
			bb: {
				Code:    bbCode,
				Balance: big.NewInt(1),
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	nonce := uint64(0)

	chain, err := m.GenerateChain(4, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// One transaction to BB
		tx, _ := types.SignTx(types.NewTransaction(nonce, bb,
			&u256.Num0, 100000, &u256.Num1, nil), *types.LatestSignerForChainID(nil), key)
		b.AddTx(tx)
		nonce++
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}

	err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		// Import the canonical chain
		statedb := state.New(m.NewHistoryStateReader(2, tx))
		defer statedb.Close()
		got, err := statedb.GetBalance(aa)
		if err != nil {
			return err
		}
		if exp := uint64(100000); got.Uint64() != exp {
			t.Fatalf("Genesis err, got %v exp %v", got, exp)
		}
		// First block tries to create, but fails
		{
			block := chain.Blocks[0]
			if err := m.InsertChain(chain.Slice(0, 1)); err != nil {
				t.Fatalf("block %d: failed to insert into chain: %v", block.NumberU64(), err)
			}
			statedb = state.New(m.NewHistoryStateReader(1, tx))
			defer statedb.Close()
			got, err := statedb.GetBalance(aa)
			if err != nil {
				return err
			}
			if exp := uint64(100000); got.Uint64() != exp {
				t.Fatalf("block %d: got %v exp %v", block.NumberU64(), got, exp)
			}
		}
		// Import the rest of the blocks
		for i, block := range chain.Blocks[1:] {
			if err := m.InsertChain(chain.Slice(1+i, 2+i)); err != nil {
				t.Fatalf("block %d: failed to insert into chain: %v", block.NumberU64(), err)
			}
		}
		return nil
	})
	require.NoError(t, err)
}

// TestEIP2718Transition tests that an EIP-2718 transaction will be accepted
// after the fork block has passed. This is verified by sending an EIP-2930
// access list transaction, which specifies a single slot access, and then
// checking that the gas usage of a hot SLOAD and a cold SLOAD are calculated
// correctly.
func TestEIP2718Transition(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	var (
		aa = common.HexToAddress("0x000000000000000000000000000000000000aaaa")

		// Generate a canonical chain to act as the main dataset

		// A sender who makes transactions, has some funds
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		address = crypto.PubkeyToAddress(key.PublicKey)
		funds   = big.NewInt(1000000000)
		gspec   = &types.Genesis{
			Config: libchain.TestChainBerlinConfig,
			Alloc: types.GenesisAlloc{
				address: {Balance: funds},
				// The address 0xAAAA sloads 0x00 and 0x01
				aa: {
					Code: []byte{
						byte(vm.PC),
						byte(vm.PC),
						byte(vm.SLOAD),
						byte(vm.SLOAD),
					},
					Nonce:   0,
					Balance: big.NewInt(0),
				},
			},
		}
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		gasPrice, _ := uint256.FromBig(big.NewInt(1))
		chainID := gspec.Config.ChainID

		// One transaction to 0xAAAA
		signer := types.LatestSigner(gspec.Config)
		tx, _ := types.SignNewTx(key, *signer, &types.AccessListTx{
			ChainID: *chainID,
			LegacyTx: types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    0,
					To:       &aa,
					GasLimit: 30000,
				},
				GasPrice: *gasPrice,
			},
			AccessList: types.AccessList{{
				Address:     aa,
				StorageKeys: []common.Hash{{0}},
			}},
		})
		b.AddTx(tx)
	})
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}

	// Import the canonical chain

	if err = m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}

	tx, err := m.DB.BeginRo(m.Ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	block, _ := m.BlockReader.BlockByNumber(m.Ctx, tx, 1)

	// Expected gas is intrinsic + 2 * pc + hot load + cold load, since only one load is in the access list
	expected := params.TxGas + params.TxAccessListAddressGas + params.TxAccessListStorageKeyGas +
		vm.GasQuickStep*2 + params.WarmStorageReadCostEIP2929 + params.ColdSloadCostEIP2929
	if block.GasUsed() != expected {
		t.Fatalf("incorrect amount of gas spent: expected %d, got %d", expected, block.GasUsed())
	}
}

// eip1559Config is a PoW (Ethash) config with London active from genesis, so
// blockgen and verification agree on difficulty and the miner earns the PoW
// block reward this test asserts on.
func eip1559Config() *libchain.Config {
	return &libchain.Config{
		ChainID:               uint256.NewInt(1337),
		Rules:                 libchain.EtHashRules,
		HomesteadBlock:        common.NewUint64(0),
		TangerineWhistleBlock: common.NewUint64(0),
		SpuriousDragonBlock:   common.NewUint64(0),
		ByzantiumBlock:        common.NewUint64(0),
		ConstantinopleBlock:   common.NewUint64(0),
		PetersburgBlock:       common.NewUint64(0),
		IstanbulBlock:         common.NewUint64(0),
		MuirGlacierBlock:      common.NewUint64(0),
		BerlinBlock:           common.NewUint64(0),
		LondonBlock:           common.NewUint64(0),
		Ethash:                new(libchain.EthashConfig),
	}
}

// TestEIP1559Transition tests the following:
//
//  1. A transaction whose feeCap is greater than the baseFee is valid.
//  2. Gas accounting for access lists on EIP-1559 transactions is correct.
//  3. Only the transaction's tip will be received by the coinbase.
//  4. The transaction sender pays for both the tip and baseFee.
//  5. The coinbase receives only the partially realized tip when
//     feeCap - tip < baseFee.
//  6. Legacy transaction behave as expected (e.g. gasPrice = feeCap = tip).
func TestEIP1559Transition(t *testing.T) {
	t.Parallel()
	var (
		aa = common.HexToAddress("0x000000000000000000000000000000000000aaaa")

		// Generate a canonical chain to act as the main dataset

		// A sender who makes transactions, has some funds
		key1, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		key2, _ = crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
		addr1   = accounts.InternAddress(crypto.PubkeyToAddress(key1.PublicKey))
		addr2   = accounts.InternAddress(crypto.PubkeyToAddress(key2.PublicKey))
		funds   = new(uint256.Int).Mul(&u256.Num1, new(uint256.Int).SetUint64(common.Ether))
		gspec   = &types.Genesis{
			Config: eip1559Config(),
			Alloc: types.GenesisAlloc{
				addr1.Value(): {Balance: funds.ToBig()},
				addr2.Value(): {Balance: funds.ToBig()},
				// The address 0xAAAA sloads 0x00 and 0x01
				aa: {
					Code: []byte{
						byte(vm.PC),
						byte(vm.PC),
						byte(vm.SLOAD),
						byte(vm.SLOAD),
					},
					Nonce:   0,
					Balance: big.NewInt(0),
				},
			},
		}
		signer = types.LatestSigner(gspec.Config)
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key1))

	chain, err := m.GenerateChain(501, func(i int, b *blockgen.BlockGen) {
		if i == 500 {
			b.SetCoinbase(common.Address{1})
		} else {
			b.SetCoinbase(common.Address{0})
		}
		if i == 500 {
			// One transaction to 0xAAAA
			accesses := types.AccessList{types.AccessTuple{
				Address:     aa,
				StorageKeys: []common.Hash{{0}},
			}}

			var chainID uint256.Int
			chainID.Set(gspec.Config.ChainID)
			var txn types.Transaction = &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    0,
					To:       &aa,
					GasLimit: 30000,
					Data:     []byte{},
				},
				ChainID:    chainID,
				FeeCap:     *new(uint256.Int).Mul(new(uint256.Int).SetUint64(5), new(uint256.Int).SetUint64(common.GWei)),
				TipCap:     u256.Num2,
				AccessList: accesses,
			}
			txn, _ = types.SignTx(txn, *signer, key1)

			b.AddTx(txn)
		}
	})
	if err != nil {
		t.Fatalf("generate blocks: %v", err)
	}
	// Import the canonical chain

	if err = m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}

	block := chain.Blocks[500]

	// 1+2: Ensure EIP-1559 access lists are accounted for via gas usage.
	expectedGas := params.TxGas + params.TxAccessListAddressGas + params.TxAccessListStorageKeyGas + vm.GasQuickStep*2 + params.WarmStorageReadCostEIP2929 + params.ColdSloadCostEIP2929
	if block.GasUsed() != expectedGas {
		t.Fatalf("incorrect amount of gas spent: expected %d, got %d", expectedGas, block.GasUsed())
	}

	err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		statedb := state.New(m.NewHistoryStateReader(block.NumberU64()+1, tx))
		defer statedb.Close()

		// 3: Ensure that miner received only the tx's tip.
		actual, err := statedb.GetBalance(accounts.InternAddress(block.Coinbase()))
		if err != nil {
			return err
		}
		expected := new(uint256.Int).Add(
			new(uint256.Int).SetUint64(block.GasUsed()*block.Transactions()[0].GetTipCap().Uint64()),
			ethash.ConstantinopleBlockReward,
		)
		if actual.Cmp(expected) != 0 {
			t.Fatalf("miner balance incorrect: expected %d, got %d", expected, actual)
		}

		// 4: Ensure the txn sender paid for the gasUsed * (tip + block baseFee).
		balance, err := statedb.GetBalance(addr1)
		if err != nil {
			return err
		}
		actual = *new(uint256.Int).Sub(funds, &balance)
		expected = new(uint256.Int).SetUint64(block.GasUsed() * (block.Transactions()[0].GetTipCap().Uint64() + block.BaseFee().Uint64()))
		if actual.Cmp(expected) != 0 {
			t.Fatalf("sender expenditure incorrect: expected %d, got %d", expected, actual)
		}

		return nil
	})
	require.NoError(t, err)

	chain, err = m.GenerateChainFrom(block, 1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{2})

		var txn types.Transaction = types.NewTransaction(0, aa, &u256.Num0, 30000, new(uint256.Int).Mul(new(uint256.Int).SetUint64(5), new(uint256.Int).SetUint64(common.GWei)), nil)
		txn, _ = types.SignTx(txn, *signer, key2)

		b.AddTx(txn)
	})
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}

	if err = m.InsertChain(chain); err != nil {
		t.Fatalf("failed to insert into chain: %v", err)
	}

	block = chain.Blocks[0]
	err = m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		statedb := state.New(m.NewHistoryStateReader(block.NumberU64()+1, tx))
		defer statedb.Close()
		baseFee := block.BaseFee()
		tip := block.Transactions()[0].GetEffectiveGasTip(baseFee)
		effectiveTip := tip.Uint64()

		// 6+5: Ensure that miner received only the tx's effective tip.
		actual, err := statedb.GetBalance(accounts.InternAddress(block.Coinbase()))
		if err != nil {
			return err
		}
		expected := new(uint256.Int).Add(
			new(uint256.Int).SetUint64(block.GasUsed()*effectiveTip),
			ethash.ConstantinopleBlockReward,
		)
		if actual.Cmp(expected) != 0 {
			t.Fatalf("miner balance incorrect: expected %d, got %d", expected, actual)
		}

		// 4: Ensure the txn sender paid for the gasUsed * (effectiveTip + block baseFee).
		balance, err := statedb.GetBalance(addr2)
		if err != nil {
			return err
		}
		actual = *new(uint256.Int).Sub(funds, &balance)
		expected = new(uint256.Int).SetUint64(block.GasUsed() * (effectiveTip + baseFee.Uint64()))
		if actual.Cmp(expected) != 0 {
			t.Fatalf("sender balance incorrect: expected %d, got %d", expected, actual)
		}
		return nil
	})
	require.NoError(t, err)
}

// blockEndLogEngine makes the given number of system calls to contract at the
// end of every block, as an engine with a block reward contract does.
type blockEndLogEngine struct {
	*ethash.FakeEthash
	contract accounts.Address
	calls    int
}

func (e *blockEndLogEngine) Finalize(config *libchain.Config, header *types.Header, ts *state.TransactionState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chainReader rules.ChainReader,
	syscall rules.SystemCall, skipReceiptsEval bool, logger log.Logger,
) (types.FlatRequests, error) {
	if _, err := e.FakeEthash.Finalize(config, header, ts, uncles, receipts, withdrawals, chainReader, syscall, skipReceiptsEval, logger); err != nil {
		return nil, err
	}
	for range e.calls {
		if _, err := syscall(e.contract, nil); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (e *blockEndLogEngine) FinalizeAndAssemble(chainConfig *libchain.Config, header *types.Header, ts *state.TransactionState,
	txs types.Transactions, uncles []*types.Header, r types.Receipts, withdrawals []*types.Withdrawal,
	chainReader rules.ChainReader, syscall rules.SystemCall, call rules.Call, logger log.Logger,
) (*types.Block, types.FlatRequests, error) {
	if _, err := e.Finalize(chainConfig, header, ts, uncles, r, withdrawals, chainReader, syscall, false, logger); err != nil {
		return nil, nil, err
	}
	return types.NewBlock(header, txs, uncles, r, withdrawals, nil), nil, nil
}

// Logs of block-end system calls must reach the log address and topic indexes
// at the block's final txNum.
func TestBlockEndSyscallLogsReachLogIndexes(t *testing.T) {
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			prevWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
			t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = prevWorkers })

			logContract := common.HexToAddress("0x00000000000000000000000000000000000c0de0")
			code := []byte{byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.LOG1), byte(vm.STOP)}
			key, err := crypto.ToECDSA(common.LeftPadBytes([]byte{1}, 32))
			require.NoError(t, err)
			sender := crypto.PubkeyToAddress(key.PublicKey)
			config := libchain.TestChainBerlinConfig
			gspec := &types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: types.GenesisAlloc{
				sender:      {Balance: big.NewInt(1_000_000_000_000_000_000)},
				logContract: {Code: code},
			}}
			engine := &blockEndLogEngine{FakeEthash: ethash.NewFaker(), contract: accounts.InternAddress(logContract), calls: 3}

			ethconfig.Defaults.Sync.ExecWorkerCount = workers
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key), execmoduletester.WithEngine(engine))
			signer := types.LatestSignerForChainID(config.ChainID)
			const blocks = 3
			chainPack, err := m.GenerateChain(blocks, func(i int, b *blockgen.BlockGen) {
				for range 2 {
					txn, err := types.SignTx(types.NewTransaction(b.TxNonce(sender), common.Address{0xaa}, uint256.NewInt(1), 21_000, uint256.NewInt(10_000_000_000), nil), *signer, key)
					require.NoError(t, err)
					b.AddTx(txn)
				}
			})
			require.NoError(t, err)
			require.NoError(t, m.InsertChain(chainPack))

			require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
				var want []uint64
				for bn := uint64(1); bn <= blocks; bn++ {
					maxTxNum, err := rawdbv3.TxNums.Max(t.Context(), tx, bn)
					require.NoError(t, err)
					want = append(want, maxTxNum)
				}
				topic := common.Hash{31: 0x42}
				for _, q := range []struct {
					idx kv.InvertedIdx
					key []byte
				}{{kv.LogAddrIdx, logContract[:]}, {kv.LogTopicIdx, topic[:]}} {
					it, err := tx.IndexRange(q.idx, q.key, 0, -1, order.Asc, kv.Unlim)
					require.NoError(t, err)
					got, err := stream.ToArrayU64(it)
					require.NoError(t, err)
					require.Equal(t, want, got, "index %v", q.idx)
				}
				return nil
			}))
		})
	}
}

// TestParallelStepEdgeFoldsMatchSerial builds blocks of transfers, deploys and storage writes, with and without a
// BAL, with a tiny step size, so every block crosses several mid-block step edges. The parallel executor must
// reproduce the roots the serial block generator computed.
func TestParallelStepEdgeFoldsMatchSerial(t *testing.T) {
	prevWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
	t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = prevWorkers })
	// Asserts check every worker verdict the apply loop takes against a full validation.
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })

	counter := slowCounterCode
	deployCode := append([]byte{byte(vm.PUSH1), byte(len(counter)), byte(vm.PUSH1), 12, byte(vm.PUSH1), 0, byte(vm.CODECOPY), byte(vm.PUSH1), byte(len(counter)), byte(vm.PUSH1), 0, byte(vm.RETURN)}, counter...)
	gasPrice := uint256.NewInt(10_000_000_000)
	for seed := range 32 {
		bal := seed < 16
		t.Run(fmt.Sprint("seed=", seed, "/bal=", bal), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(seed%16), 3125))
			keys := make([]*ecdsa.PrivateKey, 8)
			alloc := types.GenesisAlloc{}
			for i := range keys {
				var kb [32]byte
				for j := range kb {
					kb[j] = byte(rng.IntN(256))
				}
				kb[0] |= 1
				key, err := crypto.ToECDSA(kb[:])
				require.NoError(t, err)
				keys[i] = key
				alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
			}
			config := libchain.TestChainOsakaConfig
			if bal {
				config = libchain.AllProtocolChanges
			}
			ethconfig.Defaults.Sync.ExecWorkerCount = 4
			opts := []execmoduletester.Option{
				execmoduletester.WithKey(keys[0]),
				execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 60_000_000}),
				execmoduletester.WithStepSize(8),
			}
			if bal {
				opts = append(opts, execmoduletester.WithExperimentalBAL())
			}
			m := execmoduletester.New(t, opts...)
			signer := types.LatestSignerForChainID(config.ChainID)
			nonces := make([]uint64, len(keys))
			var deployed []common.Address
			chainPack, err := m.GenerateChain(4, func(_ int, b *blockgen.BlockGen) {
				for range 40 {
					s := rng.IntN(len(keys))
					from := crypto.PubkeyToAddress(keys[s].PublicKey)
					var txn types.Transaction
					switch r := rng.IntN(4); {
					case r == 0 || len(deployed) == 0:
						deployed = append(deployed, types.CreateAddress(from, nonces[s]))
						txn = types.NewContractCreation(nonces[s], uint256.NewInt(0), 500_000, gasPrice, deployCode)
					case r == 1:
						txn = types.NewTransaction(nonces[s], deployed[rng.IntN(len(deployed))], uint256.NewInt(0), 300_000, gasPrice, nil)
					default:
						to := crypto.PubkeyToAddress(keys[rng.IntN(len(keys))].PublicKey)
						if rng.IntN(2) == 0 {
							to = common.BytesToAddress([]byte{byte(rng.IntN(200)) + 1, 0xee})
						}
						txn = types.NewTransaction(nonces[s], to, uint256.NewInt(uint64(rng.IntN(3))), 300_000, gasPrice, nil)
					}
					signed, err := types.SignTx(txn, *signer, keys[s])
					require.NoError(t, err)
					b.AddTx(signed)
					nonces[s]++
				}
			})
			require.NoError(t, err)
			for i := range chainPack.Blocks {
				for _, r := range chainPack.Receipts[i] {
					require.Equal(t, types.ReceiptStatusSuccessful, r.Status)
				}
			}
			require.NoError(t, m.InsertChain(chainPack))
		})
	}
}

// slowCounterCode increments slot 0 with a 2048-step loop between the read and the write, so runs of the txs that
// call it overlap.
var slowCounterCode = []byte{
	byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.PUSH2), 0x08, 0x00,
	byte(vm.JUMPDEST), byte(vm.PUSH1), 1, byte(vm.SWAP1), byte(vm.SUB), byte(vm.DUP1), byte(vm.PUSH1), 6, byte(vm.JUMPI),
	byte(vm.POP), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP),
}

// TestParallelCounterChainMatchesSerial chains every tx through one counter slot, and through a second slot that
// copies the counter, so a run that read an earlier run of its writer must run again, and so must its readers.
func TestParallelCounterChainMatchesSerial(t *testing.T) {
	prevWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
	t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = prevWorkers })
	// Asserts check every worker verdict the apply loop takes against a full validation.
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })

	counter, copier := common.HexToAddress("0xc0"), common.HexToAddress("0xc1")
	// copier calls the counter, then adds its own balance to its slot 0, so the value sent to it chains its balance too.
	counterCode := slowCounterCode
	copierCode := []byte{
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0,
		byte(vm.PUSH20),
	}
	copierCode = append(copierCode, counter[:]...)
	copierCode = append(copierCode, byte(vm.GAS), byte(vm.CALL), byte(vm.POP),
		byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.SELFBALANCE), byte(vm.ADD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP))
	gasPrice := uint256.NewInt(10_000_000_000)
	for _, bal := range []bool{false, true} {
		t.Run(fmt.Sprint("bal=", bal), func(t *testing.T) {
			keys := make([]*ecdsa.PrivateKey, 12)
			alloc := types.GenesisAlloc{counter: {Code: counterCode}, copier: {Code: copierCode}}
			for i := range keys {
				key, err := crypto.GenerateKey()
				require.NoError(t, err)
				keys[i] = key
				alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
			}
			config := libchain.TestChainOsakaConfig
			if bal {
				config = libchain.AllProtocolChanges
			}
			ethconfig.Defaults.Sync.ExecWorkerCount = 4
			opts := []execmoduletester.Option{
				execmoduletester.WithKey(keys[0]),
				execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 60_000_000}),
			}
			if bal {
				opts = append(opts, execmoduletester.WithExperimentalBAL())
			}
			m := execmoduletester.New(t, opts...)
			signer := types.LatestSignerForChainID(config.ChainID)
			nonces := make([]uint64, len(keys))
			chainPack, err := m.GenerateChain(3, func(_ int, b *blockgen.BlockGen) {
				for i := range 60 {
					s := i % len(keys)
					to, value := counter, uint64(0)
					if i%3 == 2 {
						to, value = copier, uint64(i)
					}
					signed, err := types.SignTx(types.NewTransaction(nonces[s], to, uint256.NewInt(value), 200_000, gasPrice, nil), *signer, keys[s])
					require.NoError(t, err)
					b.AddTx(signed)
					nonces[s]++
				}
			})
			require.NoError(t, err)
			for i := range chainPack.Blocks {
				for _, r := range chainPack.Receipts[i] {
					require.Equal(t, types.ReceiptStatusSuccessful, r.Status)
				}
			}
			require.NoError(t, m.InsertChain(chainPack))
		})
	}
}

// TestParallelStepEdgeKeepsRevivedStorage revives a CREATE2 address in one tx, writes a slot in its init code,
// then writes another slot after a mid-block step edge: the fold after the edge must not wipe the first slot.
func TestParallelStepEdgeKeepsRevivedStorage(t *testing.T) {
	prevWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
	t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = prevWorkers })

	counter := []byte{byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}
	// With call value: self-destruct in the creating tx. Without: slot 1 = 1, deploy counter.
	initCode := append([]byte{
		byte(vm.CALLVALUE), byte(vm.PUSH1), 21, byte(vm.JUMPI),
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 1, byte(vm.SSTORE),
		byte(vm.PUSH1), byte(len(counter)), byte(vm.PUSH1), 24, byte(vm.PUSH1), 0, byte(vm.CODECOPY),
		byte(vm.PUSH1), byte(len(counter)), byte(vm.PUSH1), 0, byte(vm.RETURN),
		byte(vm.JUMPDEST), byte(vm.CALLER), byte(vm.SELFDESTRUCT),
	}, counter...)
	factoryCode := []byte{
		byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.CALLDATACOPY),
		byte(vm.PUSH1), 0, byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0, byte(vm.CALLVALUE), byte(vm.CREATE2),
		byte(vm.POP), byte(vm.STOP),
	}
	factory := common.HexToAddress("0xfac7")
	child := types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initCode)))

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	config := libchain.AllProtocolChanges
	alloc := types.GenesisAlloc{from: {Balance: big.NewInt(common.Ether)}, factory: {Code: factoryCode, Balance: big.NewInt(0)}}
	ethconfig.Defaults.Sync.ExecWorkerCount = 4
	m := execmoduletester.New(t, execmoduletester.WithKey(key),
		execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 60_000_000}),
		execmoduletester.WithExperimentalBAL(), execmoduletester.WithStepSize(8))
	signer := types.LatestSignerForChainID(config.ChainID)
	gasPrice := uint256.NewInt(10_000_000_000)
	chainPack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		var nonce uint64
		add := func(to common.Address, value uint64, data []byte) {
			signed, err := types.SignTx(types.NewTransaction(nonce, to, uint256.NewInt(value), 1_000_000, gasPrice, data), *signer, key)
			require.NoError(t, err)
			b.AddTx(signed)
			nonce++
		}
		add(factory, 1, initCode)
		add(factory, 0, initCode)
		for i := range 10 {
			add(common.BytesToAddress([]byte{byte(i) + 1, 0xee}), 1, nil)
		}
		add(child, 0, nil)
	})
	require.NoError(t, err)
	for _, r := range chainPack.Receipts[0] {
		require.Equal(t, types.ReceiptStatusSuccessful, r.Status)
	}
	require.NoError(t, m.InsertChain(chainPack))
}

// TestParallelSameBlockDeployCallFuzz builds BAL blocks that deploy contracts and call them later in the same
// block, in random orders; a call to a self-destruct contract sends its balance back to the caller (EIP-6780).
// The parallel executor must reproduce the roots and receipts the block generator computed.
func TestParallelSameBlockDeployCallFuzz(t *testing.T) {
	prevWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
	t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = prevWorkers })

	counter := []byte{byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}
	destruct := []byte{byte(vm.CALLER), byte(vm.SELFDESTRUCT)}
	config := libchain.AllProtocolChanges
	gasPrice := uint256.NewInt(10_000_000_000)
	for seed := range 8 {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(seed), 25694))
			keys := make([]*ecdsa.PrivateKey, 6)
			alloc := types.GenesisAlloc{}
			for i := range keys {
				var kb [32]byte
				for j := range kb {
					kb[j] = byte(rng.IntN(256))
				}
				kb[0] |= 1
				key, err := crypto.ToECDSA(kb[:])
				require.NoError(t, err)
				keys[i] = key
				alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
			}
			ethconfig.Defaults.Sync.ExecWorkerCount = 4
			m := execmoduletester.New(t, execmoduletester.WithKey(keys[0]), execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc}), execmoduletester.WithExperimentalBAL())
			signer := types.LatestSignerForChainID(config.ChainID)
			nonces := make([]uint64, len(keys))
			var deployed []common.Address
			chainPack, err := m.GenerateChain(3, func(_ int, b *blockgen.BlockGen) {
				for range 16 {
					s := rng.IntN(len(keys))
					from := crypto.PubkeyToAddress(keys[s].PublicKey)
					var txn types.Transaction
					if len(deployed) == 0 || rng.IntN(3) == 0 {
						runtime := counter
						if rng.IntN(3) == 0 {
							runtime = destruct
						}
						deployed = append(deployed, types.CreateAddress(from, nonces[s]))
						txn = types.NewContractCreation(nonces[s], uint256.NewInt(0), 500_000, gasPrice, program.New().ReturnViaCodeCopy(runtime).Bytes())
					} else {
						txn = types.NewTransaction(nonces[s], deployed[rng.IntN(len(deployed))], uint256.NewInt(uint64(rng.IntN(2))), 300_000, gasPrice, nil)
					}
					signed, err := types.SignTx(txn, *signer, keys[s])
					require.NoError(t, err)
					b.AddTx(signed)
					nonces[s]++
				}
			})
			require.NoError(t, err)
			for i, blk := range chainPack.Blocks {
				require.Equal(t, 16, blk.Transactions().Len())
				require.NotNil(t, blk.Header().BlockAccessListHash, "every block carries a BAL")
				for _, r := range chainPack.Receipts[i] {
					require.Equal(t, types.ReceiptStatusSuccessful, r.Status, "every deploy and call succeeds")
				}
			}
			require.NoError(t, m.InsertChain(chainPack))
			require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
				head := rawdb.ReadCurrentHeader(tx)
				require.Equal(t, uint64(3), head.Number.Uint64())
				return nil
			}))
		})
	}
}
