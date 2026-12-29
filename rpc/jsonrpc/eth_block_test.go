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
	"context"
	"encoding/json"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

type blockAccessListRPCCase struct {
	name       string
	selector   string
	want       json.RawMessage
	errCode    int
	errMessage string
}

func TestGetBlockAccessListRPCSpec(t *testing.T) {
	chainPack, client := newBlockAccessListRPCFixture(t)
	availableJSON := marshalBlockAccessListJSON(t, chainPack.Blocks[1].BlockAccessList())
	emptyJSON := marshalBlockAccessListJSON(t, chainPack.Blocks[2].BlockAccessList())
	cases := []blockAccessListRPCCase{
		{name: "available by number", selector: "0x2", want: availableJSON},
		{name: "available by tag", selector: "safe", want: availableJSON},
		{name: "available by hash", selector: chainPack.Blocks[1].Hash().Hex(), want: availableJSON},
		{name: "empty by number", selector: "0x3", want: emptyJSON},
		{name: "empty by tag", selector: "latest", want: emptyJSON},
		{name: "empty by hash", selector: chainPack.Blocks[2].Hash().Hex(), want: emptyJSON},
		{name: "unknown number", selector: "0xff", want: json.RawMessage("null")},
		{name: "unknown hash", selector: common.Hash{}.Hex(), want: json.RawMessage("null")},
		{name: "pending", selector: "pending", want: json.RawMessage("null")},
		{name: "pre-Amsterdam by number", selector: "0x1", errCode: -32001, errMessage: "Resource not found"},
		{name: "pre-Amsterdam by tag", selector: "earliest", errCode: -32001, errMessage: "Resource not found"},
		{name: "pre-Amsterdam by hash", selector: chainPack.Blocks[0].Hash().Hex(), errCode: -32001, errMessage: "Resource not found"},
		{name: "pruned by number", selector: "0x4", errCode: 4444, errMessage: "Pruned history unavailable"},
		{name: "pruned by tag", selector: "finalized", errCode: 4444, errMessage: "Pruned history unavailable"},
		{name: "pruned by hash", selector: chainPack.Blocks[3].Hash().Hex(), errCode: 4444, errMessage: "Pruned history unavailable"},
	}
	runBlockAccessListRPCCases(t, client, "eth_getBlockAccessList", cases)
}

func newBlockAccessListRPCFixture(t *testing.T) (*blockgen.ChainPack, *rpc.Client) {
	t.Helper()
	m, chainPack := rpcdaemontest.CreateTestBlockAccessListExecModule(t)
	base := newBaseApiForTest(m)
	ethAPI := newEthApiForTest(base, m.DB, nil, nil)
	debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(ethAPI)))
	require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(debugAPI)))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() {
		client.Close()
		server.Stop()
	})
	return chainPack, client
}

func marshalBlockAccessListJSON(t *testing.T, bal types.BlockAccessList) json.RawMessage {
	t.Helper()
	encoded, err := json.Marshal(ethapi.MarshalBlockAccessList(bal))
	require.NoError(t, err)
	return encoded
}

func marshalHexBytesJSON(t *testing.T, data []byte) json.RawMessage {
	t.Helper()
	encoded, err := json.Marshal(hexutil.Bytes(data))
	require.NoError(t, err)
	return encoded
}

func marshalBlockAccessListBytesJSON(t *testing.T, bal types.BlockAccessList) json.RawMessage {
	t.Helper()
	data, err := types.EncodeBlockAccessListBytes(bal)
	require.NoError(t, err)
	return marshalHexBytesJSON(t, data)
}

func runBlockAccessListRPCCases(t *testing.T, client *rpc.Client, method string, cases []blockAccessListRPCCase) {
	t.Helper()
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var got json.RawMessage
			err := client.CallContext(t.Context(), &got, method, testCase.selector)
			if testCase.errCode != 0 {
				require.Error(t, err)
				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr)
				require.Equal(t, testCase.errCode, rpcErr.ErrorCode())
				require.Equal(t, testCase.errMessage, err.Error())
				return
			}
			require.NoError(t, err)
			require.JSONEq(t, string(testCase.want), string(got))
		})
	}
}

// A non-canonical block hash without requireCanonical selects that block, as in the other by-hash
// getters: its stored access list is returned, and a list that is not stored is not regenerated
// from the canonical history. With requireCanonical the hash is rejected.
func TestBlockAccessListNonCanonicalHash(t *testing.T) {
	m, chainPack := rpcdaemontest.CreateTestBlockAccessListExecModule(t)
	base := newBaseApiForTest(m)
	eth := newEthApiForTest(base, m.DB, nil, nil)
	debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})

	bal := chainPack.Blocks[1].BlockAccessList()
	data, err := types.EncodeBlockAccessListBytes(bal)
	require.NoError(t, err)
	stored := types.CopyHeader(chainPack.Blocks[1].HeaderNoCopy())
	stored.Extra = []byte("stored")
	notStored := types.CopyHeader(chainPack.Blocks[1].HeaderNoCopy())
	notStored.Extra = []byte("not stored")
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteHeader(tx, stored); err != nil {
			return err
		}
		if err := rawdb.WriteHeader(tx, notStored); err != nil {
			return err
		}
		return rawdb.WriteBlockAccessListBytes(tx, stored.Hash(), stored.Number.Uint64(), data)
	}))

	got, err := eth.GetBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(stored.Hash(), false))
	require.NoError(t, err)
	require.Equal(t, ethapi.MarshalBlockAccessList(bal), got)
	raw, err := debugAPI.GetRawBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(stored.Hash(), false))
	require.NoError(t, err)
	require.Equal(t, hexutil.Bytes(data), raw)

	got, err = eth.GetBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(notStored.Hash(), false))
	require.NoError(t, err)
	require.Nil(t, got)
	_, err = debugAPI.GetRawBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(notStored.Hash(), false))
	requireErrorCode(t, err, -32001)

	_, err = eth.GetBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(stored.Hash(), true))
	require.ErrorAs(t, err, &rpchelper.NonCanonicalHashError{})
	_, err = debugAPI.GetRawBlockAccessList(t.Context(), rpc.BlockNumberOrHashWithHash(stored.Hash(), true))
	require.ErrorAs(t, err, &rpchelper.NonCanonicalHashError{})
}

func TestGetBlockAccessListRegeneratesPrunedBAL(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	senderAddr := crypto.PubkeyToAddress(privKey.PublicKey)
	genesis := &types.Genesis{Config: chain.AllProtocolChanges, Alloc: types.GenesisAlloc{senderAddr: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(privKey))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	baseFee := uint256.NewInt(m.Genesis.BaseFee().Uint64())
	chainPack, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(uint64(i), common.Address{1}, uint256.NewInt(10_000), 50_000, baseFee, nil), *signer, privKey)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))
	err = m.DB.Update(ctx, func(tx kv.RwTx) error {
		return tx.ForEach(kv.BlockAccessList, nil, func(k, _ []byte) error { return tx.Delete(kv.BlockAccessList, k) })
	})
	require.NoError(t, err)
	err = m.DB.View(ctx, func(tx kv.Tx) error {
		count, err := tx.Count(kv.BlockAccessList)
		require.NoError(t, err)
		require.Zero(t, count, "stored BALs should be fully pruned")
		return nil
	})
	require.NoError(t, err)
	api := NewEthAPI(newBaseApiForTest(m), m.DB, nil, nil, nil, &rpccfg.EthApiConfig{}, log.New())
	for _, block := range chainPack.Blocks {
		blockNum := rpc.BlockNumber(block.NumberU64())
		got, err := api.GetBlockAccessList(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNum})
		require.NoError(t, err, "block %d", block.NumberU64())
		require.Equal(t, ethapi.MarshalBlockAccessList(block.BlockAccessList()), got, "block %d", block.NumberU64())
	}
}

func TestGetHeaderByNumber(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := context.Background()

	header, err := api.GetHeaderByNumber(ctx, rpc.LatestBlockNumber)
	require.NoError(t, err)
	require.NotNil(t, header)
	assert.Equal(t, common.HexToHash("0x9c47d5780744fa24ccdb1543a9b715e53431d5560b9e460b8b7a68f7c58310ae"), *header.Hash)

	for _, blockNum := range []rpc.BlockNumber{rpc.SafeBlockNumber, rpc.FinalizedBlockNumber} {
		header, err = api.GetHeaderByNumber(ctx, blockNum)
		require.NoError(t, err, "block %d", blockNum)
		require.NotNil(t, header, "block %d resolves in the test module", blockNum)
	}

	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		if err := tx.Delete(kv.LastForkchoice, []byte("safeBlockHash")); err != nil {
			return err
		}
		return tx.Delete(kv.LastForkchoice, []byte("finalizedBlockHash"))
	}))

	unresolvable := []rpc.BlockNumber{rpc.SafeBlockNumber, rpc.FinalizedBlockNumber}
	for _, blockNum := range append(unresolvable, 1_000_000, rpc.PendingBlockNumber) {
		header, err = api.GetHeaderByNumber(ctx, blockNum)
		require.NoError(t, err, "block %d", blockNum)
		require.Nil(t, header, "block %d", blockNum)
	}
}

func TestGetHeaderByHash(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := context.Background()

	latestHash := common.HexToHash("0x9c47d5780744fa24ccdb1543a9b715e53431d5560b9e460b8b7a68f7c58310ae")
	header, err := api.GetHeaderByHash(ctx, latestHash)
	require.NoError(t, err)
	require.NotNil(t, header)
	assert.Equal(t, latestHash, *header.Hash)

	header, err = api.GetHeaderByHash(ctx, common.HexToHash("0xdeadbeef"))
	require.NoError(t, err)
	require.Nil(t, header)
}

// Gets the latest block number with the latest tag
func TestGetBlockByNumberWithLatestTag(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	b, err := api.GetBlockByNumber(context.Background(), rpc.LatestBlockNumber, false)
	expected := common.HexToHash("0x9c47d5780744fa24ccdb1543a9b715e53431d5560b9e460b8b7a68f7c58310ae")
	if err != nil {
		t.Errorf("error getting block number with latest tag: %s", err)
	}
	assert.Equal(t, expected, *b.Hash)
}

func TestGetBlockByNumberWithLatestTag_WithHeadHashInDb(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	latestBlockHash := common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef")
	latestBlock, err := m.BlockReader.BlockByHash(ctx, tx, latestBlockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("couldn't retrieve latest block")
	}
	require.NoError(t, rawdb.WriteHeaderNumber(tx, latestBlockHash, latestBlock.NonceU64()))
	rawdb.WriteForkchoiceHead(tx, latestBlockHash)
	if safedHeadBlock := rawdb.ReadForkchoiceHead(tx); safedHeadBlock == (common.Hash{}) {
		tx.Rollback()
		t.Error("didn't find forkchoice head hash")
	}
	require.NoError(t, tx.Commit())

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	block, err := api.GetBlockByNumber(ctx, rpc.LatestBlockNumber, false)
	if err != nil {
		t.Errorf("error retrieving block by number: %s", err)
	}
	expectedHash := common.HexToHash("0x71b89b6ca7b65debfd2fbb01e4f07de7bba343e6617559fa81df19b605f84662")
	assert.Equal(t, expectedHash, *block.Hash)
}

func TestGetBlockByNumberWithPendingTag(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	txPool := txpoolproto.NewTxpoolClient(conn)
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, m.Log, nil)

	expected := 1
	header := &types.Header{
		Number: *uint256.NewInt(uint64(expected)),
	}

	rlpBlock, err := rlp.EncodeToBytes(types.NewBlockWithHeader(header, nil))
	if err != nil {
		t.Errorf("failed encoding the block: %s", err)
	}
	ff.HandlePendingBlock(&txpoolproto.OnPendingBlockReply{
		RplBlock: rlpBlock,
	})

	api := newEthApiForTest(newBaseApiWithFiltersForTest(ff, stateCache, m), m.DB, nil, nil)
	b, err := api.GetBlockByNumber(context.Background(), rpc.PendingBlockNumber, false)
	if err != nil {
		t.Errorf("error getting block number with pending tag: %s", err)
	}
	expectedNum := (*hexutil.U256)(uint256.NewInt(uint64(expected)))
	assert.Equal(t, expectedNum, b.Number)
}

// A safe or finalized tag that cannot be resolved to a block is answered as an unknown block:
// the getters that return null for an unknown block return null for it too,
// and the methods that report an unknown block as an error keep code -39001.
func TestGetters_UnresolvedSafeOrFinalizedTag(t *testing.T) {
	forkchoices := []struct {
		name string
		hash common.Hash
	}{
		{"no block named", common.Hash{}},
		{"block not stored", common.HexToHash("0xdead")},
	}
	for _, fc := range forkchoices {
		m, _, _ := rpcdaemontest.CreateTestExecModule(t)
		ctx := context.Background()
		tx, err := m.DB.BeginRw(ctx)
		require.NoError(t, err)
		t.Cleanup(tx.Rollback)
		rawdb.WriteForkchoiceSafe(tx, fc.hash)
		rawdb.WriteForkchoiceFinalized(tx, fc.hash)
		require.NoError(t, tx.Commit())

		base := newBaseApiForTest(m)
		eth := newEthApiForTest(base, m.DB, nil, nil)
		debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
		ots := NewOtterscanAPI(base, m.DB, 25)
		for _, number := range []rpc.BlockNumber{rpc.SafeBlockNumber, rpc.FinalizedBlockNumber} {
			sel := rpc.BlockNumberOrHashWithNumber(number)
			prefix := fc.name + "/" + number.String() + "/"
			nullCalls := []struct {
				name string
				call func() (any, error)
			}{
				{"eth_getHeaderByNumber", func() (any, error) { return eth.GetHeaderByNumber(ctx, number) }},
				{"eth_getBlockByNumber", func() (any, error) { return eth.GetBlockByNumber(ctx, number, false) }},
				{"eth_getBlockReceipts", func() (any, error) { return eth.GetBlockReceipts(ctx, sel) }},
				{"eth_getBlockTransactionCountByNumber", func() (any, error) { return eth.GetBlockTransactionCountByNumber(ctx, number) }},
				{"eth_getTransactionByBlockNumberAndIndex", func() (any, error) {
					return eth.GetTransactionByBlockNumberAndIndex(ctx, number, 0)
				}},
				{"eth_getRawTransactionByBlockNumberAndIndex", func() (any, error) {
					return eth.GetRawTransactionByBlockNumberAndIndex(ctx, number, 0)
				}},
				{"eth_getUncleByBlockNumberAndIndex", func() (any, error) { return eth.GetUncleByBlockNumberAndIndex(ctx, number, 0) }},
				{"eth_getUncleCountByBlockNumber", func() (any, error) { return eth.GetUncleCountByBlockNumber(ctx, number) }},
				{"eth_getBlockAccessList", func() (any, error) { return eth.GetBlockAccessList(ctx, sel) }},
				{"debug_getRawHeader", func() (any, error) { return debugAPI.GetRawHeader(ctx, sel) }},
				{"debug_getRawBlock", func() (any, error) { return debugAPI.GetRawBlock(ctx, sel) }},
				{"debug_getRawReceipts", func() (any, error) { return debugAPI.GetRawReceipts(ctx, sel) }},
				{"debug_getRawTransactions", func() (any, error) { return debugAPI.GetRawTransactions(ctx, sel) }},
				{"ots_getBlockDetails", func() (any, error) { return ots.GetBlockDetails(ctx, number) }},
			}
			for _, c := range nullCalls {
				t.Run(prefix+c.name, func(t *testing.T) {
					res, err := c.call()
					require.NoError(t, err)
					require.Nil(t, res)
				})
			}
			errorCalls := []struct {
				name string
				code int
				call func() error
			}{
				{"eth_getBalance", -39001, func() error {
					_, err := eth.GetBalance(ctx, common.Address{}, &sel)
					return err
				}},
				{"eth_getAccountInfo", -39001, func() error {
					_, err := eth.GetAccountInfo(ctx, common.Address{}, &sel)
					return err
				}},
				{"eth_getAccount", -39001, func() error {
					_, err := eth.GetAccount(ctx, common.Address{}, &sel)
					return err
				}},
				{"debug_getRawBlockAccessList", -32001, func() error {
					_, err := debugAPI.GetRawBlockAccessList(ctx, sel)
					return err
				}},
			}
			for _, c := range errorCalls {
				t.Run(prefix+c.name, func(t *testing.T) {
					var coded rpc.Error
					require.ErrorAs(t, c.call(), &coded)
					require.Equal(t, c.code, coded.ErrorCode())
				})
			}
		}
	}
}

func TestUncleCount_UnknownBlockNumber(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	n, err := eth.GetUncleCountByBlockNumber(context.Background(), 1000)
	require.NoError(t, err)
	require.Nil(t, n)
}

func TestGetBlockByNumber_WithFinalizedTag_WithFinalizedBlockInDb(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	latestBlockHash := common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef")
	latestBlock, err := m.BlockReader.BlockByHash(ctx, tx, latestBlockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("couldn't retrieve latest block")
	}
	require.NoError(t, rawdb.WriteHeaderNumber(tx, latestBlockHash, latestBlock.NonceU64()))
	rawdb.WriteForkchoiceFinalized(tx, latestBlockHash)
	if safedFinalizedBlock := rawdb.ReadForkchoiceFinalized(tx); safedFinalizedBlock == (common.Hash{}) {
		tx.Rollback()
		t.Error("didn't find forkchoice finalized hash")
	}
	require.NoError(t, tx.Commit())

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	block, err := api.GetBlockByNumber(ctx, rpc.FinalizedBlockNumber, false)
	if err != nil {
		t.Errorf("error retrieving block by number: %s", err)
	}
	expectedHash := common.HexToHash("0x71b89b6ca7b65debfd2fbb01e4f07de7bba343e6617559fa81df19b605f84662")
	assert.Equal(t, expectedHash, *block.Hash)
}

func TestGetBlockByNumber_WithSafeTag_WithSafeBlockInDb(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	latestBlockHash := common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef")
	latestBlock, err := m.BlockReader.BlockByHash(ctx, tx, latestBlockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("couldn't retrieve latest block")
	}
	require.NoError(t, rawdb.WriteHeaderNumber(tx, latestBlockHash, latestBlock.NonceU64()))
	rawdb.WriteForkchoiceSafe(tx, latestBlockHash)
	if safedSafeBlock := rawdb.ReadForkchoiceSafe(tx); safedSafeBlock == (common.Hash{}) {
		tx.Rollback()
		t.Error("didn't find forkchoice safe block hash")
	}
	require.NoError(t, tx.Commit())

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	block, err := api.GetBlockByNumber(ctx, rpc.SafeBlockNumber, false)
	if err != nil {
		t.Errorf("error retrieving block by number: %s", err)
	}
	expectedHash := common.HexToHash("0x71b89b6ca7b65debfd2fbb01e4f07de7bba343e6617559fa81df19b605f84662")
	assert.Equal(t, expectedHash, *block.Hash)
}

func TestBlockTransactionCountsWithoutTransactionData(t *testing.T) {
	m, chainPack, orphanedChains := rpcdaemontest.CreateTestExecModule(t)
	block := chainPack.Blocks[0]
	require.NotEmpty(t, block.Transactions())
	dropTransactions(t, m.DB, 1, chainPack.Blocks[len(chainPack.Blocks)-1].NumberU64()+1)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	client := remoteproto.NewETHBACKENDClient(conn)
	remoteReader := freezeblocks.NewRemoteBlockReader(client)
	backend := rpcservices.NewRemoteBackend(client, m.DB, remoteReader)

	want := hexutil.Uint(len(block.Transactions()))
	zero := hexutil.Uint(0)
	hashCases := []struct {
		name string
		hash common.Hash
		want *hexutil.Uint
	}{
		{"canonical hash", block.Hash(), &want},
		{"noncanonical hash", orphanedChains[0].Blocks[0].Hash(), &zero},
		{"genesis", m.Genesis.Hash(), &zero},
		{"unknown hash", common.Hash{0xff}, nil},
	}
	mode := prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.Distance(2)}
	for _, reader := range []struct {
		name string
		base *BaseAPI
	}{
		{"local", newBaseApiForTest(m)},
		{"remote", NewBaseApi(nil, m.StateCache, backend, m.Engine, nil)},
	} {
		t.Run(reader.name, func(t *testing.T) {
			reader.base._pruneMode.Store(&mode)
			api := newEthApiForTest(reader.base, m.DB, nil, nil)
			t.Run("by number", func(t *testing.T) {
				count, err := api.GetBlockTransactionCountByNumber(ctx, rpc.BlockNumber(block.NumberU64()))
				require.NoError(t, err)
				require.NotNil(t, count)
				require.Equal(t, want, *count)
			})
			for _, tc := range hashCases {
				t.Run(tc.name, func(t *testing.T) {
					count, err := api.GetBlockTransactionCountByHash(ctx, tc.hash)
					require.NoError(t, err)
					require.Equal(t, tc.want, count)
				})
			}
		})
	}
}

func TestRemoteBlockBodyMetadata(t *testing.T) {
	m, _ := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	reader := freezeblocks.NewRemoteBlockReader(remoteproto.NewETHBACKENDClient(conn))
	hash := common.Hash{1}
	uncle := m.Genesis.Header()
	uncle.Extra = []byte("uncle metadata")
	uncle.Hash()
	for _, tc := range []struct {
		name string
		body types.BodyForStorage
	}{
		{"uncles", types.BodyForStorage{TxCount: 3, Uncles: []*types.Header{uncle}}},
		{"empty withdrawals", types.BodyForStorage{TxCount: 2, Withdrawals: []*types.Withdrawal{}}},
		{"withdrawals", types.BodyForStorage{TxCount: 4, Withdrawals: []*types.Withdrawal{{Index: 1, Validator: 2, Address: common.Address{3}, Amount: 4}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
				return rawdb.WriteBodyForStorage(tx, hash, 1, &tc.body)
			}))
			body, count, err := reader.Body(ctx, nil, hash, 1)
			require.NoError(t, err)
			require.NotNil(t, body)
			require.Empty(t, body.Transactions)
			require.Equal(t, tc.body.TxCount-2, count)
			wantUncles, err := rlp.EncodeToBytes(tc.body.Uncles)
			require.NoError(t, err)
			gotUncles, err := rlp.EncodeToBytes(body.Uncles)
			require.NoError(t, err)
			require.Equal(t, wantUncles, gotUncles)
			require.Equal(t, tc.body.Withdrawals, body.Withdrawals)
		})
	}
	t.Run("missing body", func(t *testing.T) {
		body, count, err := reader.Body(ctx, nil, hash, 2)
		require.NoError(t, err)
		require.Nil(t, body)
		require.Zero(t, count)
	})
}

func TestGetBlockTransactionCountByHash(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	blockHash := common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef")

	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	header, err := rawdb.ReadHeaderByHash(tx, blockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("failed reading block by hash: %s", err)
	}
	bodyWithTx, err := m.BlockReader.BodyWithTransactions(ctx, tx, blockHash, header.Number.Uint64())
	if err != nil {
		tx.Rollback()
		t.Errorf("failed getting body with transactions: %s", err)
	}
	tx.Rollback()

	expectedAmount := hexutil.Uint(len(bodyWithTx.Transactions))

	txCount, err := api.GetBlockTransactionCountByHash(ctx, blockHash)
	if err != nil {
		t.Errorf("failed getting the transaction count, err=%s", err)
	}

	assert.Equal(t, expectedAmount, *txCount)
}

func TestGetBlockTransactionCountByHash_ZeroTx(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	blockHash := common.HexToHash("0x5883164d4100b95e1d8e931b8b9574586a1dea7507941e6ad3c1e3a2591485fd")

	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	header, err := rawdb.ReadHeaderByHash(tx, blockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("failed reading block by hash: %s", err)
	}
	bodyWithTx, err := m.BlockReader.BodyWithTransactions(ctx, tx, blockHash, header.Number.Uint64())
	if err != nil {
		tx.Rollback()
		t.Errorf("failed getting body with transactions: %s", err)
	}
	tx.Rollback()

	expectedAmount := hexutil.Uint(len(bodyWithTx.Transactions))

	txCount, err := api.GetBlockTransactionCountByHash(ctx, blockHash)
	if err != nil {
		t.Errorf("failed getting the transaction count, err=%s", err)
	}

	assert.Equal(t, expectedAmount, *txCount)
}

func TestGetBlockTransactionCountByNumber(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	blockHash := common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef")

	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	header, err := rawdb.ReadHeaderByHash(tx, blockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("failed reading block by hash: %s", err)
	}
	bodyWithTx, err := m.BlockReader.BodyWithTransactions(ctx, tx, blockHash, header.Number.Uint64())
	if err != nil {
		tx.Rollback()
		t.Errorf("failed getting body with transactions: %s", err)
	}
	tx.Rollback()

	expectedAmount := hexutil.Uint(len(bodyWithTx.Transactions))

	txCount, err := api.GetBlockTransactionCountByNumber(ctx, rpc.BlockNumber(header.Number.Uint64()))
	if err != nil {
		t.Errorf("failed getting the transaction count, err=%s", err)
	}

	assert.Equal(t, expectedAmount, *txCount)
}

func TestGetBlockTransactionCountByNumber_ZeroTx(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	blockHash := common.HexToHash("0x5883164d4100b95e1d8e931b8b9574586a1dea7507941e6ad3c1e3a2591485fd")

	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	header, err := rawdb.ReadHeaderByHash(tx, blockHash)
	if err != nil {
		tx.Rollback()
		t.Errorf("failed reading block by hash: %s", err)
	}
	bodyWithTx, err := m.BlockReader.BodyWithTransactions(ctx, tx, blockHash, header.Number.Uint64())
	if err != nil {
		tx.Rollback()
		t.Errorf("failed getting body with transactions: %s", err)
	}
	tx.Rollback()

	expectedAmount := hexutil.Uint(len(bodyWithTx.Transactions))

	txCount, err := api.GetBlockTransactionCountByNumber(ctx, rpc.BlockNumber(header.Number.Uint64()))
	if err != nil {
		t.Errorf("failed getting the transaction count, err=%s", err)
	}

	assert.Equal(t, expectedAmount, *txCount)
}

// eth_getBlockByNumber and eth_getBlockByHash return the hash of every txn, with and without full
// transactions.
func TestGetBlockByNumberAndHashTxnHashes(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)

	txnHashes := func(b *ethapi.RPCBlock) []common.Hash {
		enc, err := json.Marshal(b)
		require.NoError(t, err)
		var res struct{ Transactions json.RawMessage }
		require.NoError(t, json.Unmarshal(enc, &res))
		var hashes []common.Hash
		if json.Unmarshal(res.Transactions, &hashes) == nil {
			return hashes
		}
		var full []struct{ Hash common.Hash }
		require.NoError(t, json.Unmarshal(res.Transactions, &full))
		hashes = hashes[:0]
		for _, txn := range full {
			hashes = append(hashes, txn.Hash)
		}
		return hashes
	}
	maxTxns := 0
	for num := uint64(1); num <= head.NumberU64(); num++ {
		block, err := m.BlockReader.BlockByNumber(ctx, tx, num)
		require.NoError(t, err)
		want := []common.Hash{}
		for _, txn := range block.Transactions() {
			want = append(want, txn.Hash())
		}
		maxTxns = max(maxTxns, len(want))
		for _, fullTx := range []bool{false, true} {
			byNumber, err := api.GetBlockByNumber(ctx, rpc.BlockNumber(num), fullTx)
			require.NoError(t, err)
			require.Equal(t, want, txnHashes(byNumber), "block %d by number, fullTx %t", num, fullTx)
			byHash, err := api.GetBlockByHash(ctx, rpc.BlockNumberOrHashWithHash(block.Hash(), false), fullTx)
			require.NoError(t, err)
			require.Equal(t, want, txnHashes(byHash), "block %d by hash, fullTx %t", num, fullTx)
		}
	}
	require.GreaterOrEqual(t, maxTxns, 4, "no block has four txns")
}

// A standalone rpcdaemon reads blocks through RemoteBackend, which must hash the txns from their
// stored encodings as the embedded block reader does: each txn comes back with its hash cached,
// so a change to the txn after the read does not change Hash().
func TestRemoteBackendBlockWithSendersAndTxnHashes(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	backend := rpcservices.NewRemoteBackend(nil, m.DB, m.BlockReader)
	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)

	for num := uint64(1); num <= head.NumberU64(); num++ {
		want, err := m.BlockReader.BlockByNumber(ctx, tx, num)
		require.NoError(t, err)
		got, _, err := backend.BlockWithSendersAndTxnHashes(ctx, tx, want.Hash(), num)
		require.NoError(t, err)
		require.Len(t, got.Transactions(), len(want.Transactions()), "block %d", num)
		for i, txn := range got.Transactions() {
			legacy, ok := txn.(*types.LegacyTx)
			require.True(t, ok, "block %d txn %d: type %d", num, i, txn.Type())
			legacy.Nonce++
			require.Equal(t, want.Transactions()[i].Hash(), txn.Hash(), "block %d txn %d", num, i)
		}
	}
}

// Without full transactions a block is served from its txn hashes, which are cached apart from the
// decoded blocks: the response does not change, and the read does not put the decoded block in
// blocksLRU, so it does not take the room of the callers that need the txns.
func TestGetBlockWithoutFullTxnsUsesTxnHashesCache(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)

	marshal := func(b *ethapi.RPCBlock) string {
		enc, err := json.Marshal(b)
		require.NoError(t, err)
		return string(enc)
	}
	emptyBlocks := 0
	for num := uint64(1); num <= head.NumberU64(); num++ {
		block, err := m.BlockReader.BlockByNumber(ctx, tx, num)
		require.NoError(t, err)
		want := marshal(ethapi.RPCMarshalBlock(block, true, false))

		byNumber, err := api.GetBlockByNumber(ctx, rpc.BlockNumber(num), false)
		require.NoError(t, err)
		require.Equal(t, want, marshal(byNumber), "block %d by number", num)
		byHash, err := api.GetBlockByHash(ctx, rpc.BlockNumberOrHashWithHash(block.Hash(), false), false)
		require.NoError(t, err)
		require.Equal(t, want, marshal(byHash), "block %d by hash", num)

		_, inBlocks := api.blocksLRU.Get(block.Hash())
		require.False(t, inBlocks, "block %d in blocksLRU", num)
		// an empty block can be a non-canonical one whose txns were removed, see readBlock
		_, inHashes := api.blockTxnHashesLRU.Get(block.Hash())
		require.Equal(t, len(block.Transactions()) > 0, inHashes, "block %d in blockTxnHashesLRU", num)
		if len(block.Transactions()) == 0 {
			emptyBlocks++
		}
	}
	require.NotZero(t, emptyBlocks)
}

// Without full transactions a block found in blocksLRU is served from there and fills the txn
// hashes cache; without blocksLRU the block is read.
func TestGetBlockWithoutFullTxnsReadsBlocksLRU(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	block1, err := m.BlockReader.BlockByNumber(ctx, tx, 1)
	require.NoError(t, err)
	block2, err := m.BlockReader.BlockByNumber(ctx, tx, 2)
	require.NoError(t, err)
	marshal := func(b *ethapi.RPCBlock) string {
		enc, err := json.Marshal(b)
		require.NoError(t, err)
		return string(enc)
	}

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	api.blocksLRU.Add(block1.Hash(), block2) // a block blocksLRU holds is not read again
	got, err := api.GetBlockByHash(ctx, rpc.BlockNumberOrHashWithHash(block1.Hash(), false), false)
	require.NoError(t, err)
	require.Equal(t, marshal(ethapi.RPCMarshalBlock(block2, true, false)), marshal(got))
	_, inHashes := api.blockTxnHashesLRU.Get(block1.Hash())
	require.True(t, inHashes)

	api = newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	api.blocksLRU = nil
	got, err = api.GetBlockByNumber(ctx, 1, false)
	require.NoError(t, err)
	require.Equal(t, marshal(ethapi.RPCMarshalBlock(block1, true, false)), marshal(got))
}
