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
	"bytes"
	"context"
	"crypto/ecdsa"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

// A transaction in the pending block is in a block: it is priced at
// min(tip + baseFee, feeCap), not at its fee cap, even though the pending block
// has no hash to report.
func TestGetTransactionByBlockNumberAndIndex_PendingBlockPricesWithBaseFee(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	txPool := txpoolproto.NewTxpoolClient(conn)
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, m.Log, nil)

	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	txn := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
			Value:    *uint256.NewInt(1),
			V:        *uint256.NewInt(1),
			R:        *uint256.NewInt(0x1111),
			S:        *uint256.NewInt(0x2222),
		},
		ChainID: *uint256.NewInt(1),
		TipCap:  *uint256.NewInt(10),
		FeeCap:  *uint256.NewInt(1000),
	}
	header := &types.Header{
		Number:  *uint256.NewInt(1),
		BaseFee: uint256.NewInt(7),
	}
	rlpBlock, err := rlp.EncodeToBytes(types.NewBlock(header, []types.Transaction{txn}, nil, nil, nil, nil))
	require.NoError(t, err)
	ff.HandlePendingBlock(&txpoolproto.OnPendingBlockReply{RplBlock: rlpBlock})

	api := newEthApiForTest(newBaseApiWithFiltersForTest(ff, stateCache, m), m.DB, nil, nil)
	got, err := api.GetTransactionByBlockNumberAndIndex(context.Background(), rpc.PendingBlockNumber, 0)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Nil(t, got.BlockHash)
	require.Equal(t, uint256.NewInt(17).ToBig(), got.GasPrice.ToInt())
}

// Index 0 is the first non-system transaction of the block, and an index past the
// last transaction is not an error. Holds whether or not the block cache holds the block.
func TestGetTransactionByIndexMatchesBlock(t *testing.T) {
	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := context.Background()

	checked := 0
	checkBlock := func(t *testing.T, b *types.Block) {
		for i, want := range b.Transactions() {
			byNum, err := api.GetTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(b.NumberU64()), hexutil.Uint(i))
			require.NoError(t, err)
			require.NotNil(t, byNum)
			require.Equal(t, want.Hash(), byNum.Hash)
			require.Equal(t, b.Hash(), *byNum.BlockHash)
			require.Equal(t, b.Time(), uint64(*byNum.BlockTimestamp))

			byHash, err := api.GetTransactionByBlockHashAndIndex(ctx, b.Hash(), hexutil.Uint64(i))
			require.NoError(t, err)
			require.NotNil(t, byHash)
			require.Equal(t, want.Hash(), byHash.Hash)

			var buf bytes.Buffer
			require.NoError(t, want.MarshalBinary(&buf))
			raw, err := api.GetRawTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(b.NumberU64()), hexutil.Uint(i))
			require.NoError(t, err)
			require.Equal(t, buf.Bytes(), []byte(raw))
			rawByHash, err := api.GetRawTransactionByBlockHashAndIndex(ctx, b.Hash(), hexutil.Uint(i))
			require.NoError(t, err)
			require.Equal(t, buf.Bytes(), []byte(rawByHash))
			checked++
		}

		for _, past := range []hexutil.Uint{hexutil.Uint(len(b.Transactions())), ^hexutil.Uint(0)} {
			byNum, err := api.GetTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(b.NumberU64()), past)
			require.NoError(t, err)
			require.Nil(t, byNum)
			raw, err := api.GetRawTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(b.NumberU64()), past)
			require.NoError(t, err)
			require.Nil(t, raw)
			byHash, err := api.GetTransactionByBlockHashAndIndex(ctx, b.Hash(), hexutil.Uint64(past))
			require.NoError(t, err)
			require.Nil(t, byHash)
		}
	}

	t.Run("block not cached", func(t *testing.T) {
		for _, b := range chain.Blocks {
			checkBlock(t, b)
		}
	})
	t.Run("block cached", func(t *testing.T) {
		for _, b := range chain.Blocks {
			_, err := api.GetBlockByNumber(ctx, rpc.BlockNumber(b.NumberU64()), false)
			require.NoError(t, err)
			checkBlock(t, b)
		}
	})
	require.NotZero(t, checked)
}

// eth_getTransactionBySenderAndNonce returns what eth_getTransactionByHash returns for the transaction that the sender
// sent with that nonce, the pooled transaction while the nonce is not mined, and nil when no transaction of that sender
// has the nonce: unused, consumed by an EIP-7702 authorization (sponsored, or the second nonce of a self-sponsored
// one), or a contract's nonce consumed by its CREATE.
func TestEthGetTransactionBySenderAndNonce(t *testing.T) {
	senderKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	authorityKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	otherKey, err := crypto.HexToECDSA("0b6a4f3a7b9a6c5d4e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d")
	require.NoError(t, err)
	sender, authority, other := crypto.PubkeyToAddress(senderKey.PublicKey), crypto.PubkeyToAddress(authorityKey.PublicKey), crypto.PubkeyToAddress(otherKey.PublicKey)
	to, delegate := common.HexToAddress("0x000000000000000000000000000000000000beef"), common.HexToAddress("0x000000000000000000000000000000000000cafe")
	predeployed := common.HexToAddress("0x000000000000000000000000000000000000c0de") // nonce 1 from genesis

	cfg := chain.TestChainOsakaConfig
	m := execmoduletester.New(t, execmoduletester.WithTxPool(),
		execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: types.GenesisAlloc{
			sender:      {Balance: big.NewInt(1_000_000_000_000_000_000)},
			other:       {Balance: big.NewInt(1_000_000_000_000_000_000)},
			authority:   {Balance: big.NewInt(1)}, // exists before its authorization, so history holds the nonce change
			predeployed: {Nonce: 1, Code: []byte{0x00}},
		}}),
		execmoduletester.WithKey(senderKey))
	signer := types.LatestSignerForChainID(cfg.ChainID)
	fee := func(nonce uint64, to *common.Address, data []byte) types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 500_000, To: to, Data: data},
			ChainID:  *cfg.ChainID, TipCap: *uint256.NewInt(1_000_000_000), FeeCap: *uint256.NewInt(10_000_000_000),
		}
	}
	sign := func(txn types.Transaction, key *ecdsa.PrivateKey) types.Transaction {
		signed, err := types.SignTx(txn, *signer, key)
		require.NoError(t, err)
		return signed
	}
	sponsored, err := types.SignAuthorization(authorityKey, *cfg.ChainID, delegate, 0)
	require.NoError(t, err)
	self, err := types.SignAuthorization(senderKey, *cfg.ChainID, delegate, 4) // the tx below uses nonce 3
	require.NoError(t, err)
	createsInConstructor := []byte{0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0xf0, 0x00} // CREATE(0, 0, 0) STOP
	contract := types.CreateAddress(sender, 5)

	var mined []common.Hash // the sender's, by nonce
	var otherTxn common.Hash
	c, err := m.GenerateChain(4, func(i int, b *blockgen.BlockGen) {
		var txns []types.Transaction
		switch i {
		case 0:
			txns = []types.Transaction{
				sign(types.NewTransaction(0, to, uint256.NewInt(1), 21_000, uint256.NewInt(10_000_000_000), nil), senderKey),
				sign(&types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21_000, To: &to}, ChainID: *cfg.ChainID, TipCap: *uint256.NewInt(1), FeeCap: *uint256.NewInt(10_000_000_000)}, senderKey),
			}
		case 1:
			first := sign(&types.SetCodeTransaction{DynamicFeeTransaction: fee(0, &to, nil), Authorizations: []types.Authorization{sponsored}}, otherKey)
			b.AddTx(first)
			otherTxn = first.Hash()
			d := fee(2, &to, nil)
			txns = []types.Transaction{sign(&d, senderKey)}
		case 2:
			txns = []types.Transaction{sign(&types.SetCodeTransaction{DynamicFeeTransaction: fee(3, &to, nil), Authorizations: []types.Authorization{self}}, senderKey)}
		case 3:
			d := fee(5, nil, createsInConstructor)
			txns = []types.Transaction{sign(&d, senderKey)}
		}
		for _, txn := range txns {
			b.AddTx(txn)
			mined = append(mined, txn.Hash())
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	txPool := txpoolproto.NewTxpoolClient(conn)
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, m.Log, nil)
	api := newEthApiForTest(newBaseApiWithFiltersForTest(ff, kvcache.New(kvcache.DefaultCoherentConfig), m), m.DB, txPool, nil)

	pendingTxn := fee(6, &to, nil)
	pending := sign(&pendingTxn, senderKey)
	var buf bytes.Buffer
	require.NoError(t, pending.MarshalBinary(&buf))
	reply, err := txPool.Add(ctx, &txpoolproto.AddRequest{RlpTxs: [][]byte{buf.Bytes()}})
	require.NoError(t, err)
	require.Equal(t, txpoolproto.ImportResult_SUCCESS, reply.Imported[0], "%v", reply.Errors)
	pendingHash := pending.Hash()

	// The nonces the cases below rely on: both authorizations and the inner CREATE took effect.
	for addr, want := range map[common.Address]uint64{sender: 6, authority: 1, contract: 2, predeployed: 1} {
		n, err := api.GetTransactionCount(ctx, addr, nil)
		require.NoError(t, err)
		require.Equal(t, want, uint64(*n), "nonce of %x", addr)
	}
	byHash := func(h common.Hash) *ethapi.RPCTransaction {
		got, err := api.GetTransactionByHash(ctx, h)
		require.NoError(t, err)
		require.NotNil(t, got)
		return got
	}
	for _, tc := range []struct {
		name  string
		from  common.Address
		nonce uint64
		want  *common.Hash
	}{
		{"legacy", sender, 0, &mined[0]},
		{"dynamic fee", sender, 1, &mined[1]},
		{"second in its block", sender, 2, &mined[2]},
		{"set code", sender, 3, &mined[3]},
		{"self-sponsored authorization nonce", sender, 4, nil},
		{"create", sender, 5, &mined[4]},
		{"pending", sender, 6, &pendingHash},
		{"above the pool", sender, 7, nil},
		{"sponsored authorization nonce, in another sender's transaction with that nonce", authority, 0, nil},
		{"genesis nonce", predeployed, 0, nil},
		{"nonce consumed by CREATE", contract, 1, nil},
		{"another sender's first", other, 0, &otherTxn},
		{"no transactions", delegate, 0, nil},
		{"no transactions, at a nonce another sender has pooled", delegate, 6, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := api.GetTransactionBySenderAndNonce(ctx, tc.from, hexutil.Uint64(tc.nonce))
			require.NoError(t, err)
			if tc.want == nil {
				require.Nil(t, got)
				return
			}
			require.Equal(t, byHash(*tc.want), got)
		})
	}

	// Without a pool, or with one that predates the pool lookup, mined transactions are still served.
	for name, pool := range map[string]txpoolproto.TxpoolServer{"disabled pool": &txpool.GrpcDisabled{}, "older pool": txpoolproto.UnimplementedTxpoolServer{}} {
		t.Run(name, func(t *testing.T) {
			api := newEthApiForTest(newBaseApiWithFiltersForTest(ff, kvcache.New(kvcache.DefaultCoherentConfig), m), m.DB, direct.NewTxPoolClient(pool), nil)
			got, err := api.GetTransactionBySenderAndNonce(ctx, sender, 3)
			require.NoError(t, err)
			require.Equal(t, byHash(mined[3]), got)
			got, err = api.GetTransactionBySenderAndNonce(ctx, sender, 6)
			require.NoError(t, err)
			require.Nil(t, got)
		})
	}

	// A pool that cannot answer does not hide mined transactions; its error is returned when history has no answer either.
	t.Run("unavailable pool", func(t *testing.T) {
		api := newEthApiForTest(newBaseApiWithFiltersForTest(ff, kvcache.New(kvcache.DefaultCoherentConfig), m), m.DB, direct.NewTxPoolClient(unavailablePool{}), nil)
		got, err := api.GetTransactionBySenderAndNonce(ctx, sender, 3)
		require.NoError(t, err)
		require.Equal(t, byHash(mined[3]), got)
		_, err = api.GetTransactionBySenderAndNonce(ctx, sender, 6)
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("nonce not used yet scans no history", func(t *testing.T) {
		tx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		var scans int
		counting := indexRangeCountingTx{historyFloorTx: historyFloorTx{TemporalTx: tx}, scans: &scans}
		for _, nonce := range []uint64{6, 7} {
			txn, _, _, err := api.txnBySenderAndNonce(ctx, counting, sender, nonce)
			require.NoError(t, err)
			require.Nil(t, txn)
		}
		require.Zero(t, scans)
		txn, _, _, err := api.txnBySenderAndNonce(ctx, counting, sender, 5)
		require.NoError(t, err)
		require.Equal(t, mined[4], txn.Hash())
		require.Equal(t, 1, scans)
	})
}

// unavailablePool answers like a txpool the rpcdaemon lost its connection to.
type unavailablePool struct {
	txpoolproto.UnimplementedTxpoolServer
}

func (unavailablePool) TransactionBySenderAndNonce(context.Context, *txpoolproto.TransactionBySenderAndNonceRequest) (*txpoolproto.TransactionBySenderAndNonceReply, error) {
	return nil, status.Error(codes.Unavailable, "pool down")
}

// indexRangeCountingTx counts history index scans.
type indexRangeCountingTx struct {
	historyFloorTx
	scans *int
}

func (tx indexRangeCountingTx) IndexRange(name kv.InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int) (stream.U64, error) {
	*tx.scans++
	return tx.historyFloorTx.IndexRange(name, k, fromTs, toTs, asc, limit)
}
