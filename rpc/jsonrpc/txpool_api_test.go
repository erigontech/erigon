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
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func TestTxPoolContent(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	require := require.New(t)
	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
	})
	require.NoError(err)
	err = m.InsertChain(chain)
	require.NoError(err)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	txPool := txpoolproto.NewTxpoolClient(conn)
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, m.Log, nil)
	api := NewTxPoolAPI(NewBaseApi(ff, kvcache.New(kvcache.DefaultCoherentConfig), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), txPool)

	expectValue := uint64(1234)
	txn, err := types.SignTx(types.NewTransaction(0, common.Address{1}, uint256.NewInt(expectValue), params.TxGas, uint256.NewInt(10*common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(err)

	buf := bytes.NewBuffer(nil)
	err = txn.MarshalBinary(buf)
	require.NoError(err)

	reply, err := txPool.Add(ctx, &txpoolproto.AddRequest{RlpTxs: [][]byte{buf.Bytes()}})
	require.NoError(err)
	for _, res := range reply.Imported {
		require.Equalf(txpoolproto.ImportResult_SUCCESS, res, "errors: %v", reply.Errors)
	}

	content, err := api.Content(ctx)
	require.NoError(err)

	sender := m.Address.String()
	require.Len(content["pending"][sender], 1)
	require.Equal(expectValue, content["pending"][sender]["0"].Value.ToInt().Uint64())

	status, err := api.Status(ctx)
	require.NoError(err)
	require.Len(status, 2)
	require.Equal(status["pending"], hexutil.Uint(1))
	require.Equal(status["queued"], hexutil.Uint(0))
}

type stubPoolContentClient struct {
	txpoolproto.TxpoolClient
	all    *txpoolproto.AllReply
	status *txpoolproto.StatusReply
}

func (s *stubPoolContentClient) All(context.Context, *txpoolproto.AllRequest, ...grpc.CallOption) (*txpoolproto.AllReply, error) {
	return s.all, nil
}

func (s *stubPoolContentClient) Status(context.Context, *txpoolproto.StatusRequest, ...grpc.CallOption) (*txpoolproto.StatusReply, error) {
	return s.status, nil
}

// Transactions the pool keeps in its base fee sub-pool are nonce-ready and otherwise valid, but pay
// less than the current base fee, which is what Geth reports as pending, so they are pending here too.
func TestTxPoolContentBaseFeeSubPool(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	require := require.New(t)
	chain, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
	})
	require.NoError(err)
	require.NoError(m.InsertChain(chain))

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txpoolproto.NewTxpoolClient(conn), txpoolproto.NewMiningClient(conn), func() {}, m.Log, nil)

	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	rlpOf := func(nonce uint64) []byte {
		txn, err := types.SignTx(types.NewTransaction(nonce, common.Address{1}, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil), signer, m.Key)
		require.NoError(err)
		buf := bytes.NewBuffer(nil)
		require.NoError(txn.MarshalBinary(buf))
		return buf.Bytes()
	}

	sender := gointerfaces.ConvertAddressToH160(m.Address)
	pool := &stubPoolContentClient{
		all: &txpoolproto.AllReply{Txs: []*txpoolproto.AllReply_Tx{
			{TxnType: txpoolproto.AllReply_PENDING, Sender: sender, RlpTx: rlpOf(0)},
			{TxnType: txpoolproto.AllReply_PENDING, Sender: sender, RlpTx: rlpOf(1)},
			{TxnType: txpoolproto.AllReply_BASE_FEE, Sender: sender, RlpTx: rlpOf(2)},
			{TxnType: txpoolproto.AllReply_QUEUED, Sender: sender, RlpTx: rlpOf(4)},
		}},
		status: &txpoolproto.StatusReply{PendingCount: 2, BaseFeeCount: 1, QueuedCount: 1},
	}
	api := NewTxPoolAPI(NewBaseApi(ff, kvcache.New(kvcache.DefaultCoherentConfig), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), pool)

	addr := m.Address.String()

	content, err := api.Content(ctx)
	require.NoError(err)
	require.Len(content, 2)
	require.Len(content["pending"][addr], 3)
	require.Contains(content["pending"][addr], "2")
	require.Len(content["queued"][addr], 1)
	require.Contains(content["queued"][addr], "4")

	contentFrom, err := api.ContentFrom(ctx, m.Address)
	require.NoError(err)
	require.Len(contentFrom, 2)
	require.Len(contentFrom["pending"], 3)
	require.Contains(contentFrom["pending"], "2")
	require.Len(contentFrom["queued"], 1)
	require.Contains(contentFrom["queued"], "4")

	status, err := api.Status(ctx)
	require.NoError(err)
	require.Len(status, 2)
	require.Equal(hexutil.Uint(3), status["pending"])
	require.Equal(hexutil.Uint(1), status["queued"])
}

func TestTxPoolInspect(t *testing.T) {
	require := require.New(t)
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	rlpOf := func(txn types.Transaction) []byte {
		buf := bytes.NewBuffer(nil)
		require.NoError(txn.MarshalBinary(buf))
		return buf.Bytes()
	}
	dynamicFee := types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: 1, GasLimit: 50000, To: &to, Value: *uint256.NewInt(7)},
		ChainID:  *uint256.NewInt(1),
		TipCap:   *uint256.NewInt(2),
		FeeCap:   *uint256.NewInt(30),
	}
	blobRlp, _ := types.MakeBlobTxnRlp()

	legacy := types.NewTransaction(0, to, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10), nil)
	creation := types.NewContractCreation(5, uint256.NewInt(0), 100000, uint256.NewInt(3), nil)

	a1 := common.HexToAddress("0xfe00000000000000000000000000000000000001")
	a2 := common.HexToAddress("0x0100000000000000000000000000000000000002")
	frame := &types.FrameTransaction{
		Nonce: 6, SenderAddress: a2,
		Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
		Fees:   types.FrameFees{MaxFee: *uint256.NewInt(123456789)},
	}
	s1, s2 := gointerfaces.ConvertAddressToH160(a1), gointerfaces.ConvertAddressToH160(a2)
	pool := &stubPoolContentClient{all: &txpoolproto.AllReply{Txs: []*txpoolproto.AllReply_Tx{
		{TxnType: txpoolproto.AllReply_PENDING, Sender: s1, RlpTx: rlpOf(legacy)},
		{TxnType: txpoolproto.AllReply_BASE_FEE, Sender: s1, RlpTx: rlpOf(&dynamicFee)},
		{TxnType: txpoolproto.AllReply_PENDING, Sender: s1, RlpTx: blobRlp},
		{TxnType: txpoolproto.AllReply_QUEUED, Sender: s2, RlpTx: rlpOf(creation)},
		{TxnType: txpoolproto.AllReply_QUEUED, Sender: s2, RlpTx: rlpOf(frame)},
	}}}
	api := NewTxPoolAPI(nil, pool)

	inspect, err := api.Inspect(context.Background())
	require.NoError(err)
	require.Equal(map[string]map[string]map[string]string{
		"pending": {a1.Hex(): {
			"0": to.Hex() + ": 1234 wei + 21000 gas × 10 wei",
			"1": to.Hex() + ": 7 wei + 50000 gas × 30 wei",
			"7": common.HexToAddress("0x811a752c8cd697e3cb27279c330ed1ada745a8d7").Hex() + ": 0 wei + 5748100 gas × 30000000000 wei",
		}},
		"queued": {a2.Hex(): {
			"5": "contract creation: 0 wei + 100000 gas × 3 wei",
			"6": "frame transaction: max fee 123456789 wei",
		}},
	}, inspect)
}

// The txpool spec lists blob transactions among the pending and queued ones, and txpool_status counts them.
func TestTxPoolContentIncludesBlobTxs(t *testing.T) {
	require := require.New(t)
	blobRlp, _ := types.MakeBlobTxnRlp()
	sender := common.HexToAddress("0xfe00000000000000000000000000000000000001")
	pool := &stubPoolContentClient{all: &txpoolproto.AllReply{Txs: []*txpoolproto.AllReply_Tx{
		{TxnType: txpoolproto.AllReply_PENDING, Sender: gointerfaces.ConvertAddressToH160(sender), RlpTx: blobRlp},
	}}}
	api := NewTxPoolAPI(nil, pool)

	content, err := api.Content(context.Background())
	require.NoError(err)
	blobTxn := content["pending"][sender.Hex()]["7"]
	require.NotNil(blobTxn)
	require.Equal(hexutil.Uint64(types.BlobTxType), blobTxn.Type)
	require.Len(blobTxn.BlobVersionedHashes, 2)
	require.Equal(sender, blobTxn.From, "the sender comes from the pool, not from the signature")

	contentFrom, err := api.ContentFrom(context.Background(), sender)
	require.NoError(err)
	require.Equal(blobTxn, contentFrom["pending"]["7"])
}

func TestTxPoolContentRejectsMissingSender(t *testing.T) {
	blobRlp, _ := types.MakeBlobTxnRlp()
	for _, sender := range []*typesproto.H160{nil, {Lo: 1}} {
		api := NewTxPoolAPI(nil, &stubPoolContentClient{all: &txpoolproto.AllReply{Txs: []*txpoolproto.AllReply_Tx{{Sender: sender, RlpTx: blobRlp}}}})

		_, err := api.Content(t.Context())
		require.ErrorIs(t, err, errNoPoolTxnSender)
		_, err = api.Inspect(t.Context())
		require.ErrorIs(t, err, errNoPoolTxnSender)
	}
}

func TestTxPoolStatusSumsCountsWithoutWrapping(t *testing.T) {
	require := require.New(t)
	pool := &stubPoolContentClient{
		status: &txpoolproto.StatusReply{PendingCount: math.MaxUint32, BaseFeeCount: 1, QueuedCount: 0},
	}
	api := NewTxPoolAPI(nil, pool)

	status, err := api.Status(context.Background())
	require.NoError(err)
	require.Equal(hexutil.Uint(math.MaxUint32)+1, status["pending"])
}

// The named map types exist only to reach a fast marshaller, so what they write has to be
// the bytes encoding/json wrote before, key order included.
func TestMapResultsMarshalAsJSONDoes(t *testing.T) {
	txn := func(nonce uint64) *ethapi.RPCTransaction {
		to := common.HexToAddress("0x1234567890123456789012345678901234567890")
		return newRPCPendingTransaction(&types.LegacyTx{
			CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 21000, To: &to},
			GasPrice: *uint256.NewInt(1e9),
		})
	}
	a1 := common.HexToAddress("0xfe00000000000000000000000000000000000001")
	a2 := common.HexToAddress("0x0100000000000000000000000000000000000002")

	for name, result := range map[string]any{
		"content": TxPoolContent{
			"queued":  {a1.Hex(): {"10": txn(10), "2": txn(2)}},
			"pending": {a2.Hex(): {"1": txn(1)}, a1.Hex(): {"3": txn(3)}},
		},
		"contentFrom": TxPoolContentFrom{"pending": {"7": txn(7)}, "queued": {}},
		"storageValues": StorageValues{
			a1: {hexutil.Bytes{0x01}, hexutil.Bytes{}},
			a2: {hexutil.Bytes{0xff, 0x00}},
		},
		"emptyContent":  TxPoolContent{"pending": {}, "queued": {}},
		"nilSubPool":    TxPoolContent{"pending": nil, "queued": {a1.Hex(): nil}},
		"nilNonceMap":   TxPoolContentFrom{"pending": nil},
		"emptySlotList": StorageValues{a1: {}},
		"nilStorage":    StorageValues(nil),
		"nilSlotValues": StorageValues{a1: nil},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(result)
			require.NoError(t, err)

			s := jsonstream.Get(nil)
			defer jsonstream.Put(s)
			require.NoError(t, result.(interface {
				MarshalFastJSONTo(*jsonstream.Stream) error
			}).MarshalFastJSONTo(s))
			require.NoError(t, s.Flush())

			require.Equal(t, string(want), string(s.Buffer()), "bytes and key order must match encoding/json")
		})
	}
}

func TestTxPoolContentFromSkipsOtherSenders(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	rlpOf := func(txn types.Transaction) []byte {
		buf := bytes.NewBuffer(nil)
		require.NoError(t, txn.MarshalBinary(buf))
		return buf.Bytes()
	}
	legacy := rlpOf(types.NewTransaction(0, to, uint256.NewInt(1), params.TxGas, uint256.NewInt(10), nil))
	baseFee := rlpOf(types.NewTransaction(1, to, uint256.NewInt(1), params.TxGas, uint256.NewInt(10), nil))
	queued := rlpOf(types.NewTransaction(5, to, uint256.NewInt(1), params.TxGas, uint256.NewInt(10), nil))
	otherTx := rlpOf(types.NewTransaction(3, to, uint256.NewInt(1), params.TxGas, uint256.NewInt(10), nil))
	blobRlp, _ := types.MakeBlobTxnRlp()
	broken := []byte{0xff}

	sender := common.HexToAddress("0xfe00000000000000000000000000000000000001")
	other := common.HexToAddress("0xfe00000000000000000000000000000000000002")
	s, o := gointerfaces.ConvertAddressToH160(sender), gointerfaces.ConvertAddressToH160(other)
	tx := func(typ txpoolproto.AllReply_TxnType, from *typesproto.H160, rlp []byte) *txpoolproto.AllReply_Tx {
		return &txpoolproto.AllReply_Tx{TxnType: typ, Sender: from, RlpTx: rlp}
	}

	for _, tc := range []struct {
		name        string
		txs         []*txpoolproto.AllReply_Tx
		addr        common.Address
		wantPending []string
		wantQueued  []string
		wantErr     bool
	}{
		{
			name: "other sender's undecodable transaction is skipped",
			txs:  []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, o, broken), tx(txpoolproto.AllReply_PENDING, s, blobRlp)},
			addr: sender, wantPending: []string{"7"},
		},
		{
			name: "undecodable transaction after the requested ones is skipped",
			txs:  []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, s, legacy), tx(txpoolproto.AllReply_QUEUED, o, broken)},
			addr: sender, wantPending: []string{"0"},
		},
		{
			name: "other sender's valid transactions are excluded",
			txs: []*txpoolproto.AllReply_Tx{
				tx(txpoolproto.AllReply_PENDING, o, otherTx), tx(txpoolproto.AllReply_PENDING, s, legacy), tx(txpoolproto.AllReply_QUEUED, o, otherTx),
			},
			addr: sender, wantPending: []string{"0"},
		},
		{
			name: "pending, base fee and queued split is kept",
			txs: []*txpoolproto.AllReply_Tx{
				tx(txpoolproto.AllReply_PENDING, s, legacy), tx(txpoolproto.AllReply_BASE_FEE, s, baseFee),
				tx(txpoolproto.AllReply_QUEUED, s, queued), tx(txpoolproto.AllReply_PENDING, o, broken),
			},
			addr: sender, wantPending: []string{"0", "1"}, wantQueued: []string{"5"},
		},
		{
			name: "transaction without a sender is skipped",
			txs:  []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, nil, otherTx), tx(txpoolproto.AllReply_PENDING, s, legacy)},
			addr: sender, wantPending: []string{"0"},
		},
		{
			name: "transaction without a sender does not belong to the zero address",
			txs:  []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, &typesproto.H160{}, otherTx)},
		},
		{
			name: "sender without transactions gets empty maps",
			txs:  []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, o, broken)},
			addr: sender,
		},
		{
			name: "empty pool gives empty maps",
			addr: sender,
		},
		{
			name:    "requested sender's undecodable transaction still fails",
			txs:     []*txpoolproto.AllReply_Tx{tx(txpoolproto.AllReply_PENDING, s, legacy), tx(txpoolproto.AllReply_QUEUED, s, broken)},
			addr:    sender,
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := NewTxPoolAPI(nil, &stubPoolContentClient{all: &txpoolproto.AllReply{Txs: tc.txs}})
			content, err := api.ContentFrom(context.Background(), tc.addr)
			if tc.wantErr {
				require.ErrorContains(t, err, "decoding transaction from: ff")
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantPending, slices.Collect(maps.Keys(content["pending"])))
			require.ElementsMatch(t, tc.wantQueued, slices.Collect(maps.Keys(content["queued"])))
			require.NotNil(t, content["pending"])
			require.NotNil(t, content["queued"])
		})
	}
}
