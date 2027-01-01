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
	"errors"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

// TestGetAccountStorage_InvalidSlot checks that malformed slot strings are
// rejected with InvalidParamsError before any DB access occurs.
func TestGetAccountStorage_InvalidSlot(t *testing.T) {
	api := &GraphQLAPIImpl{} // db is nil; validation must fire before BeginTemporalRo

	tests := []struct {
		name string
		slot string
	}{
		{"non-hex string", "not-hex"},
		{"too long (33 bytes)", "0x" + strings.Repeat("ab", 33)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := api.GetAccountStorage(context.Background(), common.Address{}, tt.slot, rpc.BlockNumberOrHashWithNumber(0))
			if _, ok := errors.AsType[*rpc.InvalidParamsError](err); !ok {
				t.Errorf("expected *rpc.InvalidParamsError, got %T: %v", err, err)
			}
		})
	}
}

// The graphql_ block responses also go out over JSON-RPC, so the four keys and
// their encodings are a wire contract rather than an internal detail.
func TestMarshalWithdrawalsEncoding(t *testing.T) {
	t.Parallel()
	got, err := json.Marshal(marshalWithdrawals(types.Withdrawals{{
		Index:     19_000_042,
		Validator: 881_234,
		Address:   common.HexToAddress("0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f"),
		Amount:    63_012_345,
	}}))
	require.NoError(t, err)
	assert.JSONEq(t, `[{"index":"0x121eaea","validator":"0xd7252",`+
		`"address":"0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f","amount":"0x3c17df9"}]`, string(got))

	// A withdrawal amount above 2^63 stays a plain quantity.
	got, err = json.Marshal(marshalWithdrawals(types.Withdrawals{{Amount: hexutil.Uint64(1) << 63}}))
	require.NoError(t, err)
	assert.Contains(t, string(got), `"amount":"0x8000000000000000"`)
}

func TestMarshalWithdrawalsEmpty(t *testing.T) {
	t.Parallel()
	got, err := json.Marshal(marshalWithdrawals(nil))
	require.NoError(t, err)
	assert.Equal(t, "[]", string(got))
}

// NewGraphQLReceipt and ethapi.NewRPCTransaction describe the same transaction,
// so a type one reports fee caps for and the other does not is graphql and
// eth_getTransactionByHash disagreeing.
func TestGraphQLReceiptFeeCapsMatchRPCTransaction(t *testing.T) {
	t.Parallel()

	feeCap, tipCap := uint256.NewInt(1000), uint256.NewInt(10)
	// Fresh values per fixture: types.CommonTx holds an atomic hash cache and
	// copylocks rejects copying one out of a variable.
	commonTx := func() types.CommonTx { return types.CommonTx{GasLimit: 21_000} }
	dynamicFee := func() types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: commonTx(),
			ChainID:  *uint256.NewInt(1),
			TipCap:   *tipCap,
			FeeCap:   *feeCap,
		}
	}

	for _, tt := range []struct {
		name string
		txn  types.Transaction
	}{
		{"legacy", &types.LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(100)}},
		{"accessList", &types.AccessListTx{
			LegacyTx: types.LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(100)},
			ChainID:  *uint256.NewInt(1),
		}},
		{"dynamicFee", &types.DynamicFeeTransaction{
			CommonTx: commonTx(), ChainID: *uint256.NewInt(1), TipCap: *tipCap, FeeCap: *feeCap,
		}},
		{"blob", &types.BlobTx{
			DynamicFeeTransaction: dynamicFee(),
			MaxFeePerBlobGas:      *uint256.NewInt(50),
		}},
		{"blobWrapper", &types.BlobTxWrapper{Tx: types.BlobTx{
			DynamicFeeTransaction: dynamicFee(),
			MaxFeePerBlobGas:      *uint256.NewInt(50),
		}}},
		{"setCode", &types.SetCodeTransaction{DynamicFeeTransaction: dynamicFee()}},
		{"frame", &types.FrameTransaction{
			ChainID: *uint256.NewInt(1), SenderAddress: common.HexToAddress("0x01"),
			Frames: []types.Frame{{}}, Fees: types.FrameFees{TipCap: *tipCap, MaxFee: *feeCap},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			chainConfig := &chain.Config{ChainID: uint256.NewInt(1)}
			header := &types.Header{Number: *uint256.NewInt(1)}
			receipt := &types.Receipt{Type: tt.txn.Type(), BlockNumber: uint256.NewInt(1)}

			want := ethapi.NewRPCTransaction(tt.txn, header.Hash(), 0, 1, 0, nil, nil, 0)
			got := NewGraphQLReceipt(receipt, tt.txn, chainConfig, header)

			assert.Equal(t, (*uint256.Int)(want.MaxFeePerGas), got.MaxFeePerGas, "maxFeePerGas")
			assert.Equal(t, (*uint256.Int)(want.MaxPriorityFeePerGas), got.MaxPriorityFeePerGas, "maxPriorityFeePerGas")
			assert.Equal(t, want.MaxFeePerBlobGas, got.MaxFeePerBlobGas, "maxFeePerBlobGas")
		})
	}
}

// A type embedding *RPCReceipt inherits its fast marshaller, which knows only the receipt's
// fields; returned as a result, the embedder must still encode the way reflection does.
func TestRPCReceiptEmbeddersKeepTheirFields(t *testing.T) {
	for name, v := range map[string]interface {
		MarshalFastJSONTo(*jsonstream.Stream) error
	}{
		"otterscan": ReceiptWithTimestamp{RPCReceipt: &ethutils.RPCReceipt{Logs: types.Logs{}}, Timestamp: 7},
		"graphql":   &GraphQLReceipt{RPCReceipt: &ethutils.RPCReceipt{Logs: types.Logs{}}, Nonce: 3},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(v)
			require.NoError(t, err)
			s := jsonstream.Get(nil)
			defer jsonstream.Put(s)
			require.NoError(t, v.MarshalFastJSONTo(s))
			require.NoError(t, s.Flush())
			require.JSONEq(t, string(want), string(s.Buffer()))
		})
	}
}

// Cached receipts carry logs stamped with the block time; graphql_getBlockDetails renders them
// as they are, as eth_getTransactionReceipt does.
func TestGraphQLReceiptLogsHaveBlockTimestamp(t *testing.T) {
	t.Parallel()

	header := &types.Header{Number: *uint256.NewInt(1), Time: 7}
	txn := &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000}}
	receipt := &types.Receipt{BlockNumber: uint256.NewInt(1), Logs: types.Logs{{Address: common.HexToAddress("0x01")}}}
	receipt.Logs.SetBlockTimestamp(header.Time)

	got := NewGraphQLReceipt(receipt, txn, &chain.Config{ChainID: uint256.NewInt(1)}, header)
	require.Same(t, receipt.Logs[0], got.Logs[0], "a stamped log must not be copied")
	data, err := json.Marshal(got)
	require.NoError(t, err)
	require.Contains(t, string(data), `"blockTimestamp":"0x7"`)
}

func TestGraphQLCallStatus(t *testing.T) {
	t.Parallel()

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewGraphQLAPI(newBaseApiForTest(m), m.DB, nil, nil, &rpccfg.GraphQLApiConfig{GasCap: 100_000})

	for _, tt := range []struct {
		name     string
		initCode hexutil.Bytes
		status   uint64
		data     hexutil.Bytes
		gasUsed  uint64
	}{
		{"success", hexutil.Bytes{0x60, 0x01, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xf3}, 1, hexutil.Bytes{0x01}, 53_354},
		{"revert", hexutil.Bytes{0x60, 0x01, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xfd}, 0, hexutil.Bytes{0x01}, 53_154},
		{"invalidOpcode", hexutil.Bytes{0xfe}, 0, nil, 100_000},
		{"outOfGas", hexutil.Bytes{0x5b, 0x60, 0x00, 0x56}, 0, nil, 100_000},
		// The inner CREATE runs the init code 0xfe and fails, the outer call stops normally.
		{"failedInnerCreate", hexutil.Bytes{0x60, 0xfe, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0x60, 0x00, 0xf0, 0x00}, 1, nil, 99_769},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := api.Call(t.Context(), rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), ethapi.CallArgs{Input: &tt.initCode})
			require.NoError(t, err)
			require.Equal(t, tt.status, got.Status)
			require.Equal(t, tt.data, got.Data)
			require.Equal(t, tt.gasUsed, got.GasUsed)
		})
	}
}

// Over JSON-RPC an ommer looks as in eth_getUncleByBlockNumberAndIndex, plus its total difficulty.
func TestGraphQLBlockDetailsOmmers(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i == 1 {
			ommer := b.PrevBlock(0).Header()
			ommer.Extra = []byte("ommer")
			b.AddUncle(ommer)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	base := newBaseApiForTest(m)
	eth := newEthApiForTest(base, m.DB, nil, nil)
	api := NewGraphQLAPI(base, m.DB, eth, nil, &rpccfg.GraphQLApiConfig{})

	uncle, err := eth.GetUncleByBlockNumberAndIndex(t.Context(), 2, 0)
	require.NoError(t, err)
	ommerTd := new(uint256.Int).Add(&m.Genesis.HeaderNoCopy().Difficulty, &chain.Blocks[1].Uncles()[0].Difficulty)
	uncle.TotalDifficulty = (*hexutil.U256)(ommerTd)

	for i, want := range [][]*ethapi.RPCBlock{{}, {uncle}} {
		wantJSON, err := json.Marshal(want)
		require.NoError(t, err)
		byNumber, err := api.GetBlockDetails(t.Context(), rpc.BlockNumber(i+1), nil)
		require.NoError(t, err)
		byHash, err := api.GetBlockDetailsByHash(t.Context(), chain.Blocks[i].Hash(), nil)
		require.NoError(t, err)
		for _, details := range []map[string]any{byNumber, byHash} {
			got, err := json.Marshal(details["ommers"])
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(got))

			block := details["block"].(*GraphQLBlock)
			wantBlock, err := json.Marshal(block.RPCBlock)
			require.NoError(t, err)
			got, err = json.Marshal(block)
			require.NoError(t, err)
			require.JSONEq(t, string(wantBlock), string(got))
		}
	}
}

func TestGraphQLReceiptMarshalsSignature(t *testing.T) {
	t.Parallel()

	txn := &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000, V: *uint256.NewInt(27), R: *uint256.NewInt(0x0a), S: *uint256.NewInt(0x0b)}}
	receipt := &types.Receipt{BlockNumber: uint256.NewInt(1)}

	got := NewGraphQLReceipt(receipt, txn, &chain.Config{ChainID: uint256.NewInt(1)}, &types.Header{Number: *uint256.NewInt(1)})
	data, err := json.Marshal(got)
	require.NoError(t, err)
	require.Contains(t, string(data), `"v":"0x1b","r":"0xa","s":"0xb"`)

	withoutSource := *got
	withoutSource.Transaction, withoutSource.Receipt = nil, nil
	want, err := json.Marshal(withoutSource)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(data), "the source must not be in the response")
}

// The tip of a frame transaction is what its budget leaves after the base fee and the blob fee.
func TestGraphQLReceiptEffectiveTipOfFrame(t *testing.T) {
	t.Parallel()

	txn := &types.FrameTransaction{
		Frames:              []types.Frame{{Limits: mdgas.MdGas{Execution: 50_000}}},
		Fees:                types.FrameFees{TipCap: *uint256.NewInt(3)},
		BlobVersionedHashes: []common.Hash{{1}},
	}
	header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(10), ExcessBlobGas: common.NewUint64(0)} // blob base fee 1
	gasUsed := txn.GetGasLimit()
	receipt := &types.Receipt{Type: types.FrameTxType, BlockNumber: uint256.NewInt(1), GasUsed: gasUsed}

	txn.Fees.MaxFee.SetUint64(gasUsed*(10+1) + txn.GetBlobGas())
	require.Equal(t, "0x1", NewGraphQLReceipt(receipt, txn, chain.AllProtocolChanges, header).EffectiveTip.String())

	txn.Fees.MaxFee.SetUint64(1)
	require.Nil(t, NewGraphQLReceipt(receipt, txn, chain.AllProtocolChanges, header).EffectiveTip)
}

type pendingPoolClient struct {
	txpoolproto.TxpoolClient
	reply *txpoolproto.PendingReply
}

func (c pendingPoolClient) Pending(context.Context, *emptypb.Empty, ...grpc.CallOption) (*txpoolproto.PendingReply, error) {
	return c.reply, nil
}

// The pool already knows the sender, so no signature recovery is needed: the transaction here has no valid signature.
func TestGraphQLPendingTransactionsKeepThePoolSender(t *testing.T) {
	t.Parallel()

	sender := common.HexToAddress("0x02")
	var rlpTx bytes.Buffer
	require.NoError(t, (&types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{0x01}}}).MarshalBinary(&rlpTx))
	pooled := &txpoolproto.PendingReply_Tx{Sender: gointerfaces.ConvertAddressToH160(sender), RlpTx: rlpTx.Bytes()}
	api := &GraphQLAPIImpl{txPool: pendingPoolClient{reply: &txpoolproto.PendingReply{Txs: []*txpoolproto.PendingReply_Tx{pooled}}}}

	txns, err := api.GetPendingTransactions(t.Context())
	require.NoError(t, err)
	require.Len(t, txns, 1)
	got, ok := txns[0].GetSender()
	require.True(t, ok)
	require.Equal(t, sender, got.Value())

	for _, sender := range []*typesproto.H160{nil, {Lo: 1}} {
		pooled.Sender = sender
		_, err = api.GetPendingTransactions(t.Context())
		require.ErrorIs(t, err, errNoPoolTxnSender)
	}
}

func TestGraphQLGetPoolTransaction(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	chainID := uint256.NewInt(1337)
	signer := types.LatestSignerForChainID(chainID)
	dynamicFee := func() types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 60_000, To: &common.Address{0x01}}, ChainID: *chainID}
	}
	get := func(pool txpoolproto.TxpoolClient, hash common.Hash) (types.Transaction, bool, error) {
		return (&GraphQLAPIImpl{txPool: pool}).GetPoolTransaction(t.Context(), hash)
	}

	for name, txn := range map[string]types.Transaction{
		"legacy":  &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{0x01}}},
		"setCode": &types.SetCodeTransaction{DynamicFeeTransaction: dynamicFee(), Authorizations: []types.Authorization{{ChainID: *chainID}}},
		"blob":    &types.BlobTx{DynamicFeeTransaction: dynamicFee(), BlobVersionedHashes: []common.Hash{{0x01}}},
	} {
		t.Run(name, func(t *testing.T) {
			signed, err := types.SignTx(txn, *signer, key)
			require.NoError(t, err)
			var raw bytes.Buffer
			if blobTxn, ok := signed.(*types.BlobTx); ok {
				require.NoError(t, blobTxn.WithSidecar(&types.BlobTxWrapper{WrapperVersion: 1}).MarshalBinaryWrapped(&raw))
			} else {
				require.NoError(t, signed.MarshalBinary(&raw))
			}

			got, ok, err := get(onePendingTxPool{rlp: raw.Bytes()}, signed.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, signed.Hash(), got.Hash())
			gotSender, err := got.Sender(*signer)
			require.NoError(t, err)
			require.Equal(t, sender, gotSender)
		})
	}

	for name, pool := range map[string]txpoolproto.TxpoolClient{
		"unknown hash":  onePendingTxPool{rlp: []byte{}},
		"pool disabled": failingTxPool{err: txpool.ErrPoolDisabled},
	} {
		t.Run(name, func(t *testing.T) {
			_, ok, err := get(pool, common.Hash{0x01})
			require.NoError(t, err)
			require.False(t, ok)
		})
	}

	poolErr := errors.New("pool error")
	_, _, err = get(failingTxPool{err: poolErr}, common.Hash{0x01})
	require.ErrorIs(t, err, poolErr)
	_, _, err = get(onePendingTxPool{rlp: []byte{0x02}}, common.Hash{0x01})
	require.ErrorContains(t, err, "decoding pool transaction 01")
}
