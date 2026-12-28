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

package privateapi

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/node/shards"
)

var (
	txHash1     = common.HexToHash("0xffc4978dfe7ab496f0158ae8916adae6ffd0c1fca4f09f7a7134556011357424")
	txHash2     = common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	txHash1H256 *typesproto.H256
	txHash2H256 *typesproto.H256
)

func init() {
	txHash1H256 = gointerfaces.ConvertHashToH256(txHash1)
	txHash2H256 = gointerfaces.ConvertHashToH256(txHash2)
}

type testReceiptsServer struct {
	received         chan *remoteproto.ReceiptsFilterRequest
	receiveCompleted chan struct{}
	sent             []*remoteproto.SubscribeReceiptsReply
	recvs            int
	ackedAfter       []int // the number of requests received when each ack was sent
	ctx              context.Context
	grpc.ServerStream
}

func newTestReceiptsServer(ctx context.Context) *testReceiptsServer {
	ts := &testReceiptsServer{
		received:         make(chan *remoteproto.ReceiptsFilterRequest, 256),
		receiveCompleted: make(chan struct{}, 1),
		sent:             make([]*remoteproto.SubscribeReceiptsReply, 0),
		ctx:              ctx,
		ServerStream:     nil,
	}
	go func() {
		<-ts.ctx.Done()
		close(ts.received)
	}()
	return ts
}

func (ts *testReceiptsServer) Send(m *remoteproto.SubscribeReceiptsReply) error {
	if m.FilterApplied {
		ts.ackedAfter = append(ts.ackedAfter, ts.recvs)
		return nil
	}
	ts.sent = append(ts.sent, m)
	return nil
}

func (ts *testReceiptsServer) Recv() (*remoteproto.ReceiptsFilterRequest, error) {
	// notify receive completed when the last request has been processed
	if len(ts.received) == 0 {
		ts.receiveCompleted <- struct{}{}
	}

	request, ok := <-ts.received
	if !ok {
		return nil, io.EOF
	}
	ts.recvs++
	return request, nil
}

func createReceiptNotification(txHash common.Hash) *notifications.ReceiptNotification {
	return &notifications.ReceiptNotification{
		Receipt: &types.Receipt{
			BlockHash:         common.Hash{1},
			BlockNumber:       uint256.NewInt(100),
			TxHash:            txHash,
			TransactionIndex:  0,
			Type:              0,
			Status:            1,
			CumulativeGasUsed: 21000,
			GasUsed:           21000,
			Logs:              []*types.Log{},
		},
	}
}

func TestReceiptsFilter_EmptyFilter_DoesNotDistributeAnything(t *testing.T) {
	events := shards.NewEvents()
	agg := NewReceiptsFilterAggregator(events, chain.AllProtocolChanges)

	ctx := t.Context()
	srv := newTestReceiptsServer(ctx)

	// Empty filter - no transaction hashes specified
	req1 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: nil,
	}
	srv.received <- req1

	go func() {
		err := agg.subscribeReceipts(srv)
		if err != nil {
			t.Error(err)
		}
	}()

	<-srv.receiveCompleted

	// Try to distribute a receipt - but empty filter means nothing matches
	receipt := createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt})

	if len(srv.sent) != 0 {
		t.Error("expected the sent slice to be empty for empty filter")
	}
}

func TestReceiptsFilter_AcksOnlyARequestThatAsks(t *testing.T) {
	agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
	srv := newTestReceiptsServer(t.Context())
	srv.received <- &remoteproto.ReceiptsFilterRequest{AllTransactions: true, Ack: true}
	srv.received <- &remoteproto.ReceiptsFilterRequest{}
	go func() {
		if err := agg.subscribeReceipts(srv); err != nil {
			t.Error(err)
		}
	}()
	<-srv.receiveCompleted
	require.Equal(t, []int{1}, srv.ackedAfter, "only the first request asks for an ack")
}

func TestReceiptsFilter_AllTransactionsFilter_DistributesAllReceipts(t *testing.T) {
	events := shards.NewEvents()
	agg := NewReceiptsFilterAggregator(events, chain.AllProtocolChanges)

	ctx := t.Context()
	srv := newTestReceiptsServer(ctx)

	// Empty TransactionHashes means subscribe to all receipts
	req1 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: []*typesproto.H256{},
	}
	srv.received <- req1

	go func() {
		err := agg.subscribeReceipts(srv)
		if err != nil {
			t.Error(err)
		}
	}()

	<-srv.receiveCompleted

	// Should distribute any receipt
	receipt1 := createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt1})
	if len(srv.sent) != 1 {
		t.Error("expected the sent slice to have the receipt present")
	}

	receipt2 := createReceiptNotification(txHash2)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt2})
	if len(srv.sent) != 2 {
		t.Error("expected any receipt to be allowed through the filter")
	}
}

func TestReceiptsFilter_SpecificTransactionHash_OnlyAllowsThatTransactionThrough(t *testing.T) {
	events := shards.NewEvents()
	agg := NewReceiptsFilterAggregator(events, chain.AllProtocolChanges)

	ctx := t.Context()
	srv := newTestReceiptsServer(ctx)

	// Filter for specific transaction hash
	req1 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: []*typesproto.H256{txHash1H256},
	}
	srv.received <- req1

	go func() {
		err := agg.subscribeReceipts(srv)
		if err != nil {
			t.Error(err)
		}
	}()

	<-srv.receiveCompleted

	// Try with non-matching transaction hash
	receipt := createReceiptNotification(txHash2)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt})
	if len(srv.sent) != 0 {
		t.Error("the sent slice should be empty as the transaction hash didn't match")
	}

	// Try with matching transaction hash
	receipt = createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt})
	if len(srv.sent) != 1 {
		t.Error("expected the receipt to be distributed as the transaction hash matched")
	}
}

func TestReceiptsFilter_MultipleTransactionHashes_AllowsAnyOfThem(t *testing.T) {
	events := shards.NewEvents()
	agg := NewReceiptsFilterAggregator(events, chain.AllProtocolChanges)

	ctx := t.Context()
	srv := newTestReceiptsServer(ctx)

	// Filter for multiple transaction hashes
	req1 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: []*typesproto.H256{txHash1H256, txHash2H256},
	}
	srv.received <- req1

	go func() {
		err := agg.subscribeReceipts(srv)
		if err != nil {
			t.Error(err)
		}
	}()

	<-srv.receiveCompleted

	// Try with first transaction hash
	receipt1 := createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt1})
	if len(srv.sent) != 1 {
		t.Error("expected the receipt to be distributed as txHash1 matched")
	}

	// Try with second transaction hash
	receipt2 := createReceiptNotification(txHash2)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt2})
	if len(srv.sent) != 2 {
		t.Error("expected the receipt to be distributed as txHash2 matched")
	}

	// Try with non-matching transaction hash
	txHash3 := common.HexToHash("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	receipt3 := createReceiptNotification(txHash3)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt3})
	if len(srv.sent) != 2 {
		t.Error("the sent slice should not increase as txHash3 didn't match")
	}
}

func TestReceiptsFilter_UpdateFilter_ChangesWhatIsAllowed(t *testing.T) {
	events := shards.NewEvents()
	agg := NewReceiptsFilterAggregator(events, chain.AllProtocolChanges)

	ctx := t.Context()
	srv := newTestReceiptsServer(ctx)

	// Start with filter for txHash1
	req1 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: []*typesproto.H256{txHash1H256},
	}
	srv.received <- req1

	go func() {
		err := agg.subscribeReceipts(srv)
		if err != nil {
			t.Error(err)
		}
	}()

	<-srv.receiveCompleted

	// Should allow txHash1
	receipt1 := createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt1})
	if len(srv.sent) != 1 {
		t.Error("expected txHash1 to be allowed")
	}

	// Update filter to txHash2
	req2 := &remoteproto.ReceiptsFilterRequest{
		TransactionHashes: []*typesproto.H256{txHash2H256},
	}
	srv.received <- req2
	<-srv.receiveCompleted

	// Now txHash1 should be rejected
	receipt1Again := createReceiptNotification(txHash1)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt1Again})
	if len(srv.sent) != 1 {
		t.Error("expected txHash1 to be rejected after filter update")
	}

	// And txHash2 should be allowed
	receipt2 := createReceiptNotification(txHash2)
	agg.distributeReceipts([]*notifications.ReceiptNotification{receipt2})
	if len(srv.sent) != 2 {
		t.Error("expected txHash2 to be allowed after filter update")
	}
}

// A receipt notification carries the transaction as executed, whose sender may
// no longer be cached, so the conversion must recover it from the chain config.
func TestReceiptsFilter_RecoversSenderWithoutCachedFrom(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	chainConfig := chain.AllProtocolChanges
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	txn, err := types.SignNewTx(key, *types.LatestSigner(chainConfig), &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: 3, GasLimit: 21000, To: &to},
		ChainID:  *chainConfig.ChainID,
		TipCap:   *uint256.NewInt(2),
		FeeCap:   *uint256.NewInt(100),
	})
	require.NoError(t, err)

	agg := NewReceiptsFilterAggregator(shards.NewEvents(), chainConfig)
	rn := createReceiptNotification(txHash1)
	rn.Tx = txn

	proto := agg.receiptNotificationToProto(rn)
	require.NotNil(t, proto.From)
	assert.Equal(t, crypto.PubkeyToAddress(key.PublicKey), common.Address(gointerfaces.ConvertH160toAddress(proto.From)))
}

// The RPC side sends one notification per block, so the last receipt of a block that a stream
// gets carries the flag, whichever receipts its filter lets through.
func TestReceiptsFilter_FlagsLastReceiptOfBlockPerStream(t *testing.T) {
	for name, tc := range map[string]struct {
		hashes []*typesproto.H256
		want   []bool
	}{
		"all receipts":  {[]*typesproto.H256{}, []bool{false, true}},
		"first matched": {[]*typesproto.H256{gointerfaces.ConvertHashToH256(txHash1)}, []bool{true}},
	} {
		t.Run(name, func(t *testing.T) {
			agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
			srv := newTestReceiptsServer(t.Context())
			srv.received <- &remoteproto.ReceiptsFilterRequest{TransactionHashes: tc.hashes}
			go func() {
				if err := agg.subscribeReceipts(srv); err != nil {
					t.Error(err)
				}
			}()
			<-srv.receiveCompleted

			agg.distributeReceipts([]*notifications.ReceiptNotification{createReceiptNotification(txHash1), createReceiptNotification(txHash2)})
			var got []bool
			for _, r := range srv.sent {
				got = append(got, r.LastInBlock)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("LastInBlock per sent receipt = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReceiptsFilter_FlagsBlockEndsInsideOneBatch(t *testing.T) {
	txHash3, txHash4 := common.HexToHash("0x03"), common.HexToHash("0x04")
	receipt := func(txHash common.Hash, blockNum uint64) *notifications.ReceiptNotification {
		rn := createReceiptNotification(txHash)
		rn.Receipt.BlockNumber = uint256.NewInt(blockNum)
		return rn
	}
	batch := []*notifications.ReceiptNotification{receipt(txHash1, 100), receipt(txHash2, 100), receipt(txHash3, 101), receipt(txHash4, 101)}
	for name, tc := range map[string]struct {
		hashes []*typesproto.H256
		want   []bool
	}{
		"all receipts":  {[]*typesproto.H256{}, []bool{false, true, false, true}},
		"one per block": {[]*typesproto.H256{txHash1H256, gointerfaces.ConvertHashToH256(txHash3)}, []bool{true, true}},
	} {
		t.Run(name, func(t *testing.T) {
			agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
			srv := newTestReceiptsServer(t.Context())
			srv.received <- &remoteproto.ReceiptsFilterRequest{TransactionHashes: tc.hashes}
			go func() {
				if err := agg.subscribeReceipts(srv); err != nil {
					t.Error(err)
				}
			}()
			<-srv.receiveCompleted

			agg.distributeReceipts(batch)
			var got []bool
			for _, r := range srv.sent {
				got = append(got, r.LastInBlock)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// The RPC side has no transaction, so the reply must already carry the effective gas price
// eth_getTransactionReceipt reports, not the block base fee.
func TestReceiptsFilter_SendsEffectiveGasPrice(t *testing.T) {
	chainConfig := chain.AllProtocolChanges
	txn := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: 3, GasLimit: 21000},
		ChainID:  *chainConfig.ChainID,
		TipCap:   *uint256.NewInt(2),
		FeeCap:   *uint256.NewInt(100),
	}
	for name, tc := range map[string]struct {
		baseFee *uint256.Int
		want    *uint256.Int
	}{
		"london":     {uint256.NewInt(7), uint256.NewInt(9)},
		"pre london": {nil, uint256.NewInt(2)},
	} {
		t.Run(name, func(t *testing.T) {
			agg := NewReceiptsFilterAggregator(shards.NewEvents(), chainConfig)
			rn := createReceiptNotification(txHash1)
			rn.Tx = txn
			rn.Header = &types.Header{Number: *uint256.NewInt(100), BaseFee: tc.baseFee}

			reply := agg.receiptNotificationToProto(rn)
			require.NotNil(t, reply.EffectiveGasPrice)
			assert.Equal(t, tc.want, gointerfaces.ConvertH256ToUint256Int(reply.EffectiveGasPrice))
		})
	}
}

func TestReceiptsFilter_SendsBlobFrameGasPrice(t *testing.T) {
	const gasUsed = 21_000
	rn := createReceiptNotification(txHash1)
	rn.Receipt.Type = types.FrameTxType
	rn.Receipt.TransactionIndex = 1
	rn.Receipt.GasUsed = gasUsed
	rn.Receipt.CumulativeGasUsed = 2 * gasUsed
	rn.Header = &types.Header{BaseFee: uint256.NewInt(1), ExcessBlobGas: common.NewUint64(0)}
	frame := &types.FrameTransaction{
		Frames:              []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 30_000}}},
		BlobVersionedHashes: []common.Hash{{1}},
		Fees:                types.FrameFees{TipCap: uint256.Int{10}},
	}
	// At one wei per blob gas, the budget left after both base fees reserves three
	// wei per unit of the declared gas limit, below the tip cap.
	frame.Fees.MaxFee.SetUint64(params.GasPerBlob + 4*frame.GetGasLimit())
	rn.Tx = frame
	agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
	reply := agg.receiptNotificationToProto(rn)
	require.NotNil(t, reply.EffectiveGasPrice)
	require.Equal(t, uint256.NewInt(4), gointerfaces.ConvertH256ToUint256Int(reply.EffectiveGasPrice))
}

// Any transaction carrying blobs, including a frame transaction, reports blob gas
// used and, when available, the blob gas price. The backend derives these fields
// from the transaction, header and chain config before sending the notification.
func TestReceiptsFilter_SendsBlobFields(t *testing.T) {
	chainConfig := chain.AllProtocolChanges
	dynamicFee := func() types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 3, GasLimit: 21000},
			ChainID:  *chainConfig.ChainID,
			TipCap:   *uint256.NewInt(2),
			FeeCap:   *uint256.NewInt(100),
		}
	}
	for name, tc := range map[string]struct {
		txn         types.Transaction
		wantPrice   *uint256.Int
		wantGasUsed uint64
	}{
		"blob transaction": {&types.BlobTx{
			DynamicFeeTransaction: dynamicFee(),
			BlobVersionedHashes:   []common.Hash{{1}, {2}},
		}, uint256.NewInt(812), 2 * params.GasPerBlob},
		"plain transaction": {func() types.Transaction { t := dynamicFee(); return &t }(), nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			excessBlobGas := uint64(1 << 25)
			agg := NewReceiptsFilterAggregator(shards.NewEvents(), chainConfig)
			rn := createReceiptNotification(txHash1)
			rn.Tx = tc.txn
			rn.Header = &types.Header{Number: *uint256.NewInt(100), BaseFee: uint256.NewInt(7), ExcessBlobGas: &excessBlobGas}

			reply := agg.receiptNotificationToProto(rn)
			assert.Equal(t, tc.wantGasUsed, reply.BlobGasUsed)
			if tc.wantPrice == nil {
				assert.Nil(t, reply.BlobGasPrice)
				return
			}
			require.NotNil(t, reply.BlobGasPrice)
			assert.Equal(t, tc.wantPrice, gointerfaces.ConvertH256ToUint256Int(reply.BlobGasPrice))
		})
	}
}

func TestFrameReceiptSubscription(t *testing.T) {
	payer := common.Address{1}
	receipt := &types.Receipt{Type: types.FrameTxType, Payer: &payer, BlockNumber: uint256.NewInt(1), FrameReceipts: []types.FrameReceipt{{Status: 1}}}
	aggregator := &ReceiptsFilterAggregator{}
	notification := aggregator.receiptNotificationToProto(&notifications.ReceiptNotification{Receipt: receipt})
	result := ethutils.MarshalSubscribeReceipt(notification)
	require.Equal(t, &payer, result.Payer)
	require.Len(t, result.FrameReceipts, 1)
}

type failingReceiptsServer struct{ *testReceiptsServer }

func (failingReceiptsServer) Send(*remoteproto.SubscribeReceiptsReply) error {
	return errors.New("stream closed")
}

func TestReceiptsFilter_FailedSendKeepsOtherSubscriberOfSameHash(t *testing.T) {
	agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
	req := &remoteproto.ReceiptsFilterRequest{TransactionHashes: []*typesproto.H256{txHash1H256}}
	failedID, _ := agg.insertReceiptsFilter(failingReceiptsServer{newTestReceiptsServer(t.Context())})
	require.NoError(t, agg.updateReceiptsFilter(failedID, req))
	srv := newTestReceiptsServer(t.Context())
	liveID, _ := agg.insertReceiptsFilter(srv)
	require.NoError(t, agg.updateReceiptsFilter(liveID, req))

	agg.distributeReceipts([]*notifications.ReceiptNotification{createReceiptNotification(txHash1)})
	agg.removeReceiptsFilter(failedID)
	agg.distributeReceipts([]*notifications.ReceiptNotification{createReceiptNotification(txHash1)})
	require.Len(t, srv.sent, 2)
}

func TestReceiptsFilter_UpdateAfterFailedSendLeavesNoHashes(t *testing.T) {
	agg := NewReceiptsFilterAggregator(shards.NewEvents(), chain.AllProtocolChanges)
	id, _ := agg.insertReceiptsFilter(failingReceiptsServer{newTestReceiptsServer(t.Context())})
	require.NoError(t, agg.updateReceiptsFilter(id, &remoteproto.ReceiptsFilterRequest{TransactionHashes: []*typesproto.H256{txHash1H256}}))

	agg.distributeReceipts([]*notifications.ReceiptNotification{createReceiptNotification(txHash1)})
	require.NoError(t, agg.updateReceiptsFilter(id, &remoteproto.ReceiptsFilterRequest{TransactionHashes: []*typesproto.H256{txHash2H256}}))
	agg.removeReceiptsFilter(id)

	require.Empty(t, agg.aggReceiptsFilter.txHashes)
}
