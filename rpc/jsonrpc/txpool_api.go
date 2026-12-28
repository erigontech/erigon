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
	"errors"
	"fmt"
	"strconv"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/rpc/ethapi"
)

// TxPoolAPI the interface for the txpool_ RPC commands
type TxPoolAPI interface {
	Content(ctx context.Context) (TxPoolContent, error)
	ContentFrom(ctx context.Context, addr common.Address) (TxPoolContentFrom, error)
	Inspect(ctx context.Context) (map[string]map[string]map[string]string, error)
}

// TxPoolAPIImpl data structure to store things needed for net_ commands
type TxPoolAPIImpl struct {
	*BaseAPI
	pool txpoolproto.TxpoolClient
}

// NewTxPoolAPI returns NetAPIImplImpl instance
func NewTxPoolAPI(base *BaseAPI, pool txpoolproto.TxpoolClient) *TxPoolAPIImpl {
	return &TxPoolAPIImpl{
		BaseAPI: base,
		pool:    pool,
	}
}

func flattenTxs(txs []types.Transaction) map[string]*ethapi.RPCTransaction {
	dump := make(map[string]*ethapi.RPCTransaction, len(txs))
	for _, txn := range txs {
		dump[strconv.FormatUint(txn.GetNonce(), 10)] = newRPCPendingTransaction(txn)
	}
	return dump
}

func (api *TxPoolAPIImpl) Content(ctx context.Context) (TxPoolContent, error) {
	pending, queued, err := api.poolContent(ctx)
	if err != nil {
		return nil, err
	}

	content := TxPoolContent{
		"pending": make(map[string]map[string]*ethapi.RPCTransaction, len(pending)),
		"queued":  make(map[string]map[string]*ethapi.RPCTransaction, len(queued)),
	}
	for account, txs := range pending {
		content["pending"][account.Hex()] = flattenTxs(txs)
	}
	for account, txs := range queued {
		content["queued"][account.Hex()] = flattenTxs(txs)
	}
	return content, nil
}

var errNoPoolTxnSender = errors.New("txpool reply has no sender")

// poolTxnSender converts the sender of a pooled transaction. A remote txpool can leave it unset.
func poolTxnSender(sender *typesproto.H160) (common.Address, error) {
	if sender.GetHi() == nil {
		return common.Address{}, errNoPoolTxnSender
	}
	return gointerfaces.ConvertH160toAddress(sender), nil
}

// poolContent returns the pool's transactions grouped by sender and split into pending and queued.
func (api *TxPoolAPIImpl) poolContent(ctx context.Context) (pending, queued map[common.Address][]types.Transaction, err error) {
	reply, err := api.pool.All(ctx, &txpoolproto.AllRequest{})
	if err != nil {
		return nil, nil, err
	}

	pending = make(map[common.Address][]types.Transaction, 8)
	queued = make(map[common.Address][]types.Transaction, 8)
	for i := range reply.Txs {
		txn, err := types.DecodeWrappedTransaction(reply.Txs[i].RlpTx)
		if err != nil {
			return nil, nil, fmt.Errorf("decoding transaction from: %x: %w", reply.Txs[i].RlpTx, err)
		}
		addr, err := poolTxnSender(reply.Txs[i].Sender)
		if err != nil {
			return nil, nil, fmt.Errorf("transaction %x: %w", txn.Hash(), err)
		}
		txn.SetSender(accounts.InternAddress(addr))
		switch reply.Txs[i].TxnType {
		// Base fee sub-pool transactions are nonce-ready and otherwise valid, waiting only for the
		// base fee to drop, which is what Geth keeps in its pending list, so they are pending here too.
		case txpoolproto.AllReply_PENDING, txpoolproto.AllReply_BASE_FEE:
			pending[addr] = append(pending[addr], txn)
		case txpoolproto.AllReply_QUEUED:
			queued[addr] = append(queued[addr], txn)
		}
	}
	return pending, queued, nil
}

func (api *TxPoolAPIImpl) ContentFrom(ctx context.Context, addr common.Address) (TxPoolContentFrom, error) {
	reply, err := api.pool.All(ctx, &txpoolproto.AllRequest{})
	if err != nil {
		return nil, err
	}

	content := TxPoolContentFrom{
		"pending": make(map[string]*ethapi.RPCTransaction),
		"queued":  make(map[string]*ethapi.RPCTransaction),
	}

	pending := make([]types.Transaction, 0, 4)
	queued := make([]types.Transaction, 0, 4)
	for i := range reply.Txs {
		if sender, err := poolTxnSender(reply.Txs[i].Sender); err != nil || sender != addr {
			continue
		}
		txn, err := types.DecodeWrappedTransaction(reply.Txs[i].RlpTx)
		if err != nil {
			return nil, fmt.Errorf("decoding transaction from: %x: %w", reply.Txs[i].RlpTx, err)
		}
		txn.SetSender(accounts.InternAddress(addr))

		switch reply.Txs[i].TxnType {
		case txpoolproto.AllReply_PENDING, txpoolproto.AllReply_BASE_FEE:
			pending = append(pending, txn)
		case txpoolproto.AllReply_QUEUED:
			queued = append(queued, txn)
		}
	}

	content["pending"] = flattenTxs(pending)
	content["queued"] = flattenTxs(queued)
	return content, nil
}

// Status returns the number of pending and queued transaction in the pool.
func (api *TxPoolAPIImpl) Status(ctx context.Context) (map[string]hexutil.Uint, error) {
	reply, err := api.pool.Status(ctx, &txpoolproto.StatusRequest{})
	if err != nil {
		return nil, err
	}
	return map[string]hexutil.Uint{
		"pending": hexutil.Uint(uint64(reply.PendingCount) + uint64(reply.BaseFeeCount)),
		"queued":  hexutil.Uint(reply.QueuedCount),
	}, nil
}

// Inspect retrieves the content of the transaction pool and flattens it into an
// easily inspectable list.
func (api *TxPoolAPIImpl) Inspect(ctx context.Context) (map[string]map[string]map[string]string, error) {
	pending, queued, err := api.poolContent(ctx)
	if err != nil {
		return nil, err
	}

	content := map[string]map[string]map[string]string{
		"pending": make(map[string]map[string]string, len(pending)),
		"queued":  make(map[string]map[string]string, len(queued)),
	}
	for account, txs := range pending {
		content["pending"][account.Hex()] = inspectTxs(txs)
	}
	for account, txs := range queued {
		content["queued"][account.Hex()] = inspectTxs(txs)
	}
	return content, nil
}

func inspectTxs(txs []types.Transaction) map[string]string {
	dump := make(map[string]string, len(txs))
	for _, txn := range txs {
		dump[strconv.FormatUint(txn.GetNonce(), 10)] = inspectTx(txn)
	}
	return dump
}

func inspectTx(txn types.Transaction) string {
	if frame, ok := txn.Unwrap().(*types.FrameTransaction); ok {
		// Each frame has its own target. Treating the nil top-level recipient
		// as contract creation would mislabel the transaction.
		return fmt.Sprintf("frame transaction: max fee %s wei", frame.Fees.MaxFee.Dec())
	}
	// For EIP-1559 transactions, Geth's Transaction.GasPrice reports the per-gas fee cap.
	if to := txn.GetTo(); to != nil {
		return fmt.Sprintf("%s: %s wei + %d gas × %s wei", to.Hex(), txn.GetValue().Dec(), txn.GetGasLimit(), txn.GetFeeCap().Dec())
	}
	return fmt.Sprintf("contract creation: %s wei + %d gas × %s wei", txn.GetValue().Dec(), txn.GetGasLimit(), txn.GetFeeCap().Dec())
}
