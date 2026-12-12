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
	"strings"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// NewPendingTransactionFilter new transaction filter
func (api *APIImpl) NewPendingTransactionFilter(_ context.Context) (string, error) {
	if api.filters == nil {
		return "", rpc.ErrNotificationsUnsupported
	}
	txsCh, id, err := api.filters.SubscribePendingTxs(32, rpchelper.ProtocolHTTP)
	if err != nil {
		return "", err
	}
	go func() {
		for txs := range txsCh {
			api.filters.AddPendingTxs(id, txs)
		}
	}()
	return "0x" + string(id), nil
}

// NewBlockFilter implements eth_newBlockFilter. Creates a filter in the node, to notify when a new block arrives.
func (api *APIImpl) NewBlockFilter(_ context.Context) (string, error) {
	if api.filters == nil {
		return "", rpc.ErrNotificationsUnsupported
	}
	ch, id, err := api.filters.SubscribeNewHeads(32, rpchelper.ProtocolHTTP)
	if err != nil {
		return "", err
	}
	go func() {
		for block := range ch {
			api.filters.AddPendingBlock(id, block.Value)
		}
	}()
	return "0x" + string(id), nil
}

// NewFilter implements eth_newFilter. Creates an arbitrary filter object, based on filter options, to notify when the state changes (logs).
func (api *APIImpl) NewFilter(_ context.Context, crit filters.FilterCriteria) (string, error) {
	if api.filters == nil {
		return "", rpc.ErrNotificationsUnsupported
	}
	logs, id, err := api.filters.SubscribeLogs(256, crit, rpchelper.ProtocolHTTP)
	if err != nil {
		return "", err
	}
	go func() {
		for lg := range logs {
			api.filters.AddLogs(id, lg)
		}
	}()
	return "0x" + string(id), nil
}

// UninstallFilter new transaction filter
func (api *APIImpl) UninstallFilter(_ context.Context, index string) (isDeleted bool, err error) {
	if api.filters == nil {
		return false, rpc.ErrNotificationsUnsupported
	}
	// remove 0x
	cutIndex := strings.TrimPrefix(index, "0x")
	if ok := api.filters.UnsubscribeHeads(rpchelper.HeadsSubID(cutIndex)); ok {
		isDeleted = true
	}
	if ok := api.filters.UnsubscribePendingTxs(rpchelper.PendingTxsSubID(cutIndex)); ok {
		isDeleted = true
	}
	if ok := api.filters.UnsubscribeLogs(rpchelper.LogsSubID(cutIndex)); ok {
		isDeleted = true
	}
	return
}

// GetFilterChanges implements eth_getFilterChanges.
// Polling method for a previously created filter
// returns an array of logs, block headers, or pending transactions which have occurred since the last poll.
func (api *APIImpl) GetFilterChanges(_ context.Context, index string) ([]any, error) {
	if api.filters == nil {
		return nil, rpc.ErrNotificationsUnsupported
	}
	stub := make([]any, 0)
	// remove 0x
	cutIndex := strings.TrimPrefix(index, "0x")
	ft, ok := api.filters.TouchSubscription(rpchelper.SubscriptionID(cutIndex))
	if !ok {
		return nil, rpc.ErrFilterNotFound
	}
	switch ft {
	case rpchelper.FilterTypeHeads:
		if blocks, ok := api.filters.ReadPendingBlocks(rpchelper.HeadsSubID(cutIndex)); ok {
			hashes := make([]any, len(blocks))
			for i, v := range blocks {
				hashes[i] = v.Hash()
			}
			return hashes, nil
		}
	case rpchelper.FilterTypePendingTxs:
		if txs, ok := api.filters.ReadPendingTxs(rpchelper.PendingTxsSubID(cutIndex)); ok {
			for _, batch := range txs {
				for _, txn := range batch {
					stub = append(stub, txn.Hash())
				}
			}
		}
	case rpchelper.FilterTypeLogs:
		if logs, ok := api.filters.ReadLogs(rpchelper.LogsSubID(cutIndex)); ok {
			entries := make([]any, len(logs))
			for i, v := range logs {
				entries[i] = v
			}
			return entries, nil
		}
	}
	return stub, nil
}

// GetFilterLogs implements eth_getFilterLogs.
func (api *APIImpl) GetFilterLogs(ctx context.Context, index string) (types.Logs, error) {
	if api.filters == nil {
		return nil, rpc.ErrNotificationsUnsupported
	}
	cutIndex := strings.TrimPrefix(index, "0x")
	criteria, ok := api.filters.LogFilterCriteria(rpchelper.LogsSubID(cutIndex))
	if !ok {
		return nil, rpc.ErrFilterNotFound
	}
	res, err := api.GetLogs(ctx, criteria)
	if err != nil {
		return nil, err
	}
	return res.Logs, nil
}

// subscribeRPC runs the shared subscription skeleton: subscription creation and a
// goroutine that pumps items from the source channel into notify until the channel
// closes or the client goes away. Callers guard their own preconditions before calling.
// subscribe runs synchronously, before the subscription exists, so an item produced
// while the client is still receiving its subscription ID queues instead of being lost;
// it returns the item channel plus an unsubscribe func. notify receives an emit func
// that sends a payload to the client, logging on failure.
func subscribeRPC[T any](ctx context.Context, subscribe func() (<-chan T, func(), error), notify func(emit func(payload any), item T), closedWarn string) (*rpc.Subscription, error) {
	return subscribeRPCOrdered(ctx, subscribe, notify, closedWarn, nil, nil)
}

// subscribeRPCOrdered is subscribeRPC with before, run ahead of each notification batch, and
// after, run once the batch is written; item is the first of the batch.
func subscribeRPCOrdered[T any](ctx context.Context, subscribe func() (<-chan T, func(), error), notify func(emit func(payload any), item T), closedWarn string, before, after func(item T)) (*rpc.Subscription, error) {
	notifier, supported := rpc.NotifierFromContext(ctx)
	if !supported {
		return &rpc.Subscription{}, rpc.ErrNotificationsUnsupported
	}

	ch, unsubscribe, err := subscribe()
	if err != nil {
		return &rpc.Subscription{}, err
	}
	rpcSub := notifier.CreateSubscription()

	go func() {
		defer dbg.LogPanic()
		defer unsubscribe()

		emit := func(payload any) {
			if err := notifier.Notify(rpcSub.ID, payload); err != nil {
				log.Warn("[rpc] error while notifying subscription", "err", err)
			}
		}
		for {
			select {
			case item, ok := <-ch:
				if !ok {
					log.Warn(closedWarn)
					return
				}
				if before != nil {
					before(item)
				}
				err := rpc.CoalesceNotifications(notifier, func() {
					notify(emit, item)
					for range len(ch) {
						notify(emit, <-ch)
					}
				})
				if err != nil {
					log.Warn("[rpc] notification batch write failed, connection closed", "err", err)
				}
				if after != nil {
					after(item)
				}
			case <-rpcSub.Err():
				return
			}
		}
	}()

	return rpcSub, nil
}

type fastMarshaler interface {
	MarshalFastJSONTo(*jsonstream.Stream) error
}

// sharedJSON gives every remote subscriber the bytes of one encoding of the event, and an
// in-process one the value itself. V keeps the payload on the streaming encoder: a type
// without one does not compile here, instead of falling back to reflection at runtime.
type sharedJSON[T any, V fastMarshaler] struct {
	ev    *rpchelper.Shared[T]
	value func(T) V
}

func (s sharedJSON[T, V]) MarshalFastJSONTo(w *jsonstream.Stream) error {
	enc, err := s.ev.Encode(func(v T) ([]byte, error) { return jsonstream.Marshal(s.value(v)) })
	if err != nil {
		return err
	}
	w.WriteRawBytes(enc)
	return nil
}

func (s sharedJSON[T, V]) LocalValue() any { return s.value(s.ev.Value) }

func headerValue(h *types.Header) *types.Header { return h }

func subscribeReceiptsValue(rs []*remoteproto.SubscribeReceiptsReply) ethutils.RPCReceipts {
	out := make(ethutils.RPCReceipts, len(rs))
	for i, r := range rs {
		out[i] = ethutils.MarshalSubscribeReceipt(r)
	}
	return out
}

// NewHeads send a notification each time a new (header) block is appended to the chain.
func (api *APIImpl) NewHeads(ctx context.Context) (*rpc.Subscription, error) {
	if api.filters == nil {
		return &rpc.Subscription{}, rpc.ErrNotificationsUnsupported
	}
	notifier, _ := rpc.NotifierFromContext(ctx)
	return subscribeRPCOrdered(ctx,
		func() (<-chan *rpchelper.Shared[*types.Header], func(), error) {
			headers, id, err := api.filters.SubscribeNewHeads(32, rpchelper.ProtocolWS)
			if err != nil {
				return nil, nil, err
			}
			untrack := rpc.TrackHeads(notifier)
			return headers, func() { untrack(); api.filters.UnsubscribeHeads(id) }, nil
		},
		func(emit func(payload any), h *rpchelper.Shared[*types.Header]) {
			if h != nil && h.Value != nil {
				emit(sharedJSON[*types.Header, *types.Header]{h, headerValue})
			}
		},
		"[rpc] new heads channel was closed",
		nil,
		func(h *rpchelper.Shared[*types.Header]) {
			if h != nil && h.Value != nil {
				rpc.HeadWritten(notifier, h.Value.Number.Uint64())
			}
		})
}

// NewPendingTransactions send a notification each time when a transaction had added into mempool.
func (api *APIImpl) NewPendingTransactions(ctx context.Context, fullTx *bool) (*rpc.Subscription, error) {
	return api.subscribePendingTransactions(ctx, 256, fullTx != nil && *fullTx)
}

// NewPendingTransactionsWithBody send a notification each time when a transaction had added into mempool.
func (api *APIImpl) NewPendingTransactionsWithBody(ctx context.Context) (*rpc.Subscription, error) {
	return api.subscribePendingTransactions(ctx, 512, true)
}

func (api *APIImpl) subscribePendingTransactions(ctx context.Context, chanSize int, fullTx bool) (*rpc.Subscription, error) {
	if api.filters == nil {
		return &rpc.Subscription{}, rpc.ErrNotificationsUnsupported
	}
	return subscribeRPC(ctx,
		func() (<-chan []types.Transaction, func(), error) {
			txsCh, id, err := api.filters.SubscribePendingTxs(chanSize, rpchelper.ProtocolWS)
			if err != nil {
				return nil, nil, err
			}
			return txsCh, func() { api.filters.UnsubscribePendingTxs(id) }, nil
		},
		func(emit func(payload any), txs []types.Transaction) {
			for _, t := range txs {
				if t != nil {
					if fullTx {
						emit(newRPCPendingTransaction(t))
					} else {
						emit(t.Hash())
					}
				}
			}
		},
		"[rpc] new pending transactions channel was closed")
}

// Logs send a notification each time a new log appears.
func (api *APIImpl) Logs(ctx context.Context, crit filters.FilterCriteria) (*rpc.Subscription, error) {
	if api.filters == nil {
		return &rpc.Subscription{}, rpc.ErrNotificationsUnsupported
	}
	notifier, _ := rpc.NotifierFromContext(ctx)
	return subscribeRPCOrdered(ctx,
		func() (<-chan *types.Log, func(), error) {
			logs, id, err := api.filters.SubscribeLogs(api.SubscribeLogsChannelSize, crit, rpchelper.ProtocolWS)
			if err != nil {
				return nil, nil, err
			}
			return logs, func() { api.filters.UnsubscribeLogs(id) }, nil
		},
		func(emit func(payload any), h *types.Log) {
			if h != nil {
				emit(h)
			}
		},
		"[rpc] log channel was closed",
		func(h *types.Log) {
			if h != nil {
				rpc.WaitHead(notifier, uint64(h.BlockNumber), logsAfterHeadMaxWait)
			}
		},
		nil)
}

// TransactionReceipts sends one notification per block, with the block's receipts that match the filter.
func (api *APIImpl) TransactionReceipts(ctx context.Context, crit *filters.ReceiptsFilterCriteria) (*rpc.Subscription, error) {
	var criteria filters.ReceiptsFilterCriteria
	if crit != nil {
		criteria = *crit
	}
	if api.filters == nil {
		return &rpc.Subscription{}, rpc.ErrNotificationsUnsupported
	}
	return subscribeRPC(ctx,
		func() (<-chan *rpchelper.Shared[[]*remoteproto.SubscribeReceiptsReply], func(), error) {
			receipts, id, err := api.filters.SubscribeReceipts(api.SubscribeLogsChannelSize, criteria)
			if err != nil {
				return nil, nil, err
			}
			return receipts, func() { api.filters.UnsubscribeReceipts(id) }, nil
		},
		func(emit func(payload any), r *rpchelper.Shared[[]*remoteproto.SubscribeReceiptsReply]) {
			if r != nil && len(r.Value) > 0 {
				emit(sharedJSON[[]*remoteproto.SubscribeReceiptsReply, ethutils.RPCReceipts]{r, subscribeReceiptsValue})
			}
		},
		"[rpc] receipts channel was closed")
}

// logsAfterHeadMaxWait bounds how long the logs of a block wait for the head of the same
// connection, so a head dropped for an overloaded subscriber does not hold the logs back.
const logsAfterHeadMaxWait = 3 * time.Millisecond
