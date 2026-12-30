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

package rpchelper

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
)

// filterStream keeps the last filter request sent on its newest stream.
type filterStream[T any] struct {
	opened int
	last   T
}

// serve keeps a stream open until ctx ends or end gets a value. An ended stream rejects requests.
func (s *filterStream[T]) serve(ctx context.Context, end <-chan struct{}, onReady func(func(T) error)) error {
	var none T
	s.last = none
	s.opened++
	ended := false
	defer func() { ended = true }()
	onReady(func(req T) error {
		if ended {
			return io.EOF
		}
		s.last = req
		return nil
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-end:
		return io.EOF
	}
}

// reconnectingBackend serves log and receipt streams that each end on a send to end.
type reconnectingBackend struct {
	ApiBackend
	logs     filterStream[*remoteproto.LogsFilterRequest]
	receipts filterStream[*remoteproto.ReceiptsFilterRequest]
	end      chan struct{}
}

func (b *reconnectingBackend) Subscribe(ctx context.Context, _ func(*remoteproto.SubscribeReply)) error {
	<-ctx.Done()
	return ctx.Err()
}

func (b *reconnectingBackend) SubscribeLogs(ctx context.Context, _ func(*remoteproto.SubscribeLogsReply), onReady func(func(*remoteproto.LogsFilterRequest) error)) error {
	return b.logs.serve(ctx, b.end, onReady)
}

func (b *reconnectingBackend) SubscribeReceipts(ctx context.Context, _ func(*remoteproto.SubscribeReceiptsReply), onReady func(func(*remoteproto.ReceiptsFilterRequest) error)) error {
	return b.receipts.serve(ctx, b.end, onReady)
}

// A new stream starts with an empty filter on the server, so a reconnect must send the current
// filters again, with those added while no stream was open.
func TestReconnectedStreamsGetTheCurrentFilters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &reconnectingBackend{end: make(chan struct{})}
		f := New(t.Context(), DefaultFiltersConfig, backend, nil, nil, func() {}, log.New(), nil)
		synctest.Wait()
		subscribe := func(addr common.Address, txHash common.Hash) {
			_, _, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{addr}}, ProtocolWS)
			require.NoError(t, err)
			_, _, err = f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{txHash}})
			require.NoError(t, err)
		}
		subscribe(common.Address{1}, common.Hash{1})

		backend.end <- struct{}{}
		backend.end <- struct{}{}
		synctest.Wait()
		subscribe(common.Address{2}, common.Hash{2})
		time.Sleep(4 * time.Second) // both loops back off before they reconnect
		synctest.Wait()

		require.Equal(t, 2, backend.logs.opened)
		require.NotNil(t, backend.logs.last, "the reconnected logs stream got no filter")
		require.True(t, backend.logs.last.AllTopics)
		require.False(t, backend.logs.last.AllAddresses)
		var addrs []common.Address
		for _, a := range backend.logs.last.Addresses {
			addrs = append(addrs, gointerfaces.ConvertH160toAddress(a))
		}
		require.ElementsMatch(t, []common.Address{{1}, {2}}, addrs)

		require.Equal(t, 2, backend.receipts.opened)
		require.NotNil(t, backend.receipts.last, "the reconnected receipts stream got no filter")
		var hashes []common.Hash
		for _, h := range backend.receipts.last.TransactionHashes {
			hashes = append(hashes, gointerfaces.ConvertH256ToHash(h))
		}
		require.ElementsMatch(t, []common.Hash{{1}, {2}}, hashes)
	})
}

// The server may have applied the filter of a subscribe that failed, for example on a late ack.
func TestFailedSubscribeWithdrawsItsFilter(t *testing.T) {
	synctest.Test(t, testFailedSubscribeWithdrawsItsFilter)
}

func testFailedSubscribeWithdrawsItsFilter(t *testing.T) {
	f := newLimitedFilters(t, 0)
	failed := errors.New("no ack")
	var lastLogs *remoteproto.LogsFilterRequest
	f.logsRequestor.Store(func(r *remoteproto.LogsFilterRequest) error {
		lastLogs = r
		if r.Ack {
			return failed
		}
		return nil
	})
	var lastReceipts *remoteproto.ReceiptsFilterRequest
	f.receiptsRequestor.Store(func(r *remoteproto.ReceiptsFilterRequest) error {
		lastReceipts = r
		if r.Ack {
			return failed
		}
		return nil
	})

	_, _, err := f.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolWS)
	require.ErrorIs(t, err, failed)
	synctest.Wait()
	require.False(t, lastLogs.AllAddresses)
	_, _, err = f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{})
	require.ErrorIs(t, err, failed)
	synctest.Wait()
	require.False(t, lastReceipts.AllTransactions)
}
