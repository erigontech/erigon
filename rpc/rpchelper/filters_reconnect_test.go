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
	"io"
	"sync"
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

// streamRequests records the filter requests sent on each stream.
type streamRequests[T any] struct {
	mu      sync.Mutex
	streams [][]T
}

func (s *streamRequests[T]) open() func(T) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := len(s.streams)
	s.streams = append(s.streams, nil)
	return func(req T) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.streams[i] = append(s.streams[i], req)
		return nil
	}
}

func (s *streamRequests[T]) last() (int, []T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams), s.streams[len(s.streams)-1]
}

// reconnectingBackend serves log and receipt streams that each end on a send to end.
type reconnectingBackend struct {
	ApiBackend
	logs     streamRequests[*remoteproto.LogsFilterRequest]
	receipts streamRequests[*remoteproto.ReceiptsFilterRequest]
	end      chan struct{}
}

func (b *reconnectingBackend) Subscribe(ctx context.Context, _ func(*remoteproto.SubscribeReply)) error {
	<-ctx.Done()
	return ctx.Err()
}

func (b *reconnectingBackend) SubscribeLogs(ctx context.Context, _ func(*remoteproto.SubscribeLogsReply), onReady func(func(*remoteproto.LogsFilterRequest) error)) error {
	onReady(b.logs.open())
	return b.wait(ctx)
}

func (b *reconnectingBackend) SubscribeReceipts(ctx context.Context, _ func(*remoteproto.SubscribeReceiptsReply), onReady func(func(*remoteproto.ReceiptsFilterRequest) error)) error {
	onReady(b.receipts.open())
	return b.wait(ctx)
}

func (b *reconnectingBackend) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.end:
		return io.EOF
	}
}

// A new stream starts with an empty filter on the server, so a reconnect must send the current filters again.
func TestReconnectedStreamsGetTheCurrentFilters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &reconnectingBackend{end: make(chan struct{})}
		f := New(t.Context(), DefaultFiltersConfig, backend, nil, nil, func() {}, log.New(), nil)
		synctest.Wait()
		addr, txHash := common.Address{1}, common.Hash{2}
		_, _, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{addr}}, ProtocolWS)
		require.NoError(t, err)
		_, _, err = f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{txHash}})
		require.NoError(t, err)

		backend.end <- struct{}{}
		backend.end <- struct{}{}
		time.Sleep(4 * time.Second) // both loops back off before they reconnect
		synctest.Wait()

		n, logsReqs := backend.logs.last()
		require.Equal(t, 2, n)
		require.NotEmpty(t, logsReqs, "the reconnected logs stream got no filter")
		require.Equal(t, []common.Address{addr}, addresses(logsReqs[len(logsReqs)-1]))
		n, receiptsReqs := backend.receipts.last()
		require.Equal(t, 2, n)
		require.NotEmpty(t, receiptsReqs, "the reconnected receipts stream got no filter")
		hashes := receiptsReqs[len(receiptsReqs)-1].TransactionHashes
		require.Len(t, hashes, 1)
		require.Equal(t, txHash, common.Hash(gointerfaces.ConvertH256ToHash(hashes[0])))
	})
}

func addresses(req *remoteproto.LogsFilterRequest) []common.Address {
	out := make([]common.Address, 0, len(req.Addresses))
	for _, a := range req.Addresses {
		out = append(out, gointerfaces.ConvertH160toAddress(a))
	}
	return out
}
