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
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
)

// pausedServer is a filter stream whose server stops reading: a request with an ack waits for
// resume, a request without one stays in the queue of the stream.
type pausedServer[R interface{ GetAck() bool }] struct {
	paused atomic.Bool
	resume chan struct{}
	sent   atomic.Int32
	last   atomic.Pointer[R]
}

func newPausedServer[R interface{ GetAck() bool }]() *pausedServer[R] {
	return &pausedServer[R]{resume: make(chan struct{})}
}

func (s *pausedServer[R]) send(req R) error {
	if s.paused.Load() {
		s.sent.Add(1)
		if req.GetAck() {
			<-s.resume
		}
	}
	s.last.Store(&req)
	return nil
}

// testRemovalsShareUpdates removes filters while the server does not read, and checks how many updates wait for it.
func testRemovalsShareUpdates[R interface{ GetAck() bool }](t *testing.T, server *pausedServer[R], removals []func() bool) {
	server.paused.Store(true)
	require.True(t, removals[0]())
	synctest.Wait() // the first update now waits for its ack
	for _, remove := range removals[1:] {
		require.True(t, remove())
	}
	require.EqualValues(t, 1, server.sent.Load(), "updates that wait for the server")

	close(server.resume)
	synctest.Wait()
	require.EqualValues(t, 2, server.sent.Load(), "updates for all removals")
}

func TestLogsRemovalsShareRemoteUpdates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTestFilters(t)
		server := newPausedServer[*remoteproto.LogsFilterRequest]()
		f.logsRequestor.Store(server.send)
		var removals []func() bool
		for i := range 100 {
			_, id, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{{byte(i)}}}, ProtocolHTTP)
			require.NoError(t, err)
			removals = append(removals, func() bool { return f.UnsubscribeLogs(id) })
		}
		testRemovalsShareUpdates(t, server, removals)
		require.Empty(t, (*server.last.Load()).Addresses)
	})
}

func TestReceiptsRemovalsShareRemoteUpdates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTestFilters(t)
		server := newPausedServer[*remoteproto.ReceiptsFilterRequest]()
		f.receiptsRequestor.Store(server.send)
		var removals []func() bool
		for i := range 100 {
			_, id, err := f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{{byte(i)}}})
			require.NoError(t, err)
			removals = append(removals, func() bool { return f.UnsubscribeReceipts(id) })
		}
		testRemovalsShareUpdates(t, server, removals)
		require.Empty(t, (*server.last.Load()).TransactionHashes)
	})
}
