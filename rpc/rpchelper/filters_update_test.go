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
	"errors"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces"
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
	require.True(t, (*server.last.Load()).GetAck(), "the update asks for an ack")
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

// testLostAckKeepsLaterRemovals removes the first two of three filters. The ack of the first removal's update
// never comes, and the second removal arrives while that update waits.
func testLostAckKeepsLaterRemovals[R interface{ GetAck() bool }](t *testing.T, requestor *atomic.Value, removals []func() bool, left func(R) int) {
	lost, last, sent := make(chan struct{}), atomic.Pointer[R]{}, atomic.Int32{}
	requestor.Store(func(req R) error {
		last.Store(&req)
		if sent.Add(1) == 1 && req.GetAck() {
			<-lost
			return errors.New("no ack")
		}
		return nil
	})
	require.True(t, removals[0]())
	synctest.Wait()
	require.True(t, removals[1]())
	close(lost)
	synctest.Wait()
	require.EqualValues(t, 2, sent.Load())
	require.Equal(t, 1, left(*last.Load()))
}

func TestLogsRemovalAfterLostAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTestFilters(t)
		var removals []func() bool
		for i := range 3 {
			_, id, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{{byte(i)}}}, ProtocolHTTP)
			require.NoError(t, err)
			removals = append(removals, func() bool { return f.UnsubscribeLogs(id) })
		}
		testLostAckKeepsLaterRemovals(t, &f.logsRequestor, removals, func(r *remoteproto.LogsFilterRequest) int { return len(r.Addresses) })
	})
}

func TestReceiptsRemovalAfterLostAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTestFilters(t)
		var removals []func() bool
		for i := range 3 {
			_, id, err := f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{{byte(i)}}})
			require.NoError(t, err)
			removals = append(removals, func() bool { return f.UnsubscribeReceipts(id) })
		}
		testLostAckKeepsLaterRemovals(t, &f.receiptsRequestor, removals, func(r *remoteproto.ReceiptsFilterRequest) int { return len(r.TransactionHashes) })
	})
}

// A logs stream that gets no ack must not hold back the receipts updates, and the other way round.
func TestLogsAndReceiptsUpdatesAreIndependent(t *testing.T) {
	for _, slow := range []string{"logs", "receipts"} {
		t.Run(slow, func(t *testing.T) {
			f := newTestFilters(t)
			var removeLogs, removeReceipts []func() bool
			for i := range 2 {
				_, logsID, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{{byte(i)}}}, ProtocolHTTP)
				require.NoError(t, err)
				_, receiptsID, err := f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{{byte(i)}}})
				require.NoError(t, err)
				removeLogs = append(removeLogs, func() bool { return f.UnsubscribeLogs(logsID) })
				removeReceipts = append(removeReceipts, func() bool { return f.UnsubscribeReceipts(receiptsID) })
			}
			resume := make(chan struct{})
			defer close(resume)
			sent := map[string]chan struct{}{"logs": make(chan struct{}, 4), "receipts": make(chan struct{}, 4)}
			send := func(kind string) error {
				sent[kind] <- struct{}{}
				if kind == slow {
					<-resume
				}
				return nil
			}
			f.logsRequestor.Store(func(*remoteproto.LogsFilterRequest) error { return send("logs") })
			f.receiptsRequestor.Store(func(*remoteproto.ReceiptsFilterRequest) error { return send("receipts") })
			waitSent := func(kind string) {
				select {
				case <-sent[kind]:
				case <-time.After(10 * time.Second):
					require.Fail(t, "no update", kind)
				}
			}
			blocked, free, other := removeLogs, removeReceipts, "receipts"
			if slow == "receipts" {
				blocked, free, other = removeReceipts, removeLogs, "logs"
			}
			require.True(t, blocked[0]())
			waitSent(slow)
			require.True(t, blocked[1]()) // stays queued
			require.True(t, free[0]())
			waitSent(other)
		})
	}
}

// The last request must hold exactly the filters that are left, however subscribes and removals interleave.
func TestConcurrentSubscribesAndRemovalsLeaveTheCurrentFilters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A sleep would stop the fake clock: the goroutines that wait for the mutex are not durably blocked.
		yield := func(most int) {
			for range rand.N(most) {
				runtime.Gosched()
			}
		}
		f := newTestFilters(t)
		var last atomic.Pointer[remoteproto.LogsFilterRequest]
		f.logsRequestor.Store(func(r *remoteproto.LogsFilterRequest) error {
			last.Store(r)
			yield(200)
			return nil
		})
		var ids [8]LogsSubID
		for round := range 50 {
			var want []common.Address
			for client, previous := range ids {
				address := common.Address{byte(client), byte(round)}
				want = append(want, address)
				go func() {
					_, id, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{address}}, ProtocolHTTP)
					assert.NoError(t, err)
					ids[client] = id
				}()
				if round > 0 {
					go func() {
						yield(3000)
						assert.True(t, f.UnsubscribeLogs(previous))
					}()
				}
			}
			synctest.Wait()
			var got []common.Address
			for _, address := range last.Load().Addresses {
				got = append(got, gointerfaces.ConvertH160toAddress(address))
			}
			require.ElementsMatch(t, want, got)
		}
	})
}
