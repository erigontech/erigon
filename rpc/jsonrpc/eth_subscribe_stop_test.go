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
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// goneClientNotifier fails every notification, as the notifier of a client that left does.
type goneClientNotifier struct{ calls atomic.Int64 }

func (n *goneClientNotifier) CreateSubscription() *rpc.Subscription {
	return &rpc.Subscription{ID: "0x1"}
}

func (n *goneClientNotifier) Notify(rpc.ID, any) error {
	n.calls.Add(1)
	return errors.New("connection closed")
}

func (n *goneClientNotifier) Closed() <-chan any { return nil }

func TestSubscriptionStopsAtTheFirstFailedNotification(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events := make(chan int, 1000)
		for i := range cap(events) {
			events <- i
		}
		var unsubscribed atomic.Bool
		notifier := &goneClientNotifier{}
		_, err := subscribeRPC(rpc.ContextWithNotifier(t.Context(), notifier),
			func() (<-chan int, func(), error) {
				return events, func() { unsubscribed.Store(true) }, nil
			},
			func(emit func(payload any) error, item int) error { return emit(item) },
			"events channel was closed")
		require.NoError(t, err)

		synctest.Wait()
		stopped, left := unsubscribed.Load(), len(events)
		close(events) // lets the goroutine end when it did not stop by itself
		require.EqualValues(t, 1, notifier.calls.Load())
		require.True(t, stopped)
		require.Equal(t, cap(events)-1, left)
	})
}

func TestPendingTransactionsStopInsideAGroup(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, nil, nil, func() {}, log.Root(), nil)
		api := &APIImpl{BaseAPI: &BaseAPI{filters: ff}}
		notifier := &goneClientNotifier{}
		_, err := api.NewPendingTransactions(rpc.ContextWithNotifier(ctx, notifier), nil)
		require.NoError(t, err)

		var txn bytes.Buffer
		require.NoError(t, types.NewTransaction(0, common.Address{1}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil).MarshalBinary(&txn))
		ff.OnNewTx(&txpoolproto.OnAddReply{RplTxs: [][]byte{txn.Bytes(), txn.Bytes(), txn.Bytes()}})
		synctest.Wait()
		require.EqualValues(t, 1, notifier.calls.Load())
	})
}

func sendSyncingEvents(t *testing.T, notifier rpc.Notifier, count int) (warnings int) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	logger := log.New()
	records := make(chan *log.Record, 100)
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.ChannelHandler(records)))
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, nil, nil, func() {}, logger, nil)
	_, err := NewEthSyncingSubscriptionAPI(ff, logger).Syncing(rpc.ContextWithNotifier(ctx, notifier))
	require.NoError(t, err)

	for range count {
		ff.OnNewEvent(syncingSubscribeReply(t, &remoteproto.SyncingReply{Syncing: true, CurrentBlock: 100, LastNewBlockSeen: 200}))
		synctest.Wait()
	}
	return len(records)
}

func TestSyncingSubscriptionStopsAtTheFirstFailedNotification(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		notifier := &goneClientNotifier{}
		sendSyncingEvents(t, notifier, 3)
		require.EqualValues(t, 1, notifier.calls.Load())
	})
}

type badFirstEventNotifier struct{ goneClientNotifier }

func (n *badFirstEventNotifier) Notify(rpc.ID, any) error {
	switch n.calls.Add(1) {
	case 1:
		return rpc.ErrNotificationEncoding
	case 2:
		return nil
	default:
		return errors.New("connection closed")
	}
}

func TestSyncingSubscriptionSkipsAnEventItCannotEncode(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		notifier := &badFirstEventNotifier{}
		warnings := sendSyncingEvents(t, notifier, 3)
		require.EqualValues(t, 3, notifier.calls.Load())
		require.Equal(t, 2, warnings) // the skipped event and the failed send
	})
}

type eventsService struct{ events chan any }

func (s *eventsService) Events(ctx context.Context) (*rpc.Subscription, error) {
	return subscribeRPC(ctx,
		func() (<-chan any, func(), error) { return s.events, func() {}, nil },
		func(emit func(payload any) error, item any) error { return emit(item) },
		"events channel was closed")
}

func newEventsServer(t *testing.T) (*eventsService, *rpc.Server, log.Logger) {
	t.Helper()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := rpc.NewServer(1, false, false, true, logger, 0)
	t.Cleanup(server.Stop)
	service := &eventsService{events: make(chan any, 3)}
	require.NoError(t, server.RegisterName("work", service))
	return service, server, logger
}

func TestSubscriptionSkipsAnEventItCannotEncode(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, server, logger := newEventsServer(t)
		client := rpc.DialInProc(server, logger)
		defer client.Close()

		received := make(chan int, 3)
		sub, err := client.Subscribe(t.Context(), "work", received, "events")
		require.NoError(t, err)
		defer sub.Unsubscribe()

		service.events <- 1
		service.events <- func() {}
		service.events <- 3
		synctest.Wait()
		require.Len(t, received, 2)
		require.Equal(t, 1, <-received)
		require.Equal(t, 3, <-received)
	})
}

type pipeListener struct{ conns chan net.Conn }

func (l pipeListener) Accept() (net.Conn, error) {
	if conn, ok := <-l.conns; ok {
		return conn, nil
	}
	return nil, net.ErrClosed
}

func (l pipeListener) Close() error   { return nil }
func (l pipeListener) Addr() net.Addr { return &net.UnixAddr{} }

func TestSubscriptionEndsAfterAWriteError(t *testing.T) {
	t.Parallel()
	for name, size := range map[string]int{"small event": 100, "large event": 200_000} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, server, _ := newEventsServer(t)
				client, conn := net.Pipe()
				defer client.Close()
				listener := pipeListener{conns: make(chan net.Conn, 1)}
				listener.conns <- conn
				close(listener.conns)
				_ = server.ServeListener(listener)

				_, err := client.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"work_subscribe","params":["events"]}`))
				require.NoError(t, err)
				_, err = bufio.NewReader(client).ReadString('\n')
				require.NoError(t, err)

				service.events <- strings.Repeat("x", size)
				require.NoError(t, client.SetReadDeadline(time.Now().Add(time.Hour+time.Second)))
				time.Sleep(time.Hour)
				_, err = io.ReadAll(client)
				require.NoError(t, err, "the connection is still open")
			})
		})
	}
}
