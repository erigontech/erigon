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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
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
			func(emit func(payload any), item int) {
				emit(item)
				emit(item)
			},
			"events channel was closed")
		require.NoError(t, err)

		synctest.Wait()
		stopped := unsubscribed.Load()
		close(events) // lets the goroutine end when it did not stop by itself
		require.EqualValues(t, 1, notifier.calls.Load())
		require.True(t, stopped)
	})
}

// sendSyncingEvents opens a syncing subscription on notifier and sends it count events.
func sendSyncingEvents(t *testing.T, notifier rpc.Notifier, count int) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, nil, nil, func() {}, logger, nil)
	_, err := NewEthSyncingSubscriptionAPI(ff, logger).Syncing(rpc.ContextWithNotifier(ctx, notifier))
	require.NoError(t, err)

	for range count {
		ff.OnNewEvent(syncingSubscribeReply(t, &remoteproto.SyncingReply{Syncing: true, CurrentBlock: 100, LastNewBlockSeen: 200}))
		synctest.Wait()
	}
}

func TestSyncingSubscriptionStopsAtTheFirstFailedNotification(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		notifier := &goneClientNotifier{}
		sendSyncingEvents(t, notifier, 3)
		require.EqualValues(t, 1, notifier.calls.Load())
	})
}

// badFirstEventNotifier cannot encode the first event, and its client leaves before the third.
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
		sendSyncingEvents(t, notifier, 3)
		require.EqualValues(t, 3, notifier.calls.Load())
	})
}

type eventsService struct{ events chan any }

func (s *eventsService) Events(ctx context.Context) (*rpc.Subscription, error) {
	return subscribeRPC(ctx,
		func() (<-chan any, func(), error) { return s.events, func() {}, nil },
		func(emit func(payload any), item any) { emit(item) },
		"events channel was closed")
}

func TestSubscriptionSkipsAnEventItCannotEncode(t *testing.T) {
	t.Parallel()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := rpc.NewServer(1, false, false, true, logger, 0)
	defer server.Stop()
	service := &eventsService{events: make(chan any, 3)}
	require.NoError(t, server.RegisterName("work", service))
	client := rpc.DialInProc(server, logger)
	defer client.Close()

	received := make(chan int, 3)
	sub, err := client.Subscribe(t.Context(), "work", received, "events")
	require.NoError(t, err)
	defer sub.Unsubscribe()

	service.events <- 1
	service.events <- func() {}
	service.events <- 3
	for _, want := range []int{1, 3} {
		select {
		case got := <-received:
			require.Equal(t, want, got)
		case <-time.After(5 * time.Second):
			t.Fatalf("event %d did not arrive", want)
		}
	}
}
