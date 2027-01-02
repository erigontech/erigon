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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
)

func newTestFilters(t *testing.T) *Filters {
	return New(t.Context(), DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), nil)
}

func backdateSub[T any](t *testing.T, sub Sub[T], age time.Duration) {
	t.Helper()
	cs, ok := sub.(*chan_sub[T])
	require.True(t, ok)
	cs.lock.Lock()
	cs.lastAccess = time.Now().Add(-age)
	cs.lock.Unlock()
}

func (ff *Filters) hasTrackedSub(id SubscriptionID) bool {
	_, ok := ff.trackedSubs.Get(id)
	return ok
}

func TestEvictStaleSubscriptionsRemovesIdleFilters(t *testing.T) {
	f := newTestFilters(t)

	headsCh, headsID, err := f.SubscribeNewHeads(8, ProtocolHTTP)
	require.NoError(t, err)
	txsCh, txsID, err := f.SubscribePendingTxs(8, ProtocolHTTP)
	require.NoError(t, err)
	logsCh, logsID, err := f.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolHTTP)
	require.NoError(t, err)

	headsSub, ok := f.headsSubs.Get(headsID)
	require.True(t, ok)
	backdateSub(t, headsSub, 2*time.Hour)
	txsSub, ok := f.pendingTxsSubs.Get(txsID)
	require.True(t, ok)
	backdateSub(t, txsSub, 2*time.Hour)
	logsFilter, ok := f.logsSubs.logsFilters.Get(logsID)
	require.True(t, ok)
	backdateSub(t, logsFilter.sender, 2*time.Hour)

	f.evictStaleSubscriptions(time.Hour)

	_, ok = f.headsSubs.Get(headsID)
	require.False(t, ok)
	_, ok = f.pendingTxsSubs.Get(txsID)
	require.False(t, ok)
	_, ok = f.logsSubs.logsFilters.Get(logsID)
	require.False(t, ok)
	require.False(t, f.hasTrackedSub(SubscriptionID(headsID)))
	require.False(t, f.hasTrackedSub(SubscriptionID(txsID)))
	require.False(t, f.hasTrackedSub(SubscriptionID(logsID)))

	_, open := <-headsCh
	require.False(t, open)
	_, open = <-txsCh
	require.False(t, open)
	_, open = <-logsCh
	require.False(t, open)
}

func TestTouchSubscriptionPreventsEviction(t *testing.T) {
	f := newTestFilters(t)

	_, touchedID, err := f.SubscribePendingTxs(8, ProtocolHTTP)
	require.NoError(t, err)
	_, idleID, err := f.SubscribePendingTxs(8, ProtocolHTTP)
	require.NoError(t, err)

	for _, id := range []PendingTxsSubID{touchedID, idleID} {
		sub, ok := f.pendingTxsSubs.Get(id)
		require.True(t, ok)
		backdateSub(t, sub, 2*time.Hour)
	}

	ft, ok := f.TouchSubscription(SubscriptionID(touchedID))
	require.True(t, ok)
	require.Equal(t, FilterTypePendingTxs, ft)
	f.evictStaleSubscriptions(time.Hour)

	_, ok = f.pendingTxsSubs.Get(touchedID)
	require.True(t, ok)
	_, ok = f.pendingTxsSubs.Get(idleID)
	require.False(t, ok)
}

func TestEvictStaleSubscriptionsSkipsWebSocketSubscriptions(t *testing.T) {
	f := newTestFilters(t)

	_, id, err := f.SubscribeNewHeads(8, ProtocolWS)
	require.NoError(t, err)

	f.evictStaleSubscriptions(time.Nanosecond)

	_, ok := f.headsSubs.Get(id)
	require.True(t, ok)
}

// A forwarding goroutine can drain channel-buffered items after its subscription is
// unsubscribed or evicted; such late writes must not recreate the per-filter store,
// which would be unreachable (reads are gated on the subscription) and leak forever.
func TestAddAfterUnsubscribeDoesNotOrphanStore(t *testing.T) {
	f := newTestFilters(t)

	t.Run("heads", func(t *testing.T) {
		_, id, err := f.SubscribeNewHeads(8, ProtocolHTTP)
		require.NoError(t, err)
		require.True(t, f.UnsubscribeHeads(id))
		require.False(t, f.hasTrackedSub(SubscriptionID(id)))
		f.AddPendingBlock(id, &types.Header{})
		_, ok := f.pendingHeadsStores.Get(id)
		require.False(t, ok)
	})
	t.Run("pendingTxs", func(t *testing.T) {
		_, id, err := f.SubscribePendingTxs(8, ProtocolHTTP)
		require.NoError(t, err)
		require.True(t, f.UnsubscribePendingTxs(id))
		require.False(t, f.hasTrackedSub(SubscriptionID(id)))
		f.AddPendingTxs(id, []types.Transaction{})
		_, ok := f.pendingTxsStores.Get(id)
		require.False(t, ok)
	})
	t.Run("logs", func(t *testing.T) {
		_, id, err := f.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolHTTP)
		require.NoError(t, err)
		require.True(t, f.UnsubscribeLogs(id))
		require.False(t, f.hasTrackedSub(SubscriptionID(id)))
		f.AddLogs(id, &types.Log{})
		_, ok := f.logsStores.Get(id)
		require.False(t, ok)
	})
}

func TestLogsEvictionBatchesRemoteFilterUpdate(t *testing.T) {
	synctest.Test(t, testLogsEvictionBatchesRemoteFilterUpdate)
}

func testLogsEvictionBatchesRemoteFilterUpdate(t *testing.T) {
	f := newTestFilters(t)

	var updates atomic.Int32
	f.logsRequestor.Store(func(*remoteproto.LogsFilterRequest) error {
		updates.Add(1)
		return nil
	})

	ids := make([]LogsSubID, 0, 3)
	for range 3 {
		_, id, err := f.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolHTTP)
		require.NoError(t, err)
		lf, ok := f.logsSubs.logsFilters.Get(id)
		require.True(t, ok)
		backdateSub(t, lf.sender, 2*time.Hour)
		ids = append(ids, id)
	}

	updates.Store(0) // SubscribeLogs issues its own updates; count only eviction's
	f.evictStaleSubscriptions(time.Hour)

	for _, id := range ids {
		_, ok := f.logsSubs.logsFilters.Get(id)
		require.False(t, ok)
	}
	synctest.Wait()
	require.EqualValues(t, 1, updates.Load())
}

func TestConcurrentTouchAndEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTestFilters(t)
		_, id, err := f.SubscribePendingTxs(8, ProtocolHTTP)
		require.NoError(t, err)

		const timeout = 50 * time.Millisecond
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 20 {
				time.Sleep(timeout / 2)
				f.TouchSubscription(SubscriptionID(id))
			}
		})
		wg.Go(func() {
			for range 20 {
				time.Sleep(timeout / 2)
				f.evictStaleSubscriptions(timeout)
			}
		})
		wg.Wait()
		_, ok := f.pendingTxsSubs.Get(id)
		require.True(t, ok)

		time.Sleep(2 * timeout)
		f.evictStaleSubscriptions(timeout)
		_, ok = f.pendingTxsSubs.Get(id)
		require.False(t, ok)
	})
}
