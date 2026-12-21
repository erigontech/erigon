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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc/filters"
)

func receiveLog(t *testing.T, ch <-chan *types.Log) *types.Log {
	t.Helper()
	select {
	case lg := <-ch:
		return lg
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a log")
		return nil
	}
}

func TestInProcessLogsReachSubscribersFromEvents(t *testing.T) {
	events := shards.NewEvents()
	ff := New(t.Context(), DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), events)

	addrA, addrB := common.Address{0xa}, common.Address{0xb}
	dapp, _, err := ff.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{addrA}}, ProtocolWS)
	require.NoError(t, err)
	indexer, _, err := ff.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolWS)
	require.NoError(t, err)

	other := &types.Log{Address: addrB, Topics: []common.Hash{{1}}, Index: 0}
	wanted := &types.Log{Address: addrA, Index: 1}
	events.OnLogs([]*notifications.LogNotification{
		{Log: other, BlockTimestamp: 5},
		{Log: wanted, BlockTimestamp: 7, Removed: true},
	})

	first, second := receiveLog(t, indexer), receiveLog(t, indexer)
	require.Equal(t, addrB, first.Address)
	require.Equal(t, addrA, second.Address)

	got := receiveLog(t, dapp)
	require.Equal(t, addrA, got.Address)
	require.True(t, got.Removed)
	require.NotNil(t, got.BlockTimestamp)
	require.EqualValues(t, 7, *got.BlockTimestamp)
	require.NotNil(t, got.Topics, "a log without topics must still encode them as an empty list")
	require.Same(t, got, second, "every subscriber shares one copy of the log")
	require.NotSame(t, wanted, got, "the cached receipt log must not be handed out")
	require.False(t, wanted.Removed)
	require.Nil(t, wanted.BlockTimestamp)
}

func TestInProcessLogSubscribersDriveEventsGate(t *testing.T) {
	events := shards.NewEvents()
	ff := New(t.Context(), DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), events)
	require.False(t, events.HasLogSubscriptions())

	_, id, err := ff.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{{0xa}}}, ProtocolWS)
	require.NoError(t, err)
	require.True(t, events.HasLogSubscriptions())

	require.True(t, ff.UnsubscribeLogs(id))
	require.False(t, events.HasLogSubscriptions())
}

// The backend server reports its gRPC subscribers through the same gate: an
// embedded daemon dropping its last filter must not hide them.
func TestInProcessLogSubscribersKeepRemoteGate(t *testing.T) {
	events := shards.NewEvents()
	ff := New(t.Context(), DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), events)
	events.EmptyLogSubscription(false)

	_, id, err := ff.SubscribeLogs(8, filters.FilterCriteria{}, ProtocolWS)
	require.NoError(t, err)
	require.True(t, ff.UnsubscribeLogs(id))
	require.True(t, events.HasLogSubscriptions())
}
