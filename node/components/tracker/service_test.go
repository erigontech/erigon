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

package tracker

import (
	"context"
	"testing"
	"time"

	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Port is what goes in the ENR, so it has to be the port actually bound —
// asking for 0 and advertising 0 would point peers at nothing.
func TestService_ReportsThePortItBound(t *testing.T) {
	svc, err := Start(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, svc.Close()) })

	assert.NotZero(t, svc.Port())
	assert.LessOrEqual(t, svc.Port(), 65535)
}

func TestService_ServesAnnouncesOnThatPort(t *testing.T) {
	svc, err := Start(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, svc.Close()) })

	announceTo(t, svc.AnnounceURL(), 0, 42069, shared.Started)

	res := svc.Registry().GetPeers(context.Background(), docA, trackerServer.GetPeersOpts{}, addr("198.51.100.1:1"))
	require.NoError(t, res.Err)
	require.Len(t, res.Peers, 1)
	assert.Equal(t, uint16(42069), res.Peers[0].AnnounceAddr.Port())
}

// Shutdown runs from more than one path, so closing twice must not panic or
// report a failure the caller has to filter.
func TestService_CloseIsIdempotent(t *testing.T) {
	svc, err := Start(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, svc.Close())
	require.NoError(t, svc.Close())
	assert.Zero(t, svc.Port(), "a closed tracker must not keep advertising a port")
}

func TestService_RefusesAnUnusableAddress(t *testing.T) {
	_, err := Start(context.Background(), "not-an-address")
	require.Error(t, err)
}

// The context stops it too, since that is how the node's shutdown arrives.
func TestService_StopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	svc, err := Start(ctx, "127.0.0.1:0")
	require.NoError(t, err)
	cancel()

	require.Eventually(t, func() bool { return svc.Port() == 0 }, 5*time.Second, 20*time.Millisecond)
	assert.NoError(t, svc.Close())
}
