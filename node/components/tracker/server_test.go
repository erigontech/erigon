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
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent/tracker"
	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Brings the tracker up on a real UDP socket and announces to it with the
// library's own client, so the BEP 15 connect/announce handshake, the registry
// and the response encoding are all exercised rather than assumed.
func serveForTest(t *testing.T) (*Registry, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(ctx, "udp4", "127.0.0.1:0")
	require.NoError(t, err)

	registry := NewRegistry(time.Minute)
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, pc, registry, NewConnections(time.Minute)) }()
	t.Cleanup(func() {
		cancel()
		pc.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("tracker did not stop")
		}
	})
	return registry, "udp://" + pc.LocalAddr().String() + "/announce"
}

func announceTo(t *testing.T, url string, left int64, port uint16, event shared.AnnounceEvent) tracker.AnnounceResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	res, err := tracker.Announce{
		TrackerUrl: url,
		Request: tracker.AnnounceRequest{
			InfoHash: docA,
			Port:     port,
			Left:     left,
			Event:    event,
			NumWant:  -1,
		},
		Context: ctx,
	}.Do()
	require.NoError(t, err)
	return res
}

func TestServe_AnnounceOverUDPIsRecorded(t *testing.T) {
	registry, url := serveForTest(t)

	announceTo(t, url, 0, 42069, shared.Started)

	res := registry.GetPeers(context.Background(), docA, trackerServer.GetPeersOpts{}, addr("198.51.100.1:1"))
	require.NoError(t, res.Err)
	require.Len(t, res.Peers, 1)
	assert.Equal(t, uint16(42069), res.Peers[0].AnnounceAddr.Port())
}

// The second announcer must be told about the first: that is the one thing a
// tracker is for.
func TestServe_SecondAnnouncerLearnsTheFirst(t *testing.T) {
	_, url := serveForTest(t)

	announceTo(t, url, 0, 42069, shared.Started)
	res := announceTo(t, url, 500, 42070, shared.Started)

	ports := make([]uint16, 0, len(res.Peers))
	for _, p := range res.Peers {
		ports = append(ports, uint16(p.Port))
	}
	assert.Contains(t, ports, uint16(42069))
}

func TestServe_StoppedOverUDPRemovesThePeer(t *testing.T) {
	registry, url := serveForTest(t)

	announceTo(t, url, 0, 42069, shared.Started)
	announceTo(t, url, 0, 42069, shared.Stopped)

	res := registry.GetPeers(context.Background(), docA, trackerServer.GetPeersOpts{}, addr("198.51.100.1:1"))
	require.NoError(t, res.Err)
	assert.Empty(t, res.Peers)
}
