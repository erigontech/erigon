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

package cidstore

import (
	"context"
	"crypto/rand"
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/require"
)

// liveClient is a torrent client on loopback with no tracker and no DHT: the
// peers under test are handed to each other directly, so the test proves the
// swarm path and not the discovery path.
func liveClient(t *testing.T, dataDir string) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.ListenPort = 0
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableUTP = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true

	cl, err := torrent.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { cl.Close() })
	return cl
}

func clientAddr(t *testing.T, cl *torrent.Client) torrent.PeerInfo {
	t.Helper()
	return torrent.PeerInfo{
		Addr:    &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: cl.LocalPort()},
		Trusted: true,
	}
}

// Publishing is registering: the publisher adds the torrent its own store
// describes, and a consumer that knows only the (cid, info-hash) pair pulls
// the metainfo from the swarm and then the bytes.
func TestTorrentSwarm_PublishThenFetchByInfoHashAlone(t *testing.T) {
	body := make([]byte, 2700)
	_, err := rand.Read(body)
	require.NoError(t, err)

	publisherStore, err := New(t.TempDir())
	require.NoError(t, err)
	id, err := publisherStore.Put(body)
	require.NoError(t, err)

	// A document lives at <dir>/<cid>, which is exactly where a single-file
	// torrent named by that cid belongs: the publisher seeds its store with
	// no copy.
	seeder := liveClient(t, publisherStore.Dir())

	publisher := TorrentSwarm{Client: seeder, Store: publisherStore}
	ref, err := publisher.Publish(id, nil)
	require.NoError(t, err)
	require.Equal(t, id, ref.CID)

	consumerStore, err := New(t.TempDir())
	require.NoError(t, err)
	consumer := TorrentSwarm{
		Client: liveClient(t, t.TempDir()),
		Store:  consumerStore,
		Peers:  []torrent.PeerInfo{clientAddr(t, seeder)},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	got, err := Fetch(ctx, consumerStore, consumer, ref)
	require.NoError(t, err)
	require.Equal(t, body, got)

	// Fetch verifies before it keeps, so the store now answers for itself.
	require.True(t, consumerStore.Has(id))
	kept, err := consumerStore.Get(id)
	require.NoError(t, err)
	require.Equal(t, body, kept)
}
