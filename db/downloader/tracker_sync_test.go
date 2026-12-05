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

package downloader

import (
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func trackerAnnounceURLs(t *testing.T, tor *torrent.Torrent) []string {
	t.Helper()
	var out []string
	for _, tier := range tor.Metainfo().AnnounceList {
		out = append(out, tier...)
	}
	return out
}

func nodeServingATracker(t *testing.T, lastIPByte byte, port uint16) *enode.Node {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	var r enr.Record
	r.Set(enr.IP([]byte{127, 0, 0, lastIPByte}))
	r.Set(enr.BT(42069))
	r.Set(enr.Tracker(port))
	require.NoError(t, enode.SignV4(&r, key))
	n, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	return n
}

// A node is used as one of the swarm's trackers only on a grant, and the
// announce reaches every torrent rather than waiting for the next one to be
// added. Announcing names every info-hash this node holds, so a peer that
// advertises a tracker without authority to run one is passed over.
func TestSyncAnnouncesToGrantedTrackersOnly(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	tor, _ := client.AddTorrentInfoHash([20]byte{7})

	granted := nodeServingATracker(t, 1, 42070)
	ungranted := nodeServingATracker(t, 2, 42071)
	source := &mockNodeSource{nodes: []*enode.Node{granted, ungranted}}

	m := NewTorrentPeerManager(client, func() NodeSource { return source }, log.New())
	m.trackerPermit = func() TrackerPermit {
		return func(id enode.ID) bool { return id == granted.ID() }
	}

	m.sync(t.Context())

	urls := trackerAnnounceURLs(t, tor)
	assert.Contains(t, urls, "udp://127.0.0.1:42070/announce")
	assert.NotContains(t, urls, "udp://127.0.0.2:42071/announce",
		"a peer with no tracker grant must not learn what we hold")
}

// Without a permit resolver there is no trust context, and a node that cannot
// tell who is asking announces to nobody.
func TestSyncAnnouncesToNoTrackerWithoutAPermit(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	tor, _ := client.AddTorrentInfoHash([20]byte{8})
	source := &mockNodeSource{nodes: []*enode.Node{nodeServingATracker(t, 1, 42070)}}

	m := NewTorrentPeerManager(client, func() NodeSource { return source }, log.New())
	m.sync(t.Context())

	assert.Empty(t, trackerAnnounceURLs(t, tor))
}
