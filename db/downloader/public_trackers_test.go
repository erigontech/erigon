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
	"bytes"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// A closed swarm must not announce to a tracker it does not run: the announce
// tells whoever does run it every info-hash this node holds, and on a private
// chain those name its state. It is the same disclosure that keeps the DHT
// off, and the swarm still finds its own trackers from its peers' records.
func TestPublicTrackers_NoneOnAClosedSwarm(t *testing.T) {
	assert.Nil(t, publicTrackersFor(&downloadercfg.Cfg{SwarmAuth: true}))
}

func TestPublicTrackers_TheDefaultsOnAnOpenSwarm(t *testing.T) {
	assert.Equal(t, Trackers, publicTrackersFor(&downloadercfg.Cfg{}))
	assert.Equal(t, Trackers, publicTrackersFor(nil))
}

// The announce list sits outside the info dict, so taking the trackers away
// must not rename a torrent — a renamed one would be a different file to
// every pin, manifest and peer that already names it.
func TestPublicTrackers_DoNotChangeTheInfoHash(t *testing.T) {
	body := []byte("a document a private chain would rather not advertise")
	pieces, err := metainfo.GeneratePieces(bytes.NewReader(body), 1<<14, nil)
	require.NoError(t, err)
	info := &metainfo.Info{Name: "doc.bin", Length: int64(len(body)), PieceLength: 1 << 14, Pieces: pieces}
	open, err := CreateMetaInfo(info, nil, Trackers)
	require.NoError(t, err)
	private, err := CreateMetaInfo(info, nil, nil)
	require.NoError(t, err)

	require.NotEmpty(t, open.AnnounceList)
	require.Empty(t, private.AnnounceList)
	assert.Equal(t, open.HashInfoBytes(), private.HashInfoBytes())
}

// An open swarm keeps the public trackers, but a test fleet wants them off
// without losing the swarm's own: DisableTrackers is the torrent client's
// switch and stops every announce, including to a peer's tracker.
func TestPublicTrackers_WithheldWhenAskedOnAnOpenSwarm(t *testing.T) {
	assert.Nil(t, publicTrackersFor(&downloadercfg.Cfg{NoPublicTrackers: true}))
}
