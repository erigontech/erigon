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
	"os"
	"path/filepath"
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
	dir := t.TempDir()
	body := []byte("a document a private chain would rather not advertise")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "doc.bin"), body, 0o644))

	mi, err := newMetaInfoFromFile(filepath.Join(dir, "doc.bin"), "doc.bin", false, 1<<14)
	require.NoError(t, err)
	require.NotEmpty(t, mi.AnnounceList)
	openHash := mi.HashInfoBytes()

	tf := NewAtomicTorrentFS(dir)
	tf.announce = nil
	created, err := tf.Create("doc.bin", mi)
	require.NoError(t, err)
	require.True(t, created)

	private, err := metainfo.LoadFromFile(filepath.Join(dir, "doc.bin.torrent"))
	require.NoError(t, err)
	require.Empty(t, private.AnnounceList)
	assert.Equal(t, openHash, private.HashInfoBytes())
}

// An open swarm keeps the public trackers, but a test fleet wants them off
// without losing the swarm's own: DisableTrackers is the torrent client's
// switch and stops every announce, including to a peer's tracker.
func TestPublicTrackers_WithheldWhenAskedOnAnOpenSwarm(t *testing.T) {
	assert.Nil(t, publicTrackersFor(&downloadercfg.Cfg{NoPublicTrackers: true}))
}
