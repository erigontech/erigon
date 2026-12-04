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
	"net"
	"os"
	"path/filepath"
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// What runs after a download reads the file's metainfo from disk to verify
// it, so a download is not finished until that metainfo is written.
func TestDownloadSnapshots_ReturnsWithTheMetainfoOnDisk(t *testing.T) {
	seederDir := t.TempDir()
	const name = "salt-state.txt"
	require.NoError(t, os.WriteFile(filepath.Join(seederDir, name), bytes.Repeat([]byte("salt"), 1024), 0o644))
	seeder, err := torrent.NewClient(func() *torrent.ClientConfig {
		cfg := newTestClientConfig(t, seederDir)
		cfg.Seed = true
		return cfg
	}())
	require.NoError(t, err)
	defer seeder.Close()
	mi := buildTestMetainfo(t, seederDir, name)
	seeded, err := seeder.AddTorrent(&mi)
	require.NoError(t, err)
	require.True(t, seeded.Complete().Bool())

	for i := range 10 {
		leecher := newLeecher(t)
		leecher.downloader.AddStaticPeer(torrent.PeerInfo{
			Addr:    &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: seeder.LocalPort()},
			Trusted: true,
		})
		require.NoError(t, leecher.downloader.DownloadSnapshots(t.Context(),
			[]preverifiedSnapshot{{InfoHash: mi.HashInfoBytes(), Name: name}}, "sidecar test"))
		require.FileExists(t, filepath.Join(leecher.dirs.Snap, name+".torrent"), "attempt %d", i)
	}
}

func newLeecher(t *testing.T) *downloaderTest {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	cfg, err := downloadercfg.New(t.Context(), dirs, "", log.LvlInfo, 0, 20, nil, "testnet", false,
		downloadercfg.NewCfgOpts{DisableTrackers: g.Some(true)})
	require.NoError(t, err)
	cfg.ClientConfig.DisableUTP = true
	d, err := New(t.Context(), cfg, log.New())
	require.NoError(t, err)
	t.Cleanup(func() {
		d.Close()
		_ = cfg.CloseTorrentLogFile()
	})
	return &downloaderTest{dirs: dirs, cfg: cfg, downloader: d}
}
