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

package swarmauth

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"
)

// torrentClient is a client whose only way in or out is the authenticated
// socket: the default TCP and uTP sockets are off, so an unauthorized peer
// has nothing left to connect to.
func torrentClient(t *testing.T, sock *Socket, dataDir string) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true

	cl, err := torrent.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { cl.Close() })
	cl.AddDialer(sock)
	cl.AddListener(sock)
	return cl
}

func sampleTorrent(t *testing.T, dir string) (*metainfo.MetaInfo, []byte) {
	t.Helper()
	body := make([]byte, 512*1024)
	_, err := rand.Read(body)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "payload.bin"), body, 0o600))

	info := metainfo.Info{Name: "payload.bin", Length: int64(len(body)), PieceLength: 1 << 16}
	info.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(body), info.PieceLength, nil)
	require.NoError(t, err)
	infoBytes, err := bencode.Marshal(info)
	require.NoError(t, err)
	return &metainfo.MetaInfo{InfoBytes: infoBytes, CreatedBy: "erigon"}, body
}

func TestTorrentClient_TransfersBetweenAdmittedMembers(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	seedSock := memberSocket(t, rootLog, rootSigner, rootDID)
	leechSock := memberSocket(t, rootLog, rootSigner, rootDID)

	seedDir, leechDir := t.TempDir(), t.TempDir()
	mi, want := sampleTorrent(t, seedDir)

	seeder := torrentClient(t, seedSock, seedDir)
	leecher := torrentClient(t, leechSock, leechDir)

	served, err := seeder.AddTorrent(mi)
	require.NoError(t, err)
	require.True(t, served.Complete().Bool())

	wanted, err := leecher.AddTorrent(mi)
	require.NoError(t, err)
	wanted.AddPeers([]torrent.PeerInfo{{Addr: seedSock.Addr(), Trusted: true}})
	wanted.DownloadAll()

	deadline := time.Now().Add(60 * time.Second)
	for !wanted.Complete().Bool() {
		require.True(t, time.Now().Before(deadline),
			"transfer stalled at %d of %d bytes", wanted.BytesCompleted(), wanted.Length())
		time.Sleep(50 * time.Millisecond)
	}

	got, err := os.ReadFile(filepath.Join(leechDir, "payload.bin"))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// The gate is the only thing standing between a stranger and a private
// fork's data, so this is the case that matters: the stranger knows the
// info-hash and the address, and still gets nothing.
func TestTorrentClient_ServesNothingToAStranger(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	strangerRootLog, _, strangerRootSigner := newRoot(t)

	seedSock := memberSocket(t, rootLog, rootSigner, rootDID)
	strangerSock := memberSocket(t, strangerRootLog, strangerRootSigner, rootDID)

	seedDir, strangerDir := t.TempDir(), t.TempDir()
	mi, _ := sampleTorrent(t, seedDir)

	seeder := torrentClient(t, seedSock, seedDir)
	stranger := torrentClient(t, strangerSock, strangerDir)

	served, err := seeder.AddTorrent(mi)
	require.NoError(t, err)
	require.True(t, served.Complete().Bool())

	wanted, err := stranger.AddTorrent(mi)
	require.NoError(t, err)
	wanted.AddPeers([]torrent.PeerInfo{{Addr: seedSock.Addr(), Trusted: true}})
	wanted.DownloadAll()

	time.Sleep(3 * time.Second)
	require.Zero(t, wanted.BytesCompleted(), "a refused peer received data")
}
