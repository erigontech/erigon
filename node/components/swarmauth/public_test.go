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
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// outsiderClient is an ordinary public BitTorrent client on TCP.
func outsiderClient(t *testing.T, dataDir string, obfuscation torrent.HeaderObfuscationPolicy) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.ListenHost = func(string) string { return "127.0.0.1" }
	cfg.ListenPort = 0
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true
	cfg.HeaderObfuscationPolicy = obfuscation
	cl, err := torrent.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { cl.Close() })
	return cl
}

// forkClient carries public torrents over a PublicTCP and nothing else.
func forkClient(t *testing.T, dataDir string, private func(metainfo.Hash) bool, obfuscation torrent.HeaderObfuscationPolicy) (*torrent.Client, *PublicTCP) {
	t.Helper()
	pub, err := ListenPublic(t.Context(), "127.0.0.1:0", private)
	require.NoError(t, err)
	t.Cleanup(func() { pub.Close() })

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true
	cfg.HeaderObfuscationPolicy = obfuscation
	cl, err := torrent.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { cl.Close() })
	cl.AddListener(pub)
	cl.AddDialer(pub)
	return cl, pub
}

func namedTorrent(t *testing.T, dir, name string) (*metainfo.MetaInfo, []byte) {
	t.Helper()
	body := make([]byte, 256*1024)
	_, err := rand.Read(body)
	require.NoError(t, err)
	file := name + ".bin"
	require.NoError(t, os.WriteFile(filepath.Join(dir, file), body, 0o600))

	info := metainfo.Info{Name: file, Length: int64(len(body)), PieceLength: 1 << 16}
	info.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(body), info.PieceLength, nil)
	require.NoError(t, err)
	infoBytes, err := bencode.Marshal(info)
	require.NoError(t, err)
	return &metainfo.MetaInfo{InfoBytes: infoBytes, CreatedBy: "erigon"}, body
}

func fetch(t *testing.T, cl *torrent.Client, mi *metainfo.MetaInfo, from net.Addr) *torrent.Torrent {
	t.Helper()
	tor, err := cl.AddTorrent(mi)
	require.NoError(t, err)
	tor.AddPeers([]torrent.PeerInfo{{Addr: from, Trusted: true}})
	tor.DownloadAll()
	return tor
}

func waitComplete(t *testing.T, tor *torrent.Torrent) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !tor.Complete().Bool() {
		require.True(t, time.Now().Before(deadline),
			"transfer stalled at %d of %d bytes", tor.BytesCompleted(), tor.Length())
		time.Sleep(50 * time.Millisecond)
	}
}

func onlyPrivate(h metainfo.Hash) func(metainfo.Hash) bool {
	return func(x metainfo.Hash) bool { return x == h }
}

// A fork node serves its parent's files to anyone, and its own to no one
// outside the fork, over the same socket.
func TestPublicTCP_ServesPublicTorrentsAndNoPrivateOne(t *testing.T) {
	forkDir, outsiderDir := t.TempDir(), t.TempDir()
	pubMI, pubBody := namedTorrent(t, forkDir, "parent")
	privMI, _ := namedTorrent(t, forkDir, "fork")

	fork, sock := forkClient(t, forkDir, onlyPrivate(privMI.HashInfoBytes()), downloadercfg.PlaintextHandshakes)
	for _, mi := range []*metainfo.MetaInfo{pubMI, privMI} {
		tor, err := fork.AddTorrent(mi)
		require.NoError(t, err)
		require.True(t, tor.Complete().Bool())
	}

	outsider := outsiderClient(t, outsiderDir, torrent.HeaderObfuscationPolicy{})
	gotPub := fetch(t, outsider, pubMI, sock.Addr())
	gotPriv := fetch(t, outsider, privMI, sock.Addr())

	waitComplete(t, gotPub)
	body, err := os.ReadFile(filepath.Join(outsiderDir, "parent.bin"))
	require.NoError(t, err)
	require.Equal(t, pubBody, body)

	time.Sleep(2 * time.Second)
	require.Zero(t, gotPriv.BytesCompleted(), "an outsider received a private torrent's data")
}

// BitTorrent is symmetric: a connection a fork node opens could be used to
// pull from it, so the node never opens one for a private torrent either.
func TestPublicTCP_NeverDialsOutForAPrivateTorrent(t *testing.T) {
	forkDir, outsiderDir := t.TempDir(), t.TempDir()
	privMI, _ := namedTorrent(t, outsiderDir, "fork")

	outsider := outsiderClient(t, outsiderDir, torrent.HeaderObfuscationPolicy{})
	seeded, err := outsider.AddTorrent(privMI)
	require.NoError(t, err)
	require.True(t, seeded.Complete().Bool())

	fork, _ := forkClient(t, forkDir, onlyPrivate(privMI.HashInfoBytes()), downloadercfg.PlaintextHandshakes)
	outsiderAddr := outsider.ListenAddrs()[0]
	got := fetch(t, fork, privMI, outsiderAddr)

	time.Sleep(3 * time.Second)
	require.Zero(t, got.BytesCompleted(), "a fork node fetched a private torrent from an outsider")
	require.Empty(t, seeded.PeerConns(), "the outsider learnt of a fork node asking for a private torrent")
}

// An encrypted handshake hides which torrent it is for, so the gate refuses
// it even when the client itself would accept one.
func TestPublicTCP_RefusesAHandshakeItCannotRead(t *testing.T) {
	forkDir, outsiderDir := t.TempDir(), t.TempDir()
	pubMI, _ := namedTorrent(t, forkDir, "parent")

	fork, sock := forkClient(t, forkDir, func(metainfo.Hash) bool { return false }, torrent.HeaderObfuscationPolicy{})
	tor, err := fork.AddTorrent(pubMI)
	require.NoError(t, err)
	require.True(t, tor.Complete().Bool())

	outsider := outsiderClient(t, outsiderDir, torrent.HeaderObfuscationPolicy{Preferred: true, RequirePreferred: true})
	got := fetch(t, outsider, pubMI, sock.Addr())

	time.Sleep(3 * time.Second)
	require.Zero(t, got.BytesCompleted(), "an unreadable handshake was let through")
}
