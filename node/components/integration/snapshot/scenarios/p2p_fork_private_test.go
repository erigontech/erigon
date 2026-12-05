//go:build p2p_integration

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

package scenarios_test

import (
	"net"
	"testing"
	"time"

	anatorrent "github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
)

func fetchFrom(t *testing.T, from *harness.P2PNode, by *harness.P2PNode, h [20]byte, addr net.Addr) *anatorrent.Torrent {
	t.Helper()
	tor, _ := by.DownloaderCore().TorrentClient().AddTorrentInfoHash(metainfo.Hash(h))
	tor.AddPeers([]anatorrent.PeerInfo{{Addr: addr, Trusted: true}})
	go func() {
		select {
		case <-tor.GotInfo():
			tor.DownloadAll()
		case <-time.After(60 * time.Second):
		}
	}()
	return tor
}

func waitFetched(t *testing.T, tor *anatorrent.Torrent) {
	t.Helper()
	require.Eventually(t, func() bool {
		select {
		case <-tor.GotInfo():
			return tor.Complete().Bool()
		default:
			return false
		}
	}, 60*time.Second, 50*time.Millisecond)
}

// A fork node serves its parent's files to anyone and its own only to fork
// members, from one downloader.
func TestP2P_ForkPrivate_ParentFilesToAnyoneForkFilesToMembersOnly(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())

	public := dl.NewPublicSet(metainfo.Hash{})
	fork := harness.NewP2PNodeForkPrivate(t, logger, public.Private)
	parentFile := fork.SeedFile("v1.0-000000-000500-headers.seg", fileContent("parent"), "", 0, 500)
	forkFile := fork.SeedFile("v1.0-000500-001000-headers.seg", fileContent("fork"), "", 500, 1000)
	public.Add(parentFile)

	outsider := harness.NewP2PNode(t, logger)
	gotParent := fetchFrom(t, fork, outsider, parentFile, fork.PublicTCPAddr())
	gotFork := fetchFrom(t, fork, outsider, forkFile, fork.PublicTCPAddr())
	waitFetched(t, gotParent)
	time.Sleep(2 * time.Second)
	select {
	case <-gotFork.GotInfo():
		t.Fatal("an outsider learnt a private torrent's info")
	default:
	}
	require.Zero(t, gotFork.BytesCompleted(), "an outsider received a private torrent's data")

	member := harness.NewP2PNodeWithSwarmAuth(t, logger)
	memberAddr, err := net.ResolveUDPAddr("udp", fork.SwarmSocketAddr())
	require.NoError(t, err)
	waitFetched(t, fetchFrom(t, fork, member, forkFile, memberAddr))
}
