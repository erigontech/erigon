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
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enr"
)

// TestP2P_PeerDialedAgainAfterAFailedFirstDial: the leecher's first dial to
// the only holder fails because the holder has not loaded the torrent yet. A
// torrent client uses an address once, so the download completes only if the
// node supplies its peers again.
func TestP2P_PeerDialedAgainAfterAFailedFirstDial(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.StreamHandler(os.Stderr, log.TerminalFormat()))

	seeder := harness.NewP2PNode(t, logger)
	leecher := harness.NewP2PNode(t, logger)

	fixtureName := "v1.0-accounts.0-2048.kv"
	fixtureHash := seeder.SeedFile(fixtureName, multiPieceFixtureBytes("redial", 2<<20), snapshot.DomainAccounts, 0, 2048)
	v2Hash := seeder.PublishV2Manifest()
	seeder.DownloaderCore().DropTorrentByName(fixtureName)

	_, btPort := seeder.LocalTorrentAddr()
	seeder.SetDevP2PENREntry(enr.Manifest{InfoHash: v2Hash, DomainSteps: 2048, MergeDepth: 2048})
	seeder.SetDevP2PENREntry(enr.BT(btPort))

	var promoted atomic.Int32
	require.NoError(t, leecher.Bus.Subscribe(func(flow.TrustPromoted) { promoted.Add(1) }))

	leecher.AddSeederPeer(seeder)
	leecher.AddDevP2PPeer(seeder.DevP2PSelf())

	var torrentSeen time.Time
	waitForP2P(t, func() bool {
		lt, ok := leecher.DownloaderCore().TorrentClient().Torrent(metainfo.Hash(fixtureHash))
		if !ok {
			return false
		}
		if torrentSeen.IsZero() {
			torrentSeen = time.Now()
		}
		s := lt.Stats()
		return time.Since(torrentSeen) > 2*time.Second && s.TotalPeers == 0 && s.HalfOpenPeers == 0 && s.ActivePeers == 0
	}, 30*time.Second, "leecher's first dial for the fixture failed and left it without peers")

	require.NoError(t, seeder.DownloaderCore().AddNewSeedableFile(t.Context(), fixtureName))

	waitForP2P(t, func() bool { return promoted.Load() >= 1 },
		30*time.Second, "leecher fetched the fixture from the seeder that loaded it after the first dial")
}
