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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/p2p/enr"
)

// TestP2P_SwarmAuth_ReplicatesOverAnAuthenticatedSocket is the proof that the
// whole downloader works over a closed swarm, not just a bare torrent client:
// both nodes have had the client's own TCP and uTP sockets taken away, so
// every byte here crossed an authenticated QUIC connection that each side
// admitted by walking the other's grant to the development root.
//
// Refusal is covered where it is enforced, in node/components/swarmauth.
func TestP2P_SwarmAuth_ReplicatesOverAnAuthenticatedSocket(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.StreamHandler(os.Stderr, log.TerminalFormat()))

	archive := buildTargetArchive()
	seeder := harness.NewP2PNodeWithSwarmAuth(t, logger)

	expectedHashes := make(map[string][20]byte, len(archive))
	for _, f := range archive {
		content := fileContent(f.name)
		expectedHashes[f.name] = seeder.SeedFile(f.name, content, f.domain, f.fromStep, f.toStep)
	}

	v2 := seeder.PublishV2Manifest()
	_, btPort := seeder.LocalTorrentAddr()
	seeder.SetDevP2PENREntry(enr.Manifest{InfoHash: v2, DomainSteps: 512, MergeDepth: 512})
	seeder.SetDevP2PENREntry(enr.BT(btPort))

	leecher := harness.NewP2PNodeWithSwarmAuth(t, logger)
	require.NotEqual(t, seeder.SwarmSocketAddr(), leecher.SwarmSocketAddr())
	leecher.AddSeederPeer(seeder)

	var (
		promotedCount atomic.Int32
		dlFailed      atomic.Int32
	)
	var promotedNames sync.Map
	require.NoError(t, leecher.Bus.Subscribe(func(e flow.TrustPromoted) {
		promotedCount.Add(1)
		promotedNames.Store(e.FileName, struct{}{})
	}))
	require.NoError(t, leecher.Bus.Subscribe(func(e flow.DownloadFailed) {
		dlFailed.Add(1)
		t.Logf("[diag] DownloadFailed file=%s reason=%s", e.FileName, e.Reason)
	}))

	leecher.AddDevP2PPeer(seeder.DevP2PSelf())

	expectedTotal := int32(len(archive))
	deadline := time.Now().Add(240 * time.Second)
	for promotedCount.Load() < expectedTotal || leecher.Orch.PendingCount() != 0 {
		if !time.Now().Before(deadline) {
			var missing []string
			for _, f := range archive {
				if _, ok := promotedNames.Load(f.name); !ok {
					missing = append(missing, f.name)
				}
			}
			t.Fatalf("timeout over an authenticated socket: promoted=%d/%d pending=%d failed=%d missing=%v",
				promotedCount.Load(), expectedTotal, leecher.Orch.PendingCount(), dlFailed.Load(), missing)
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Zero(t, dlFailed.Load())
}
