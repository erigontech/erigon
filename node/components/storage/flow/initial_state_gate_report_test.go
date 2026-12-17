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

package flow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// Every gate in tryFireInitialStateReady retries on the next inventory
// ChangeSet, so none of them ends on its own. The report is what lets the
// waiter tell a start that is working from one that has stopped, and it
// has to name the gate rather than merely say "not ready".
func TestTheGateReportNamesTheGateThatIsShut(t *testing.T) {
	t.Run("awaiting the bootstrap manifest", func(t *testing.T) {
		o := NewWithStorage(newBusForTest(), &recordingStorage{inv: snapshot.NewInventory()}, logger())
		o.MarkAwaitingBootstrap()
		require.Contains(t, o.InitialStateGateReport(), "awaitingBootstrap")
	})

	t.Run("a phase-1 file still pending", func(t *testing.T) {
		bus := newBusForTest()
		o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
		require.NoError(t, o.SetPostIndexed(func(context.Context) error { return nil }))
		require.NoError(t, o.Start(context.Background()))
		t.Cleanup(func() { _ = o.Close() })

		bus.Publish(PeerManifestReceived{
			PeerID: "peer-1",
			Domains: map[snapshot.Domain][]*snapshot.FileEntry{
				testDomain: {peerEntry("v1.0-accounts.0-256.kv", 0, 256)},
			},
		})
		require.Eventually(t, func() bool {
			return len(o.InitialStateGateReport()) > 0 &&
				o.InitialStateGateReport() != "(gate open)"
		}, 5*time.Second, 20*time.Millisecond, "the report must name the outstanding work")
		require.Contains(t, o.InitialStateGateReport(), "statePending")
	})

	t.Run("silent once the gate has fired", func(t *testing.T) {
		o := NewWithStorage(newBusForTest(), &recordingStorage{inv: snapshot.NewInventory()}, logger())
		o.fireInitialStateReady()
		require.Empty(t, o.InitialStateGateReport())
	})
}
