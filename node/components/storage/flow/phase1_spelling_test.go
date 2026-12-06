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
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A publisher whose producers disagree on spelling advertises one file under
// both its layout path and its bare basename. Phase 1 records both names and
// the lifecycle indexes one of them, so a gate that matches names exactly
// counts the other as never-indexed and holds InitialStateReady forever —
// leaving the consumer's head at 0 with no error in it.
func TestPostIndexed_GateIsNotHeldByASecondSpelling(t *testing.T) {
	bus := newBusForTest()
	inv := snapshot.NewInventory()
	storage := &recordingStorage{inv: inv}
	o := NewWithStorage(bus, storage, logger())

	require.NoError(t, o.SetPostIndexed(func(ctx context.Context) error { return nil }))

	var stateReadyFires atomic.Int32
	require.NoError(t, bus.Subscribe(func(e InitialStateReady) {
		stateReadyFires.Add(1)
	}))

	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	// A file already on disk takes the haveLocally branch, which matches
	// by basename, so both spellings of it reach the gate. Only the
	// spelling the lifecycle knows ever advances to Indexed.
	const name = "domain/v1.0-accounts.0-256.kv"
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Name: name, Domain: testDomain, FromStep: 0, ToStep: 256, Local: true,
		State: snapshot.LifecycleIndexed,
	}))

	bus.Publish(PeerManifestReceived{
		PeerID: "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {
			peerEntry(name, 0, 256),
			peerEntry(path.Base(name), 0, 256),
		}},
	})

	waitUntil(t, func() bool {
		return stateReadyFires.Load() == 1
	}, 2*time.Second, "InitialStateReady to fire once the file is Indexed under one spelling")
}
