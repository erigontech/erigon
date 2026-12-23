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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A declaration is admitted against the tips of the offer that carried it. The
// tips move, so the same question asked later can answer differently - and the
// node has to be able to ask it, or a range that fell below its floor stays
// declared for ever.
func TestUnwantedReAsksTheNarrowingAgainstTheCurrentOffer(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())

	var refuse atomic.Bool
	require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry, offer Offer) bool {
		return !refuse.Load()
	}))
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	file := &snapshot.FileEntry{
		Domain: testDomain, FromStep: 0, ToStep: 256,
		Name: "v1.0-accounts.0-256.kv",
	}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-1",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {file}},
	})
	waitUntil(t, func() bool { return len(o.Unwanted([]string{file.Name})) == 0 }, 2*time.Second,
		"a claimed name the narrowing admits is still wanted")

	refuse.Store(true)
	require.Equal(t, []string{file.Name}, o.Unwanted([]string{file.Name}),
		"the narrowing refuses it now, so the node no longer wants it")
}

// A name no peer claims says nothing about retention - it may be one the node
// declared itself. Reading silence as a refusal would withdraw it.
func TestUnwantedKeepsANameNoPeerClaims(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	require.NoError(t, o.SetWanted(func(e *snapshot.FileEntry, offer Offer) bool { return false }))
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	require.Empty(t, o.Unwanted([]string{"v1.0-accounts.0-256.kv"}),
		"a name outside every offer is not withdrawn")
}
