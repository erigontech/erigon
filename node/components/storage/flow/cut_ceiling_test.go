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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A cut disowns everything past its target: re-execution starts there and runs
// forward, so a peer's copy of that range is what this node is about to
// produce. The boundary question is a standing one — a disposition taken once
// at the cut says nothing about the manifest that arrives a minute later.
func TestWants_ARangeAboveTheCutIsNotFetched(t *testing.T) {
	o := NewWithStorage(newBusForTest(), &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.DisownAbove(4_305_803, 414)

	for _, c := range []struct {
		name  string
		entry *snapshot.FileEntry
		want  bool
	}{
		{"a state range the cut took", &snapshot.FileEntry{Domain: "accounts", Name: "v2.0-accounts.414-415.kv"}, false},
		{"a state range the cut left", &snapshot.FileEntry{Domain: "accounts", Name: "v2.0-accounts.412-413.kv"}, true},
		{"a block range the cut swept", &snapshot.FileEntry{Name: "v1.1-004310-004311-headers.seg"}, false},
		{"a block range below the cut", &snapshot.FileEntry{Name: "v1.1-004300-004301-headers.seg"}, true},
		{"the salt, which has no range", &snapshot.FileEntry{Name: "salt-state.txt"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, o.Wants(c.entry, Offer{}))
		})
	}
}

// The ceiling is the cut's, not a permanent refusal: once the node's own
// execution has reached past the target it holds the range again, and the
// ordinary coverage rules decide what it still needs.
func TestWants_TheCutCeilingLiftsOnceTheNodeProducesPastIt(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	o.DisownAbove(4_305_803, 414)
	above := &snapshot.FileEntry{Name: "v1.1-004310-004311-headers.seg"}
	require.False(t, o.Wants(above, Offer{}))

	bus.Publish(BlocksFlushed{FromBlock: 4_305_803, LatestBlock: 4_311_000})
	bus.WaitAsync()

	require.True(t, o.Wants(above, Offer{}),
		"the node has produced past the cut, so the range is its own again")
}

// A retention policy is a narrowing the operator chose; the cut's ceiling is a
// correctness bound. An archive node narrows nothing, which must not leave it
// fetching back what it just cut.
func TestWants_TheCutCeilingHoldsWithoutARetentionPolicy(t *testing.T) {
	o := NewWithStorage(newBusForTest(), &recordingStorage{inv: snapshot.NewInventory()}, logger())
	o.DisownAbove(4_305_803, 414)
	require.False(t, o.Wants(&snapshot.FileEntry{Name: "v2.0-accounts.414-415.kv"}, Offer{}))
}

// Unwanted re-asks the narrowing for names already declared. A cut moves the
// boundary under a name admitted before it, so the ceiling has to answer here
// too or the declaration stands for a range the node disowned.
func TestUnwanted_ReportsARangeTheCutDisowned(t *testing.T) {
	bus := newBusForTest()
	o := NewWithStorage(bus, &recordingStorage{inv: snapshot.NewInventory()}, logger())
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	above := &snapshot.FileEntry{Domain: testDomain, FromStep: 414, ToStep: 415, Name: "v2.0-accounts.414-415.kv"}
	below := &snapshot.FileEntry{Domain: testDomain, FromStep: 412, ToStep: 413, Name: "v2.0-accounts.412-413.kv"}
	bus.Publish(PeerManifestReceived{
		PeerID:  "peer-A",
		Domains: map[snapshot.Domain][]*snapshot.FileEntry{testDomain: {above, below}},
	})
	bus.WaitAsync()
	o.DisownAbove(4_305_803, 414)

	require.Equal(t, []string{above.Name},
		o.Unwanted([]string{above.Name, below.Name}))
}
