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

package tracker

import (
	"context"
	"testing"
	"time"

	"github.com/anacrolix/torrent/tracker/udp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnections_AcceptsAnIDItIssued(t *testing.T) {
	c := NewConnections(time.Minute)
	require.NoError(t, c.Add(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7)))

	ok, err := c.Check(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7))
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestConnections_RefusesAnIDItNeverIssued(t *testing.T) {
	c := NewConnections(time.Minute)
	ok, err := c.Check(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7))
	require.NoError(t, err)
	assert.False(t, ok)
}

// The id is bound to the address it was issued to. That binding is the whole
// point: without it a spoofed source address could announce, and the tracker
// becomes a reflector.
func TestConnections_RefusesAnIDFromAnotherAddress(t *testing.T) {
	c := NewConnections(time.Minute)
	require.NoError(t, c.Add(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7)))

	ok, err := c.Check(context.Background(), "198.51.100.1:51000", udp.ConnectionId(7))
	require.NoError(t, err)
	assert.False(t, ok, "an id issued to one address must not work from another")
}

func TestConnections_RefusesAnExpiredID(t *testing.T) {
	c := NewConnections(time.Minute)
	c.now = func() time.Time { return time.Unix(2000, 0) }
	require.NoError(t, c.Add(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7)))

	c.now = func() time.Time { return time.Unix(2000, 0).Add(61 * time.Second) }
	ok, err := c.Check(context.Background(), "203.0.113.7:51000", udp.ConnectionId(7))
	require.NoError(t, err)
	assert.False(t, ok)
}

// Issuing never stops, so the table has to shed what it can no longer accept
// or an open UDP port is an unbounded allocation.
func TestConnections_DoesNotGrowWithoutBound(t *testing.T) {
	c := NewConnections(time.Minute)
	c.now = func() time.Time { return time.Unix(3000, 0) }
	for i := range 100 {
		require.NoError(t, c.Add(context.Background(), "203.0.113.7:51000", udp.ConnectionId(i)))
	}
	assert.Equal(t, 100, c.Len())

	c.now = func() time.Time { return time.Unix(3000, 0).Add(2 * time.Minute) }
	require.NoError(t, c.Add(context.Background(), "198.51.100.1:1", udp.ConnectionId(999)))
	assert.Equal(t, 1, c.Len(), "expired ids must be shed, not merely refused")
}
