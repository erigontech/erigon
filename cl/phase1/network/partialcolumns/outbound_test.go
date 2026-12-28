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

package partialcolumns

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

func TestOutboundLimits(t *testing.T) {
	o := newOutbound()
	require.False(t, o.reserve("a", 1), "no stream")
	o.open("a")
	require.True(t, o.reserve("a", maxOutboundBytesPerPeer))
	require.False(t, o.reserve("a", 1))
	o.release("a", 1)
	require.True(t, o.reserve("a", 1))

	for id := 'b'; o.bytes < maxOutboundBytes; id++ {
		o.open(peer.ID(id))
		require.True(t, o.reserve(peer.ID(id), maxOutboundBytesPerPeer))
	}
	o.open("z")
	require.False(t, o.reserve("z", 1), "limit of all peers")
	o.close("a")
	require.True(t, o.reserve("z", maxOutboundBytesPerPeer))
}

func TestOutboundReconnect(t *testing.T) {
	o := newOutbound()
	o.open("other")
	require.True(t, o.reserve("other", 5))
	o.open("a")
	stream := o.stream("a")
	require.True(t, o.reserve("a", 100))
	o.close("a")
	require.Equal(t, 5, o.bytes)
	require.Nil(t, o.stream("a"))
	o.written("a", 100)
	require.Equal(t, 5, o.bytes)

	o.open("a")
	require.NotSame(t, stream, o.stream("a"))
	require.True(t, o.reserve("a", 10))
	o.written("a", 100) // of the old stream
	require.Equal(t, 5, o.bytes, "the cells of other peers still count")
	o.written("a", 10)
	require.Equal(t, 5, o.bytes)

	require.True(t, o.reserve("a", 10))
	o.open("a")
	require.Equal(t, 5, o.bytes, "the earlier stream was not reported as closed")
}

func TestOutboundIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOutbound()
		_, idle := o.idle("a")
		require.False(t, idle, "no stream")
		o.open("a")
		since, idle := o.idle("a")
		require.True(t, idle)
		require.Zero(t, since)

		require.True(t, o.reserve("a", 10))
		require.True(t, o.reserve("a", 5))
		o.written("a", 10)
		_, idle = o.idle("a")
		require.False(t, idle)
		time.Sleep(time.Second)
		o.written("a", 5)
		want := time.Now()
		time.Sleep(time.Second)
		require.True(t, o.reserve("a", 5))
		o.release("a", 5)
		since, idle = o.idle("a")
		require.True(t, idle)
		require.Equal(t, want, since, "cells that were not sent do not count")
	})
}
