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
	require.Nil(t, o.reserve("a", 1), "no stream")
	o.open("a")
	require.NotNil(t, o.reserve("a", maxOutboundBytesPerPeer))
	require.Nil(t, o.reserve("a", 1))
	o.remove("a", 1)
	require.NotNil(t, o.reserve("a", 1))

	for id := 'b'; o.bytes < maxOutboundBytes; id++ {
		o.open(peer.ID(id))
		require.NotNil(t, o.reserve(peer.ID(id), maxOutboundBytesPerPeer))
	}
	o.open("z")
	require.Nil(t, o.reserve("z", 1), "limit of all peers")
	o.close("a")
	require.NotNil(t, o.reserve("z", maxOutboundBytesPerPeer))
}

func TestOutboundReconnect(t *testing.T) {
	o := newOutbound()
	o.open("other")
	require.NotNil(t, o.reserve("other", 5))
	o.open("a")
	stream := o.stream("a")
	require.NotNil(t, o.reserve("a", 100))
	o.close("a")
	require.Equal(t, 5, o.bytes)
	require.Nil(t, o.stream("a"))
	o.remove("a", 100)
	require.Equal(t, 5, o.bytes)

	o.open("a")
	require.NotSame(t, stream, o.stream("a"))
	require.NotNil(t, o.reserve("a", 10))
	o.remove("a", 100) // of the old stream
	require.Equal(t, 5, o.bytes, "the cells of other peers still count")
	o.remove("a", 10)
	require.Equal(t, 5, o.bytes)

	require.NotNil(t, o.reserve("a", 10))
	o.open("a")
	require.Equal(t, 5, o.bytes, "the earlier stream was not reported as closed")
}

func TestOutboundBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOutbound()
		o.open("a")
		first := o.reserve("a", 10)
		require.Same(t, first, o.reserve("a", 5))
		o.remove("a", 10)
		require.False(t, first.writtenBefore(time.Now()), "cells of the batch are still queued")
		time.Sleep(time.Second)
		o.remove("a", 5)
		written := time.Now()
		require.True(t, first.writtenBefore(written))
		require.False(t, first.writtenBefore(written.Add(-1)))

		time.Sleep(time.Second)
		second := o.reserve("a", 5)
		o.remove("a", 5)
		require.True(t, second.writtenBefore(time.Now()))
		require.False(t, second.writtenBefore(written))
		require.True(t, first.writtenBefore(written), "later cells do not change it")
	})
}

func TestOutboundClosesLostStreams(t *testing.T) {
	o := newOutbound()
	o.closeLost(func() []peer.ID { panic("no stream is open") })
	for _, id := range []peer.ID{"a", "b", "c"} {
		o.open(id)
		require.NotNil(t, o.reserve(id, 10))
	}
	o.closeLost(func() []peer.ID {
		o.open("c") // the peer came back after pubsub listed the peers
		require.NotNil(t, o.reserve("c", 5))
		return []peer.ID{"a", "d"}
	})
	require.NotNil(t, o.stream("a"))
	require.Nil(t, o.stream("b"))
	require.NotNil(t, o.stream("c"))
	require.Equal(t, 15, o.bytes)
}
