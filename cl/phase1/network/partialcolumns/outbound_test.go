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
	metadata := []byte{1}
	require.Nil(t, o.reserve("a", metadata, 1), "no stream")
	o.open("a")
	require.NotNil(t, o.reserve("a", metadata, maxOutboundBytesPerPeer))
	require.Nil(t, o.reserve("a", []byte{1}, 1))
	o.remove("a", metadata)
	require.Zero(t, o.bytes)
	require.NotNil(t, o.reserve("a", metadata, maxOutboundBytesPerPeer))

	for id := 'b'; o.bytes < maxOutboundBytes; id++ {
		o.open(peer.ID(id))
		require.NotNil(t, o.reserve(peer.ID(id), metadata, maxOutboundBytesPerPeer))
	}
	o.open("z")
	require.NotNil(t, o.reserve("z", metadata, minOutboundBytesPerPeer), "slow peers do not stop the others")
	require.Nil(t, o.reserve("z", []byte{1}, 1), "limit of all peers")
	o.close("a")
	require.NotNil(t, o.reserve("z", []byte{1}, maxOutboundBytesPerPeer-minOutboundBytesPerPeer))
	require.Nil(t, o.reserve("z", []byte{1}, 1))
}

func TestOutboundReconnect(t *testing.T) {
	o := newOutbound()
	old, other := []byte{1}, []byte{1}
	o.open("other")
	require.NotNil(t, o.reserve("other", old, 5))
	o.open("a")
	stream := o.stream("a")
	require.NotNil(t, o.reserve("a", old, 100))
	o.close("a")
	require.Equal(t, 5, o.bytes)
	require.Nil(t, o.stream("a"))
	o.remove("a", old)
	require.Equal(t, 5, o.bytes)

	o.open("a")
	require.NotSame(t, stream, o.stream("a"))
	m := o.reserve("a", other, 10)
	o.remove("a", old) // of the old stream
	require.Equal(t, 15, o.bytes)
	require.False(t, m.writtenBefore(time.Now()))
	o.remove("a", other)
	require.Equal(t, 5, o.bytes)

	require.NotNil(t, o.reserve("a", other, 10))
	o.open("a")
	require.Equal(t, 5, o.bytes, "the earlier stream was not reported as closed")
}

func TestOutboundMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOutbound()
		o.open("a")
		metadata := [][]byte{{1}, {1}}
		first, second := o.reserve("a", metadata[0], 10), o.reserve("a", metadata[1], 5)
		o.remove("a", metadata[1])
		written := time.Now()
		require.Equal(t, 10, o.bytes)
		require.True(t, second.writtenBefore(written))
		require.False(t, second.writtenBefore(written.Add(-1)))
		require.False(t, first.writtenBefore(written), "still queued")

		time.Sleep(time.Second)
		o.remove("a", metadata[0])
		o.remove("a", metadata[1])
		require.Zero(t, o.bytes)
		require.True(t, first.writtenBefore(time.Now()))
		require.False(t, first.writtenBefore(written))
		require.True(t, second.writtenBefore(written), "the second time does not count")
	})
}

func TestOutboundClosesLostStreams(t *testing.T) {
	o := newOutbound()
	o.closeLost(func() []peer.ID { panic("no stream is open") })
	for _, id := range []peer.ID{"a", "b", "c"} {
		o.open(id)
		require.NotNil(t, o.reserve(id, []byte{1}, 10))
	}
	o.closeLost(func() []peer.ID {
		o.open("c") // the peer came back after pubsub listed the peers
		require.NotNil(t, o.reserve("c", []byte{1}, 5))
		return []peer.ID{"a", "d"}
	})
	require.NotNil(t, o.stream("a"))
	require.Nil(t, o.stream("b"))
	require.NotNil(t, o.stream("c"))
	require.Equal(t, 15, o.bytes)
}
