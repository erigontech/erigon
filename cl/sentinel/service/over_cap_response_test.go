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

package service

import (
	"io"
	"testing"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

// No valid response is longer than the cap of its request, so a longer one bans the peer, also below the peer
// limit. The server has no sentinel, so the ban panics.
func TestOverCapResponseBansThePeerBelowThePeerLimit(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, remote.Close()) })

	const maxResponseBytes = 100
	topic := communication.BeaconBlocksByRangeProtocolV2
	remote.SetStreamHandler(protocol.ID(topic), func(stream network.Stream) {
		defer stream.Close()
		_, _ = io.Copy(io.Discard, stream)
		_, _ = stream.Write(append([]byte{0}, make([]byte, 2*maxResponseBytes)...))
	})
	require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))

	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{handler: httpreqresp.NewRequestHandler(local)}}
	require.Panics(t, func() {
		_, _ = server.requestPeer(t.Context(), remote.ID(), &sentinelproto.RequestData{
			Data: []byte("request"), Topic: topic, MaxResponseBytes: maxResponseBytes,
		})
	})
}
