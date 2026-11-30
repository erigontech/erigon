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
	"bytes"
	"crypto/rand"
	"io"
	"sync/atomic"
	"testing"

	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

// overCapRequest sends one request whose remote peer answers with response, and returns the banned peers, the remote
// peer and the request error. The stub backend's MaxPeerCount is 1.
func overCapRequest(t *testing.T, response []byte, maxResponseBytes uint64, active int, lostDuplicate *atomic.Bool) ([]peer.ID, peer.ID, error) {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, remote.Close()) })

	topic := communication.BeaconBlocksByRangeProtocolV2
	remote.SetStreamHandler(protocol.ID(topic), func(stream network.Stream) {
		defer stream.Close()
		_, _ = io.Copy(io.Discard, stream)
		_, _ = stream.Write(response)
	})
	require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))

	var banned []peer.ID
	server := &SentinelServer{logger: log.Root(), peerRequestBackend: peerRequestBackendStub{
		handler: httpreqresp.NewRequestHandler(local), banned: &banned, active: active, lostDuplicate: lostDuplicate,
	}}
	_, err = server.requestPeer(t.Context(), remote.ID(), &sentinelproto.RequestData{
		Data: []byte("request"), Topic: topic, MaxResponseBytes: maxResponseBytes,
	})
	return banned, remote.ID(), err
}

// The cap of a request bounds its valid responses, so a longer response bans the peer, below the peer limit and at
// it, where a duplicate loss must not excuse it.
func TestOverCapResponseBansThePeer(t *testing.T) {
	const maxResponseBytes = 100
	tooLong := append([]byte{byte(httpreqresp.ResponseCodeSuccess)}, make([]byte, 2*maxResponseBytes)...)
	// A malformed error message (its length prefix says 10) whose random snappy frame is longer than the synthetic
	// cap. A valid error message has at most 256 bytes and cannot reach a real cap.
	var errorBody bytes.Buffer
	errorBody.WriteByte(byte(httpreqresp.ResponseCodeServerError))
	errorBody.WriteByte(10)
	w := snappy.NewBufferedWriter(&errorBody)
	message := make([]byte, 2*maxResponseBytes)
	_, _ = rand.Read(message)
	_, err := w.Write(message)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	for name, tc := range map[string]struct {
		response []byte
		active   int
	}{
		"success below the peer limit":                    {response: tooLong},
		"error below the peer limit":                      {response: errorBody.Bytes()},
		"success at the peer limit with a duplicate loss": {response: tooLong, active: 1},
	} {
		t.Run(name, func(t *testing.T) {
			lost := &atomic.Bool{}
			lost.Store(true)
			banned, remote, err := overCapRequest(t, tc.response, maxResponseBytes, tc.active, lost)
			require.ErrorIs(t, err, httpreqresp.ErrResponseTooLarge)
			require.Equal(t, []peer.ID{remote}, banned)
			require.True(t, lost.Load(), "a ban does not use up the duplicate loss")
		})
	}
}

// A multi-chunk request without a budget gets the single-object cap, which does not bound its valid responses, so
// a longer response does not ban the peer.
func TestOverCapResponseWithoutABudgetDoesNotBanThePeer(t *testing.T) {
	response := append([]byte{byte(httpreqresp.ResponseCodeSuccess)}, make([]byte, 2<<20)...)
	banned, _, err := overCapRequest(t, response, 0, 0, nil)
	require.ErrorIs(t, err, httpreqresp.ErrResponseTooLarge)
	require.Empty(t, banned)
}

func TestCapBoundsValidResponsesOnlyForTheCallersBudget(t *testing.T) {
	multiChunk := communication.BeaconBlocksByRangeProtocolV2
	ceiling := communication.MaxWireResponseBytes(int(clparams.MaxPayloadSize), httpreqresp.MaxResponseChunks)
	require.True(t, capBoundsValidResponses(multiChunk, 100))
	require.True(t, capBoundsValidResponses(multiChunk, ceiling))
	require.False(t, capBoundsValidResponses(multiChunk, 0), "no budget")
	require.False(t, capBoundsValidResponses(multiChunk, ceiling+1), "budget above the local ceiling")
	require.True(t, capBoundsValidResponses(communication.StatusProtocolV1, 0), "single object")
}
