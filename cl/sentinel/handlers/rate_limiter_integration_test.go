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

package handlers

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common/ssz"
)

func connectedHosts(t *testing.T) (host.Host, host.Host) {
	t.Helper()
	server, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { server.Close() })
	client, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.NoError(t, client.Connect(t.Context(), peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}))
	return server, client
}

func sendPing(t *testing.T, client, server host.Host) byte {
	t.Helper()
	stream := openPing(t, client, server)
	defer func() {
		_, _ = io.ReadAll(stream)
		stream.Close()
	}()
	firstByte := make([]byte, 1)
	_, err := stream.Read(firstByte)
	require.NoError(t, err)
	return firstByte[0]
}

func openPing(t *testing.T, client, server host.Host) network.Stream {
	t.Helper()
	stream, err := client.NewStream(t.Context(), server.ID(), protocol.ID(communication.PingProtocolV1))
	require.NoError(t, err)
	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, &cltypes.Ping{Id: 1}))
	require.NoError(t, stream.CloseWrite())
	return stream
}

func TestPingRateLimit(t *testing.T) {
	ctx := t.Context()

	server, client := connectedHosts(t)

	beaconDB, indiciesDB := setupStore(t)
	ethClock := getEthClock(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)

	c := NewConsensusHandlers(
		ctx, beaconDB, indiciesDB, server,
		&clparams.NetworkConfig{}, testLocalNode(t), beaconCfg, ethClock,
		nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	// Ping burst = 2. First 2 should succeed.
	require.Equal(t, byte(SuccessfulResponsePrefix), sendPing(t, client, server), "ping 1 should succeed")
	require.Equal(t, byte(SuccessfulResponsePrefix), sendPing(t, client, server), "ping 2 should succeed")
	start := time.Now()
	setBucketTokens(t, c.rateLimiter, peerProtocolKey{client.ID().String(), communication.PingProtocolV1}, 0.9)
	require.Equal(t, byte(SuccessfulResponsePrefix), sendPing(t, client, server), "ping 3 should be served after a wait")
	require.Greater(t, time.Since(start), 100*time.Millisecond, "ping 3 must wait for its token")
}

func TestResetStreamsLeaveRoomForTheNextRequests(t *testing.T) {
	server, client := connectedHosts(t)
	beaconDB, indiciesDB := setupStore(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		t.Context(), beaconDB, indiciesDB, server,
		&clparams.NetworkConfig{}, testLocalNode(t), beaconCfg, getEthClock(t),
		nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
	)
	c.Start()
	key := peerProtocolKey{client.ID().String(), communication.PingProtocolV1}
	for range 2 {
		require.Equal(t, byte(SuccessfulResponsePrefix), sendPing(t, client, server))
	}

	setBucketTokens(t, c.rateLimiter, key, 0)
	openTwoPings := func(wantOpen int) []network.Stream {
		streams := []network.Stream{openPing(t, client, server), openPing(t, client, server)}
		require.Eventually(t, func() bool {
			c.rateLimiter.concurrencyMu.Lock()
			defer c.rateLimiter.concurrencyMu.Unlock()
			streams := c.rateLimiter.concurrency[key]
			return streams != nil && streams.count == wantOpen
		}, time.Second, time.Millisecond, "%d streams must wait for their tokens", wantOpen)
		return streams
	}
	for _, stream := range openTwoPings(2) {
		require.NoError(t, stream.Reset())
	}

	for _, stream := range openTwoPings(4) {
		code := make([]byte, 1)
		_, err := io.ReadFull(stream, code)
		require.NoError(t, err)
		require.Equal(t, byte(SuccessfulResponsePrefix), code[0])
	}
}

func TestBlocksByRangeRateLimit(t *testing.T) {
	ctx := t.Context()

	server, client := connectedHosts(t)

	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	populateDatabaseWithBlocks(t, store, tx, 100, 96)
	require.NoError(t, tx.Commit())

	ethClock := getEthClock(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)

	c := NewConsensusHandlers(
		ctx, store, indiciesDB, server,
		&clparams.NetworkConfig{}, nil, beaconCfg, ethClock,
		nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	requestAllBlocks := func() []byte {
		stream, err := client.NewStream(ctx, server.ID(), protocol.ID(communication.BeaconBlocksByRangeProtocolV2))
		require.NoError(t, err)
		defer stream.Close()
		require.NoError(t, stream.SetDeadline(time.Now().Add(20*time.Second)))
		require.NoError(t, ssz_snappy.EncodeAndWrite(stream, &cltypes.BeaconBlocksByRangeRequest{StartSlot: 100, Count: 96, Step: 1}))
		require.NoError(t, stream.CloseWrite())
		resp, err := io.ReadAll(stream)
		require.NoError(t, err)
		require.NotEmpty(t, resp)
		require.Equal(t, byte(SuccessfulResponsePrefix), resp[0], "a valid request over the rate limit must wait, not fail")
		return resp
	}

	first := requestAllBlocks()
	require.Len(t, responseChunkEnds(t, first), 96)
	require.True(t, bytes.Equal(first, requestAllBlocks()), "a second full request right after the first must be served in full")

	start := time.Now()
	setBucketTokens(t, c.rateLimiter, peerProtocolKey{client.ID().String(), communication.BeaconBlocksByRangeProtocolV2}, 90)
	require.True(t, bytes.Equal(first, requestAllBlocks()), "a valid request over the rate limit must be served in full")
	require.Greater(t, time.Since(start), 100*time.Millisecond, "the response must wait for the missing tokens")
}

func TestSlowStreamsOnOneProtocolDoNotBlockAnotherProtocol(t *testing.T) {
	ctx := t.Context()
	server, client := connectedHosts(t)

	beaconDB, indiciesDB := setupStore(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx, beaconDB, indiciesDB, server,
		&clparams.NetworkConfig{}, testLocalNode(t), beaconCfg, getEthClock(t),
		nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	refused := false
	for range 20 {
		stream, err := client.NewStream(ctx, server.ID(), protocol.ID(communication.BeaconBlocksByRangeProtocolV2))
		require.NoError(t, err)
		t.Cleanup(func() { _ = stream.Reset() })
		_, err = stream.Write([]byte{24})
		require.NoError(t, err)
		require.NoError(t, stream.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		code := make([]byte, 1)
		if _, err = io.ReadFull(stream, code); err == nil {
			require.Equal(t, byte(InvalidRequestPrefix), code[0])
			refused = true
			break
		}
		var timeout net.Error
		require.ErrorAs(t, err, &timeout)
		require.True(t, timeout.Timeout())
	}
	require.True(t, refused, "the open streams of one protocol must be capped")

	stream, err := client.NewStream(ctx, server.ID(), protocol.ID(communication.PingProtocolV1))
	require.NoError(t, err)
	defer stream.Close()
	require.NoError(t, stream.SetDeadline(time.Now().Add(4*time.Second)))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, &cltypes.Ping{Id: 1}))
	require.NoError(t, stream.CloseWrite())
	code := make([]byte, 1)
	_, err = io.ReadFull(stream, code)
	require.NoError(t, err)
	require.Equal(t, byte(SuccessfulResponsePrefix), code[0], "slow streams on another protocol must not refuse a ping")
}

func TestByRangeRateLimitHugeCount(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol string
		request  ssz.Marshaler
		tokens   float64
	}{
		{"blobs", communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 1<<63 + 1}, 0},
		{"light client updates", communication.LightClientUpdatesByRangeProtocolV1, &cltypes.LightClientUpdatesByRangeRequest{StartPeriod: 0, Count: 1<<63 + 1}, 28},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server, client := connectedHosts(t)

			beaconDB, indiciesDB := setupStore(t)
			_, beaconCfg := clparams.GetConfigsByNetwork(1)
			c := NewConsensusHandlers(
				ctx, beaconDB, indiciesDB, server,
				&clparams.NetworkConfig{}, nil, beaconCfg, getEthClock(t),
				nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
			)
			now := time.Now()
			c.rateLimiter.now = func() time.Time { return now }
			c.Start()

			stream, err := client.NewStream(ctx, server.ID(), protocol.ID(tc.protocol))
			require.NoError(t, err)
			defer stream.Close()
			require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
			require.NoError(t, ssz_snappy.EncodeAndWrite(stream, tc.request))
			require.NoError(t, stream.CloseWrite())
			resp, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.Empty(t, resp, "nothing is stored, so the request returns nothing")

			value, ok := c.rateLimiter.buckets.Load(peerProtocolKey{peerID: client.ID().String(), protocol: tc.protocol})
			require.True(t, ok)
			bucket := value.(*tokenBucket)
			bucket.mu.Lock()
			defer bucket.mu.Unlock()
			require.Equal(t, tc.tokens, bucket.tokens, "a count above MaxInt64 must pay for the largest response")
		})
	}
}
