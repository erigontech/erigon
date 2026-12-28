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
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel/communication"
)

func TestConsumeRateLimitAllowsOneItemAtNoCost(t *testing.T) {
	c := &ConsensusHandlers{rateLimiter: newPeerRateLimiter()}
	stream := newHandlerTestStream(t, communication.PingProtocolV1, &cltypes.Ping{})

	limit, waited, err := c.consumeRateLimit(stream, 0)

	require.NoError(t, err)
	require.Equal(t, 1, limit)
	require.Zero(t, waited)
}

func TestConsumeRateLimitReturnsTheDeadlineErrorAfterAWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &ConsensusHandlers{ctx: t.Context(), rateLimiter: newPeerRateLimiter()}
		stream := &deadlineRecordingStream{
			conn:   &remotePeerConn{peerID: peer.ID("deadline-failure-peer")},
			opened: time.Now(),
			err:    errors.New("deadline unavailable"),
		}
		setTokens(c.rateLimiter, stream, 0, 1)

		limit, waited, err := c.consumeRateLimit(stream, 1)

		require.ErrorIs(t, err, stream.err)
		require.Zero(t, limit)
		require.Equal(t, time.Second, waited)
	})
}

type remotePeerConn struct {
	network.Conn
	peerID peer.ID
}

func (c *remotePeerConn) RemotePeer() peer.ID { return c.peerID }

type deadlineRecordingStream struct {
	network.Stream
	conn               network.Conn
	opened             time.Time
	err                error
	onClose            func()
	reset              bool
	closed             bool
	written            int
	deadlineAfterBytes []int
}

func (s *deadlineRecordingStream) Conn() network.Conn  { return s.conn }
func (s *deadlineRecordingStream) Stat() network.Stats { return network.Stats{Opened: s.opened} }
func (s *deadlineRecordingStream) Reset() error        { s.reset = true; return nil }
func (s *deadlineRecordingStream) Protocol() protocol.ID {
	return protocol.ID(communication.PingProtocolV1)
}

func (s *deadlineRecordingStream) SetDeadline(time.Time) error {
	s.deadlineAfterBytes = append(s.deadlineAfterBytes, s.written)
	return s.err
}

func (s *deadlineRecordingStream) Write(p []byte) (int, error) {
	s.written += len(p)
	return len(p), nil
}

func (s *deadlineRecordingStream) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	s.closed = true
	return nil
}

func TestStreamHandlerStopsWhenDeadlineCannotBeSet(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	peerID := peer.ID("deadline-failure-peer")
	c := &ConsensusHandlers{host: h, rateLimiter: newPeerRateLimiter()}
	key := peerProtocolKey{peerID: peerID.String(), protocol: communication.PingProtocolV1}
	c.rateLimiter.concurrency[key] = maxStreamsPerProtocol
	stream := &deadlineRecordingStream{
		conn: &remotePeerConn{peerID: peerID},
		err:  errors.New("deadline unavailable"),
	}
	handlerCalled := false
	handler := c.wrapStreamHandler(communication.PingProtocolV1, func(network.Stream) error {
		handlerCalled = true
		return nil
	})

	handler(stream)

	require.False(t, handlerCalled)
	require.True(t, stream.reset)
	require.True(t, stream.closed)
	require.Zero(t, stream.written, "the concurrency limiter must not be reached")
	require.Equal(t, maxStreamsPerProtocol, c.rateLimiter.concurrency[key], "no slot may be acquired or released")
}

func TestStreamHandlerSetsDeadlineBeforeRejectingAdmission(t *testing.T) {
	key := peerProtocolKey{peerID: peer.ID("rejected-peer").String(), protocol: communication.PingProtocolV1}
	c := &ConsensusHandlers{rateLimiter: newPeerRateLimiter()}
	c.rateLimiter.concurrency[key] = maxStreamsPerProtocol
	stream := &deadlineRecordingStream{conn: &remotePeerConn{peerID: peer.ID("rejected-peer")}}
	handlerCalled := false

	c.wrapStreamHandler(communication.PingProtocolV1, func(network.Stream) error {
		handlerCalled = true
		return nil
	})(stream)

	require.False(t, handlerCalled)
	require.Equal(t, []int{0}, stream.deadlineAfterBytes, "SetDeadline must run once, before the error response is written")
	require.NotZero(t, stream.written)
}

func TestPeerReadsTheResourceUnavailableResponse(t *testing.T) {
	server, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	client, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	c := &ConsensusHandlers{ctx: t.Context(), host: server, rateLimiter: newPeerRateLimiter()}
	server.SetStreamHandler(protocol.ID(communication.PingProtocolV1), c.wrapStreamHandler(communication.PingProtocolV1, func(network.Stream) error {
		return ErrResourceUnavailable
	}))
	require.NoError(t, client.Connect(t.Context(), peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}))
	stream, err := client.NewStream(t.Context(), server.ID(), protocol.ID(communication.PingProtocolV1))
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	response, err := io.ReadAll(stream)

	require.NoError(t, err)
	require.Equal(t, errorResponse(t, ResourceUnavailablePrefix), response)
}
