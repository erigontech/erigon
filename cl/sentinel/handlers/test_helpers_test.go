package handlers

import (
	"bytes"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common/ssz"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/stretchr/testify/require"
)

func newHandlerTestStream(t *testing.T, proto string, request ssz.EncodableSSZ) *envelopeHandlerStream {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&buf, request))
	return &envelopeHandlerStream{
		request:  bytes.NewReader(buf.Bytes()),
		conn:     &remotePeerConn{peerID: peer.ID("request-peer")},
		protocol: protocol.ID(proto),
	}
}

func errorResponse(t *testing.T, code byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&buf, &emptyString{}, code))
	return buf.Bytes()
}

func runHandler(t *testing.T, c *ConsensusHandlers, stream network.Stream, handler func(network.Stream) error) error {
	t.Helper()
	peerID, proto := stream.Conn().RemotePeer().String(), string(stream.Protocol())
	require.True(t, c.rateLimiter.acquireConcurrency(peerID, proto))
	defer c.rateLimiter.releaseConcurrency(peerID, proto)
	accepted := &acceptedStream{Stream: stream, accepted: stream.Stat().Opened}
	defer accepted.finish()
	return handler(accepted)
}

func admitHandlerTestRequest(t *testing.T, c *ConsensusHandlers, stream network.Stream) *tokenBucket {
	t.Helper()
	key := peerProtocolKey{peerID: stream.Conn().RemotePeer().String(), protocol: string(stream.Protocol())}
	require.Zero(t, c.rateLimiter.consumeTokens(key.peerID, key.protocol, 1))
	value, ok := c.rateLimiter.buckets.Load(key)
	require.True(t, ok)
	bucket := value.(*tokenBucket)
	// Keep refill outside the test interval so exact charges do not depend on timing.
	bucket.lastRefill = time.Now().Add(time.Hour)
	return bucket
}

func getEthClock(t *testing.T) eth_clock.EthereumClock {
	s, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	return eth_clock.NewEthereumClock(s.GenesisTime(), s.GenesisValidatorsRoot(), s.BeaconConfig())
}
