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

package rpc

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type metadataResponseSentinel struct {
	sentinelproto.SentinelClient
	response []byte
}

func (s *metadataResponseSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

func requestMetadata(t *testing.T, response []byte) (*cltypes.Metadata, error) {
	t.Helper()
	peers := &columnDataPeers{sentinel: &metadataResponseSentinel{response: response}}
	metadata := &cltypes.Metadata{Syncnets: new([1]byte), CustodyGroupCount: new(uint64)}
	return metadata, peers.simpleReuqest(t.Context(), "peer", "topic", metadata, nil)
}

func encodedMetadata(t *testing.T, size int) []byte {
	t.Helper()
	cgc := uint64(4)
	raw, err := (&cltypes.Metadata{SeqNumber: 1, Syncnets: &[1]byte{}, CustodyGroupCount: &cgc}).EncodeSSZ(nil)
	require.NoError(t, err)
	raw = append(raw, make([]byte, 100)...)[:size]
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZBytes(raw)))
	return body.Bytes()
}

// The peer selector requests MetaData v3, which encodes to 25 bytes.
func TestPeerMetadataRequestAcceptsOnlyMetadataV3Size(t *testing.T) {
	metadata, err := requestMetadata(t, encodedMetadata(t, 25))
	require.NoError(t, err)
	require.Equal(t, uint64(4), *metadata.CustodyGroupCount)
	for size := 16; size <= 26; size++ {
		if size == 25 {
			continue
		}
		_, err = requestMetadata(t, encodedMetadata(t, size))
		require.Error(t, err, "size %d", size)
	}
}

func TestPeerMetadataRequestRejectsOversizedResponseBeforeDecompressing(t *testing.T) {
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZBytes(make([]byte, clparams.MaxPayloadSize))))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := requestMetadata(t, body.Bytes())
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the response must not be decompressed")
}

type connectedPeerSentinel struct {
	metadataResponseSentinel
	enodeID string
	topics  chan string
}

func (s *connectedPeerSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{Peers: []*sentinelproto.Peer{{Pid: "peer", EnodeId: s.enodeID}}}, nil
}

func (s *connectedPeerSentinel) SendPeerRequest(ctx context.Context, req *sentinelproto.RequestDataWithPeer, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.topics <- req.Topic
	return s.metadataResponseSentinel.SendPeerRequest(ctx, req, opts...)
}

// The peer selector learns a peer's custody columns from its MetaData v3 answer.
func TestPeerSelectorAddsAPeerFromItsMetadataV3(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().StateVersionByEpoch(gomock.Any()).Return(clparams.FuluVersion).AnyTimes()
	sentinel := &connectedPeerSentinel{
		metadataResponseSentinel: metadataResponseSentinel{response: encodedMetadata(t, 25)},
		enodeID:                  strings.Repeat("01", 32),
		topics:                   make(chan string, 1),
	}

	peers := newColumnPeers(t.Context(), sentinel, &cfg, clock)
	require.Equal(t, communication.MetadataProtocolV3, <-sentinel.topics)
	require.Eventually(t, func() bool {
		peers.peersMutex.RLock()
		defer peers.peersMutex.RUnlock()
		// encodedMetadata has a custody group count of 4, one column per group on mainnet.
		return len(peers.peersQueue) == 1 && peers.peersQueue[0].pid == "peer" && len(peers.peersQueue[0].mask) == 4
	}, 5*time.Second, 10*time.Millisecond)
}
