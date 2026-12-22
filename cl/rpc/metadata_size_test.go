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
	"encoding/binary"
	"errors"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/p2p/enode"
)

type metadataResponseSentinel struct {
	sentinelproto.SentinelClient
	response []byte
}

func (s *metadataResponseSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

func encodedMetadata(t *testing.T, size int, cgc uint64) []byte {
	t.Helper()
	raw := make([]byte, max(size, 25))
	raw[0] = 1
	offset := 17
	if size == 24 {
		offset = 16
	}
	binary.LittleEndian.PutUint64(raw[offset:], cgc)
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZBytes(raw[:size])))
	return body.Bytes()
}

func TestPeerMetadataRequestSizes(t *testing.T) {
	for _, tt := range []struct {
		name string
		pq   bool
		size int
	}{
		{"v3", false, 25},
		{"v4", true, 24},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &metadataResponseSentinel{}
			peers := &columnDataPeers{sentinel: s}
			key := peerDataKey{pid: "peer", pq: tt.pq}
			for size := 15; size <= 26; size++ {
				s.response = encodedMetadata(t, size, 4)
				metadata, err := peers.requestMetadata(t.Context(), key)
				if size != tt.size {
					require.Error(t, err, "size %d", size)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, tt.pq, metadata.Syncnets == nil)
				require.Equal(t, uint64(4), *metadata.CustodyGroupCount)
				s.response = s.response[:len(s.response)-1]
				_, err = peers.requestMetadata(t.Context(), key)
				require.Error(t, err)
			}
		})
	}
}

func TestPeerMetadataRequestRejectsOversizedResponseBeforeDecompressing(t *testing.T) {
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZBytes(make([]byte, clparams.MaxPayloadSize))))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	peers := &columnDataPeers{sentinel: &metadataResponseSentinel{response: body.Bytes()}}
	_, err := peers.requestMetadata(t.Context(), peerDataKey{pid: "peer"})
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the response must not be decompressed")
}

type connectedPeerSentinel struct {
	sentinelproto.SentinelClient
	infoDelay, requestDelay time.Duration
	secondPeer              bool
	enodeID                 string
	topics                  chan string
	responses               map[string][]byte
}

func (s *connectedPeerSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	time.Sleep(s.infoDelay)
	peers := []*sentinelproto.Peer{{Pid: "peer", EnodeId: s.enodeID}}
	if s.secondPeer {
		peers = append(peers, &sentinelproto.Peer{Pid: "second", EnodeId: s.enodeID})
	}
	return &sentinelproto.PeersInfoResponse{Peers: peers}, nil
}

func (s *connectedPeerSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.topics <- req.Topic
	if req.Topic == communication.MetadataProtocolV3 {
		time.Sleep(s.requestDelay)
	}
	data, ok := s.responses[req.Topic]
	if !ok || len(req.Data) != 0 {
		return nil, errors.New("unexpected metadata request")
	}
	return &sentinelproto.ResponseData{Data: data, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

func metadataClock(t *testing.T, start clparams.StateVersion, fork time.Time) eth_clock.EthereumClock {
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().StateVersionByEpoch(gomock.Any()).DoAndReturn(func(uint64) clparams.StateVersion {
		if time.Now().Before(fork) {
			return start
		}
		return clparams.IzarVersion
	}).AnyTimes()
	return clock
}

func TestPeerSelectorMetadataCrossesPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	for _, tt := range []struct {
		name                    string
		infoDelay, requestDelay time.Duration
		secondPeer              bool
	}{
		{"peers info", time.Second, 0, false},
		{"last response", 0, time.Second, false},
		{"between requests", 0, time.Second, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := metadataClock(t, clparams.HezeVersion, time.Now().Add(time.Second))
				s := &connectedPeerSentinel{
					enodeID:      strings.Repeat("01", 32),
					topics:       make(chan string, 4),
					infoDelay:    tt.infoDelay,
					requestDelay: tt.requestDelay,
					secondPeer:   tt.secondPeer,
					responses: map[string][]byte{
						communication.MetadataProtocolV3: encodedMetadata(t, 25, 8),
						communication.MetadataProtocolV4: encodedMetadata(t, 24, 12),
					},
				}
				peers := newColumnPeers(t.Context(), s, &cfg, clock)
				time.Sleep(time.Second)
				synctest.Wait()
				if tt.requestDelay > 0 {
					require.NotEmpty(t, s.topics)
					require.Equal(t, communication.MetadataProtocolV3, <-s.topics)
				}
				want, err := peerdasutils.GetCustodyColumns(enode.HexID(s.enodeID), 12)
				require.NoError(t, err)
				queue := []peerData{{pid: "peer", mask: want}}
				if tt.secondPeer {
					queue = append(queue, peerData{pid: "second", mask: want})
				}
				require.Len(t, s.topics, len(queue))
				for range queue {
					require.Equal(t, communication.MetadataProtocolV4, <-s.topics)
				}
				peers.peersMutex.RLock()
				defer peers.peersMutex.RUnlock()
				require.Equal(t, queue, peers.peersQueue)
			})
		})
	}
}

func TestPeerSelectorMetadata(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	// Neither the custody requirement nor the full custody, so the mask shows that the advertised count is used.
	const cgc = 8
	require.NotEqual(t, uint64(cgc), cfg.CustodyRequirement)
	const v4 = "/eth2/beacon_chain/req/metadata/4/ssz_snappy"
	for _, start := range []clparams.StateVersion{clparams.FuluVersion, clparams.HezeVersion, clparams.IzarVersion} {
		t.Run(start.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := metadataClock(t, start, time.Now().Add(peersCandidateRefreshInterval))
				s := &connectedPeerSentinel{
					enodeID:   strings.Repeat("01", 32),
					topics:    make(chan string, 2),
					responses: map[string][]byte{v4: encodedMetadata(t, 24, 12)},
				}
				if start < clparams.IzarVersion {
					s.responses[communication.MetadataProtocolV3] = encodedMetadata(t, 25, cgc)
				}
				peers := newColumnPeers(t.Context(), s, &cfg, clock)
				check := func(topic string, count uint64) {
					t.Helper()
					synctest.Wait()
					require.Len(t, s.topics, 1)
					require.Equal(t, topic, <-s.topics)
					want, err := peerdasutils.GetCustodyColumns(enode.HexID(s.enodeID), count)
					require.NoError(t, err)
					require.Len(t, want, int(count))
					peers.peersMutex.RLock()
					defer peers.peersMutex.RUnlock()
					require.Equal(t, []peerData{{pid: "peer", mask: want}}, peers.peersQueue)
				}
				if start < clparams.IzarVersion {
					check(communication.MetadataProtocolV3, cgc)
					time.Sleep(peersCandidateRefreshInterval)
				}
				check(v4, 12)
				time.Sleep(peersCandidateRefreshInterval)
				synctest.Wait()
				require.Empty(t, s.topics)
			})
		})
	}
}
