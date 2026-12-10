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

package network

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type invalidEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	response []byte
	calls    atomic.Int32
	mu       sync.Mutex
	banned   []string
}

func (s *invalidEnvelopeSentinel) BanPeerForInvalidData(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.banned = append(s.banned, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *invalidEnvelopeSentinel) bannedPeers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Compact(slices.Clone(s.banned))
}

func (s *invalidEnvelopeSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls.Add(1)
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: "envelope-peer"}}, nil
}

func (s *invalidEnvelopeSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func TestForwardHTTPEnvelopeRejectsBidMismatch(t *testing.T) {
	for _, pid := range []string{"http-fallback", "block-peer"} {
		t.Run(pid, func(t *testing.T) {
			cfg := gloasFromGenesisConfig()
			block, envelope, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
			encoded, err := envelope.EncodeSSZ(nil)
			require.NoError(t, err)
			server := newEnvelopeServer(t, root, encoded)
			downloader := NewForwardBeaconDownloader(t.Context(), nil, cfg)
			downloader.SetHTTPFallbackURL(server.URL)
			p2pCtx, cancel := context.WithCancel(t.Context())
			cancel()

			blocks := []*cltypes.SignedBeaconBlock{block}
			roots := [][32]byte{root}
			envelopes := downloader.fetchGloasEnvelopes(t.Context(), p2pCtx, pid, blocks, roots)
			require.Contains(t, envelopes, root)

			envelope.Message.Payload.BlockHash = hash(0xff)
			require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, block, envelope), "block hash mismatch")
			encoded, err = envelope.EncodeSSZ(nil)
			require.NoError(t, err)
			server = newEnvelopeServer(t, root, encoded)
			downloader.SetHTTPFallbackURL(server.URL)

			envelopes = downloader.fetchGloasEnvelopes(t.Context(), p2pCtx, pid, blocks, roots)

			require.Empty(t, envelopes)
			require.Empty(t, retainBlocksBeforeMissingGloasEnvelope(blocks, roots, envelopes))
		})
	}
}

func TestForwardFetchGloasEnvelopesBansBidMismatchPeer(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = 50 * time.Millisecond
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	synctest.Test(t, func(t *testing.T) {
		cfg := gloasFromGenesisConfig()
		cfg.InitializeForkSchedule()
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
		digest, err := clock.ComputeForkDigest(0)
		require.NoError(t, err)
		block, good, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
		goodBytes, err := good.EncodeSSZ(nil)
		require.NoError(t, err)
		bad := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
		require.NoError(t, bad.DecodeSSZ(goodBytes, int(clparams.GloasVersion)))
		bad.Message.Payload.BlockHash = hash(0xff)
		var wire bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, bad, digest[:]...))
		sentinel := &invalidEnvelopeSentinel{response: wire.Bytes()}
		previousClient := beaconAPIClient
		beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			header := http.Header{"Eth-Consensus-Version": []string{"gloas"}}
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(goodBytes)), Request: r}, nil
		})}
		t.Cleanup(func() { beaconAPIClient = previousClient })
		downloader := NewForwardBeaconDownloader(t.Context(), rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock), cfg)
		downloader.SetHTTPFallbackURL("http://beacon.invalid")

		envelopes := downloader.fetchGloasEnvelopes(t.Context(), t.Context(), "block-peer", []*cltypes.SignedBeaconBlock{block}, [][32]byte{root})

		require.Contains(t, envelopes, root)
		require.Equal(t, []string{"envelope-peer"}, sentinel.bannedPeers())
	})
}

func TestForwardInvalidEnvelopeUsesAvailableFallback(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = 10 * time.Millisecond
	requestEnvelopeRetryInterval = time.Second
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	for _, httpAvailable := range []bool{false, true} {
		t.Run(fmt.Sprint(httpAvailable), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := gloasFromGenesisConfig()
				cfg.InitializeForkSchedule()
				clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(0)
				require.NoError(t, err)
				first, good, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
				goodBytes, err := good.EncodeSSZ(nil)
				require.NoError(t, err)
				bad := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
				require.NoError(t, bad.DecodeSSZ(goodBytes, int(clparams.GloasVersion)))
				bad.Message.Payload.BlockHash = hash(0xff)
				require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, first, bad), "block hash mismatch")
				var wire bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, bad, digest[:]...))
				sentinel := &invalidEnvelopeSentinel{response: wire.Bytes()}
				client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
				second := makeGloasBlock(11, hash(2), good.Message.Payload.BlockHash)
				linkBeaconBlocks(t, first, second)
				var httpCalls atomic.Int32
				previousClient := beaconAPIClient
				beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					httpCalls.Add(1)
					header := http.Header{"Eth-Consensus-Version": []string{"gloas"}}
					return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(goodBytes)), Request: r}, nil
				})}
				t.Cleanup(func() { beaconAPIClient = previousClient })
				const serverURL = "http://beacon.invalid"
				probe := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
				httpResult := fetchEnvelopesFromBeaconAPI(t.Context(), serverURL, []*cltypes.SignedBeaconBlock{first}, [][32]byte{root}, probe, cfg)
				require.Equal(t, 1, httpResult.fetched)
				require.NoError(t, ValidateDownloadedGloasEnvelope(cfg, first, probe[root]))
				httpCalls.Store(0)
				downloader := NewForwardBeaconDownloader(t.Context(), client, cfg)
				downloader.SetHighestProcessedSlot(9)
				downloader.SetCurrentSlotSampler(func() uint64 { return 12 })
				if httpAvailable {
					downloader.SetHTTPFallbackURL(serverURL)
				}
				downloader.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
					return []*cltypes.SignedBeaconBlock{first, second}, "block-peer", nil
				}
				var rejected int
				downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					if len(blocks) == 0 {
						return highest, nil
					}
					if err := ValidateDownloadedGloasEnvelope(cfg, first, envelopes[root]); err != nil {
						rejected++
						return highest, fmt.Errorf("%w: %w", ErrUnattributableProcess, err)
					}
					return first.Block.Slot, nil
				})
				for range 2 {
					downloader.RequestMore(t.Context())
				}
				t.Logf("P2P envelope calls=%d invalid callbacks=%d HTTP calls=%d highest=%d", sentinel.calls.Load(), rejected, httpCalls.Load(), downloader.GetHighestProcessedSlot())
				require.Equal(t, int32(2), sentinel.calls.Load())
				require.Zero(t, rejected)
				if httpAvailable {
					require.Equal(t, int32(2), httpCalls.Load())
					require.Equal(t, uint64(10), downloader.GetHighestProcessedSlot())
				} else {
					require.Zero(t, httpCalls.Load())
					require.Equal(t, uint64(9), downloader.GetHighestProcessedSlot())
				}
			})
		})
	}
}

func (*invalidEnvelopeSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}
