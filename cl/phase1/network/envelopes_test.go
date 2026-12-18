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
	"errors"
	"fmt"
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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type slowEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	first       sync.Once
	byRange     chan struct{}
	byRangeOnce sync.Once
}

type blockedRangeEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	byRootCalls   atomic.Int32
	byRange       chan struct{}
	laterByRoot   chan struct{}
	byRangeOnce   sync.Once
	laterRootOnce sync.Once
}

type immediateEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	empty bool
}

type countingRangeEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	byRange atomic.Int32
	cancel  context.CancelFunc
}

func (s *countingRangeEnvelopeSentinel) SendRequest(_ context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if req.Topic == communication.ExecutionPayloadEnvelopesByRangeProtocolV1 && s.byRange.Add(1) == 5 {
		s.cancel()
	}
	return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "empty-peer"}}, nil
}

func (s *immediateEnvelopeSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if s.empty {
		return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "empty-peer"}}, nil
	}
	return nil, errors.New("request failed")
}

func (s *blockedRangeEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if req.Topic == communication.ExecutionPayloadEnvelopesByRangeProtocolV1 {
		s.byRangeOnce.Do(func() { close(s.byRange) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.byRootCalls.Add(1) > 3 {
		s.laterRootOnce.Do(func() { close(s.laterByRoot) })
	}
	return nil, context.Canceled
}

func (s *slowEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	first := false
	s.first.Do(func() { first = true })
	if first {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if req.Topic == communication.ExecutionPayloadEnvelopesByRangeProtocolV1 {
		s.byRangeOnce.Do(func() { close(s.byRange) })
	}
	return nil, context.Canceled
}

func TestRequestEnvelopesFranticallyCancelsBlockedRequestWhenBatchExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previousExpiration := requestEnvelopeBatchExpiration
		requestEnvelopeBatchExpiration = 100 * time.Millisecond
		t.Cleanup(func() { requestEnvelopeBatchExpiration = previousExpiration })

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sentinel := newContextBlockingSentinel()
		rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)

		done := make(chan error, 1)
		go func() {
			_, _, err := RequestEnvelopesFrantically(ctx, rpcClient, [][32]byte{{1}}, NewEnvelopeBlockValidator(cfg, blockLookup(nil)), nil)
			done <- err
		}()

		select {
		case <-sentinel.started:
		case <-time.After(time.Second):
			t.Fatal("request did not reach the Sentinel boundary")
		}
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("batch expiration did not stop the blocked envelope request")
		}
		select {
		case <-sentinel.canceled:
		case <-time.After(time.Second):
			t.Fatal("batch expiration returned without canceling the blocked envelope request")
		}
	})
}

func TestRequestEnvelopesFranticallyReturnsCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	sentinel := newContextBlockingSentinel()
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)

	done := make(chan error, 1)
	go func() {
		_, _, err := RequestEnvelopesFrantically(ctx, rpcClient, [][32]byte{{1}}, NewEnvelopeBlockValidator(cfg, blockLookup(nil)), nil)
		done <- err
	}()

	select {
	case <-sentinel.started:
	case <-time.After(time.Second):
		t.Fatal("request did not reach the Sentinel boundary")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not stop the blocked envelope request")
	}
}

func TestRequestEnvelopesFranticallyInterruptsRetryDelay(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = 20 * time.Millisecond
	requestEnvelopeRetryInterval = time.Second
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	for _, tc := range []struct {
		name  string
		empty bool
	}{
		{name: "request_error"},
		{name: "empty_response", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rpcClient, cfg := newContextBlockingBeaconRPC(ctx, &immediateEnvelopeSentinel{empty: tc.empty})
				var bans atomic.Int32
				done := make(chan error, 1)
				go func() {
					_, _, err := RequestEnvelopesFrantically(ctx, rpcClient, [][32]byte{{1}}, NewEnvelopeBlockValidator(cfg, blockLookup(nil)), func(context.Context, string) { bans.Add(1) })
					done <- err
				}()
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(200 * time.Millisecond):
					t.Fatal("batch expiration did not interrupt the retry delay")
				}
				require.Zero(t, bans.Load())
			})
		})
	}
}

func TestRequestEnvelopesFranticallyReservesTimeForRangeFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previousExpiration := requestEnvelopeBatchExpiration
		previousAttemptTimeout := requestEnvelopeAttemptTimeout
		requestEnvelopeBatchExpiration = 200 * time.Millisecond
		requestEnvelopeAttemptTimeout = 20 * time.Millisecond
		t.Cleanup(func() {
			requestEnvelopeBatchExpiration = previousExpiration
			requestEnvelopeAttemptTimeout = previousAttemptTimeout
		})

		ctx, cancel := context.WithCancel(t.Context())
		sentinel := &slowEnvelopeSentinel{byRange: make(chan struct{})}
		rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		block.Block.Slot = 1
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, _, err := RequestEnvelopesFrantically(ctx, rpcClient, [][32]byte{root}, NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})), nil, block)
			done <- err
		}()

		select {
		case <-sentinel.byRange:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("slow by-root peer consumed the range fallback budget")
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestRequestEnvelopesFranticallyBoundsRangeFallbackAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previousExpiration := requestEnvelopeBatchExpiration
		previousAttemptTimeout := requestEnvelopeAttemptTimeout
		previousRetryInterval := requestEnvelopeRetryInterval
		requestEnvelopeBatchExpiration = 200 * time.Millisecond
		requestEnvelopeAttemptTimeout = 20 * time.Millisecond
		requestEnvelopeRetryInterval = time.Millisecond
		t.Cleanup(func() {
			requestEnvelopeBatchExpiration = previousExpiration
			requestEnvelopeAttemptTimeout = previousAttemptTimeout
			requestEnvelopeRetryInterval = previousRetryInterval
		})

		ctx, cancel := context.WithCancel(t.Context())
		sentinel := &blockedRangeEnvelopeSentinel{
			byRange:     make(chan struct{}),
			laterByRoot: make(chan struct{}),
		}
		rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		block.Block.Slot = 1
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, _, err := RequestEnvelopesFrantically(ctx, rpcClient, [][32]byte{root}, NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})), nil, block)
			done <- err
		}()

		select {
		case <-sentinel.byRange:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("range fallback did not start")
		}
		select {
		case <-sentinel.laterByRoot:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("blocked range fallback consumed the remaining by-root budget")
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

type envelopeResponseSentinel struct {
	sentinelproto.SentinelClient
	response    []byte
	banned      []string
	plainBanned []string
}

type bogusThenValidEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	bogusResponse []byte
	validResponse []byte
	calls         atomic.Int32
}

func (s *bogusThenValidEnvelopeSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	response := s.validResponse
	if s.calls.Add(1) == 1 {
		response = s.bogusResponse
	}
	return &sentinelproto.ResponseData{Data: response, Peer: &sentinelproto.Peer{Pid: "envelope-peer"}}, nil
}

func (s *bogusThenValidEnvelopeSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func (s *envelopeResponseSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return &sentinelproto.ResponseData{
		Data: s.response,
		Peer: &sentinelproto.Peer{Pid: "mixed-response-peer"},
	}, nil
}

func (s *envelopeResponseSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func (s *envelopeResponseSentinel) BanPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.plainBanned = append(s.plainBanned, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *envelopeResponseSentinel) BanPeerForInvalidData(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.banned = append(s.banned, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

type retryEnvelopeSentinel struct {
	envelopeResponseSentinel
	malformedProtocol string
	sentMalformed     bool
	validRequests     int
}

func (s *retryEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if !s.sentMalformed {
		response := &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "malformed-response-peer"}}
		if req.Topic == s.malformedProtocol {
			response.Data = []byte{1}
			s.sentMalformed = true
		}
		return response, nil
	}
	s.validRequests++
	return s.envelopeResponseSentinel.SendRequest(ctx, req, opts...)
}

func TestRequestEnvelopesFranticallyRetriesMalformedResponseWithoutBan(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = time.Second
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	for _, tc := range []struct {
		name     string
		protocol string
	}{
		{name: "by-root", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1},
		{name: "by-range", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := gloasFromGenesisConfig()
				cfg.InitializeForkSchedule()
				_, block, envelope := backfilledGloasEnvelopeFixture(t, cfg, 10, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(0)
				require.NoError(t, err)
				var wire bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, envelope, digest[:]...))
				sentinel := &retryEnvelopeSentinel{
					envelopeResponseSentinel: envelopeResponseSentinel{response: wire.Bytes()},
					malformedProtocol:        tc.protocol,
				}
				client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
				roots := [][32]byte{envelope.Message.BeaconBlockRoot}
				received, _, err := RequestEnvelopesFrantically(t.Context(), client, roots, NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})), client.BanPeerForInvalidData, block)
				require.NoError(t, err)
				require.True(t, sentinel.sentMalformed)
				require.Equal(t, 1, sentinel.validRequests)
				require.Empty(t, sentinel.banned)
				require.Empty(t, sentinel.plainBanned)
				require.Len(t, received, 1)
				require.NoError(t, ValidateDownloadedGloasEnvelope(cfg, block, received[envelope.Message.BeaconBlockRoot]))
			})
		})
	}
}

type backfillEnvelopeSentinel struct {
	envelopeResponseSentinel
	invalidResponse []byte
	invalidProtocol string
}

type rawEnvelopeSSZ []byte

func (r rawEnvelopeSSZ) EncodeSSZ(dst []byte) ([]byte, error) { return append(dst, r...), nil }
func (r rawEnvelopeSSZ) EncodingSizeSSZ() int                 { return len(r) }

func (s *backfillEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if len(s.banned) > 0 {
		return s.envelopeResponseSentinel.SendRequest(ctx, req, opts...)
	}
	response := &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "invalid-envelope-peer"}}
	if req.Topic == s.invalidProtocol {
		response.Data = s.invalidResponse
	}
	return response, nil
}

type blockedEnvelopeBanSentinel struct {
	backfillEnvelopeSentinel
	banStarted chan struct{}
	banOnce    sync.Once
}

func (s *blockedEnvelopeBanSentinel) BanPeer(ctx context.Context, peer *sentinelproto.Peer, opts ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return s.BanPeerForInvalidData(ctx, peer, opts...)
}

func (s *blockedEnvelopeBanSentinel) BanPeerForInvalidData(ctx context.Context, _ *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.banOnce.Do(func() { close(s.banStarted) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBackwardBeaconDownloaderCancelsBlockedEnvelopeBan(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	for _, tc := range []struct {
		name         string
		protocol     string
		cancelCaller bool
		excessChunks bool
	}{
		{name: "by-root batch expiration", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1},
		{name: "by-range batch expiration", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1},
		{name: "by-root caller cancellation", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, cancelCaller: true},
		{name: "by-range caller cancellation", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, cancelCaller: true},
		{name: "by-root excess chunks batch expiration", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, excessChunks: true},
		{name: "by-range excess chunks caller cancellation", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, excessChunks: true, cancelCaller: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requestEnvelopeBatchExpiration = 100 * time.Millisecond
				if tc.cancelCaller {
					requestEnvelopeBatchExpiration = time.Minute
				}
				cfg := gloasFromGenesisConfig()
				cfg.InitializeForkSchedule()
				_, block, envelope := backfilledGloasEnvelopeFixture(t, cfg, 10, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
				envelope.Message.BuilderIndex++
				require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, block, envelope), "builder index mismatch")
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(0)
				require.NoError(t, err)
				var wire bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, envelope, digest[:]...))
				if tc.excessChunks {
					require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, envelope, append([]byte{0}, digest[:]...)...))
				}
				sentinel := &blockedEnvelopeBanSentinel{
					backfillEnvelopeSentinel: backfillEnvelopeSentinel{
						invalidResponse: wire.Bytes(),
						invalidProtocol: tc.protocol,
					},
					banStarted: make(chan struct{}),
				}
				clientCtx, cancelClient := context.WithCancel(t.Context())
				fetchCtx, cancelFetch := context.WithCancel(clientCtx)
				client := rpc.NewBeaconRpcP2P(clientCtx, sentinel, cfg, clock)
				downloader := NewBackwardBeaconDownloader(clientCtx, client, nil, nil, nil, cfg)
				t.Cleanup(downloader.reqInterval.Stop)
				done := make(chan struct{})
				var fetchErr error
				go func() {
					_, fetchErr = downloader.requestEnvelopes(fetchCtx, [][32]byte{envelope.Message.BeaconBlockRoot}, block)
					close(done)
				}()
				defer func() {
					cancelFetch()
					cancelClient()
					<-done
				}()
				select {
				case <-sentinel.banStarted:
				case <-time.After(time.Second):
					t.Fatal("envelope fetch did not reach the ban RPC")
				}
				if tc.cancelCaller {
					cancelFetch()
				}
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("envelope fetch remained blocked in the ban RPC")
				}
				if tc.cancelCaller {
					require.ErrorIs(t, fetchErr, context.Canceled)
				} else {
					require.NoError(t, fetchErr)
				}
				require.NoError(t, clientCtx.Err())
			})
		})
	}
}

func TestBackwardBeaconDownloaderBansInvalidEnvelopePeerAndRecovers(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = 200 * time.Millisecond
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})

	for _, tc := range []struct {
		name        string
		protocol    string
		invalidKind string
		single      bool
	}{
		{name: "by-root commitment", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1},
		{name: "by-range commitment", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1},
		{name: "by-root signature", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "signature"},
		{name: "by-range signature", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "signature"},
		{name: "by-root derived payload", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "payload"},
		{name: "by-range derived payload", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "payload"},
		{name: "by-root config", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "config"},
		{name: "by-range config", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "config"},
		{name: "by-root SSZ", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "ssz"},
		{name: "by-range SSZ", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "ssz"},
		{name: "by-root framing", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "framing"},
		{name: "by-range framing", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "framing"},
		{name: "by-root fork digest", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "fork"},
		{name: "by-range fork digest", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "fork"},
		{name: "by-root excess chunks", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "excess"},
		{name: "by-range excess chunks", protocol: communication.ExecutionPayloadEnvelopesByRangeProtocolV1, invalidKind: "excess"},
		{name: "single commitment", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, single: true},
		{name: "single signature", protocol: communication.ExecutionPayloadEnvelopesByRootProtocolV1, invalidKind: "signature", single: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := gloasFromGenesisConfig()
				cfg.MaxBuilderDepositRequestsPerPayload = 1
				cfg.InitializeForkSchedule()
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(0)
				require.NoError(t, err)
				anchorState, block, valid := backfilledGloasEnvelopeFixture(t, cfg, 10, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
				validBytes, err := valid.EncodeSSZ(nil)
				require.NoError(t, err)
				invalid := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
				require.NoError(t, invalid.DecodeSSZ(validBytes, int(clparams.GloasVersion)))
				switch tc.invalidKind {
				case "signature":
					signBackfilledGloasEnvelope(t, cfg, anchorState, invalid, backfillOtherKey)
					require.NoError(t, ValidateDownloadedGloasEnvelope(cfg, block, invalid))
					require.ErrorContains(t, validateBackfilledGloasEnvelopeSignature(anchorState, block, invalid), "invalid signature")
				case "payload":
					invalid.Message.Payload.GasUsed++
					require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, block, invalid), "payload header")
					require.ErrorContains(t, validateBackfilledGloasEnvelopeSignature(anchorState, block, invalid), "invalid signature")
				case "config":
					invalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
					invalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
					require.ErrorContains(t, invalid.ValidateForConfig(cfg), "builder deposits")
				case "":
					invalid.Message.BuilderIndex++
					require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, block, invalid), "builder index mismatch")
				}
				if tc.invalidKind != "config" {
					require.NoError(t, invalid.ValidateForConfig(cfg))
				}

				var validWire, invalidWire bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&validWire, valid, digest[:]...))
				switch tc.invalidKind {
				case "ssz":
					require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidWire, rawEnvelopeSSZ{0}, digest[:]...))
				case "framing":
					_, err = invalidWire.Write(append(digest[:len(digest):len(digest)], bytes.Repeat([]byte{0xff}, 10)...))
					require.NoError(t, err)
				case "fork":
					require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidWire, invalid, 0, 0, 0, 0))
				case "excess":
					require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidWire, valid, digest[:]...))
					require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidWire, valid, append([]byte{0}, digest[:]...)...))
				default:
					require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidWire, invalid, digest[:]...))
				}
				sentinel := &backfillEnvelopeSentinel{
					envelopeResponseSentinel: envelopeResponseSentinel{response: validWire.Bytes()},
					invalidResponse:          invalidWire.Bytes(),
					invalidProtocol:          tc.protocol,
				}
				client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
				downloader := NewBackwardBeaconDownloader(t.Context(), client, nil, nil, nil, cfg)
				t.Cleanup(downloader.reqInterval.Stop)
				downloader.SetGloasEnvelopeSignatureValidator(anchorState)
				validate := downloader.validateGloasEnvelope
				validations := 0
				downloader.validateGloasEnvelope = func(block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
					err := validate(block, envelope)
					if err == nil {
						validations++
					}
					return err
				}
				downloader.SetExpectedRoot(valid.Message.BeaconBlockRoot)
				downloader.SetSlotToDownload(block.Block.Slot)
				child := makeGloasBlock(11, hash(2), valid.Message.Payload.BlockHash)
				linkBeaconBlocks(t, block, child)
				downloader.prevBatchTopBlock = child
				downloader.SetOnNewBlock(func(got *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
					require.Same(t, block, got)
					require.NoError(t, validate(got, envelope))
					return true, nil
				})

				if tc.single {
					envelope, err := downloader.fetchSingleEnvelopeP2P(t.Context(), block)
					require.NoError(t, err)
					require.NoError(t, validate(block, envelope))
				} else {
					require.NoError(t, downloader.processResponses(t.Context(), []*cltypes.SignedBeaconBlock{block}))
					require.True(t, downloader.Finished())
					require.Equal(t, uint64(1), downloader.Processed())
					require.Equal(t, block.Block.ParentRoot, downloader.expectedRoot)
				}
				// An excess chunk is also banned by the request itself; a ban is idempotent.
				require.Equal(t, []string{"invalid-envelope-peer"}, slices.Compact(sentinel.banned))
				if tc.invalidKind == "excess" {
					require.Equal(t, []string{"invalid-envelope-peer"}, slices.Compact(sentinel.plainBanned))
				} else {
					require.Empty(t, sentinel.plainBanned)
				}
				require.Equal(t, 1, validations)
				require.Zero(t, downloader.consecutiveEnvelopeFailures)
			})
		})
	}
}

func TestAcceptEnvelopeResponsesKeepsOnlyRequestedRoots(t *testing.T) {
	requestedRoot := common.Hash{1}
	unsolicitedRoot := common.Hash{2}
	requestedRoots := map[common.Hash]struct{}{
		requestedRoot: {},
	}
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
	requestedEnvelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: requestedRoot},
	}

	acceptEnvelopeResponsesWithValidator([]*cltypes.SignedExecutionPayloadEnvelope{
		requestedEnvelope,
		nil,
		{},
		{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: unsolicitedRoot}},
	}, nil, requestedRoots, received, map[common.Hash]string{}, func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		require.Same(t, requestedEnvelope, envelope)
		return nil
	}, "peer", func(pid string) { t.Errorf("unexpected ban of %s", pid) })

	require.Same(t, requestedEnvelope, received[requestedRoot])
	require.NotContains(t, received, unsolicitedRoot)
}

func TestAcceptEnvelopeResponsesKeepsFirstValidEnvelope(t *testing.T) {
	root := common.Hash{1}
	first := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	first.Message.BeaconBlockRoot = root
	second := first.Clone().(*cltypes.SignedExecutionPayloadEnvelope)
	second.Signature[0] = 1
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}

	acceptEnvelopeResponsesWithValidator(
		[]*cltypes.SignedExecutionPayloadEnvelope{first, second},
		nil,
		map[common.Hash]struct{}{root: {}},
		received,
		map[common.Hash]string{},
		func(*cltypes.SignedExecutionPayloadEnvelope) error { return nil },
		"",
		nil,
	)

	require.Same(t, first, received[root])
}

func TestAcceptEnvelopeResponsesBansInvalidDuplicate(t *testing.T) {
	root := common.Hash{1}
	valid := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	valid.Message.BeaconBlockRoot = root
	invalid := valid.Clone().(*cltypes.SignedExecutionPayloadEnvelope)
	invalid.Signature[0] = 1
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
	var banned []string

	acceptEnvelopeResponsesWithValidator(
		[]*cltypes.SignedExecutionPayloadEnvelope{valid, invalid},
		nil,
		map[common.Hash]struct{}{root: {}},
		received,
		map[common.Hash]string{},
		func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
			if envelope.Signature != valid.Signature {
				return fmt.Errorf("%w: duplicate", eth2.ErrInvalidEnvelopeSignature)
			}
			return nil
		},
		"duplicate-peer",
		func(pid string) { banned = append(banned, pid) },
	)

	require.Same(t, valid, received[root])
	require.Equal(t, []string{"duplicate-peer"}, banned)
}

func TestAcceptEnvelopeResponsesBansOnlyPeerInvalid(t *testing.T) {
	root := common.Hash{1}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	for _, tc := range []struct {
		name     string
		validate EnvelopeValidator
		wantBan  bool
	}{
		{name: "bid mismatch", validate: failWith(fmt.Errorf("%w: block hash", cltypes.ErrEnvelopeBidMismatch)), wantBan: true},
		{name: "bad signature", validate: failWith(fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)), wantBan: true},
		{name: "state replay failed", validate: failWith(fmt.Errorf("gossip validation: %w", forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed))},
		{name: "state unavailable", validate: failWith(fmt.Errorf("gossip validation: %w", forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable))},
		{name: "forkchoice ignore", validate: failWith(forkchoice.ErrIgnore)},
		{name: "services ignore", validate: failWith(services.ErrIgnore)},
		{name: "unknown block", validate: NewEnvelopeBlockValidator(&clparams.MainnetBeaconConfig, blockLookup(nil))},
		{name: "plain error", validate: failWith(errors.New("boom"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var banned []string
			received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}

			acceptEnvelopeResponsesWithValidator(
				[]*cltypes.SignedExecutionPayloadEnvelope{envelope},
				nil,
				map[common.Hash]struct{}{root: {}},
				received,
				map[common.Hash]string{},
				tc.validate,
				"peer",
				func(pid string) { banned = append(banned, pid) },
			)

			require.Empty(t, received)
			if tc.wantBan {
				require.Equal(t, []string{"peer"}, banned)
			} else {
				require.Empty(t, banned)
			}
		})
	}
}

func TestAcceptEnvelopeResponsesBansOnlyCompleteInvalidResponse(t *testing.T) {
	root := common.Hash{1}
	valid := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	valid.Message.BeaconBlockRoot = root
	for _, tc := range []struct {
		name    string
		err     error
		wantBan bool
	}{
		{name: "invalid response", err: fmt.Errorf("%w: unknown fork digest", rpc.ErrInvalidResponse), wantBan: true},
		{name: "incomplete response", err: fmt.Errorf("%w: %w: read error", rpc.ErrInvalidResponse, rpc.ErrIncompleteResponse)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var banned []string
			received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}

			acceptEnvelopeResponsesWithValidator(
				[]*cltypes.SignedExecutionPayloadEnvelope{valid},
				tc.err,
				map[common.Hash]struct{}{root: {}},
				received,
				map[common.Hash]string{},
				failWith(nil),
				"peer",
				func(pid string) { banned = append(banned, pid) },
			)

			require.Same(t, valid, received[root])
			if tc.wantBan {
				require.Equal(t, []string{"peer"}, banned)
			} else {
				require.Empty(t, banned)
			}
		})
	}
}

func failWith(err error) EnvelopeValidator {
	return func(*cltypes.SignedExecutionPayloadEnvelope) error { return err }
}

func TestRequestEnvelopesByRootRequestsChunksAfterInvalidEnvelope(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	cfg.MaxRequestPayloads = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	_, _, invalid := backfilledGloasEnvelopeFixture(t, cfg, 10, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	_, _, valid := backfilledGloasEnvelopeFixture(t, cfg, 11, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	invalidRoot, validRoot := invalid.Message.BeaconBlockRoot, valid.Message.BeaconBlockRoot
	var invalidResponse, validResponse bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidResponse, invalid, digest[:]...))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&validResponse, valid, digest[:]...))
	sentinel := &bogusThenValidEnvelopeSentinel{bogusResponse: invalidResponse.Bytes(), validResponse: validResponse.Bytes()}
	client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}

	err = requestEnvelopesByRoot(
		t.Context(),
		client,
		[][32]byte{invalidRoot, validRoot},
		map[common.Hash]struct{}{invalidRoot: {}, validRoot: {}},
		received,
		map[common.Hash]string{},
		func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
			if envelope.Message.BeaconBlockRoot == invalidRoot {
				return errors.New("invalid envelope")
			}
			return nil
		},
		nil,
	)

	require.NoError(t, err)
	require.NotContains(t, received, invalidRoot)
	require.Contains(t, received, validRoot)
}

func TestRequestEnvelopesByRangeRetainsValidatedPrefixOnError(t *testing.T) {
	client, cfg, requestedRoot, block := newMixedEnvelopeResponseClient(t)
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
	var banned []string

	requestEnvelopesByRangeWithValidator(
		context.Background(),
		client,
		[]*cltypes.SignedBeaconBlock{block},
		map[common.Hash]struct{}{requestedRoot: {}},
		received,
		map[common.Hash]string{},
		NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})),
		func(pid string) { banned = append(banned, pid) },
	)

	require.Equal(t, []string{"mixed-response-peer"}, banned)
	require.Contains(t, received, requestedRoot)
	require.Equal(t, requestedRoot, received[requestedRoot].Message.BeaconBlockRoot)
}

func TestRequestEnvelopesByRootRetainsValidatedPrefixOnError(t *testing.T) {
	client, cfg, requestedRoot, block := newMixedEnvelopeResponseClient(t)

	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
	var banned []string
	validate := NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block}))
	err := requestEnvelopesByRoot(context.Background(), client, [][32]byte{requestedRoot, {2}}, map[common.Hash]struct{}{requestedRoot: {}}, received, map[common.Hash]string{}, validate, func(pid string) { banned = append(banned, pid) })

	require.Error(t, err)
	require.Equal(t, []string{"mixed-response-peer"}, banned)
	require.Len(t, received, 1)
	require.Equal(t, requestedRoot, received[requestedRoot].Message.BeaconBlockRoot)
}

func TestEnvelopeRequestsBanBidMismatchBeforeTruncatedChunk(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	_, block, valid := backfilledGloasEnvelopeFixture(t, cfg, 1, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, nextBlock, _ := backfilledGloasEnvelopeFixture(t, cfg, 2, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	nextRoot, err := nextBlock.Block.HashSSZ()
	require.NoError(t, err)
	blocks := []*cltypes.SignedBeaconBlock{block, nextBlock}
	requested := map[common.Hash]struct{}{root: {}, nextRoot: {}}
	validBytes, err := valid.EncodeSSZ(nil)
	require.NoError(t, err)
	mismatched := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, mismatched.DecodeSSZ(validBytes, int(clparams.GloasVersion)))
	mismatched.Message.Payload.BlockHash[0] ^= 0xff

	var response, tail bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, mismatched, digest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&tail, valid, digest[:]...))
	response.Write(tail.Bytes()[:tail.Len()-4])
	validate := NewEnvelopeBlockValidator(cfg, blockLookup(blocks))

	for _, tc := range []struct {
		name    string
		request func(*rpc.BeaconRpcP2P, func(string)) error
	}{
		{"by root", func(c *rpc.BeaconRpcP2P, ban func(string)) error {
			return requestEnvelopesByRoot(t.Context(), c, [][32]byte{root, nextRoot}, requested, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}, map[common.Hash]string{}, validate, ban)
		}},
		{"by range", func(c *rpc.BeaconRpcP2P, ban func(string)) error {
			requestEnvelopesByRangeWithValidator(t.Context(), c, blocks, requested, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}, map[common.Hash]string{}, validate, ban)
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := rpc.NewBeaconRpcP2P(t.Context(), &envelopeResponseSentinel{response: response.Bytes()}, cfg, clock)
			var banned []string

			err := tc.request(client, func(pid string) { banned = append(banned, pid) })

			if tc.name == "by root" {
				require.ErrorIs(t, err, rpc.ErrIncompleteResponse)
			}
			require.Equal(t, []string{"mixed-response-peer"}, banned)
		})
	}
}

func TestAcceptEnvelopeResponsesRejectsInvalidCandidateBeforeProgress(t *testing.T) {
	root := common.Hash{1}
	invalid := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	invalid.Message.BeaconBlockRoot = root
	valid := invalid.Clone().(*cltypes.SignedExecutionPayloadEnvelope)
	valid.Message.Payload.BlockHash = common.Hash{2}
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
	requested := map[common.Hash]struct{}{root: {}}
	validate := func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		if envelope.Message.Payload.BlockHash == (common.Hash{}) {
			return fmt.Errorf("%w: invalid candidate", cltypes.ErrEnvelopeBidMismatch)
		}
		return nil
	}
	var banned []string
	banPeer := func(pid string) { banned = append(banned, pid) }

	acceptEnvelopeResponsesWithValidator([]*cltypes.SignedExecutionPayloadEnvelope{invalid}, nil, requested, received, map[common.Hash]string{}, validate, "invalid-peer", banPeer)
	require.Equal(t, [][32]byte{root}, filterReceived([][32]byte{root}, received))
	require.Equal(t, []string{"invalid-peer"}, banned)

	acceptEnvelopeResponsesWithValidator([]*cltypes.SignedExecutionPayloadEnvelope{valid}, nil, requested, received, map[common.Hash]string{}, validate, "valid-peer", banPeer)
	require.Same(t, valid, received[root])
	require.Equal(t, []string{"invalid-peer"}, banned)

	delete(received, root)
	acceptEnvelopeResponsesWithValidator([]*cltypes.SignedExecutionPayloadEnvelope{valid, invalid, invalid}, rpc.ErrInvalidResponse, requested, received, map[common.Hash]string{}, validate, "mixed-peer", banPeer)
	require.Same(t, valid, received[root])
	require.Equal(t, []string{"invalid-peer", "mixed-peer"}, banned)
}

func TestRequestEnvelopesByRangeDropsInvalidCandidate(t *testing.T) {
	client, _, requestedRoot, block := newMixedEnvelopeResponseClient(t)
	received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}

	requestEnvelopesByRangeWithValidator(
		context.Background(),
		client,
		[]*cltypes.SignedBeaconBlock{block},
		map[common.Hash]struct{}{requestedRoot: {}},
		received,
		map[common.Hash]string{},
		func(*cltypes.SignedExecutionPayloadEnvelope) error { return errors.New("invalid candidate") },
		nil,
	)

	require.Empty(t, received)
}

func TestRequestEnvelopesByRangeBoundsCallsForSparseRequestedSlots(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sentinel := &countingRangeEnvelopeSentinel{cancel: cancel}
	rpcClient, cfg := newContextBlockingBeaconRPC(ctx, sentinel)
	cfg.MaxRequestPayloads = 1
	low := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	low.Block.Slot = 0
	high := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	high.Block.Slot = 1 << 40
	lowRoot, err := low.Block.HashSSZ()
	require.NoError(t, err)
	highRoot, err := high.Block.HashSSZ()
	require.NoError(t, err)

	requestEnvelopesByRangeWithValidator(
		ctx,
		rpcClient,
		[]*cltypes.SignedBeaconBlock{low, high},
		map[common.Hash]struct{}{lowRoot: {}, highRoot: {}},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{},
		map[common.Hash]string{},
		NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{low, high})),
		nil,
	)

	require.Equal(t, int32(2), sentinel.byRange.Load())
}

func TestRequestEnvelopesFranticallyPreservesParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 100 {
		_, _, err := RequestEnvelopesFrantically(ctx, nil, [][32]byte{{1}}, NewEnvelopeBlockValidator(&clparams.MainnetBeaconConfig, blockLookup(nil)), nil)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestRequestEnvelopesFranticallyRetriesPastBogusEnvelope(t *testing.T) {
	cfg := gloasFromGenesisConfig()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	_, block, valid := backfilledGloasEnvelopeFixture(t, cfg, 1, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	validBytes, err := valid.EncodeSSZ(nil)
	require.NoError(t, err)
	bogus := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, bogus.DecodeSSZ(validBytes, int(clparams.GloasVersion)))
	bogus.Message.Payload.BlockHash[0] ^= 0xff
	require.ErrorContains(t, ValidateDownloadedGloasEnvelope(cfg, block, bogus), "block hash mismatch")

	var bogusResponse, validResponse bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&bogusResponse, bogus, digest[:]...))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&validResponse, valid, digest[:]...))
	sentinel := &bogusThenValidEnvelopeSentinel{bogusResponse: bogusResponse.Bytes(), validResponse: validResponse.Bytes()}
	client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeRetryInterval = 2 * time.Millisecond
	t.Cleanup(func() { requestEnvelopeRetryInterval = previousRetryInterval })

	envelopes, _, err := RequestEnvelopesFrantically(
		t.Context(), client, [][32]byte{root}, NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})), nil, block,
	)

	require.NoError(t, err)
	fetched := envelopes[common.Hash(root)]
	require.NotNil(t, fetched)
	require.Equal(t, valid.Message.Payload.BlockHash, fetched.Message.Payload.BlockHash)
	require.GreaterOrEqual(t, sentinel.calls.Load(), int32(2))
}

func newMixedEnvelopeResponseClient(t *testing.T) (*rpc.BeaconRpcP2P, *clparams.BeaconChainConfig, common.Hash, *cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg := gloasFromGenesisConfig()
	cfg.MaxBuilderDepositRequestsPerPayload = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)

	_, block, valid := backfilledGloasEnvelopeFixture(t, cfg, 1, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
	requestedRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	invalid := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	invalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	invalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, valid, gloasDigest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, invalid, gloasDigest[:]...))
	client := rpc.NewBeaconRpcP2P(
		context.Background(),
		&envelopeResponseSentinel{response: response.Bytes()},
		cfg,
		clock,
	)
	return client, cfg, requestedRoot, block
}

func (*envelopeResponseSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func (*bogusThenValidEnvelopeSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func TestFetchEnvelopeByRootBansOnlyPeerInvalid(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mismatch     bool
		validateErr  error
		wantBan      bool
		wantEnvelope bool
	}{
		{name: "bid mismatch", mismatch: true, wantBan: true},
		{name: "bad signature", validateErr: fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature), wantBan: true},
		{name: "state replay failed", validateErr: forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed},
		{name: "state unavailable raw", validateErr: forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable},
		{name: "state unavailable accepted", wantEnvelope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				previousExpiration := requestEnvelopeBatchExpiration
				previousRetryInterval := requestEnvelopeRetryInterval
				requestEnvelopeBatchExpiration = 200 * time.Millisecond
				requestEnvelopeRetryInterval = time.Millisecond
				t.Cleanup(func() {
					requestEnvelopeBatchExpiration = previousExpiration
					requestEnvelopeRetryInterval = previousRetryInterval
				})
				cfg := gloasFromGenesisConfig()
				cfg.InitializeForkSchedule()
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
				require.NoError(t, err)
				block, envelope, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
				if tc.mismatch {
					envelope.Message.Payload.BlockHash[0]++
				}
				var response bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
				sentinel := &envelopeResponseSentinel{response: response.Bytes()}
				client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)

				got, banServer, err := FetchEnvelopeByRoot(t.Context(), client, cfg, blockLookup([]*cltypes.SignedBeaconBlock{block}), root, failWith(tc.validateErr))

				require.NoError(t, err)
				require.Equal(t, tc.wantEnvelope, got != nil)
				if tc.wantBan {
					require.NotEmpty(t, sentinel.banned)
				} else {
					require.Empty(t, sentinel.banned)
				}
				require.Empty(t, sentinel.plainBanned)
				if tc.wantEnvelope {
					banServer(t.Context())
					banServer(t.Context())
					require.Len(t, sentinel.banned, 1)
				}
			})
		})
	}
}

type rangeOnlyEnvelopeSentinel struct {
	envelopeResponseSentinel
}

func (s *rangeOnlyEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if req.Topic != communication.ExecutionPayloadEnvelopesByRangeProtocolV1 {
		return &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "root-peer"}}, nil
	}
	response, err := s.envelopeResponseSentinel.SendRequest(ctx, req, opts...)
	response.Peer.Pid = "range-peer"
	return response, err
}

func TestRequestEnvelopesFranticallyAttributesFirstAcceptedPeer(t *testing.T) {
	root := common.Hash{1}
	newEnvelope := func(signature byte) *cltypes.SignedExecutionPayloadEnvelope {
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
		envelope.Message.BeaconBlockRoot = root
		envelope.Signature[0] = signature
		return envelope
	}
	first, second := newEnvelope(1), newEnvelope(2)
	validateAll := func(*cltypes.SignedExecutionPayloadEnvelope) error { return nil }
	accept := func(received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, servedBy map[common.Hash]string, validate EnvelopeValidator, pid string, responses ...*cltypes.SignedExecutionPayloadEnvelope) {
		acceptEnvelopeResponsesWithValidator(responses, nil, map[common.Hash]struct{}{root: {}}, received, servedBy, validate, pid, nil)
	}

	t.Run("first attempt fails validation", func(t *testing.T) {
		received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
		servedBy := map[common.Hash]string{}
		accept(received, servedBy, failWith(errors.New("local failure")), "peer-1", first)
		require.Empty(t, servedBy)
		accept(received, servedBy, validateAll, "peer-2", second)
		require.Equal(t, map[common.Hash]string{root: "peer-2"}, servedBy)
		require.Same(t, second, received[root])
	})
	t.Run("duplicate from a later peer", func(t *testing.T) {
		received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
		servedBy := map[common.Hash]string{}
		accept(received, servedBy, validateAll, "peer-1", first)
		accept(received, servedBy, validateAll, "peer-2", second)
		require.Equal(t, map[common.Hash]string{root: "peer-1"}, servedBy)
		require.Same(t, first, received[root])
	})
	t.Run("reordered response", func(t *testing.T) {
		received := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}
		servedBy := map[common.Hash]string{}
		accept(received, servedBy, validateAll, "peer-1", second, first)
		require.Equal(t, map[common.Hash]string{root: "peer-1"}, servedBy)
		require.Same(t, second, received[root])
	})
	t.Run("by-range", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			previousExpiration := requestEnvelopeBatchExpiration
			previousRetryInterval := requestEnvelopeRetryInterval
			requestEnvelopeBatchExpiration = time.Second
			requestEnvelopeRetryInterval = time.Millisecond
			t.Cleanup(func() {
				requestEnvelopeBatchExpiration = previousExpiration
				requestEnvelopeRetryInterval = previousRetryInterval
			})
			cfg := gloasFromGenesisConfig()
			cfg.InitializeForkSchedule()
			_, block, envelope := backfilledGloasEnvelopeFixture(t, cfg, 10, clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
			clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
			digest, err := clock.ComputeForkDigest(0)
			require.NoError(t, err)
			var wire bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, envelope, digest[:]...))
			sentinel := &rangeOnlyEnvelopeSentinel{envelopeResponseSentinel{response: wire.Bytes()}}
			client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
			blockRoot := envelope.Message.BeaconBlockRoot

			received, servedBy, err := RequestEnvelopesFrantically(t.Context(), client, [][32]byte{blockRoot},
				NewEnvelopeBlockValidator(cfg, blockLookup([]*cltypes.SignedBeaconBlock{block})), nil, block)

			require.NoError(t, err)
			require.Contains(t, received, blockRoot)
			require.Equal(t, map[common.Hash]string{blockRoot: "range-peer"}, servedBy)
		})
	})
}

func shortenEnvelopeRequestTimers(t *testing.T) {
	previousExpiration := requestEnvelopeBatchExpiration
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeBatchExpiration = 200 * time.Millisecond
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() {
		requestEnvelopeBatchExpiration = previousExpiration
		requestEnvelopeRetryInterval = previousRetryInterval
	})
}

func TestFetchEnvelopeByRootBanServerSharesBanWithFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shortenEnvelopeRequestTimers(t)
		cfg := gloasFromGenesisConfig()
		cfg.InitializeForkSchedule()
		clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
		digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
		require.NoError(t, err)
		block, envelope, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
		sentinel := &envelopeResponseSentinel{response: response.Bytes()}
		client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
		calls := 0
		validate := func(*cltypes.SignedExecutionPayloadEnvelope) error {
			calls++
			if calls == 1 {
				return fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
			}
			return nil
		}

		got, banServer, err := FetchEnvelopeByRoot(t.Context(), client, cfg, blockLookup([]*cltypes.SignedBeaconBlock{block}), root, validate)

		require.NoError(t, err)
		require.NotNil(t, got)
		require.Len(t, sentinel.banned, 1)
		banServer(t.Context())
		require.Len(t, sentinel.banned, 1)
	})
}

func TestRequestEnvelopesFranticallyKeepsServedByWhenBatchExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shortenEnvelopeRequestTimers(t)
		cfg := gloasFromGenesisConfig()
		cfg.InitializeForkSchedule()
		clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
		digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
		require.NoError(t, err)
		_, envelope, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
		client := rpc.NewBeaconRpcP2P(t.Context(), &envelopeResponseSentinel{response: response.Bytes()}, cfg, clock)
		missingRoot := common.Hash{9}

		received, servedBy, err := RequestEnvelopesFrantically(t.Context(), client, [][32]byte{root, missingRoot},
			func(*cltypes.SignedExecutionPayloadEnvelope) error { return nil }, nil)

		require.NoError(t, err)
		require.Contains(t, received, root)
		require.NotContains(t, received, missingRoot)
		require.Equal(t, map[common.Hash]string{root: "mixed-response-peer"}, servedBy)
	})
}

func TestBanOnceBansEachPeerOnce(t *testing.T) {
	var banned []string
	ban := BanOnce(func(_ context.Context, pid string) { banned = append(banned, pid) })
	for _, pid := range []string{"p1", "p1", "p2"} {
		ban(t.Context(), pid)
	}
	require.Equal(t, []string{"p1", "p2"}, banned)
}
