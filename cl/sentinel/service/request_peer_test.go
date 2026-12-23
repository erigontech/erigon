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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/sentinel"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

func TestPeerRequestUsesCallerContext(t *testing.T) {
	requestStarted, requestCancelled := make(chan struct{}), make(chan struct{})
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		handler: http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			close(requestStarted)
			<-request.Context().Done()
			close(requestCancelled)
		}),
	}}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := server.requestPeer(ctx, peer.ID("peer"), &sentinelproto.RequestData{Data: []byte("request")})
		done <- err
	}()

	receivePeerRequestTestValue(t, requestStarted)
	cancel()
	require.ErrorIs(t, receivePeerRequestTestValue(t, done), context.Canceled)
	receivePeerRequestTestValue(t, requestCancelled)
}

func TestPeerProtocolErrorBodyClosesOnCancellation(t *testing.T) {
	body := &blockingResponseBody{closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	stopClose := closeBodyOnCancel(ctx, body)
	defer stopClose()
	done := make(chan error, 1)
	go func() {
		_, err := httpreqresp.ResponseCodeServerError.ErrorMessage(&http.Response{Body: body})
		done <- err
	}()

	cancel()
	require.Error(t, receivePeerRequestTestValue(t, done))
	receivePeerRequestTestValue(t, body.closed)
}

type blockingResponseBody struct {
	closed chan struct{}
}

func (b *blockingResponseBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, errors.New("response body closed")
}

func (b *blockingResponseBody) Close() error {
	select {
	case <-b.closed:
	default:
		close(b.closed)
	}
	return nil
}

var _ io.ReadCloser = (*blockingResponseBody)(nil)

type peerRequestBackendStub struct {
	handler       http.Handler
	useful        *[]peer.ID
	banned        *[]peer.ID
	dropped       *[]peer.ID
	active        int
	pqFork        bool
	lostDuplicate *atomic.Bool
}

func (p peerRequestBackendStub) BanPeer(pid peer.ID) {
	if p.banned != nil {
		*p.banned = append(*p.banned, pid)
	}
}

func (p peerRequestBackendStub) DropPeer(pid peer.ID) {
	if p.dropped != nil {
		*p.dropped = append(*p.dropped, pid)
	}
}

func (p peerRequestBackendStub) MarkPeerUseful(pid peer.ID) {
	if p.useful != nil {
		*p.useful = append(*p.useful, pid)
	}
}

func (p peerRequestBackendStub) GetPeersCount() (int, int, int) { return p.active, 0, 0 }
func (p peerRequestBackendStub) ConsumeDuplicateLoss(peer.ID) bool {
	return p.lostDuplicate != nil && p.lostDuplicate.CompareAndSwap(true, false)
}

func (p peerRequestBackendStub) Config() *sentinel.SentinelConfig {
	config := &sentinel.SentinelConfig{}
	config.MaxPeerCount = 1
	return config
}
func (p peerRequestBackendStub) ReqRespHandler() http.Handler { return p.handler }

func (p peerRequestBackendStub) AtPQFork() bool { return p.pqFork }

func TestMetadataV4NegotiationAtPQ(t *testing.T) {
	key, _, err := crypto.GenerateEd25519Key(nil)
	require.NoError(t, err)
	pid, err := peer.IDFromPrivateKey(key)
	require.NoError(t, err)
	for _, tt := range []struct {
		topic       string
		atFork, ban bool
	}{
		{communication.MetadataProtocolV4, true, false},
		{communication.MetadataProtocolV4, false, true},
		{communication.MetadataProtocolV3, true, true},
	} {
		var dropped, banned []peer.ID
		server := &SentinelServer{logger: log.Root(), peerRequestBackend: peerRequestBackendStub{
			active: 1, pqFork: tt.atFork, dropped: &dropped, banned: &banned,
			handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "protocols not supported", http.StatusBadRequest)
			}),
		}}
		_, err := server.SendPeerRequest(t.Context(), &sentinelproto.RequestDataWithPeer{Pid: pid.String(), Topic: tt.topic})
		require.ErrorContains(t, err, "protocols not supported")
		if tt.ban {
			require.Equal(t, []peer.ID{pid}, banned)
		} else {
			require.Empty(t, dropped)
			require.Empty(t, banned)
		}
	}
}

// The server cannot tell valid data from junk, so it credits nothing itself; the caller reports a
// decoded data answer through RewardPeer.
func TestRewardPeerMarksThePeerUseful(t *testing.T) {
	var useful []peer.ID
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("REQRESP-RESPONSE-CODE", "0")
			_, _ = w.Write([]byte("answer"))
		}),
		useful: &useful,
	}}
	_, err := server.requestPeer(t.Context(), peer.ID("peer"), &sentinelproto.RequestData{Topic: communication.BeaconBlocksByRangeProtocolV2, Data: []byte("request")})
	require.NoError(t, err)
	require.Empty(t, useful, "a raw answer is not credited")

	key, _, err := crypto.GenerateEd25519Key(nil)
	require.NoError(t, err)
	pid, err := peer.IDFromPrivateKey(key)
	require.NoError(t, err)
	_, err = server.RewardPeer(t.Context(), &sentinelproto.Peer{Pid: pid.String()})
	require.NoError(t, err)
	require.Equal(t, []peer.ID{pid}, useful)

	_, err = server.RewardPeer(t.Context(), &sentinelproto.Peer{Pid: "not a peer id"})
	require.Error(t, err)
}

// A request cut by a duplicate connection closing is not the peer's fault, and dropping the peer
// would close the connection it still has.
func TestFailedRequestKeepsAPeerThatJustLostADuplicateConnection(t *testing.T) {
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{active: 1}}
	require.True(t, server.dropOnFailure(peer.ID("peer"), nil))
	lost := &atomic.Bool{}
	lost.Store(true)
	server.peerRequestBackend = peerRequestBackendStub{active: 0, lostDuplicate: lost}
	require.False(t, server.dropOnFailure(peer.ID("peer"), nil), "below the peer limit failures never drop")
	require.True(t, lost.Load(), "a failure that drops nothing leaves the loss for the next one")
	server.peerRequestBackend = peerRequestBackendStub{active: 1, lostDuplicate: lost}
	require.False(t, server.dropOnFailure(peer.ID("peer"), nil))
	require.True(t, server.dropOnFailure(peer.ID("peer"), nil), "one loss excuses one failure")
}

func TestOverCapResponseIsNotExcusedByADuplicateLoss(t *testing.T) {
	lost := &atomic.Bool{}
	lost.Store(true)
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{active: 1, lostDuplicate: lost}}
	require.True(t, server.dropOnFailure(peer.ID("peer"), fmt.Errorf("read body: %w", httpreqresp.ErrResponseTooLarge)))
	require.True(t, lost.Load(), "the loss stays for a failure it can excuse")
}

// A cut stream cannot send an error code, so a peer-sent error code drops the peer at the limit
// without using up a duplicate loss.
func TestPeerErrorCodeIsNotExcusedByADuplicateLoss(t *testing.T) {
	lost := &atomic.Bool{}
	lost.Store(true)
	var dropped []peer.ID
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		active:        1,
		lostDuplicate: lost,
		dropped:       &dropped,
		handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("REQRESP-RESPONSE-CODE", strconv.Itoa(int(httpreqresp.ResponseCodeServerError)))
			_, _ = w.Write([]byte{0})
		}),
	}}
	_, _ = server.requestPeer(t.Context(), peer.ID("peer"), &sentinelproto.RequestData{Data: []byte("request")})
	require.Equal(t, []peer.ID{"peer"}, dropped)
	require.True(t, lost.Load(), "the loss stays for a failure it can excuse")
}

// The duplicate can close while the request runs, so the drop decision is taken when the request
// fails.
func TestRequestCutByADuplicateCloseKeepsThePeer(t *testing.T) {
	lost := &atomic.Bool{}
	var dropped []peer.ID
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		active:        1,
		lostDuplicate: lost,
		dropped:       &dropped,
		handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			lost.Store(true)
			w.WriteHeader(http.StatusBadRequest)
		}),
	}}
	_, err := server.requestPeer(t.Context(), peer.ID("peer"), &sentinelproto.RequestData{Data: []byte("request")})
	var httpErr *HTTPError
	require.ErrorAs(t, err, &httpErr)
	require.Empty(t, dropped)
}

func receivePeerRequestTestValue[T any](t *testing.T, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for peer request")
		var zero T
		return zero
	}
}

// Requests to one peer share MAX_CONCURRENT_REQUESTS open streams per request type, across protocol versions and alternatives lists.
func TestPeerRequestLimitsConcurrentStreamsPerPeerAndRequestType(t *testing.T) {
	release := make(chan struct{})
	reached := make(chan string, 8)
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		handler: http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			reached <- request.Header.Get("REQRESP-PEER-ID") + " " + request.Header.Get("REQRESP-TOPIC")
			<-release
		}),
	}}
	request := func(pid, topic string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := server.requestPeer(t.Context(), peer.ID(pid), &sentinelproto.RequestData{Topic: topic, Data: []byte("request")})
			done <- err
		}()
		return done
	}

	blocksByRange := communication.BeaconBlocksByRangeProtocolV2 + "," + communication.BeaconBlocksByRangeProtocolV1
	first, second := request("a", blocksByRange), request("a", blocksByRange)
	receivePeerRequestTestValue(t, reached)
	receivePeerRequestTestValue(t, reached)

	require.ErrorIs(t, receivePeerRequestTestValue(t, request("a", communication.BeaconBlocksByRangeProtocolV2)), ErrPeerBusy)
	otherPeer := request("b", communication.BeaconBlocksByRangeProtocolV1)
	otherRequestType := request("a", communication.DataColumnSidecarsByRootProtocolV1)
	receivePeerRequestTestValue(t, reached)
	receivePeerRequestTestValue(t, reached)

	close(release)
	for _, done := range []<-chan error{first, second, otherPeer, otherRequestType} {
		require.NotErrorIs(t, receivePeerRequestTestValue(t, done), ErrPeerBusy)
	}
	require.NotErrorIs(t, receivePeerRequestTestValue(t, request("a", communication.BeaconBlocksByRangeProtocolV2)), ErrPeerBusy, "finished streams free their slots")
}

func TestSmallRequestDoesNotWaitBehindBulkRequests(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	reached := make(chan struct{}, 4)
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		handler: http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			reached <- struct{}{}
			<-release
		}),
	}}
	bulk := func(pid string) {
		go func() {
			_, _ = server.requestPeer(t.Context(), peer.ID(pid), &sentinelproto.RequestData{Topic: communication.BeaconBlocksByRangeProtocolV2, Data: []byte{1}, MaxResponseBytes: math.MaxUint64})
		}()
	}
	bulk("a")
	bulk("b")
	receivePeerRequestTestValue(t, reached)
	receivePeerRequestTestValue(t, reached)
	bulk("c")
	time.Sleep(100 * time.Millisecond) // the third bulk request is now queued

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	go func() {
		_, _ = server.requestPeer(ctx, peer.ID("d"), &sentinelproto.RequestData{Topic: communication.MetadataProtocolV2, Data: []byte{1}})
	}()
	receivePeerRequestTestValue(t, reached)
}

// Responses are buffered whole, so max-size requests in flight share one byte budget: a third must wait, without a stream.
func TestPeerRequestsShareAResponseBudget(t *testing.T) {
	release := make(chan struct{})
	reached := make(chan struct{}, 4)
	server := &SentinelServer{peerRequestBackend: peerRequestBackendStub{
		handler: http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			reached <- struct{}{}
			<-release
		}),
	}}
	blocksByRange := " " + communication.BeaconBlocksByRangeProtocolV2 + " , " + communication.BeaconBlocksByRangeProtocolV1 // the handler trims each alternative
	request := func(pid string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := server.requestPeer(t.Context(), peer.ID(pid), &sentinelproto.RequestData{Topic: blocksByRange, Data: []byte("request"), MaxResponseBytes: math.MaxUint64})
			done <- err
		}()
		return done
	}

	first, second, third := request("a"), request("a"), request("a")
	receivePeerRequestTestValue(t, reached)
	receivePeerRequestTestValue(t, reached)
	select {
	case <-reached:
		t.Fatal("a third max-size request ran while two held the budget")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	receivePeerRequestTestValue(t, reached)
	for _, done := range []<-chan error{first, second, third} {
		require.NotErrorIs(t, receivePeerRequestTestValue(t, done), ErrPeerBusy, "a request waiting for budget holds no stream")
	}
}
