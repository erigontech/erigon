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

package httpreqresp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/common/snappypool"
)

func TestMaxResponseBodySize(t *testing.T) {
	// Drive the cap off communication.AllProtocols, the single source of truth for response-size
	// classification, so a protocol added there is automatically covered here.
	ceiling := maxMultiChunkResponse
	const budget = 5 * 1024 * 1024
	for _, p := range communication.AllProtocols {
		if !p.MultiChunk {
			// Single-object protocols ignore the caller's byte budget.
			require.EqualValuesf(t, maxSingleObjectResponse, MaxResponseBodySize(p.ID, 0),
				"single-object protocol %s must get the tight cap", p.ID)
			require.EqualValuesf(t, maxSingleObjectResponse, MaxResponseBodySize(p.ID, budget),
				"single-object protocol %s must ignore the byte budget", p.ID)
			continue
		}
		// No budget falls back to the tight single-object cap, not the multi-chunk ceiling, so a
		// caller that forgets to size a budget can't turn a flood into an OOM.
		require.EqualValuesf(t, maxSingleObjectResponse, MaxResponseBodySize(p.ID, 0),
			"multi-chunk protocol %s with no budget must get the tight cap, not the ceiling", p.ID)
		// A budget below the ceiling is honored as-is (an internal, wire-sized value).
		require.EqualValuesf(t, budget, MaxResponseBodySize(p.ID, budget),
			"multi-chunk protocol %s must honor the caller's byte budget", p.ID)
		require.Lessf(t, MaxResponseBodySize(p.ID, budget), ceiling,
			"multi-chunk protocol %s with a small budget must be tighter than the ceiling", p.ID)
		// A budget above the ceiling is clamped to it, so a miscomputed or overflowed budget
		// can't make the handler stream more than the ceiling.
		require.EqualValuesf(t, ceiling, MaxResponseBodySize(p.ID, ceiling+1),
			"multi-chunk protocol %s must clamp a budget above the ceiling", p.ID)
	}
}

func TestMaxMultiChunkResponse(t *testing.T) {
	const want = uint64(64 * (32 + 10485760 + 10485760/6 + 64))
	require.Equal(t, want, maxMultiChunkResponse)
}

// maxBytesReader streams up to its limit and then signals ErrResponseTooLarge instead of
// truncating, so an over-cap peer response surfaces as an explicit read error to the caller.
func TestMaxBytesReader(t *testing.T) {
	const limit = 1024
	for _, tc := range []struct {
		name    string
		size    int
		wantLen int
		wantErr bool
	}{
		{"under limit", limit - 1, limit - 1, false},
		{"at limit", limit, limit, false},
		{"one over limit", limit + 1, limit, true},
		{"far over limit", 64 * limit, limit, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Repeat([]byte{0xab}, tc.size)
			got, err := io.ReadAll(newMaxBytesReader(bytes.NewReader(data), limit))
			require.Len(t, got, tc.wantLen)
			require.Equal(t, data[:tc.wantLen], got, "bytes within the limit must pass through unchanged")
			if tc.wantErr {
				require.ErrorIs(t, err, ErrResponseTooLarge)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestResponseCodeErrorMessageReturnsBodyReadError(t *testing.T) {
	resp := &http.Response{
		Body: io.NopCloser(newMaxBytesReader(bytes.NewReader(bytes.Repeat([]byte{0x80}, 8)), 4)),
	}

	_, err := ResponseCodeResourceUnavailable.ErrorMessage(resp)
	require.ErrorIs(t, err, ErrResponseTooLarge)
}

func TestResponseCodeErrorMessageRejectsOverlongLengthVarint(t *testing.T) {
	resp := &http.Response{
		Body: io.NopCloser(bytes.NewReader(bytes.Repeat([]byte{0x80}, 10))),
	}

	_, err := ResponseCodeResourceUnavailable.ErrorMessage(resp)
	require.ErrorIs(t, err, errMalformedErrorMessageLength)
}

func TestResponseCodeErrorMessageCapsDecodedMessage(t *testing.T) {
	var body bytes.Buffer
	body.WriteByte(0x01)
	sw := snappypool.Writer(&body)
	defer snappypool.PutWriter(sw)
	_, err := sw.Write(bytes.Repeat([]byte{'x'}, maxErrorMessageBytes+1))
	require.NoError(t, err)
	require.NoError(t, sw.Close())

	resp := &http.Response{
		Body: io.NopCloser(&body),
	}

	msg, err := ResponseCodeResourceUnavailable.ErrorMessage(resp)
	require.NoError(t, err)
	require.Len(t, msg, maxErrorMessageBytes)
}

// Do must not retain the handler's write buffer: callers such as http.Error hand Write fmt's
// pooled buffer, which is reused after the call returns. If Do aliased it, a concurrent reuse of
// that buffer would race with a caller reading resp.Body (the handshake.ValidatePeer path).
func TestDoCopiesHandlerWriteBuffer(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := []byte("hello")
		_, _ = w.Write(buf)
		copy(buf, "XXXXX") // simulate fmt reusing its pooled buffer after Write returns
	})
	req, err := http.NewRequestWithContext(t.Context(), "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	resp, err := Do(h, req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "hello", string(body), "Do must copy, not alias, the handler's write buffer")
}

// When Do returns early on a cancelled request context, a streaming response body that the handler
// publishes afterwards owns a live stream; Do must still close it so the stream isn't leaked.
func TestDoClosesStreamingBodyOnContextCancel(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	closed := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		if cw, ok := w.(*captureWriter); ok {
			cw.setStreamingBody(&signalCloser{closed: closed})
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		resp, doErr := Do(h, req)
		if resp != nil {
			resp.Body.Close()
		}
		errCh <- doErr
	}()

	<-started
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled, "Do must return the context error when the request is cancelled")

	close(release) // let the handler finish and publish its streaming body
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Do leaked the streaming body: it was never closed after context cancel")
	}
}

func TestDoPrefersContextErrorToReadyResponse(t *testing.T) {
	for range 100 {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			closed := make(chan struct{})
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.(*captureWriter).setStreamingBody(&signalCloser{closed: closed})
				cancel()
			})
			req, err := http.NewRequestWithContext(waitForHandlerContext{ctx}, "GET", "http://service.internal/", http.NoBody)
			require.NoError(t, err)

			resp, err := Do(h, req)
			if resp != nil {
				resp.Body.Close()
			}
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, resp)
			synctest.Wait()
			select {
			case <-closed:
			default:
				t.Fatal("Do did not close the cancelled response body")
			}
		})
	}
}

type waitForHandlerContext struct{ context.Context }

func (c waitForHandlerContext) Done() <-chan struct{} {
	// Let the handler finish so its response and cancellation are both ready.
	synctest.Wait()
	return c.Context.Done()
}

func TestRequestContextCancelClosesEstablishedStream(t *testing.T) {
	const topic = protocol.ID("/erigon/test/cancel/1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	victim, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { victim.Close() })
	peerHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { peerHost.Close() })

	established := make(chan struct{})
	releasePeer := make(chan struct{})
	peerHost.SetStreamHandler(topic, func(s network.Stream) {
		close(established)
		<-releasePeer
		s.Close()
	})
	t.Cleanup(func() { close(releasePeer) })
	require.NoError(t, victim.Connect(ctx, peer.AddrInfo{ID: peerHost.ID(), Addrs: peerHost.Addrs()}))

	req, err := http.NewRequestWithContext(ctx, "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	req.Header.Set(PeerIdHeader, peerHost.ID().String())
	req.Header.Set(TopicHeader, string(topic))
	errCh := make(chan error, 1)
	go func() {
		resp, doErr := Do(NewRequestHandler(victim), req)
		if resp != nil {
			resp.Body.Close()
		}
		errCh <- doErr
	}()

	select {
	case <-established:
	case <-time.After(5 * time.Second):
		t.Fatal("libp2p stream was not established")
	}
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.Eventually(t, func() bool {
		for _, conn := range victim.Network().ConnsToPeer(peerHost.ID()) {
			if len(conn.GetStreams()) != 0 {
				return false
			}
		}
		return true
	}, time.Second, 10*time.Millisecond, "request cancellation left the underlying libp2p stream active")
}

type signalCloser struct{ closed chan struct{} }

func (s *signalCloser) Read([]byte) (int, error) { return 0, io.EOF }
func (s *signalCloser) Close() error             { close(s.closed); return nil }

// A handler panic must not crash the process or block Do forever (background-context callers never
// cancel); Do recovers in the handler goroutine and publishes a 500.
func TestDoRecoversHandlerPanic(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})
	req, err := http.NewRequestWithContext(t.Context(), "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	resp, err := Do(h, req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	body, _ := io.ReadAll(resp.Body)
	require.Contains(t, string(body), "handler panic", "the recovered panic should surface in the response body")
}

// Production reaches the handler through a chi.Router (sentinel.go), not directly, and Do's
// streaming hand-off needs the handler to receive the exact *captureWriter Do created. This guards
// that chi (or any routing middleware added later) passes the ResponseWriter through untouched;
// otherwise the *captureWriter assertion would 500 every req/resp in production.
func TestDoThroughChiRouterPreservesStreamingHandoff(t *testing.T) {
	const want = "streamed-through-chi"
	gotCaptureWriter := false
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cw, ok := w.(*captureWriter)
		gotCaptureWriter = ok
		if !ok {
			return
		}
		cw.setStreamingBody(io.NopCloser(bytes.NewReader([]byte(want))))
	})
	mux := chi.NewRouter()
	mux.Get("/", h)

	req, err := http.NewRequestWithContext(t.Context(), "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	resp, err := Do(mux, req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.True(t, gotCaptureWriter, "handler routed through chi must receive Do's *captureWriter")
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, want, string(body), "a streaming body set inside a chi-routed handler must reach the caller")
}

// fetchPeerResponse stands up two libp2p hosts, has the peer answer the given topic with a success
// code byte followed by payloadSize bytes, and returns the status code, the REQRESP-RESPONSE-CODE
// header, the body bytes the caller could read, and the error reading that body produced.
// maxResponseBytes (when > 0) is sent as the byte-budget hint that sizes the multi-chunk cap.
func fetchPeerResponse(t *testing.T, topic string, payloadSize int, maxResponseBytes uint64) (int, string, []byte, error) {
	t.Helper()
	return fetchFromPeer(t, topic, maxResponseBytes, func(s network.Stream) {
		buf := make([]byte, 1024*1024)
		for sent := 0; sent < payloadSize; {
			chunk := buf
			if remaining := payloadSize - sent; remaining < len(chunk) {
				chunk = chunk[:remaining]
			}
			n, err := s.Write(chunk)
			if err != nil {
				return
			}
			sent += n
		}
	})
}

// fetchFromPeer has the peer drain the request, write a success code byte and then call respond.
func fetchFromPeer(t *testing.T, topic string, maxResponseBytes uint64, respond func(network.Stream)) (int, string, []byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	victim, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { victim.Close() })

	peerHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { peerHost.Close() })

	peerHost.SetStreamHandler(protocol.ID(topic), func(s network.Stream) {
		defer s.Close()
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = io.Copy(io.Discard, s)
		if _, err := s.Write([]byte{0x00}); err != nil {
			return
		}
		respond(s)
	})

	require.NoError(t, victim.Connect(ctx, peer.AddrInfo{ID: peerHost.ID(), Addrs: peerHost.Addrs()}))

	req, err := http.NewRequestWithContext(ctx, "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	req.Header.Set("REQRESP-PEER-ID", peerHost.ID().String())
	req.Header.Set("REQRESP-TOPIC", topic)
	if maxResponseBytes > 0 {
		req.Header.Set(MaxResponseBytesHeader, strconv.FormatUint(maxResponseBytes, 10))
	}

	// Mirror production wiring (sentinel.go): the handler is reached through a chi router, not
	// called directly, so these flood/budget assertions exercise the real Do->chi->handler path.
	mux := chi.NewRouter()
	mux.Get("/", NewRequestHandler(victim))
	resp, err := Do(mux, req)
	require.NoError(t, err)
	defer resp.Body.Close()

	body, readErr := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("REQRESP-RESPONSE-CODE"), body, readErr
}

func fetchPeerEmptyCloseResponse(t *testing.T, topic string) (int, string, string, []byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	victim, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { victim.Close() })

	peerHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { peerHost.Close() })

	peerHost.SetStreamHandler(protocol.ID(topic), func(s network.Stream) {
		defer s.Close()
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = io.Copy(io.Discard, s)
	})

	require.NoError(t, victim.Connect(ctx, peer.AddrInfo{ID: peerHost.ID(), Addrs: peerHost.Addrs()}))

	req, err := http.NewRequestWithContext(ctx, "GET", "http://service.internal/", http.NoBody)
	require.NoError(t, err)
	req.Header.Set("REQRESP-PEER-ID", peerHost.ID().String())
	req.Header.Set("REQRESP-TOPIC", topic)

	mux := chi.NewRouter()
	mux.Get("/", NewRequestHandler(victim))
	resp, err := Do(mux, req)
	require.NoError(t, err)
	defer resp.Body.Close()

	body, readErr := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("REQRESP-RESPONSE-CODE"), resp.Header.Get("REQRESP-TOPIC"), body, readErr
}

// A peer that floods its response stream must not be able to make the node buffer an unbounded
// amount of memory: a compliant single-object response streams through in full, but a flood is
// bounded at the cap and surfaces an explicit ErrResponseTooLarge rather than being silently
// truncated and accepted.
func TestResponseBodyRejectedOnFlood(t *testing.T) {
	status, code, body, err := fetchPeerResponse(t, communication.StatusProtocolV1, 1000, 0)
	require.NoError(t, err, "a compliant response must stream through without error")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "0", code, "a compliant response carries the peer's success code")
	require.Len(t, body, 1000, "a compliant single-object response must pass through in full")

	const floodSize = 40 * 1024 * 1024 // well above the single-object cap
	_, _, body, err = fetchPeerResponse(t, communication.StatusProtocolV1, floodSize, 0)
	require.ErrorIs(t, err, ErrResponseTooLarge,
		"a single-object flood must surface an explicit too-large error, not be truncated and accepted")
	require.LessOrEqual(t, len(body), maxSingleObjectResponse,
		"the caller must never read more than the single-object cap from a flooding peer")
}

func TestMultiChunkEmptyCloseSynthesizesSuccess(t *testing.T) {
	status, code, topic, body, err := fetchPeerEmptyCloseResponse(t, communication.DataColumnSidecarsByRangeProtocolV1)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "0", code)
	require.Equal(t, communication.DataColumnSidecarsByRangeProtocolV1, topic)
	require.Empty(t, body)
}

func TestSingleChunkEmptyCloseReturnsBadRequest(t *testing.T) {
	status, code, _, body, err := fetchPeerEmptyCloseResponse(t, communication.StatusProtocolV1)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, status)
	require.Empty(t, code)
	require.Contains(t, string(body), "Read Code: EOF")
}

// A multi-chunk request that reaches the handler without a caller budget (a caller that failed to
// size one, or an empty request) must fall back to the tight single-object cap, not the multi-chunk
// ceiling — so a missing budget can never let a flooding peer drive an OOM. A budgeted multi-chunk
// response above the single-object cap still passes; see TestMultiChunkResponseRejectedOverByteBudget.
func TestMultiChunkResponseCappedWithoutBudget(t *testing.T) {
	const floodSize = 5 * 1024 * 1024 // above the single-object cap
	_, _, body, err := fetchPeerResponse(t, communication.BeaconBlocksByRangeProtocolV2, floodSize, 0)
	require.ErrorIs(t, err, ErrResponseTooLarge,
		"an unbudgeted multi-chunk response over the single-object cap must be rejected, not streamed toward the ceiling")
	require.LessOrEqual(t, len(body), maxSingleObjectResponse,
		"an unbudgeted multi-chunk flood must be bounded by the single-object cap")
}

// The multi-chunk cap honors the caller's byte budget: a response within it streams through in
// full, a flood beyond it surfaces ErrResponseTooLarge (not truncated, and not clamped to the
// single-object cap).
func TestMultiChunkResponseRejectedOverByteBudget(t *testing.T) {
	const budget = 8 * 1024 * 1024

	const okSize = 4 * 1024 * 1024 // within the budget
	status, _, body, err := fetchPeerResponse(t, communication.BeaconBlocksByRangeProtocolV2, okSize, budget)
	require.NoError(t, err, "a response within the budget must stream through without error")
	require.Equal(t, http.StatusOK, status)
	require.EqualValues(t, okSize, len(body), "a response within the budget must pass through in full")

	const floodSize = 40 * 1024 * 1024 // > budget, < the ceiling
	_, _, body, err = fetchPeerResponse(t, communication.BeaconBlocksByRangeProtocolV2, floodSize, budget)
	require.ErrorIs(t, err, ErrResponseTooLarge,
		"a multi-chunk response over the byte budget must be rejected")
	require.LessOrEqual(t, len(body), budget,
		"a multi-chunk flood must be bounded by the caller's byte budget")
}

func writeParts(s network.Stream, parts int, gap time.Duration) {
	for range parts {
		time.Sleep(gap)
		if _, err := s.Write(make([]byte, 1024)); err != nil {
			return
		}
	}
}

func TestResponseReadDeadlineIsPerPart(t *testing.T) {
	previous := respTimeout
	respTimeout = 300 * time.Millisecond
	t.Cleanup(func() { respTimeout = previous })

	_, _, body, err := fetchFromPeer(t, communication.BeaconBlocksByRangeProtocolV2, 1<<20, func(s network.Stream) {
		writeParts(s, 8, 100*time.Millisecond)
	})
	require.NoError(t, err, "a response that keeps arriving must not be cut by a whole-response deadline")
	require.Len(t, body, 8*1024)

	_, _, _, err = fetchFromPeer(t, communication.BeaconBlocksByRangeProtocolV2, 1<<20, func(s network.Stream) {
		writeParts(s, 1, 0)
		writeParts(s, 1, 2*time.Second)
	})
	requireTimeout(t, err, "a peer that stalls mid-response must be cut after RESP_TIMEOUT")

	_, _, _, err = fetchFromPeer(t, communication.StatusProtocolV1, 0, func(s network.Stream) {
		writeParts(s, 8, 100*time.Millisecond)
	})
	requireTimeout(t, err, "a single-chunk response must arrive within RESP_TIMEOUT")
}

func requireTimeout(t *testing.T, err error, msg string) {
	t.Helper()
	var netErr net.Error
	require.ErrorAs(t, err, &netErr, msg)
	require.True(t, netErr.Timeout(), msg)
}

func TestIsResourceUnavailable(t *testing.T) {
	require.False(t, IsResourceUnavailable(nil))
	require.True(t, IsResourceUnavailable(&PeerResponseError{
		Code: ResponseCodeResourceUnavailable,
	}))
	require.True(t, IsResourceUnavailable(fmt.Errorf("wrapped: %w", &PeerResponseError{
		Code: ResponseCodeResourceUnavailable,
	})))
	require.False(t, IsResourceUnavailable(&PeerResponseError{
		Code:    ResponseCodeServerError,
		Message: "broken",
	}))
	require.False(t, IsResourceUnavailable(&HTTPError{
		StatusCode: 400,
		Body:       "Read Code: EOF",
	}))
	require.False(t, IsResourceUnavailable(errors.New("peer error code: 2 (server error). Error message: broken")))
}
