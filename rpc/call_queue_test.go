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
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

// dialWork serves the work service over a real websocket. The returned socket is the client's.
func dialWork(t *testing.T, callLimit, queueLimit int64) (*Server, *websocket.Conn, net.Conn) {
	t.Helper()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := newTestServer(logger)
	server.callLimit = callLimit
	server.queueLimit = queueLimit
	require.NoError(t, server.RegisterName("work", new(workService)))
	httpServer := httptest.NewServer(server.WebsocketHandler([]string{"*"}, nil, false, logger))
	t.Cleanup(httpServer.Close)
	t.Cleanup(server.Stop)

	var socket net.Conn
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		var err error
		socket, err = new(net.Dialer).DialContext(ctx, network, addr)
		return socket, err
	}}}
	conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(httpServer.URL, "http"), &websocket.DialOptions{HTTPClient: client})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return server, conn, socket
}

// paddedCall is a call of about size bytes.
func paddedCall(id int, method string, size int) []byte {
	return fmt.Appendf(nil, `{"jsonrpc":"2.0","id":%d,"method":"work_%s","pad":"%s"}`, id, method, strings.Repeat("x", size))
}

func send(t *testing.T, conn *websocket.Conn, request []byte) {
	t.Helper()
	require.NoError(t, conn.Write(t.Context(), websocket.MessageText, request))
}

func heapInUse() int64 {
	runtime.GC()
	runtime.GC() // the second one also empties the pools
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func TestAnsweredRequestsAreFreed(t *testing.T) {
	const size = int(1 * datasize.MB)
	const answered = 8
	for name, first := range map[string][]string{
		"idle connection": nil,
		// The long call waits first, so the requests after it queue behind it.
		"while a long call runs": {"second", "second", "block"},
	} {
		t.Run(name, func(t *testing.T) {
			_, conn, _ := dialWork(t, 2, maxQueuedBytes)
			before := heapInUse()
			answers := answered
			for i, method := range first {
				send(t, conn, []byte(workCall(i, method)))
				if method != "block" {
					answers++
				}
			}
			for i := range answered {
				send(t, conn, paddedCall(i, "nap", size))
			}
			for range answers {
				_, _, err := conn.Read(t.Context())
				require.NoError(t, err)
			}
			require.Eventually(t, func() bool { return heapInUse()-before < int64(size) }, 5*time.Second, 50*time.Millisecond)
		})
	}
}

// The queue must not hold much more memory than it counts.
func TestQueuedBytesCoverTheHeap(t *testing.T) {
	for _, size := range []int{40, 1000, 33_000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			count := int(8*datasize.MB) / (size + 512)
			type result struct {
				counted, heap int64
				err           error
			}
			done := make(chan result, 1)
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					done <- result{err: err}
					return
				}
				defer func() { _ = conn.CloseNow() }()
				codec := newWebsocketCodec(conn, nil, &ingressBudget{limit: defaultIngressBudget}, wsMessageSizeLimit, "", nil, "")
				held := make([]*queuedRequest, 0, count)
				before := heapInUse()
				var res result
				for range count {
					msgs, _, err := codec.ReadBatch(0)
					if err != nil {
						done <- result{err: err}
						return
					}
					request := newQueuedRequest(codec, len(msgs), 1, func(func()) { runtime.KeepAlive(msgs) })
					res.counted += request.bytes
					held = append(held, request)
				}
				res.heap = heapInUse() - before
				runtime.KeepAlive(held)
				done <- res
			}))
			defer httpServer.Close()
			conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)
			require.NoError(t, err)
			if resp != nil && resp.Body != nil {
				defer resp.Body.Close()
			}
			defer func() { _ = conn.CloseNow() }()
			for i := range count {
				send(t, conn, paddedCall(i, "quick", size))
			}
			res := <-done
			require.NoError(t, res.err)
			t.Logf("counted %d, heap %d", res.counted, res.heap)
			require.LessOrEqual(t, float64(res.heap), 1.1*float64(res.counted))
		})
	}
}

func TestLargeRequestsMayWait(t *testing.T) {
	server, conn, _ := dialWork(t, 1, maxQueuedBytes)
	conn.CloseRead(t.Context())
	send(t, conn, []byte(workCall(0, "block")))
	for i := range 2 {
		send(t, conn, paddedCall(i, "block", int(9*datasize.MB)))
	}
	require.NoError(t, conn.Ping(t.Context())) // answered once the requests are read
	require.Equal(t, 1, server.codecs.Cardinality())
}

func TestFullCallQueueTellsTheReason(t *testing.T) {
	for name, request := range map[string]string{
		"calls":   workCall(0, "block"),
		"batches": workBatch(2, "block"),
	} {
		t.Run(name, func(t *testing.T) {
			rejected := callQueueRejected.GetValueUint64()
			_, conn, _ := dialWork(t, 1, 1)
			for range 3 {
				send(t, conn, []byte(request))
			}
			_, _, err := conn.Read(t.Context())
			var closed websocket.CloseError
			require.ErrorAs(t, err, &closed)
			require.Equal(t, websocket.StatusPolicyViolation, closed.Code)
			require.Equal(t, errCallQueueFull.Error(), closed.Reason)
			require.Equal(t, rejected+1, callQueueRejected.GetValueUint64())
		})
	}
}

// The client gets no time to stay connected by not finishing the close handshake.
func TestFullCallQueueClosesAtOnce(t *testing.T) {
	t.Parallel()
	for name, last := range map[string][]byte{
		"no answer to the close frame": nil,
		"part of the next frame":       append(binary.BigEndian.AppendUint16([]byte{0x81, 0x80 | 126}, 1000), 1, 2, 3, 4, 'x'),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, conn, socket := dialWork(t, 1, 1)
			for i := range 2 {
				send(t, conn, []byte(workCall(i, "block")))
			}
			third := []byte(workCall(2, "block"))
			frame := append([]byte{0x81, 0x80 | byte(len(third)), 0, 0, 0, 0}, third...) // a zero mask
			_, err := socket.Write(append(frame, last...))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return server.codecs.Cardinality() == 0 }, 2*time.Second, 10*time.Millisecond)
		})
	}
}
