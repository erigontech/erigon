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
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type workClient struct {
	*websocket.Conn
	service *workService
	server  *Server
	socket  net.Conn      // the client's side of the connection
	served  chan struct{} // closed once the server has closed the connection

	openGate func() // ends the Wait calls
}

// dialWork serves the work service over a real websocket.
func dialWork(t *testing.T, callLimit, queueLimit int64) *workClient {
	t.Helper()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := newTestServer(logger)
	server.callLimit = callLimit
	server.queueLimit = queueLimit
	client := &workClient{
		service: &workService{gate: make(chan struct{}), holdEvent: make(chan struct{})},
		server:  server,
		served:  make(chan struct{}),
	}
	client.openGate = sync.OnceFunc(func() { close(client.service.gate) })
	require.NoError(t, server.RegisterName("work", client.service))
	handler := server.WebsocketHandler([]string{"*"}, nil, false, logger)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(client.served)
		handler.ServeHTTP(w, r)
	}))
	// Windows can take a write of any size into its send buffer, so without this a large answer may
	// not wait for the client to read.
	httpServer.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		assert.NoError(t, conn.(*net.TCPConn).SetWriteBuffer(0))
		return ctx
	}
	httpServer.Start()
	t.Cleanup(httpServer.Close)
	t.Cleanup(server.Stop)
	t.Cleanup(client.openGate) // the server waits for its calls
	client.dial(t, httpServer)
	return client
}

func (c *workClient) dial(t *testing.T, httpServer *httptest.Server) {
	t.Helper()
	httpClient := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		var err error
		c.socket, err = new(net.Dialer).DialContext(ctx, network, addr)
		return c.socket, err
	}}}
	conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(httpServer.URL, "http"), &websocket.DialOptions{HTTPClient: httpClient})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	c.Conn = conn
	t.Cleanup(func() { _ = conn.CloseNow() })
}

func (c *workClient) send(t *testing.T, requests ...string) {
	t.Helper()
	for _, request := range requests {
		require.NoError(t, c.Write(t.Context(), websocket.MessageText, []byte(request)))
	}
}

func (c *workClient) waitRunning(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return c.service.running.Load() > 0 }, 5*time.Second, time.Millisecond)
}

func (c *workClient) waitClosed(t *testing.T) {
	t.Helper()
	select {
	case <-c.served:
	case <-time.After(2 * time.Second):
		t.Fatal("the server did not close the connection")
	}
}

// paddedCall is a call of about size bytes.
func paddedCall(id int, method string, size int) string {
	return strings.TrimSuffix(workCall(id, method), "}") + `,"pad":"` + strings.Repeat("x", size) + `"}`
}

func heapInUse() int64 {
	runtime.GC()
	runtime.GC() // the second one also empties the pools
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func TestAnsweredRequestsAreFreed(t *testing.T) {
	const (
		size     = 2 * smallBodyLimit
		answered = 8
	)
	for name, first := range map[string][]string{
		"idle connection": nil,
		// The long call waits first, so the requests after it queue behind it.
		"while a long call runs": {"wait", "wait", "block"},
	} {
		t.Run(name, func(t *testing.T) {
			client := dialWork(t, 2, maxQueuedBytes)
			before := heapInUse()
			answers := answered
			for i, method := range first {
				client.send(t, workCall(i, method))
				if method != "block" {
					answers++
				}
			}
			for i := range answered {
				client.send(t, paddedCall(i, "quick", int(size)))
			}
			if first != nil {
				require.Eventually(t, func() bool { return client.server.ingress.used.Load() >= answered*(size-smallBodyLimit) },
					5*time.Second, time.Millisecond, "the requests do not wait behind the long call")
			}
			client.openGate()
			for range answers {
				_, _, err := client.Read(t.Context())
				require.NoError(t, err)
			}
			require.Eventually(t, func() bool { return heapInUse()-before < size }, 5*time.Second, 50*time.Millisecond)
		})
	}
}

// The queue must not hold much more memory than it counts.
func TestQueuedBytesCoverTheHeap(t *testing.T) {
	for name, message := range map[string]string{
		"small call":    paddedCall(1, "quick", 40),
		"1 KB call":     paddedCall(1, "quick", 1000),
		"33 KB call":    paddedCall(1, "quick", 33_000),
		"batch":         workBatch(100, "quick"),
		"long method":   workCall(1, strings.Repeat("x", 33_000)),
		"error data":    `{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"","data":[` + strings.Repeat("{},", 11_000) + `{}]}}`,
		"error message": `{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"` + strings.Repeat("x", 33_000) + `"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			count := int(8*datasize.MB) / (len(message) + 512)
			type result struct {
				counted, heap int64
				err           error
			}
			done := make(chan result, 1)
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var res result
				defer func() { done <- res }()
				var conn *websocket.Conn
				if conn, res.err = websocket.Accept(w, r, nil); res.err != nil {
					return
				}
				codec := newWebsocketCodec(conn, nil, &ingressBudget{limit: defaultIngressBudget}, wsMessageSizeLimit, "", nil, "")
				defer codec.Close()
				defer func() { _ = conn.CloseNow() }()
				h := newTestServer(log.New()).newConnHandler(r.Context(), codec)
				queue := &callQueue{maxInFlight: 1, inFlight: 1, maxBytes: 1 << 40, connClosed: codec.closed()}
				before := heapInUse()
				for range count {
					var msgs []*jsonrpcMessage
					var batch bool
					if msgs, batch, res.err = codec.ReadBatch(0); res.err != nil {
						return
					}
					if res.err = queue.add(h.queuedRequest(codec, msgs, batch, nil)); res.err != nil {
						return
					}
				}
				res.counted, res.heap = queue.bytes, heapInUse()-before
				runtime.KeepAlive(queue)
			}))
			defer httpServer.Close()
			client := new(workClient)
			client.dial(t, httpServer)
			for range count {
				client.send(t, message)
			}
			res := <-done
			require.NoError(t, res.err)
			t.Logf("counted %d, heap %d", res.counted, res.heap)
			require.LessOrEqual(t, float64(res.heap), 1.1*float64(res.counted))
		})
	}
}

func TestLargeRequestsMayWait(t *testing.T) {
	client := dialWork(t, 1, maxQueuedBytes)
	client.CloseRead(t.Context())
	client.send(t, workCall(0, "block"))
	for i := range 2 {
		client.send(t, paddedCall(i, "block", int(9*datasize.MB)))
	}
	require.NoError(t, client.Ping(t.Context())) // answered once the requests are read
	require.Equal(t, 1, client.server.codecs.Cardinality())
}

func requireRefused(t *testing.T, err error) {
	t.Helper()
	var closed websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.StatusPolicyViolation, closed.Code)
	require.Equal(t, errCallQueueFull.Error(), closed.Reason)
}

func TestFullCallQueueTellsTheReason(t *testing.T) {
	for name, request := range map[string]string{
		"calls":   workCall(0, "block"),
		"batches": workBatch(2, "block"),
		// Cut short, it would look like a complete answer.
		"batch with calls left": "[" + strings.Join([]string{workCall(0, "block"), `{"jsonrpc":"2.0","id":1,"method":"eth_getFilterChanges"}`}, ",") + "]",
	} {
		t.Run(name, func(t *testing.T) {
			rejected := callQueueRejected.GetValueUint64()
			client := dialWork(t, 1, 1)
			client.send(t, request)
			client.waitRunning(t)
			client.send(t, request, request)
			_, _, err := client.Read(t.Context())
			requireRefused(t, err)
			require.Equal(t, rejected+1, callQueueRejected.GetValueUint64())
		})
	}
}

func TestFullCallQueueTellsTheReasonBehindHeldNotifications(t *testing.T) {
	client := dialWork(t, 1, 1)
	client.send(t, `{"jsonrpc":"2.0","id":1,"method":"work_subscribe","params":["events"]}`)
	// The call starts once the subscription gives its slot back, which is after its activation.
	client.send(t, workCall(2, "quick"))
	for range 2 {
		_, _, err := client.Read(t.Context())
		require.NoError(t, err)
	}
	<-client.service.holdEvent
	<-client.service.holdEvent
	defer func() { <-client.service.holdEvent }()

	// The quick call may still hold its slot, and then the first of these waits for it.
	client.send(t, workCall(1, "block"))
	client.waitRunning(t)
	client.send(t, workCall(2, "block"), workCall(3, "block"))
	_, event, err := client.Read(t.Context())
	require.NoError(t, err)
	require.Contains(t, string(event), "work_subscription")
	_, _, err = client.Read(t.Context())
	requireRefused(t, err)
}

// The client gets no time to stay connected by not finishing the close handshake.
func TestFullCallQueueClosesAtOnce(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		first string
		last  []byte // sent after the requests
	}{
		"no answer to the close frame": {first: "block"},
		"part of the next frame":       {first: "block", last: append(binary.BigEndian.AppendUint16([]byte{0x81, 0x80 | 126}, 1000), 1, 2, 3, 4, 'x')},
		"client does not read":         {first: "large"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := dialWork(t, 1, 1)
			client.send(t, workCall(0, test.first))
			if test.first == "large" {
				_, _, err := client.Reader(t.Context()) // the answer is being written
				require.NoError(t, err)
			} else {
				client.waitRunning(t)
			}
			client.send(t, workCall(1, "block"))
			third := workCall(2, "block")
			frame := append([]byte{0x81, 0x80 | byte(len(third)), 0, 0, 0, 0}, third...) // a zero mask
			_, err := client.socket.Write(append(frame, test.last...))
			require.NoError(t, err)
			client.waitClosed(t)
		})
	}
}

func TestFullCallQueueReleasesTheIngressBudget(t *testing.T) {
	t.Parallel()
	client := dialWork(t, 1, 1)
	client.send(t, workCall(0, "block"))
	request := paddedCall(1, "block", int(2*smallBodyLimit))
	client.send(t, request)
	require.Eventually(t, func() bool { return client.server.ingress.used.Load() > 0 }, 5*time.Second, time.Millisecond)
	client.send(t, request)
	client.waitClosed(t)
	require.Zero(t, client.server.ingress.used.Load())
}

func TestFullCallQueueWithoutASocket(t *testing.T) {
	t.Parallel()
	server := newTestServer(log.New())
	server.callLimit, server.queueLimit = 1, 1
	require.NoError(t, server.RegisterName("work", new(workService)))
	client := &workClient{served: make(chan struct{})}
	panicked := make(chan any, 1)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(client.served)
		defer func() { panicked <- recover() }()
		if conn, err := websocket.Accept(w, r, nil); err == nil {
			server.ServeCodec(NewWebsocketCodec(conn, "", nil, ""))
		}
	}))
	defer httpServer.Close()
	client.dial(t, httpServer)
	client.send(t, workCall(1, "block"), workCall(2, "block"), workCall(3, "block"))
	client.waitClosed(t)
	require.Nil(t, <-panicked)
}

// An answer that starts while the connection closes sets a deadline of its own.
func TestEndWritesBoundsLaterDeadlines(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		conn := &heldConn{Conn: server}
		start := time.Now()
		conn.endWrites(start.Add(wsRefusalWriteTimeout))
		for _, deadline := range []time.Time{start.Add(time.Minute), {}} {
			require.NoError(t, conn.SetWriteDeadline(deadline))
			_, err := conn.Write([]byte("x"))
			require.Error(t, err)
			require.Equal(t, wsRefusalWriteTimeout, time.Since(start))
		}
	})
}

func TestQueuedRequestSlots(t *testing.T) {
	t.Parallel()
	const (
		response = `{"jsonrpc":"2.0","id":1,"result":1}`
		event    = `{"jsonrpc":"2.0","method":"engine_subscription","params":{}}`
	)
	call := workCall(1, "quick")
	for name, test := range map[string]struct {
		messages []string
		slots    int64
	}{
		"calls":                          {messages: []string{call, call}, slots: 2},
		"responses take no slot":         {messages: []string{response, response, call}, slots: 1},
		"an event does not set an order": {messages: []string{event, call, call}, slots: 2},
		"only responses":                 {messages: []string{response, response}, slots: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client, conn := net.Pipe()
			defer client.Close()
			codec := NewCodec(conn)
			defer codec.Close()
			server := newTestServer(log.New())
			server.batchConcurrency = 3
			sendAll(client, "["+strings.Join(test.messages, ",")+"]")
			msgs, batch, err := codec.ReadBatch(0)
			require.NoError(t, err)
			require.Equal(t, test.slots, server.newConnHandler(t.Context(), codec).queuedRequest(codec, msgs, batch, nil).calls)
		})
	}
}

func TestCallQueueStartsNothingOnAClosedConnection(t *testing.T) {
	t.Parallel()
	closed := make(chan any)
	close(closed)
	queue := &callQueue{maxInFlight: 1, maxBytes: 1, connClosed: closed}
	require.NoError(t, queue.add(&queuedRequest{calls: 1, start: func(func()) { t.Error("started") }}))
}

func TestQueueLimitFollowsTheBodyLimit(t *testing.T) {
	t.Parallel()
	server := newTestServer(log.New())
	require.EqualValues(t, maxQueuedBytes, server.queueLimit)
	server.SetBodyLimit(4 * MaxRequestContentLength)
	require.EqualValues(t, 4*maxQueuedBytes, server.queueLimit)
}

func TestCopiedSizeCountsTheAllocation(t *testing.T) {
	t.Parallel()
	msg := &jsonrpcMessage{Error: &jsonError{Data: encodedData{make([]byte, 1, 100)}}}
	require.Equal(t, 100, msg.copiedSize())
}

func TestJSONErrorData(t *testing.T) {
	t.Parallel()
	decode := func(data string) *jsonError {
		var err jsonError
		require.NoError(t, json.Unmarshal([]byte(`{"code":1,"message":"","data":`+data+`}`), &err))
		return &err
	}
	raw := json.RawMessage("12345678901234567890")
	for name, test := range map[string]struct {
		err  *jsonError
		want any
	}{
		"received":              {err: decode(`["a"]`), want: []any{"a"}},
		"received null":         {err: decode("null")},
		"received out of range": {err: decode("1e999"), want: json.RawMessage("1e999")},
		"raw from the caller":   {err: &jsonError{Data: raw}, want: raw},
	} {
		require.Equal(t, test.want, test.err.ErrorData(), name)
	}
	encoded, err := json.Marshal(decode(`{"a":1e999}`))
	require.NoError(t, err)
	require.Equal(t, `{"code":1,"message":"","data":{"a":1e999}}`, string(encoded))
}
