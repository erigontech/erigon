// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestServerRegisterName(t *testing.T) {
	logger := log.New()
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, logger, 100)
	service := new(testService)

	if err := server.RegisterName("test", service); err != nil {
		t.Fatalf("%v", err)
	}

	if len(server.services.services) != 2 {
		t.Fatalf("Expected 2 service entries, got %d", len(server.services.services))
	}

	svc, ok := server.services.services["test"]
	if !ok {
		t.Fatalf("Expected service calc to be registered")
	}

	wantCallbacks := 10
	if len(svc.callbacks) != wantCallbacks {
		t.Errorf("Expected %d callbacks for service 'service', got %d", wantCallbacks, len(svc.callbacks))
	}
}

func TestNewServerClampsZeroBatchConcurrency(t *testing.T) {
	server := NewServer(0, false /* traceRequests */, false /* debugSingleRequests */, true, log.New(), 100)
	if server.batchConcurrency != minBatchConcurrency {
		t.Fatalf("expected batch concurrency %d, got %d", minBatchConcurrency, server.batchConcurrency)
	}
}

func TestServer(t *testing.T) {
	logger := log.New()
	files, err := dir.ReadDir("testdata")
	if err != nil {
		t.Fatal("where'd my testdata go?")
	}
	for _, f := range files {
		if f.IsDir() || strings.HasPrefix(f.Name(), ".") {
			continue
		}
		path := filepath.Join("testdata", f.Name())
		name := strings.TrimSuffix(f.Name(), filepath.Ext(f.Name()))
		t.Run(name, func(t *testing.T) {
			runTestScript(t, path, logger)
		})
	}
}

func runTestScript(t *testing.T, file string, logger log.Logger) {
	server := newTestServer(logger)
	content, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}

	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	go server.ServeCodec(NewCodec(serverConn))
	readbuf := bufio.NewReader(clientConn)
	for line := range strings.SplitSeq(string(content), "\n") {
		line = strings.TrimSpace(line)
		switch {
		case len(line) == 0 || strings.HasPrefix(line, "//"):
			// skip comments, blank lines
			continue
		case strings.HasPrefix(line, "--> "):
			t.Log(line)
			// write to connection
			if err := clientConn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatalf("set write deadline error: %v", err)
			}
			if _, err := io.WriteString(clientConn, line[4:]+"\n"); err != nil {
				t.Fatalf("write error: %v", err)
			}
		case strings.HasPrefix(line, "<-- "):
			t.Log(line)
			want := line[4:]
			// read line from connection and compare text
			if err := clientConn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatalf("set read deadline error: %v", err)
			}
			sent, err := readbuf.ReadString('\n')
			if err != nil {
				t.Fatalf("read error: %v", err)
			}
			sent = strings.TrimRight(sent, "\r\n")
			if sent != want {
				t.Errorf("wrong line from server\ngot:  %s\nwant: %s", sent, want)
			}
		default:
			panic("invalid line in test script: " + line)
		}
	}
}

// This test checks that responses are delivered for very short-lived connections that
// only carry a single request.
func TestServerShortLivedConn(t *testing.T) {
	logger := log.New()
	server := newTestServer(logger)
	defer server.Stop()

	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	if err != nil {
		t.Fatal("can't listen:", err)
	}
	defer listener.Close()
	go func() { _ = server.ServeListener(listener) }()

	var (
		request  = `{"jsonrpc":"2.0","id":1,"method":"rpc_modules"}` + "\n"
		wantResp = `{"jsonrpc":"2.0","id":1,"result":{"nftest":"1.0","rpc":"1.0","test":"1.0"}}` + "\n"
		deadline = time.Now().Add(10 * time.Second)
	)
	var dialer net.Dialer
	for range 20 {
		conn, err := dialer.DialContext(t.Context(), "tcp", listener.Addr().String())
		if err != nil {
			t.Fatal("can't dial:", err)
		}
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal("set deadline error:", err)
		}
		// Write the request, then half-close the connection so the server stops reading.
		if _, err := conn.Write([]byte(request)); err != nil {
			t.Fatal("write error:", err)
		}
		if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
			t.Fatal("close write error:", err)
		}
		// Now try to get the response.
		buf := make([]byte, 2000)
		n, err := conn.Read(buf)
		if err != nil {
			conn.Close()
			t.Fatal("read error:", err)
		}
		if !bytes.Equal(buf[:n], []byte(wantResp)) {
			conn.Close()
			t.Fatalf("wrong response: %s", buf[:n])
		}
		conn.Close()
	}
}

type waitService struct {
	started chan struct{}
	done    chan struct{}
}

func newWaitService() *waitService {
	return &waitService{started: make(chan struct{}), done: make(chan struct{})}
}

func (s *waitService) Wait(ctx context.Context) error {
	close(s.started)
	<-ctx.Done()
	close(s.done)
	return ctx.Err()
}

func (s *waitService) awaitDone(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("call context not canceled after the connection was closed")
	}
}

// A call still running on a persistent connection is canceled when the client
// disconnects.
func TestServerCancelCallsOnDisconnect(t *testing.T) {
	t.Parallel()
	logger := log.New()
	svc := newWaitService()
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, logger, 100)
	defer server.Stop()
	if err := server.RegisterName("test", svc); err != nil {
		t.Fatal(err)
	}
	client := DialInProc(server, logger)
	go func() { _ = client.Call(nil, "test_wait") }()
	<-svc.started
	client.Close()
	svc.awaitDone(t)
}

// spoolService answers with JSON past the stream's buffer. Hold stops after its first part until
// release gets a value or its context ends.
type spoolService struct {
	payload []byte
	held    chan struct{}
	release chan struct{}
	ended   chan error
}

func newSpoolService() *spoolService {
	payload := make([]byte, 16<<10)
	for i := range payload {
		payload[i] = byte(i)
	}
	return &spoolService{payload: payload, held: make(chan struct{}, 1), release: make(chan struct{}, 1), ended: make(chan error, 1)}
}

// Big writes n copies of the payload as hex strings, flushing after each as the block tracers do.
func (s *spoolService) Big(n int, stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	if err := s.writeFlushed(n, stream); err != nil {
		return err
	}
	stream.WriteArrayEnd()
	return nil
}

// Plain answers with n copies of the payload as an ordinary result, which reaches the stream in one piece.
func (s *spoolService) Plain(n int) []hexutil.Bytes {
	out := make([]hexutil.Bytes, n)
	for i := range out {
		out[i] = s.payload
	}
	return out
}

// BigThenFail fails after writing n copies of the payload, without flushing.
func (s *spoolService) BigThenFail(n int, stream *jsonstream.Stream) error {
	s.write(n, stream)
	return errors.New("failed after writing")
}

// BigThenLatch latches an encoding error after writing n flushed copies of the payload.
func (s *spoolService) BigThenLatch(n int, stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	if err := s.writeFlushed(n, stream); err != nil {
		return err
	}
	stream.WriteQuotedText(failingAppender{})
	stream.WriteArrayEnd()
	return nil
}

// SmallThenLatch flushes a few bytes, as a block tracer does after a transaction, then latches an
// encoding error.
func (s *spoolService) SmallThenLatch(stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	stream.WriteString("x")
	if err := stream.Flush(); err != nil {
		return err
	}
	stream.WriteQuotedText(failingAppender{})
	stream.WriteArrayEnd()
	return nil
}

// LatchThenBig latches an encoding error, then writes n flushed copies of the payload as a block
// tracer does, giving up when a flush fails.
func (s *spoolService) LatchThenBig(n int, stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	stream.WriteQuotedText(failingAppender{})
	if err := s.writeFlushed(n, stream); err != nil {
		return err
	}
	stream.WriteArrayEnd()
	return nil
}

// BigThenNaN answers with n copies of the payload and a NaN, which latches an encoding error at the end.
func (s *spoolService) BigThenNaN(n int) withNaN { return withNaN{n, s.payload, false} }

// LatchNaNThenBig answers with a NaN, which latches an encoding error first, and n copies of the payload.
func (s *spoolService) LatchNaNThenBig(n int) withNaN { return withNaN{n, s.payload, true} }

// LatchNaNThenHuge answers with a NaN, which latches an encoding error first, and one value past what
// the pool keeps, which the stream hands to the spool in one piece.
func (s *spoolService) LatchNaNThenHuge() withNaN {
	return withNaN{1, bytes.Repeat(s.payload, jsonstream.MaxPooledBufferSize()/len(s.payload)), true}
}

type withNaN struct {
	n       int
	payload []byte
	first   bool
}

func (v withNaN) MarshalFastJSONTo(stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	if v.first {
		stream.WriteFloat64(math.NaN())
	}
	for range v.n {
		stream.WriteHex(v.payload)
	}
	if !v.first {
		stream.WriteFloat64(math.NaN())
	}
	stream.WriteArrayEnd()
	return nil
}

func (s *spoolService) writeFlushed(n int, stream *jsonstream.Stream) error {
	for range n {
		stream.WriteHex(s.payload)
		if err := stream.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (s *spoolService) Hold(ctx context.Context, stream *jsonstream.Stream) error {
	s.write(64, stream)
	s.held <- struct{}{}
	select {
	case <-s.release:
		stream.WriteArrayEnd()
		s.ended <- nil
		return nil
	case <-ctx.Done():
		s.ended <- ctx.Err()
		return ctx.Err()
	}
}

func (s *spoolService) write(n int, stream *jsonstream.Stream) {
	stream.WriteArrayStart()
	for range n {
		stream.WriteHex(s.payload)
	}
}

// spoolRig serves one server over WS and IPC with the codecs the node uses.
type spoolRig struct {
	spoolRigConfig
	srv     *Server
	svc     *spoolService
	ws      *httptest.Server
	writes  atomic.Int64             // socket writes of the server
	held    atomic.Pointer[heldConn] // the server side of the last IPC connection
	serving atomic.Int32             // connections being served
}

type spoolRigConfig struct {
	disableStreaming bool
	dir              string
	compression      bool
	writeTimeout     time.Duration
	limit            int64 // the server's spool limit, 64 MiB if 0, so the tests need little free disk
}

func newSpoolRig(t *testing.T, cfg spoolRigConfig) *spoolRig {
	r := &spoolRig{spoolRigConfig: cfg, srv: NewServer(50, false, false, cfg.disableStreaming, log.New(), 0), svc: newSpoolService()}
	r.srv.SetSpoolDir(cfg.dir)
	r.srv.spool.limit = cmp.Or(cfg.limit, 64<<20)
	r.srv.spool.left.Store(r.srv.spool.limit)
	require.NoError(t, r.srv.RegisterName("spool", r.svc))
	mode := websocket.CompressionDisabled
	if cfg.compression {
		mode = websocket.CompressionContextTakeover
	}
	r.ws = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		hw := &hijackRecorder{ResponseWriter: w}
		conn, err := websocket.Accept(hw, req, &websocket.AcceptOptions{CompressionMode: mode})
		if err != nil {
			return
		}
		hw.conn.Conn = writeCountingConn{hw.conn.Conn, &r.writes}
		wc := newWebsocketCodec(conn, hw.conn, &r.srv.ingress, r.srv.bodyLimit, req.Host, req.Header, req.RemoteAddr)
		r.serve(wc.jsonCodec, wc)
	}))
	t.Cleanup(func() {
		r.srv.Stop()
		r.ws.Close()
		// Every call has ended, so the next test sees none of this one's spool counts.
		require.Eventually(t, func() bool { return r.serving.Load() == 0 }, 10*time.Second, time.Millisecond)
	})
	return r
}

func (r *spoolRig) serve(c *jsonCodec, codec ServerCodec) {
	if r.writeTimeout > 0 {
		c.writeTimeout = r.writeTimeout
	}
	r.serving.Add(1)
	defer r.serving.Add(-1)
	r.srv.ServeCodec(codec)
}

func (r *spoolRig) dial(t *testing.T, transport string) *spoolClient {
	c := &spoolClient{}
	// A real socket takes a spool file by sendfile where the OS has it. Its writes are not counted.
	if transport == "unix" {
		sockDir, err := os.MkdirTemp("", "rpc") // a short path: socket paths have a length limit
		require.NoError(t, err)
		t.Cleanup(func() { _ = dir.RemoveAll(sockDir) })
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(sockDir, "s"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = l.Close() })
		go func() {
			if conn, err := l.Accept(); err == nil {
				held := &heldConn{Conn: conn}
				r.held.Store(held)
				codec := NewCodec(held).(*jsonCodec)
				r.serve(codec, codec)
			}
		}()
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", l.Addr().String())
		require.NoError(t, err)
		c.conn, c.r = conn, bufio.NewReader(conn)
		t.Cleanup(func() { _ = conn.Close() })
		return c
	}
	if transport == "ipc" {
		server, client := net.Pipe()
		held := &heldConn{Conn: writeCountingConn{server, &r.writes}}
		r.held.Store(held)
		codec := NewCodec(held).(*jsonCodec)
		go r.serve(codec, codec)
		c.conn, c.r = client, bufio.NewReader(client)
		t.Cleanup(func() { _ = client.Close() })
		return c
	}
	mode := websocket.CompressionDisabled
	if r.compression {
		mode = websocket.CompressionContextTakeover
	}
	conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(r.ws.URL, "http"), &websocket.DialOptions{CompressionMode: mode})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err)
	conn.SetReadLimit(-1)
	c.ws = conn
	t.Cleanup(func() { _ = conn.CloseNow() })
	return c
}

// spoolClient sends requests and reads whole messages on a WS or IPC connection.
type spoolClient struct {
	ws   *websocket.Conn
	conn net.Conn
	r    *bufio.Reader
}

func (c *spoolClient) send(t *testing.T, msg string) {
	t.Helper()
	if c.ws != nil {
		require.NoError(t, c.ws.Write(t.Context(), websocket.MessageText, []byte(msg)))
		return
	}
	_, err := c.conn.Write([]byte(msg))
	require.NoError(t, err)
}

// read returns the next message, or an error when none comes whole within 10 seconds.
func (c *spoolClient) read() ([]byte, error) {
	if c.ws != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, msg, err := c.ws.Read(ctx)
		return msg, err
	}
	if err := c.conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return nil, err
	}
	return c.r.ReadBytes('\n')
}

// readSlowly reads the next message 64 KiB a millisecond and drops it.
func (c *spoolClient) readSlowly() error {
	var r io.Reader = c.r
	if c.ws != nil {
		_, msg, err := c.ws.Reader(context.Background())
		if err != nil {
			return err
		}
		r = msg
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := r.Read(buf)
		if c.ws == nil && bytes.IndexByte(buf[:n], '\n') >= 0 || errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		time.Sleep(time.Millisecond)
	}
}

func (c *spoolClient) close() {
	if c.ws != nil {
		_ = c.ws.CloseNow()
		return
	}
	_ = c.conn.Close()
}

func spoolCall(id int, method, params string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"spool_%s","params":%s}`, id, method, params)
}

// waitSpoolDone waits until every answer gave its room back and no file is left. An answer that
// started late, as one whose client left, has its file under a name for a moment before it is unlinked.
func waitSpoolDone(t *testing.T, srv *Server, room int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		if srv.spool.left.Load() != room {
			return false
		}
		if srv.spool.dir == "" {
			return true
		}
		files, err := os.ReadDir(srv.spool.dir)
		return err == nil && len(files) == 0
	}, 10*time.Second, time.Millisecond, "room not given back or a file left")
}

// spoolTransports are the connections a spooled answer can leave on.
var spoolTransports = []struct {
	name, transport string
	compression     bool
}{{"ws", "ws", false}, {"ws compressed", "ws", true}, {"ipc", "ipc", false}, {"ipc socket", "unix", false}}

// A spooled answer reaches the client with the same bytes as one built in memory, and an answer
// that fits the stream's buffer leaves in the same socket writes.
func TestServerSpoolGivesSameAnswers(t *testing.T) {
	for _, tt := range spoolTransports {
		t.Run(tt.name, func(t *testing.T) {
			on := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
			off := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression, disableStreaming: true})
			c, coff := on.dial(t, tt.transport), off.dial(t, tt.transport)
			for _, req := range []struct {
				msg                  string
				answered, sameWrites bool
			}{
				{spoolCall(1, "big", "[1]"), true, true},
				{spoolCall(2, "big", "[64]"), true, false},
				{spoolCall(3, "bigThenFail", "[64]"), true, false},
				{spoolCall(7, "plain", "[64]"), true, false},
				{`{"jsonrpc":"2.0","method":"spool_big","params":[64]}`, false, false},
				{"[" + spoolCall(5, "big", "[64]") + "," + spoolCall(6, "big", "[1]") + "]", true, true},
			} {
				writes, offWrites := on.writes.Load(), off.writes.Load()
				c.send(t, req.msg)
				coff.send(t, req.msg)
				if !req.answered {
					continue
				}
				want, err := coff.read()
				require.NoError(t, err)
				got, err := c.read()
				require.NoError(t, err)
				require.Equal(t, string(want), string(got), req.msg)
				if req.sameWrites {
					require.Equal(t, off.writes.Load()-offWrites, on.writes.Load()-writes, req.msg)
				}
			}
			waitSpoolDone(t, on.srv, on.srv.spool.limit)
		})
	}
}

// A spooled answer leaves a WS connection in pieces of the stream's flush threshold, also when the stream
// that built it never filled its buffer, as with a result that reaches it in one piece.
func TestServerSpoolCopiesInLargePieces(t *testing.T) {
	r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir()})
	c := r.dial(t, "ws")
	runtime.GC()
	runtime.GC() // empties the stream pool, so the call gets a stream with a small buffer
	writes := r.writes.Load()
	c.send(t, spoolCall(1, "plain", "[64]"))
	msg, err := c.read()
	require.NoError(t, err)
	// A piece is one frame, which takes at most two socket writes.
	require.LessOrEqual(t, r.writes.Load()-writes, int64(2*(len(msg)/jsonstream.FlushThreshold+1)+1))
}

// A result that reaches the stream in one piece asks for a file with the few bytes before it, and
// gets none without room for a full buffer.
func TestServerSpoolOnePieceNeedsRoomForFullBuffer(t *testing.T) {
	r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), limit: 1 << 10})
	c := r.dial(t, "ws")
	counts := spoolCounts()
	c.send(t, spoolCall(1, "plain", "[64]"))
	_, err := c.read()
	require.NoError(t, err)
	counts[spoolNoRoom]++
	require.Eventually(t, func() bool { return assert.ObjectsAreEqual(counts, spoolCounts()) }, 10*time.Second, time.Millisecond)
}

// An answer the pool keeps whole is built and sent as without a spool, whether it comes in small values or
// in one piece: it never reaches the spool, so only the large answer after them is counted.
func TestServerSpoolLeavesMidSizeAnswersAlone(t *testing.T) {
	for _, tt := range spoolTransports {
		t.Run(tt.name, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
			c := r.dial(t, tt.transport)
			counts := spoolCounts()
			for i, call := range []string{spoolCall(1, "big", "[9]"), spoolCall(2, "plain", "[9]"), spoolCall(3, "big", "[22]"), spoolCall(4, "plain", "[22]")} {
				c.send(t, call)
				msg, err := c.read()
				require.NoError(t, err)
				require.Greater(t, len(msg), jsonstream.FlushThreshold, i)
				require.Less(t, len(msg), jsonstream.MaxPooledBufferSize()-jsonstream.FlushThreshold, i)
			}
			c.send(t, spoolCall(5, "big", "[64]"))
			_, err := c.read()
			require.NoError(t, err)
			counts[spoolFile]++
			require.Eventually(t, func() bool { return assert.ObjectsAreEqual(counts, spoolCounts()) }, 10*time.Second, time.Millisecond)
		})
	}
}

// While an answer is still being built in the spool, the connection answers other calls.
func TestServerSpoolKeepsConnectionShared(t *testing.T) {
	for _, tt := range spoolTransports {
		t.Run(tt.name, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
			c := r.dial(t, tt.transport)
			c.send(t, spoolCall(1, "hold", "[]"))
			<-r.svc.held
			require.Less(t, r.srv.spool.left.Load(), r.srv.spool.limit, "the answer is on disk")
			c.send(t, spoolCall(2, "big", "[1]"))
			small, err := c.read()
			require.NoError(t, err)
			require.Contains(t, string(small), `"id":2`)

			r.svc.release <- struct{}{}
			held, err := c.read()
			require.NoError(t, err)
			require.Contains(t, string(held), `"id":1`)
			var answer struct{ Result []hexutil.Bytes }
			require.NoError(t, json.Unmarshal(held, &answer))
			require.Len(t, answer.Result, 64)
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
		})
	}
}

// A subscription flooding the connection, a batch and a single call all get through whole and in order
// while big answers are spooled on the same connection.
func TestServerSpoolSharedWithNotificationsAndBatch(t *testing.T) {
	const notifications = 5000
	for _, tt := range spoolTransports {
		t.Run(tt.name, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
			require.NoError(t, r.srv.RegisterName("nftest", new(notificationTestService)))
			c := r.dial(t, tt.transport)
			c.send(t, `{"jsonrpc":"2.0","id":1,"method":"nftest_subscribe","params":["someSubscription",`+fmt.Sprint(notifications)+`,0]}`)
			c.send(t, spoolCall(2, "big", "[256]"))
			c.send(t, "["+spoolCall(3, "big", "[64]")+","+spoolCall(4, "big", "[1]")+"]")
			next, big, batch := 0, 0, 0
			for next < notifications || big == 0 || batch == 0 {
				msg, err := c.read()
				require.NoError(t, err)
				var m struct {
					ID     json.RawMessage
					Params struct{ Result int }
					Result json.RawMessage
				}
				if msg[0] == '[' {
					var answers []struct{ Result []hexutil.Bytes }
					require.NoError(t, json.Unmarshal(msg, &answers))
					require.Len(t, answers, 2)
					require.Len(t, answers[0].Result, 64)
					batch++
					continue
				}
				require.NoError(t, json.Unmarshal(msg, &m))
				switch string(m.ID) {
				case "":
					require.Equal(t, next, m.Params.Result, "notifications in order")
					next++
				case "2":
					var answer []hexutil.Bytes
					require.NoError(t, json.Unmarshal(m.Result, &answer))
					require.Len(t, answer, 256)
					big++
				}
			}
			require.Equal(t, 1, big)
			require.Equal(t, 1, batch)
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
		})
	}
}

// heldNotesService sends two notifications in one coalesced write once start is closed, and runs
// between in the middle, while the first one is held back.
type heldNotesService struct {
	start   chan struct{}
	between func()
}

func (s *heldNotesService) Notes(ctx context.Context) (*Subscription, error) {
	n, _ := NotifierFromContext(ctx)
	sub := n.CreateSubscription()
	go func() {
		<-s.start
		_ = CoalesceNotifications(n, func() {
			_ = n.Notify(sub.ID, 1)
			s.between()
			_ = n.Notify(sub.ID, 2)
		})
	}()
	return sub, nil
}

// A spooled answer copied out while notifications are held back for one socket write leaves after
// the held ones and before the later ones, each message whole.
func TestServerSpoolAfterHeldNotifications(t *testing.T) {
	for _, transport := range []string{"ipc", "unix"} {
		t.Run(transport, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir()})
			svc := &heldNotesService{start: make(chan struct{}), between: func() {
				require.Eventually(t, func() bool {
					h := r.held.Load()
					h.mu.Lock()
					defer h.mu.Unlock()
					return h.held != nil
				}, 10*time.Second, time.Millisecond, "the first notification is held back")
				r.svc.release <- struct{}{}
				waitSpoolDone(t, r.srv, r.srv.spool.limit)
			}}
			require.NoError(t, r.srv.RegisterName("held", svc))
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "hold", "[]"))
			<-r.svc.held
			c.send(t, `{"jsonrpc":"2.0","id":2,"method":"held_subscribe","params":["notes"]}`)
			var order []string
			for len(order) < 4 {
				if len(order) == 1 {
					close(svc.start) // the subscription is live: notifications now go out, not into its queue
				}
				msg, err := c.read()
				require.NoError(t, err)
				var m struct {
					ID     json.RawMessage
					Params struct{ Result int }
				}
				require.NoError(t, json.Unmarshal(msg, &m), "a whole message")
				order = append(order, cmp.Or(string(m.ID), fmt.Sprint("note ", m.Params.Result)))
			}
			require.Equal(t, []string{"2", "note 1", "1", "note 2"}, order)
		})
	}
}

// The limit is read when a server gets its spool dir: a value that does not parse stops that server
// and no other, and a new value is taken by the next server.
func TestServerSpoolLimitReadWithDir(t *testing.T) {
	t.Setenv("ERIGON_RPC_SPOOL_LIMIT", "bogus")
	srv := NewServer(50, false, false, false, log.New(), 0)
	defer srv.Stop()
	require.Zero(t, srv.spool.limit)
	require.Panics(t, func() { srv.SetSpoolDir(t.TempDir()) })
	t.Setenv("ERIGON_RPC_SPOOL_LIMIT", "3MB")
	srv.SetSpoolDir(t.TempDir())
	require.Equal(t, int64(3<<20), srv.spool.limit)
	require.Equal(t, int64(3<<20), srv.spool.left.Load())
}

// --rpc.streaming.disable, or a server without a spool dir, builds every answer in memory.
func TestServerSpoolOff(t *testing.T) {
	srv := NewServer(50, false, false, false, log.New(), 0)
	defer srv.Stop()
	srv.SetSpoolDir(t.TempDir())
	limit := spoolLimit()
	require.Equal(t, limit, srv.spool.limit, "a server's room is the whole limit")
	require.Equal(t, limit, srv.spool.left.Load(), "a server's room is the whole limit")
	if os.Getenv("RPC_SPOOL_LIMIT")+os.Getenv("ERIGON_RPC_SPOOL_LIMIT") == "" && estimate.TotalMemory() > 0 {
		require.Positive(t, limit, "answers are spooled by default")
		require.LessOrEqual(t, limit, int64(1<<30), "at most 1 GB on disk by default")
		require.LessOrEqual(t, limit, int64(estimate.TotalMemory()/64), "the page cache it takes stays small next to the memory")
	}
	for _, cfg := range []spoolRigConfig{{disableStreaming: true, dir: t.TempDir()}, {}} {
		for _, transport := range []string{"ws", "ipc"} {
			r := newSpoolRig(t, cfg)
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "hold", "[]"))
			<-r.svc.held
			require.Equal(t, r.srv.spool.limit, r.srv.spool.left.Load(), "nothing on disk")
			r.svc.release <- struct{}{}
			_, err := c.read()
			require.NoError(t, err)
		}
	}
}

// A client that leaves while its answer is in the spool ends the call, and the spool lets go of it.
func TestServerSpoolClientGone(t *testing.T) {
	for _, transport := range []string{"ws", "ipc"} {
		t.Run(transport, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir()})
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "hold", "[]"))
			<-r.svc.held
			c.close()
			require.ErrorIs(t, <-r.svc.ended, context.Canceled)
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
		})
	}
}

// A client that stops reading a spooled answer is cut off at the write timeout, and the
// connection is closed, since the rest of the message cannot follow.
func TestServerSpoolStalledClient(t *testing.T) {
	for _, transport := range []string{"ws", "ipc", "unix"} {
		t.Run(transport, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), writeTimeout: 100 * time.Millisecond})
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "big", "[2048]")) // 64 MiB, past the socket buffers
			require.Eventually(t, func() bool { return r.srv.spool.left.Load() < r.srv.spool.limit }, 10*time.Second, time.Millisecond)
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
			for {
				msg, err := c.read()
				if err != nil {
					require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "connection left open")
					require.NotErrorIs(t, err, context.DeadlineExceeded, "connection left open")
					break
				}
				require.False(t, json.Valid(msg), "a whole answer after the write timeout")
			}
		})
	}
}

// A client that leaves while its spooled answer is being copied out closes the connection, and the
// spool lets go of the answer.
func TestServerSpoolClientGoneDuringCopy(t *testing.T) {
	for _, transport := range []string{"ws", "ipc", "unix"} {
		t.Run(transport, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir()})
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "big", "[2048]")) // 64 MiB, past the socket buffers
			var msg io.Reader = c.r
			if c.ws != nil {
				_, wr, err := c.ws.Reader(t.Context())
				require.NoError(t, err)
				msg = wr
			}
			_, err := io.ReadFull(msg, make([]byte, 1<<20))
			require.NoError(t, err)
			require.Less(t, r.srv.spool.left.Load(), r.srv.spool.limit, "the answer is on disk")
			c.close()
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
		})
	}
}

// Stopping the server while an answer is in the spool ends the call, and the spool lets go of it.
func TestServerSpoolStop(t *testing.T) {
	for _, transport := range []string{"ws", "ipc"} {
		t.Run(transport, func(t *testing.T) {
			r := newSpoolRig(t, spoolRigConfig{dir: t.TempDir()})
			c := r.dial(t, transport)
			c.send(t, spoolCall(1, "hold", "[]"))
			<-r.svc.held
			require.Less(t, r.srv.spool.left.Load(), r.srv.spool.limit, "the answer is on disk")
			go func() { _, _ = c.read() }() // answers the close handshake, so Stop need not wait it out
			r.srv.Stop()
			require.ErrorIs(t, <-r.svc.ended, context.Canceled)
			waitSpoolDone(t, r.srv, r.srv.spool.limit)
		})
	}
}

// An answer past the server's spool room keeps the rest in memory and reaches the client whole.
func TestServerSpoolPastRoom(t *testing.T) {
	for _, room := range []int64{1 << 20, 0} { // the 2 MiB answer: its first piece on disk, then none
		for _, tt := range spoolTransports {
			t.Run(fmt.Sprintf("%s room %d", tt.name, room), func(t *testing.T) {
				on := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
				on.srv.spool.left.Store(room)
				off := newSpoolRig(t, spoolRigConfig{compression: tt.compression})
				c, coff := on.dial(t, tt.transport), off.dial(t, tt.transport)
				c.send(t, spoolCall(1, "big", "[64]"))
				coff.send(t, spoolCall(1, "big", "[64]"))
				want, err := coff.read()
				require.NoError(t, err)
				got, err := c.read()
				require.NoError(t, err)
				require.Equal(t, string(want), string(got))
				waitSpoolDone(t, on.srv, room)
			})
		}
	}
}

// A spool file that cannot be read back cuts the answer, so the connection is closed.
func TestServerSpoolReadError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "answer")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	defer f.Close()
	n, err := f.WriteString(`{"jsonrpc":"2.0","id":1,"result":1}`)
	require.NoError(t, err)

	server, client := net.Pipe()
	defer client.Close()
	codec := NewCodec(&heldConn{Conn: server})
	go func() { _, _ = io.Copy(io.Discard, client) }()
	answer := &spooledAnswer{f: f, size: int64(n)}
	require.Error(t, codec.WriteJSON(t.Context(), answer))
	_, err = server.Write([]byte{'\n'})
	require.ErrorIs(t, err, io.ErrClosedPipe, "connection left open")
}

// An encoding error latched before or after part of an answer went to the spool, in memory or on disk,
// sends the bytes the answer has without the spool, and the connection stays open.
func TestServerSpoolLatchedError(t *testing.T) {
	for _, tt := range spoolTransports {
		t.Run(tt.name, func(t *testing.T) {
			on := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression})
			off := newSpoolRig(t, spoolRigConfig{dir: t.TempDir(), compression: tt.compression, disableStreaming: true})
			c, coff := on.dial(t, tt.transport), off.dial(t, tt.transport)
			for i, req := range []struct{ method, params string }{
				{"smallThenLatch", "[]"},
				{"bigThenLatch", "[2]"},
				{"bigThenLatch", "[64]"},
				{"bigThenNaN", "[1]"},
				{"bigThenNaN", "[64]"},
				{"latchNaNThenBig", "[64]"},
				{"latchThenBig", "[64]"},
				{"latchNaNThenHuge", "[]"},
				{"big", "[1]"},
			} {
				msg := spoolCall(i, req.method, req.params)
				c.send(t, msg)
				coff.send(t, msg)
				want, err := coff.read()
				require.NoError(t, err)
				got, err := c.read()
				require.NoError(t, err, msg)
				require.Equal(t, string(want), string(got), msg)
			}
			waitSpoolDone(t, on.srv, on.srv.spool.limit)
		})
	}
}

// Many connections with large answers at once, read slowly, some clients leaving during the answer: the
// answers wait on disk, so the heap stays small, and every goroutine ends.
func TestServerSpoolStress(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	const limit = 640 << 20 // room for the 512 MiB of answers in flight
	dir := t.TempDir()
	if usage, err := disk.Usage(dir); err != nil || usage.Free < 2*limit {
		t.Skip("needs 1.25 GiB free in the temp dir")
	}
	r := newSpoolRig(t, spoolRigConfig{dir: dir, limit: limit})
	goroutines := runtime.NumGoroutine()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	// Collect often so the peak shows what answers hold, not garbage, and leave out what earlier tests left.
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	metrics.Read(sample)
	base := sample[0].Value.Uint64()
	var peak atomic.Uint64
	sampled := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(sampled)
		sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		for {
			metrics.Read(sample)
			if v := sample[0].Value.Uint64(); v > peak.Load() {
				peak.Store(v)
			}
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	var wg sync.WaitGroup
	for i := range 128 {
		transport := []string{"ws", "ipc"}[i%2]
		c := r.dial(t, transport)
		wg.Go(func() {
			defer c.close()
			for id := range 2 {
				c.send(t, spoolCall(id, "big", "[128]")) // 4 MiB
				if i%8 == 7 && id == 1 {
					return // leaves with an answer on its way
				}
				require.NoError(t, c.readSlowly())
			}
		})
	}
	wg.Wait()
	close(stop)
	<-sampled
	waitSpoolDone(t, r.srv, r.srv.spool.limit)
	for end := time.Now().Add(10 * time.Second); runtime.NumGoroutine() > goroutines; time.Sleep(10 * time.Millisecond) {
		require.True(t, time.Now().Before(end), "%d goroutines left", runtime.NumGoroutine()-goroutines)
	}
	grown := peak.Load() - min(base, peak.Load())
	t.Logf("peak heap growth %.1f MiB", float64(grown)/(1<<20))
	// An answer in flight holds at most the stream it is built in, which the pool keeps up to 1 MiB, and the
	// buffer it is copied out with: 160 MiB if all 128 are in flight at once, against 512 MiB of answers.
	// How many are depends on the machine: measured 11-22 MiB on Linux, 62-66 MiB on macOS and 38-108 MiB
	// on Windows. The race detector's own memory makes the peak say little, so it is not held to the bound.
	if !race.Enabled {
		require.Less(t, grown, uint64(192<<20))
	}
}

// A spooled answer does not keep the stream it was built in while it waits for a client that does not
// read: the stream goes back to the pool before the answer is written.
func TestServerSpoolAnswerGivesStreamBack(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	const clients, each = 16, 512 * (32 << 10) // 16 MiB answers, more than a socket buffers
	const limit = 2 * clients * each
	for _, transport := range []string{"ws", "ipc"} {
		t.Run(transport, func(t *testing.T) {
			dir := t.TempDir()
			if usage, err := disk.Usage(dir); err != nil || usage.Free < 2*limit {
				t.Skip("needs 1 GiB free in the temp dir")
			}
			r := newSpoolRig(t, spoolRigConfig{dir: dir, limit: limit})
			conns := make([]*spoolClient, clients)
			for i := range conns {
				conns[i] = r.dial(t, transport)
			}
			heap := func() uint64 {
				runtime.GC()
				runtime.GC() // twice, so the streams the pool dropped are gone
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				return stats.HeapAlloc
			}
			before := heap()
			for i, c := range conns {
				c.send(t, spoolCall(i, "big", "[512]"))
			}
			require.Eventually(t, func() bool { return limit-r.srv.spool.left.Load() >= clients*each }, 30*time.Second, 5*time.Millisecond)
			// A waiting answer holds the buffer it is copied out with: measured 259 KiB on WS and 34 KiB on
			// IPC. With its stream it holds 1 MiB more. The race detector drops sync.Pool puts at random.
			if !race.Enabled {
				require.Eventually(t, func() bool {
					now := heap()
					return now-min(before, now) < clients*640<<10
				}, 10*time.Second, 50*time.Millisecond)
			}
			for _, c := range conns {
				c.close()
			}
			waitSpoolDone(t, r.srv, limit)
		})
	}
}

type closeCountingCodec struct {
	ServerCodec
	closes int
}

func (c *closeCountingCodec) Close() { c.closes++ }

func TestServerStopClosesEveryCodec(t *testing.T) {
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, log.New(), 100)
	codecs := []*closeCountingCodec{{}, {}, {}}
	for _, c := range codecs {
		server.codecs.Add(c)
	}
	server.Stop()
	for i, c := range codecs {
		if c.closes != 1 {
			t.Errorf("codec %d closed %d times, want 1", i, c.closes)
		}
	}
}
