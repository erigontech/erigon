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
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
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

// tokenService takes a token of sem in each call, as a trace method takes its slot, and reports how many are taken. It
// is registered as trace, since only trace calls carry the token their message holds (isTraceCall).
type tokenService struct {
	sem   chan struct{}
	taken chan struct{}
}

func (s *tokenService) Take(ctx context.Context) (int, error) {
	if _, err := TakeUntilAnswered(ctx, s.sem, time.Minute); err != nil {
		return 0, err
	}
	s.taken <- struct{}{}
	return len(s.sem), nil
}

// A token of TakeUntilAnswered stays taken until the answer is written, the calls of a batch share one, a direct call
// gives its token back with release, and a call waits for a token no longer than its wait or its ctx, and only once
// in a message.
func TestTakeUntilAnswered(t *testing.T) {
	t.Parallel()
	svc := &tokenService{sem: make(chan struct{}, 1), taken: make(chan struct{}, 2)}
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, log.New(), 100)
	defer server.Stop()
	require.NoError(t, server.RegisterName("trace", svc))
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	go server.ServeCodec(NewCodec(serverConn))
	answers := bufio.NewReader(clientConn)
	require.NoError(t, clientConn.SetDeadline(time.Now().Add(5*time.Second)))

	// The pipe holds no answer that is not read: once the first byte of the answer is read, the method has returned and
	// the rest of its answer waits to be written.
	_, err := io.WriteString(clientConn, `{"jsonrpc":"2.0","id":1,"method":"trace_take"}`+"\n")
	require.NoError(t, err)
	<-svc.taken
	first := make([]byte, 1)
	_, err = io.ReadFull(clientConn, first)
	require.NoError(t, err)
	require.Len(t, svc.sem, 1)
	answer, err := answers.ReadString('\n')
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":1,"result":1}`, string(first)+answer)
	require.Eventually(t, func() bool { return len(svc.sem) == 0 }, 5*time.Second, time.Millisecond)

	// With one token, a second call of the batch would wait forever unless the calls share it.
	_, err = io.WriteString(clientConn, `[{"jsonrpc":"2.0","id":2,"method":"trace_take"},{"jsonrpc":"2.0","id":3,"method":"trace_take"}]`+"\n")
	require.NoError(t, err)
	answer, err = answers.ReadString('\n')
	require.NoError(t, err)
	require.JSONEq(t, `[{"jsonrpc":"2.0","id":2,"result":1},{"jsonrpc":"2.0","id":3,"result":1}]`, answer)
	require.Eventually(t, func() bool { return len(svc.sem) == 0 }, 5*time.Second, time.Millisecond)

	release, err := TakeUntilAnswered(context.Background(), svc.sem, time.Minute)
	require.NoError(t, err)
	require.Len(t, svc.sem, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = TakeUntilAnswered(ctx, svc.sem, time.Minute)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	// A message that waited out its wait does not wait again, but takes a token that is free.
	held := new(heldToken)
	msgCtx := context.WithValue(context.Background(), heldKey{}, held)
	_, err = TakeUntilAnswered(msgCtx, svc.sem, 10*time.Millisecond)
	require.ErrorIs(t, err, ErrTokenTimeout)
	start := time.Now()
	_, err = TakeUntilAnswered(msgCtx, svc.sem, time.Minute)
	require.ErrorIs(t, err, ErrTokenTimeout)
	require.Less(t, time.Since(start), 30*time.Second)
	release()
	require.Empty(t, svc.sem)
	_, err = TakeUntilAnswered(msgCtx, svc.sem, time.Minute)
	require.NoError(t, err)
	require.Len(t, svc.sem, 1)
	held.release()
	require.Empty(t, svc.sem)
	release, err = TakeUntilAnswered(context.Background(), nil, time.Minute)
	require.NoError(t, err)
	release()
}

// slotValueService reports whether a call carries the token holder and the buffered-answer marker of its message.
type slotValueService struct{}

func (slotValueService) Probe(ctx context.Context) [2]bool {
	_, _, _, buffered := BufferedAnswer(ctx)
	return [2]bool{ctx.Value(heldKey{}) != nil, buffered}
}

// Only a message with a trace call carries the token holder and the buffered-answer marker, so other messages do not
// pay for them.
func TestOnlyTraceMessagesCarrySlotValues(t *testing.T) {
	t.Parallel()
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, log.New(), 100)
	defer server.Stop()
	require.NoError(t, server.RegisterName("trace", slotValueService{}))
	require.NoError(t, server.RegisterName("test", slotValueService{}))
	client := DialInProc(server, log.New())
	defer client.Close()
	for _, tc := range []struct {
		methods []string
		want    [2]bool
	}{
		{[]string{"trace_probe"}, [2]bool{true, true}},
		{[]string{"test_probe"}, [2]bool{}},
		{[]string{"test_probe", "test_probe"}, [2]bool{}},
		{[]string{"test_probe", "trace_probe"}, [2]bool{true, true}},
	} {
		got := make([][2]bool, len(tc.methods))
		if len(tc.methods) == 1 {
			require.NoError(t, client.CallContext(t.Context(), &got[0], tc.methods[0]))
		} else {
			batch := make([]BatchElem, len(tc.methods))
			for i, method := range tc.methods {
				batch[i] = BatchElem{Method: method, Result: &got[i]}
			}
			require.NoError(t, client.BatchCallContext(t.Context(), batch))
			for _, elem := range batch {
				require.NoError(t, elem.Error)
			}
		}
		for i, method := range tc.methods {
			require.Equal(t, tc.want, got[i], "%s in %v", method, tc.methods)
		}
	}
}
