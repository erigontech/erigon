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
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type workService struct{ started, running atomic.Int64 }

func (s *workService) begin() func() {
	s.started.Add(1)
	s.running.Add(1)
	return func() { s.running.Add(-1) }
}

func (s *workService) Quick() { s.begin()() }

func (s *workService) Second() {
	defer s.begin()()
	time.Sleep(time.Second)
}

func (s *workService) Block(ctx context.Context) {
	defer s.begin()()
	<-ctx.Done()
}

const testBatchLimit = 10

func serveWork(t *testing.T, callLimit int64) (*workService, net.Conn) {
	service, _, conn := serveWorkOn(t, callLimit)
	return service, conn
}

func serveWorkOn(t *testing.T, callLimit int64) (*workService, *Server, net.Conn) {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := newTestServer(logger)
	server.callLimit = callLimit
	server.SetBatchLimit(testBatchLimit)
	service := new(workService)
	require.NoError(t, server.RegisterName("work", service))
	clientConn, serverConn := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		server.ServeCodec(NewCodec(serverConn))
	}()
	t.Cleanup(func() {
		clientConn.Close()
		<-served
	})
	return service, server, clientConn
}

// sendAll writes the requests from a goroutine, since a server at its limit stops reading.
func sendAll(conn net.Conn, requests ...string) {
	go func() {
		for _, request := range requests {
			if _, err := conn.Write([]byte(request)); err != nil {
				return
			}
		}
	}()
}

func workCall(id int, method string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"work_%s"}`, id, method)
}

func workBatch(size int, method string) string {
	calls := make([]string, size)
	for i := range calls {
		calls[i] = workCall(i, method)
	}
	return "[" + strings.Join(calls, ",") + "]"
}

// A burst past the limit is served in full, only never more than the limit at once.
func TestCallLimitDelaysBurst(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const limit, total = 4, 20
		service, conn := serveWork(t, limit)
		requests := make([]string, total)
		for i := range requests {
			requests[i] = workCall(i, "second")
		}
		sendAll(conn, requests...)
		synctest.Wait()
		require.EqualValues(t, limit, service.running.Load())

		in := json.NewDecoder(conn)
		answered := map[string]bool{}
		for range total {
			var msg jsonrpcMessage
			require.NoError(t, in.Decode(&msg))
			require.Nil(t, msg.Error)
			answered[string(msg.ID)] = true
			require.LessOrEqual(t, service.running.Load(), int64(limit))
		}
		require.Len(t, answered, total)
	})
}

// A request counts until its answer is written, even one that is refused, so a client that
// does not read cannot pile up answers.
func TestCallLimitCountsUnreadAnswers(t *testing.T) {
	t.Parallel()
	for name, first := range map[string]string{
		"call":            workCall(1, "quick"),
		"empty batch":     "[]",
		"too large batch": workBatch(testBatchLimit+1, "quick"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, conn := serveWork(t, 1)
				sendAll(conn, first, workCall(2, "second"))
				synctest.Wait()
				require.Zero(t, service.running.Load())

				in := json.NewDecoder(conn)
				var answer json.RawMessage
				require.NoError(t, in.Decode(&answer))
				var msg jsonrpcMessage
				require.NoError(t, in.Decode(&msg))
				require.Equal(t, "2", string(msg.ID))
			})
		})
	}
}

// A batch counts as many calls as it has; one larger than the limit runs alone.
func TestCallLimitCountsBatchCalls(t *testing.T) {
	t.Parallel()
	for name, sizes := range map[string][2]int{"within the limit": {3, 3}, "larger than the limit": {10, 1}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, conn := serveWork(t, 4)
				sendAll(conn, workBatch(sizes[0], "second"), workBatch(sizes[1], "second"))
				synctest.Wait()
				require.EqualValues(t, sizes[0], service.started.Load())

				in := json.NewDecoder(conn)
				for _, size := range sizes {
					var answers []jsonrpcMessage
					require.NoError(t, in.Decode(&answers))
					require.Len(t, answers, size)
				}
			})
		})
	}
}

// A connection stays open at its limit. It is closed, and its calls canceled, when one more
// call waits too long: the server does not read then, so it cannot see that the client left.
func TestCallLimitClosesStuckConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, conn := serveWork(t, 2)
		sendAll(conn, workCall(1, "block"), workCall(2, "block"))
		time.Sleep(time.Hour)
		synctest.Wait()
		require.EqualValues(t, 2, service.running.Load())

		sendAll(conn, workCall(3, "block"))
		in := json.NewDecoder(conn)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Hour)))
		var err error
		for err == nil {
			var msg jsonrpcMessage
			err = in.Decode(&msg)
		}
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
		synctest.Wait()
		require.EqualValues(t, 2, service.started.Load())
		require.Zero(t, service.running.Load())
	})
}

func TestServerStopEndsWaitForCallSlot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, server, conn := serveWorkOn(t, 1)
		sendAll(conn, workCall(1, "block"), workCall(2, "block"))
		synctest.Wait()
		server.Stop()
		synctest.Wait()
		require.EqualValues(t, 1, service.started.Load())
		require.Zero(t, service.running.Load())
	})
}
