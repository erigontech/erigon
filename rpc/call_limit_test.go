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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type workService struct {
	started, running atomic.Int64
	gate             chan struct{} // Wait ends when it is closed
	holdEvent        chan struct{} // keeps the event of Events unwritten until the test lets it go
}

func (s *workService) begin() func() {
	s.started.Add(1)
	s.running.Add(1)
	return func() { s.running.Add(-1) }
}

func (s *workService) Quick() { s.begin()() }

func (s *workService) Wait() {
	defer s.begin()()
	<-s.gate
}

func (s *workService) Large() string { return strings.Repeat("x", 16<<20) }

func (s *workService) Events(ctx context.Context) (*Subscription, error) {
	notifier, _ := NotifierFromContext(ctx)
	sub := notifier.CreateSubscription()
	hold := func() {
		select {
		case s.holdEvent <- struct{}{}:
		case <-s.gate:
		}
	}
	go func() {
		hold()
		_ = CoalesceNotifications(notifier, func() {
			_ = notifier.Notify(sub.ID, 1)
			hold()
			hold()
		})
	}()
	return sub, nil
}

func (s *workService) Second() {
	defer s.begin()()
	time.Sleep(time.Second)
}

func (s *workService) Minute() {
	defer s.begin()()
	time.Sleep(time.Minute)
}

func (s *workService) Block(ctx context.Context) {
	defer s.begin()()
	<-ctx.Done()
}

const testBatchLimit = 10

func serveWork(t *testing.T, callLimit int64) (*workService, net.Conn) {
	service, _, conn := serveWorkOn(t, callLimit, maxQueuedBytes)
	return service, conn
}

func serveWorkOn(t *testing.T, callLimit, queueLimit int64) (*workService, *Server, net.Conn) {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := newTestServer(logger)
	server.callLimit = callLimit
	server.queueLimit = queueLimit
	server.batchConcurrency = 3
	server.SetBatchLimit(testBatchLimit)
	service := &workService{}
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

// sendAll writes the requests from a goroutine, since a write to a pipe waits for its reader.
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

func TestCallLimitCountsBatchCalls(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		sizes   [2]int
		started int
	}{
		"both fit":                    {sizes: [2]int{2, 2}, started: 4},
		"second must wait":            {sizes: [2]int{3, 3}, started: 3},
		"counts what it runs at once": {sizes: [2]int{10, 1}, started: 4},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, conn := serveWork(t, 4)
				sendAll(conn, workBatch(test.sizes[0], "second"), workBatch(test.sizes[1], "second"))
				synctest.Wait()
				require.EqualValues(t, test.started, service.started.Load())

				in := json.NewDecoder(conn)
				var got []int
				for range test.sizes {
					var answers []jsonrpcMessage
					require.NoError(t, in.Decode(&answers))
					got = append(got, len(answers))
				}
				require.ElementsMatch(t, test.sizes[:], got)
			})
		})
	}
}

func TestCallLimitCountsAnInOrderBatchAsOneCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, conn := serveWork(t, 2)
		inOrder := `[{"jsonrpc":"2.0","id":1,"method":"eth_getFilterChanges"},` + workCall(2, "minute") + "," + workCall(3, "minute") + "]"
		sendAll(conn, inOrder, workCall(4, "second"))
		synctest.Wait()
		require.EqualValues(t, 2, service.running.Load())
		var first jsonrpcMessage
		require.NoError(t, json.NewDecoder(conn).Decode(&first), "the call must not wait for the batch")
		require.Equal(t, "4", string(first.ID))
	})
}

func TestCallLimitKeepsSlowConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, conn := serveWork(t, 1)
		sendAll(conn, workCall(1, "minute"), workCall(2, "minute"), workBatch(3, "minute"))
		in := json.NewDecoder(conn)
		for id := range 2 {
			var msg jsonrpcMessage
			require.NoError(t, in.Decode(&msg))
			require.Equal(t, strconv.Itoa(id+1), string(msg.ID))
			require.Nil(t, msg.Error)
			require.Equal(t, time.Duration(id+1)*time.Minute, time.Since(start))
		}
		var answers []jsonrpcMessage
		require.NoError(t, in.Decode(&answers))
		require.Len(t, answers, 3)
		for _, msg := range answers {
			require.Nil(t, msg.Error)
		}
	})
}

func TestCallLimitSeesClientLeave(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, conn := serveWork(t, 1)
		sendAll(conn, workCall(1, "block"), workCall(2, "block"))
		synctest.Wait()
		require.EqualValues(t, 1, service.running.Load())
		conn.Close()
		synctest.Wait()
		require.Zero(t, service.running.Load())
		require.EqualValues(t, 1, service.started.Load())
	})
}

// Behind a proxy one connection serves many users, so a full queue must not close it.
func TestCallQueueFullStopsReading(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const total = 20
		// Room for two calls, whose buffers may be up to twice their size.
		waiting := 2 * int64(2*len(workCall(10, "second"))+queuedCallOverhead)
		_, server, conn := serveWorkOn(t, 1, waiting)
		var sent atomic.Int64
		go func() {
			for id := range total {
				if _, err := conn.Write([]byte(workCall(10+id, "second"))); err != nil {
					return
				}
				sent.Add(1)
			}
		}()
		in := json.NewDecoder(conn)
		for id := range total {
			synctest.Wait()
			require.LessOrEqual(t, sent.Load(), int64(id+4), "the server reads although the queue is full")
			var msg jsonrpcMessage
			require.NoError(t, in.Decode(&msg))
			require.Equal(t, strconv.Itoa(10+id), string(msg.ID))
			require.Nil(t, msg.Error)
		}
		require.Equal(t, 1, server.codecs.Cardinality())
	})
}

// The queue can get room just before the read loop starts to wait for it.
func TestCallQueueFullAnswersEveryCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const total = 20_000
		_, _, conn := serveWorkOn(t, 1, 1)
		requests := make([]string, total)
		for i := range requests {
			requests[i] = workCall(i, "quick")
		}
		sendAll(conn, requests...)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))
		in := json.NewDecoder(conn)
		for i := range total {
			var msg jsonrpcMessage
			require.NoError(t, in.Decode(&msg), "after %d answers", i)
			require.Equal(t, strconv.Itoa(i), string(msg.ID))
			require.Nil(t, msg.Error)
		}
	})
}

func TestServerStopEndsTheWaitForRoom(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, server, conn := serveWorkOn(t, 1, 1)
		sendAll(conn, workCall(1, "block"), workCall(2, "block"), workCall(3, "block"))
		synctest.Wait()
		require.Equal(t, 1, server.codecs.Cardinality())
		server.Stop()
		synctest.Wait()
		require.Zero(t, server.codecs.Cardinality())
		require.Zero(t, service.running.Load())
		require.EqualValues(t, 1, service.started.Load())
	})
}

func TestServerLimitsCallsByDefault(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		defaults := newTestServer(log.New())
		service, conn := serveWork(t, defaults.callLimit)
		requests := make([]string, maxCallsInFlight+76)
		for i := range requests {
			requests[i] = workCall(i, "block")
		}
		sendAll(conn, requests...)
		synctest.Wait()
		require.EqualValues(t, maxCallsInFlight, service.running.Load())
	})
}

// A flow of small calls could otherwise hold back a batch forever.
func TestCallLimitKeepsTheOrderOfWaitingRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		service, conn := serveWork(t, 4)
		sendAll(conn, workBatch(3, "block"), workBatch(3, "block"), workCall(1, "block"))
		synctest.Wait()
		require.EqualValues(t, 3, service.started.Load())
	})
}

func TestServerStopDropsQueuedCalls(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"quick", "block"} {
		t.Run(first, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, server, conn := serveWorkOn(t, 1, maxQueuedBytes)
				sendAll(conn, workCall(1, first), workCall(2, "block"))
				synctest.Wait()
				server.Stop()
				synctest.Wait()
				require.EqualValues(t, 1, service.started.Load())
				require.Zero(t, service.running.Load())
			})
		})
	}
}

func TestCallLimitAnswersPing(t *testing.T) {
	t.Parallel()
	client := dialWork(t, 1, maxQueuedBytes)
	client.CloseRead(t.Context())
	client.send(t, workCall(1, "block"), workBatch(2, "block"), workCall(2, "block"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, client.Ping(ctx))
	require.Eventually(t, func() bool { return client.service.running.Load() == 1 }, 10*time.Second, time.Millisecond)
	require.Never(t, func() bool { return client.service.started.Load() > 1 }, 100*time.Millisecond, 10*time.Millisecond)
}

// A finishing call and an arriving one must not both leave the arriving one in the queue.
func TestCallQueueStartsEveryCall(t *testing.T) {
	t.Parallel()
	const total = 20_000
	service, conn := serveWork(t, 2)
	service.gate = make(chan struct{})
	openGate := sync.OnceFunc(func() { close(service.gate) })
	defer openGate()
	for i, method := range []string{"wait", "wait", "quick"} {
		_, err := conn.Write([]byte(workCall(i, method)))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return service.running.Load() == 2 }, 10*time.Second, time.Millisecond)
	require.Never(t, func() bool { return service.started.Load() > 2 }, 50*time.Millisecond, 5*time.Millisecond)

	requests := make([]string, total-3)
	for i := range requests {
		requests[i] = workCall(i+3, "quick")
	}
	sendAll(conn, requests...)
	openGate()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))
	in := json.NewDecoder(conn)
	answered := map[string]bool{}
	for range total {
		var msg jsonrpcMessage
		require.NoError(t, in.Decode(&msg))
		answered[string(msg.ID)] = true
	}
	require.Len(t, answered, total)
	require.EqualValues(t, total, service.started.Load())
}
