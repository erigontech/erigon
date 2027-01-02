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

package rpcservices

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// gatedAckServer applies each filter request only when released, then acks it if the
// request asks. One send on release releases one request.
type gatedAckServer struct {
	remoteproto.UnimplementedETHBACKENDServer
	release chan struct{}
	version *typesproto.VersionReply
}

func newGatedAckServer() gatedAckServer {
	return gatedAckServer{release: make(chan struct{}), version: privateapi.EthBackendAPIVersion}
}

func (s gatedAckServer) Version(context.Context, *emptypb.Empty) (*typesproto.VersionReply, error) {
	return s.version, nil
}

func (s gatedAckServer) SubscribeLogs(st grpc.BidiStreamingServer[remoteproto.LogsFilterRequest, remoteproto.SubscribeLogsReply]) error {
	for {
		req, err := st.Recv()
		if err != nil {
			return err
		}
		if !req.Ack {
			continue
		}
		<-s.release
		if err := st.Send(&remoteproto.SubscribeLogsReply{FilterApplied: true}); err != nil {
			return err
		}
	}
}

func (s gatedAckServer) SubscribeReceipts(st grpc.BidiStreamingServer[remoteproto.ReceiptsFilterRequest, remoteproto.SubscribeReceiptsReply]) error {
	for {
		req, err := st.Recv()
		if err != nil {
			return err
		}
		if !req.Ack {
			continue
		}
		<-s.release
		if err := st.Send(&remoteproto.SubscribeReceiptsReply{FilterApplied: true}); err != nil {
			return err
		}
	}
}

type (
	logsSend     = func(*remoteproto.LogsFilterRequest) error
	receiptsSend = func(*remoteproto.ReceiptsFilterRequest) error
)

// connectLogs opens a logs stream to srv until ctx ends and returns its filter requestor.
func connectLogs(ctx context.Context, srv gatedAckServer, onNewLogs func(*remoteproto.SubscribeLogsReply)) logsSend {
	ready := make(chan logsSend, 1)
	go NewRemoteBackend(direct.NewEthBackendClientDirect(srv), nil, nil).SubscribeLogs(ctx, onNewLogs, func(send logsSend) { ready <- send }) //nolint:errcheck
	return <-ready
}

// connectReceipts opens a receipts stream to srv until ctx ends and returns its filter requestor.
func connectReceipts(ctx context.Context, srv gatedAckServer, onNewReceipts func(*remoteproto.SubscribeReceiptsReply)) receiptsSend {
	back := NewRemoteBackend(direct.NewEthBackendClientDirect(srv), nil, nil)
	ready := make(chan receiptsSend, 1)
	go back.SubscribeReceipts(ctx, onNewReceipts, func(send receiptsSend) { ready <- send }) //nolint:errcheck
	return <-ready
}

func ignoreLogs(*remoteproto.SubscribeLogsReply) {}

// requireSendWaitsForAck checks that send returns only after the server applied the request.
func requireSendWaitsForAck(t *testing.T, srv gatedAckServer, send func() error) {
	var sent atomic.Bool
	go func() {
		assert.NoError(t, send())
		sent.Store(true)
	}()
	synctest.Wait()
	assert.False(t, sent.Load(), "the filter update returned before the server applied it")
	srv.release <- struct{}{}
	synctest.Wait()
	require.True(t, sent.Load())
}

func TestSubscribeLogsUpdateWaitsForFilterApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newGatedAckServer()
		var delivered atomic.Int32
		send := connectLogs(t.Context(), srv, func(*remoteproto.SubscribeLogsReply) { delivered.Add(1) })
		requireSendWaitsForAck(t, srv, func() error {
			return send(&remoteproto.LogsFilterRequest{AllAddresses: true, Ack: true})
		})
		require.Zero(t, delivered.Load(), "an ack is not a log")
	})
}

func TestSubscribeReceiptsUpdateWaitsForFilterApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newGatedAckServer()
		var delivered atomic.Int32
		send := connectReceipts(t.Context(), srv, func(*remoteproto.SubscribeReceiptsReply) { delivered.Add(1) })
		requireSendWaitsForAck(t, srv, func() error {
			return send(&remoteproto.ReceiptsFilterRequest{AllTransactions: true, Ack: true})
		})
		require.Zero(t, delivered.Load(), "an ack is not a receipt")
	})
}

func TestFilterUpdateIgnoresLateAckOfTimedOutUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newGatedAckServer()
		send := connectLogs(t.Context(), srv, ignoreLogs)

		require.ErrorContains(t, send(&remoteproto.LogsFilterRequest{Ack: true}), "no ack of the filter update")
		srv.release <- struct{}{} // the late ack of the timed-out update
		requireSendWaitsForAck(t, srv, func() error {
			return send(&remoteproto.LogsFilterRequest{AllAddresses: true, Ack: true})
		})
	})
}

// A stream can reconnect to an erigon that predates acks; its updates must not wait.
func TestFilterUpdateDoesNotWaitOnServerWithoutAcks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newGatedAckServer()
		srv.version = &typesproto.VersionReply{Major: 5, Minor: 0}
		send := connectLogs(t.Context(), srv, ignoreLogs)
		require.NoError(t, send(&remoteproto.LogsFilterRequest{AllAddresses: true, Ack: true}))
		srv.release <- struct{}{} // the fake server still holds the request
	})
}

func TestFilterUpdateEndsTheStreamWhenTheServerStopsReading(t *testing.T) {
	t.Run("logs", func(t *testing.T) {
		requireStalledSendEndsTheStream(t, func(ctx context.Context, back *RemoteBackend, onReady func(logsSend)) error {
			return back.SubscribeLogs(ctx, ignoreLogs, onReady)
		}, &remoteproto.LogsFilterRequest{Ack: true}, &remoteproto.LogsFilterRequest{})
	})
	t.Run("receipts", func(t *testing.T) {
		requireStalledSendEndsTheStream(t, func(ctx context.Context, back *RemoteBackend, onReady func(receiptsSend)) error {
			return back.SubscribeReceipts(ctx, func(*remoteproto.SubscribeReceiptsReply) {}, onReady)
		}, &remoteproto.ReceiptsFilterRequest{Ack: true}, &remoteproto.ReceiptsFilterRequest{})
	})
}

func requireStalledSendEndsTheStream[R any](t *testing.T, subscribe func(context.Context, *RemoteBackend, func(func(R) error)) error, withAck, withoutAck R) {
	synctest.Test(t, func(t *testing.T) {
		srv := newGatedAckServer()
		defer close(srv.release)
		ready := make(chan func(R) error, 1)
		streamErr := make(chan error, 1)
		go func() {
			streamErr <- subscribe(t.Context(), NewRemoteBackend(direct.NewEthBackendClientDirect(srv), nil, nil), func(send func(R) error) { ready <- send })
		}()
		send := <-ready
		require.ErrorContains(t, send(withAck), "no ack of the filter update") // the server stops reading
		var err error
		for err == nil {
			err = send(withoutAck)
		}
		require.ErrorContains(t, err, "not sent within")
		require.True(t, grpcutil.IsEndOfStream(<-streamErr), "the stream must end so the filters reconnect after the usual backoff")
	})
}

// TestFilterStreamsWaitForErigon checks that a filter stream opened while erigon is not up, as after a restart, waits
// and connects once erigon is back instead of failing and waiting for the next retry.
func TestFilterStreamsWaitForErigon(t *testing.T) {
	for name, subscribe := range map[string]func(context.Context, *RemoteBackend, chan<- struct{}) error{
		"logs": func(ctx context.Context, back *RemoteBackend, ready chan<- struct{}) error {
			return back.SubscribeLogs(ctx, ignoreLogs, func(logsSend) { ready <- struct{}{} })
		},
		"receipts": func(ctx context.Context, back *RemoteBackend, ready chan<- struct{}) error {
			return back.SubscribeReceipts(ctx, func(*remoteproto.SubscribeReceiptsReply) {}, func(receiptsSend) { ready <- struct{}{} })
		},
	} {
		t.Run(name, func(t *testing.T) {
			listener := bufconn.Listen(1024 * 1024)
			server := grpc.NewServer()
			remoteproto.RegisterETHBACKENDServer(server, newGatedAckServer())
			t.Cleanup(server.Stop)
			go func() { _ = server.Serve(listener) }()

			var up atomic.Bool
			dialedWhileDown := make(chan struct{}, 1)
			conn, err := grpc.NewClient("passthrough:///erigon",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 10 * time.Millisecond, Multiplier: 1, MaxDelay: 10 * time.Millisecond}}),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					if !up.Load() {
						select {
						case dialedWhileDown <- struct{}{}:
						default:
						}
						return nil, errors.New("erigon is not up")
					}
					return listener.DialContext(ctx)
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			back := NewRemoteBackend(remoteproto.NewETHBACKENDClient(conn), nil, nil)

			ready := make(chan struct{}, 1)
			done := make(chan error, 1)
			go func() { done <- subscribe(t.Context(), back, ready) }()
			<-dialedWhileDown
			up.Store(true)
			select {
			case <-ready:
			case err := <-done:
				t.Fatalf("the stream gave up while erigon was down: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("the stream did not connect once erigon was up")
			}
		})
	}
}

// stopOnAckServer ends the first logs and receipts streams when an update asks for an ack, as erigon does when it
// stops. opened gets the filter each first stream gets on connect, got the requests of the streams after it.
type stopOnAckServer struct {
	gatedAckServer
	logsStreams, receiptsStreams *atomic.Int32
	opened                       chan struct{}
	gotLogs                      chan *remoteproto.LogsFilterRequest
	gotReceipts                  chan *remoteproto.ReceiptsFilterRequest
}

func serveStopOnAck[Req, Reply any](st grpc.BidiStreamingServer[Req, Reply], streams *atomic.Int32, opened chan<- struct{}, got chan<- *Req, ack func(*Req) bool) error {
	first := streams.Add(1) == 1
	for {
		req, err := st.Recv()
		if err != nil {
			return err
		}
		switch {
		case first && ack(req):
			return status.Error(codes.Unavailable, "erigon stops")
		case first:
			opened <- struct{}{}
		default:
			got <- req
		}
	}
}

// Subscribe holds the events stream open, so the filters do not retry it in a loop.
func (stopOnAckServer) Subscribe(_ *remoteproto.SubscribeRequest, st grpc.ServerStreamingServer[remoteproto.SubscribeReply]) error {
	<-st.Context().Done()
	return nil
}

func (s stopOnAckServer) SubscribeLogs(st grpc.BidiStreamingServer[remoteproto.LogsFilterRequest, remoteproto.SubscribeLogsReply]) error {
	return serveStopOnAck(st, s.logsStreams, s.opened, s.gotLogs, (*remoteproto.LogsFilterRequest).GetAck)
}

func (s stopOnAckServer) SubscribeReceipts(st grpc.BidiStreamingServer[remoteproto.ReceiptsFilterRequest, remoteproto.SubscribeReceiptsReply]) error {
	return serveStopOnAck(st, s.receiptsStreams, s.opened, s.gotReceipts, (*remoteproto.ReceiptsFilterRequest).GetAck)
}

// TestSubscribeWhileTheStreamEnds checks that a subscribe whose stream ends before the server acks its filter is
// accepted, like one made while no stream is open, and that the next stream gets its filter.
func TestSubscribeWhileTheStreamEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer()
		srv := stopOnAckServer{
			gatedAckServer:  newGatedAckServer(),
			logsStreams:     &atomic.Int32{},
			receiptsStreams: &atomic.Int32{},
			opened:          make(chan struct{}, 2),
			gotLogs:         make(chan *remoteproto.LogsFilterRequest, 16),
			gotReceipts:     make(chan *remoteproto.ReceiptsFilterRequest, 16),
		}
		remoteproto.RegisterETHBACKENDServer(server, srv)
		t.Cleanup(server.Stop)
		go func() { _ = server.Serve(listener) }()
		conn, err := grpc.NewClient("passthrough:///erigon", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		f := rpchelper.New(t.Context(), rpchelper.DefaultFiltersConfig, NewRemoteBackend(remoteproto.NewETHBACKENDClient(conn), nil, nil), nil, nil, func() {}, log.New(), nil)
		<-srv.opened
		<-srv.opened

		_, _, err = f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{{1}}}, rpchelper.ProtocolWS)
		require.NoError(t, err)
		_, _, err = f.SubscribeReceipts(8, filters.ReceiptsFilterCriteria{TransactionHashes: []common.Hash{{1}}})
		require.NoError(t, err)
		timeout := time.After(10 * time.Second)
		select {
		case req := <-srv.gotLogs:
			require.Equal(t, []common.Address{{1}}, []common.Address{gointerfaces.ConvertH160toAddress(req.Addresses[0])})
		case <-timeout:
			t.Fatal("the next logs stream did not get the filter")
		}
		select {
		case req := <-srv.gotReceipts:
			require.Equal(t, []common.Hash{{1}}, []common.Hash{gointerfaces.ConvertH256ToHash(req.TransactionHashes[0])})
		case <-timeout:
			t.Fatal("the next receipts stream did not get the filter")
		}
	})
}

// slowLogsStream is a server logs stream that waits for resume before it hands over a request, once paused.
type slowLogsStream struct {
	grpc.ServerStream
	paused             *atomic.Bool
	resume             chan struct{}
	requests, sentLogs *atomic.Int32
}

func (s slowLogsStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err == nil && s.paused.Load() {
		s.requests.Add(1)
		<-s.resume
	}
	return err
}

func (s slowLogsStream) SendMsg(m any) error {
	if !m.(*remoteproto.SubscribeLogsReply).FilterApplied {
		s.sentLogs.Add(1)
	}
	return s.ServerStream.SendMsg(m)
}

// TestRemovalsShareUpdatesOverGRPC removes many filters while erigon is slow to apply updates, and checks that erigon
// gets few updates and then sends only the logs of the filter that is left.
func TestRemovalsShareUpdatesOverGRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := slowLogsStream{paused: &atomic.Bool{}, resume: make(chan struct{}), requests: &atomic.Int32{}, sentLogs: &atomic.Int32{}}
		listener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer(grpc.StreamInterceptor(func(srv any, st grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if info.FullMethod != remoteproto.ETHBACKEND_SubscribeLogs_FullMethodName {
				<-st.Context().Done()
				return nil
			}
			slow := stream
			slow.ServerStream = st
			return handler(srv, slow)
		}))
		events := shards.NewNotifications(nil)
		remoteproto.RegisterETHBACKENDServer(server, privateapi.NewEthBackendServer(t.Context(), nil, nil, events, nil, log.New(), nil, chain.AllProtocolChanges))
		t.Cleanup(server.Stop)
		go func() { _ = server.Serve(listener) }()
		conn, err := grpc.NewClient("passthrough:///erigon", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		f := rpchelper.New(t.Context(), rpchelper.DefaultFiltersConfig, NewRemoteBackend(remoteproto.NewETHBACKENDClient(conn), nil, nil), nil, nil, func() {}, log.New(), nil)
		synctest.Wait()

		subscribe := func(address common.Address) (<-chan *types.Log, rpchelper.LogsSubID) {
			logs, id, err := f.SubscribeLogs(8, filters.FilterCriteria{Addresses: []common.Address{address}}, rpchelper.ProtocolWS)
			require.NoError(t, err)
			return logs, id
		}
		removed, kept := common.Address{1}, common.Address{0xff}
		var ids []rpchelper.LogsSubID
		for i := range 100 {
			_, id := subscribe(common.Address{byte(i + 1)})
			ids = append(ids, id)
		}
		logs, _ := subscribe(kept)

		stream.paused.Store(true)
		require.True(t, f.UnsubscribeLogs(ids[0]))
		synctest.Wait()
		for _, id := range ids[1:] {
			require.True(t, f.UnsubscribeLogs(id))
		}
		close(stream.resume)
		synctest.Wait()
		require.EqualValues(t, 2, stream.requests.Load())

		events.Events.OnLogs([]*notifications.LogNotification{{Log: &types.Log{Address: removed}}, {Log: &types.Log{Address: kept}}})
		synctest.Wait()
		require.EqualValues(t, 1, stream.sentLogs.Load())
		require.Equal(t, kept, (<-logs).Address)
	})
}

// endedStreamServer ends every logs and receipts stream as soon as it opens.
type endedStreamServer struct{ gatedAckServer }

func (endedStreamServer) SubscribeLogs(grpc.BidiStreamingServer[remoteproto.LogsFilterRequest, remoteproto.SubscribeLogsReply]) error {
	return nil
}

func (endedStreamServer) SubscribeReceipts(grpc.BidiStreamingServer[remoteproto.ReceiptsFilterRequest, remoteproto.SubscribeReceiptsReply]) error {
	return nil
}

// TestFilterUpdateOnAnEndedStream checks that an update sent on a stream that has ended, before the next stream replaces
// its sender, returns no error, like one whose stream ends while it waits for the ack.
func TestFilterUpdateOnAnEndedStream(t *testing.T) {
	back := NewRemoteBackend(direct.NewEthBackendClientDirect(endedStreamServer{newGatedAckServer()}), nil, nil)
	for name, subscribe := range map[string]func(onReady func(func() error)) error{
		"logs": func(onReady func(func() error)) error {
			return back.SubscribeLogs(t.Context(), ignoreLogs, func(send logsSend) {
				onReady(func() error { return send(&remoteproto.LogsFilterRequest{Ack: true}) })
			})
		},
		"receipts": func(onReady func(func() error)) error {
			return back.SubscribeReceipts(t.Context(), func(*remoteproto.SubscribeReceiptsReply) {}, func(send receiptsSend) {
				onReady(func() error { return send(&remoteproto.ReceiptsFilterRequest{Ack: true}) })
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			var send func() error
			require.NoError(t, subscribe(func(s func() error) { send = s }))
			require.NoError(t, send())
		})
	}
}
