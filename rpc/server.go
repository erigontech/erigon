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
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	mapset "github.com/deckarep/golang-set/v2"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

const MetadataApi = "rpc"

const minBatchConcurrency uint = 1

// Server is an RPC server.
type Server struct {
	services        serviceRegistry
	methodAllowList AllowList
	idgen           func() ID
	run             atomic.Bool
	codecs          mapset.Set[ServerCodec]

	batchConcurrency    uint
	disableStreaming    bool
	traceRequests       bool // Whether to print requests at INFO level
	debugSingleRequest  bool // Whether to print requests at INFO level
	batchLimit          int  // Maximum number of requests in a batch
	subscriptionLimit   int  // Maximum number of concurrent subscriptions per connection; 0 = unlimited
	logger              log.Logger
	rpcSlowLogThreshold time.Duration
	ingress             ingressBudget
}

// NewServer creates a new server instance with no registered handlers.
func NewServer(batchConcurrency uint, traceRequests, debugSingleRequest, disableStreaming bool, logger log.Logger, rpcSlowLogThreshold time.Duration) *Server {
	if batchConcurrency == 0 {
		batchConcurrency = minBatchConcurrency
	}
	server := &Server{
		services: serviceRegistry{logger: logger}, idgen: randomIDGenerator(), codecs: mapset.NewSet[ServerCodec](), batchConcurrency: batchConcurrency,
		disableStreaming: disableStreaming, traceRequests: traceRequests, debugSingleRequest: debugSingleRequest, logger: logger, rpcSlowLogThreshold: rpcSlowLogThreshold,
		subscriptionLimit: rpccfg.DefaultSubscriptionLimit,
		ingress:           ingressBudget{limit: defaultIngressBudget},
	}
	server.run.Store(true)
	// Register the default service providing meta information about the RPC service such
	// as the services and methods it offers.
	rpcService := &RPCService{server: server}
	if err := server.RegisterName(MetadataApi, rpcService); err != nil {
		panic(err)
	}
	return server
}

// SetAllowList sets the allow list for methods that are handled by this server
func (s *Server) SetAllowList(allowList AllowList) {
	s.methodAllowList = allowList
}

// SetBatchLimit sets limit of number of requests in a batch
func (s *Server) SetBatchLimit(limit int) {
	s.batchLimit = limit
}

// SetSubscriptionLimit sets how many subscriptions one connection may hold at a time; 0 removes the limit.
func (s *Server) SetSubscriptionLimit(limit int) {
	s.subscriptionLimit = limit
}

// RegisterName creates a service for the given receiver type under the given name. When no
// methods on the given receiver match the criteria to be either a RPC method or a
// subscription an error is returned. Otherwise a new service is created and added to the
// service collection this server provides to clients.
func (s *Server) RegisterName(name string, receiver any) error {
	return s.services.registerName(name, receiver, nil)
}

// RegisterAPI registers api.Service under api.Namespace, limited to api.Iface when set.
// It fails when api.Service does not implement api.Iface, so a renamed or mistyped method
// is not withheld silently.
func (s *Server) RegisterAPI(api API) error {
	return s.services.registerName(api.Namespace, api.Service, api.Iface)
}

// ServeCodec reads incoming requests from codec, calls the appropriate callback and writes
// the response back using the given codec. It will block until the codec is closed or the
// server is stopped. In either case the codec is closed.
func (s *Server) ServeCodec(codec ServerCodec) {
	s.ServeCodecWithContext(context.Background(), codec)
}

// ServeCodecWithContext is like ServeCodec but uses connCtx as the base context for all
// handler goroutines spawned for this connection. Values set on connCtx (e.g.
// kv.WithNonBlockingAcquire) propagate to every method call on the connection.
func (s *Server) ServeCodecWithContext(connCtx context.Context, codec ServerCodec) {
	defer codec.Close()

	// Check run only after Add: a Stop that misses the codec in its close pass
	// must have flipped run already.
	s.codecs.Add(codec)
	defer s.codecs.Remove(codec)
	if !s.run.Load() {
		return
	}

	h := s.newConnHandler(context.WithValue(connCtx, peerInfoContextKey{}, codec.peerInfo()), codec)
	for {
		msgs, batch, err := readBatch(codec, s.batchLimit, s.logger)
		if tooLarge, ok := errors.AsType[*batchTooLargeError](err); ok {
			h.handleBatchTooLarge(tooLarge, codec.takeRelease())
			continue
		}
		if err != nil {
			// The connection is gone, so there is no point in finishing calls that
			// are still being served on it. Cancel them before waiting for them.
			h.cancelRoot()
			h.close(err, nil)
			return
		}
		release := codec.takeRelease()
		if batch {
			h.handleBatch(msgs, release)
		} else {
			h.handleMsg(msgs[0], nil, release)
		}
	}
}

// newConnHandler builds the handler of one connection, so every transport applies the
// server's allow list and limits.
func (s *Server) newConnHandler(ctx context.Context, conn jsonWriter) *handler {
	return newHandler(ctx, conn, s.idgen, &s.services, s.subscriptionLimit, s.methodAllowList, s.batchConcurrency, s.traceRequests, s.logger, s.rpcSlowLogThreshold)
}

// serveSingleRequest reads and processes a single RPC request from the given codec. This
// is used to serve HTTP connections. Subscriptions are not allowed in this mode.
func (s *Server) serveSingleRequest(ctx context.Context, codec ServerCodec, stream *jsonstream.Stream) *jsonrpcMessage {
	// Don't serve if server is stopped.
	if !s.run.Load() {
		return nil
	}

	h := s.newConnHandler(ctx, codec)
	h.allowSubscribe = false
	h.inlineCalls = true
	defer h.close(io.EOF, nil)

	reqs, batch, err := codec.ReadBatch(s.batchLimit)
	if tooLarge, ok := errors.AsType[*batchTooLargeError](err); ok {
		h.handleBatchTooLarge(tooLarge, nil)
		return nil
	}
	if err != nil {
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case errors.Is(err, errServerOverloaded):
			SetOverloadedFlag(ctx)
			return errorMessage(err)
		}
		return errorMessage(&invalidMessageError{"parse error"})
	}
	if batch {
		h.handleBatch(reqs, nil)
	} else {
		h.handleMsg(reqs[0], stream, nil)
	}
	return nil
}

// Stop stops reading new requests, waits for stopPendingRequestTimeout to allow pending
// requests to finish, then closes all codecs which will cancel pending requests and
// subscriptions.
func (s *Server) Stop() {
	if s.run.CompareAndSwap(true, false) {
		s.logger.Info("RPC server shutting down")
		s.codecs.Each(func(c ServerCodec) bool {
			c.Close()
			return true
		})
	}
}

// RPCService gives meta information about the server.
// e.g. gives information about the loaded modules.
type RPCService struct {
	server *Server
}

// Modules returns the list of RPC services with their version number
func (s *RPCService) Modules() map[string]string {
	s.server.services.mu.Lock()
	defer s.server.services.mu.Unlock()

	modules := make(map[string]string)
	for name := range s.server.services.services {
		modules[name] = "1.0"
	}
	return modules
}

// PeerInfo contains information about the remote end of the network connection.
//
// This is available within RPC method handlers through the context. Call
// PeerInfoFromContext to get information about the client connection related to
// the current method call.
type PeerInfo struct {
	// Transport is name of the protocol used by the client.
	// This can be "http", "ws" or "ipc".
	Transport string

	// Address of client. This will usually contain the IP address and port.
	RemoteAddr string

	// Additional information for HTTP and WebSocket connections.
	HTTP struct {
		// Protocol version, i.e. "HTTP/1.1". This is not set for WebSocket.
		Version string
		// Header values sent by the client.
		UserAgent string
		Origin    string
		Host      string
	}
}

type peerInfoContextKey struct{}

// PeerInfoFromContext returns information about the client's network connection.
// Use this with the context passed to RPC method handler functions.
//
// The zero value is returned if no connection info is present in ctx.
func PeerInfoFromContext(ctx context.Context) PeerInfo {
	info, _ := ctx.Value(peerInfoContextKey{}).(PeerInfo)
	return info
}

// bufferedAnswerKey marks a trace call whose answer is held in memory until it is complete.
type bufferedAnswerKey struct{}

// bufferedAnswer holds a batch's counters, nil for a single message: held counts what its trace calls reserved and
// answered, reserved is one call's part of held, and refused keeps the limit error once they pass it together.
type bufferedAnswer struct {
	held, reserved *atomic.Int64
	refused        *atomic.Value
}

// BufferedAnswer reports whether the trace call's answer is held in memory until it is complete (all but a single
// streamed HTTP call) and, in a batch, returns the batch's counters.
func BufferedAnswer(ctx context.Context) (held, reserved *atomic.Int64, refused *atomic.Value, buffered bool) {
	answer, buffered := ctx.Value(bufferedAnswerKey{}).(bufferedAnswer)
	if answer.reserved == nil {
		return nil, nil, nil, buffered
	}
	return answer.held, answer.reserved, answer.refused, buffered
}

// heldKey carries the *heldToken of the message being answered.
type heldKey struct{}

// heldToken is the token the trace calls of one message share; once one waited out the wait, the others do not wait.
type heldToken struct {
	mu        sync.Mutex
	sem       chan struct{}
	waitedOut bool
}

// ErrTokenTimeout is the error of TakeUntilAnswered when sem stayed full for the whole wait.
var ErrTokenTimeout = errors.New("no token came free within the wait")

// TakeUntilAnswered takes a token of sem, waiting at most wait, and keeps it until the message's answer is written,
// so the token also covers encoding and writing the answer. A call outside a message gives it back with release.
func TakeUntilAnswered(ctx context.Context, sem chan struct{}, wait time.Duration) (release func(), err error) {
	if sem == nil {
		return func() {}, nil
	}
	held, ok := ctx.Value(heldKey{}).(*heldToken)
	if !ok {
		held = new(heldToken)
	}
	held.mu.Lock()
	defer held.mu.Unlock()
	if held.sem != nil {
		return func() {}, nil
	}
	select {
	case sem <- struct{}{}:
	default:
		if held.waitedOut {
			return nil, ErrTokenTimeout
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case sem <- struct{}{}:
		case <-timer.C:
			held.waitedOut = true
			return nil, ErrTokenTimeout
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	held.sem = sem
	if !ok {
		return held.release, nil
	}
	return func() {}, nil
}

// release gives back the token of a message once its answer is written.
func (held *heldToken) release() {
	if held.sem != nil {
		<-held.sem
	}
}
