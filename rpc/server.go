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
	"sync/atomic"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

const MetadataApi = "rpc"

const minBatchConcurrency uint = 1

const (
	// maxCallsInFlight bounds the calls of one connection that run or wait to write their answer.
	// Past it the server stops reading, so a longer burst is served later instead of refused.
	maxCallsInFlight = 1024
	// callSlotWait is how long a call may wait for the ones before it. The server reads nothing
	// meanwhile, so it could not see that the client left and cancel its calls.
	callSlotWait = 30 * time.Second
)

// Server is an RPC server.
type Server struct {
	services        serviceRegistry
	methodAllowList AllowList
	idgen           func() ID
	run             atomic.Bool
	codecs          mapset.Set[ServerCodec]

	batchConcurrency    uint
	disableStreaming    bool
	traceRequests       bool  // Whether to print requests at INFO level
	debugSingleRequest  bool  // Whether to print requests at INFO level
	batchLimit          int   // Maximum number of requests in a batch
	subscriptionLimit   int   // Maximum number of concurrent subscriptions per connection; 0 = unlimited
	callLimit           int64 // Maximum number of calls one connection may have in flight
	logger              log.Logger
	rpcSlowLogThreshold time.Duration
	ingress             ingressBudget
	bodyLimit           int64
	trustContentLength  bool
	bodyBuf             *bodyBuffer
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
		callLimit:         maxCallsInFlight,
		ingress:           ingressBudget{limit: defaultIngressBudget},
		bodyLimit:         MaxRequestContentLength,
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

// SetBodyLimit sets the largest HTTP request body this server reads.
func (s *Server) SetBodyLimit(limit int64) {
	s.bodyLimit = limit
}

// SetTrustContentLength lets a declared HTTP body size allocate the whole read buffer before
// the bytes arrive. Use it only where the peer is authenticated before ServeHTTP.
func (s *Server) SetTrustContentLength(trust bool) {
	s.trustContentLength = trust
}

// SetReuseBodyBuffer keeps the largest HTTP request body buffer for later requests, for as long
// as the Server is reachable. Use it only where no method keeps a slice of its params after it
// returns.
func (s *Server) SetReuseBodyBuffer() {
	s.bodyBuf = &bodyBuffer{}
}

// bodyBuffer holds the largest request body buffer given back between requests, so a small
// request served alongside a large one does not displace it. A nil bodyBuffer holds nothing.
type bodyBuffer struct{ p atomic.Pointer[[]byte] }

func (b *bodyBuffer) take() []byte {
	if b == nil {
		return nil
	}
	if p := b.p.Swap(nil); p != nil {
		return *p
	}
	return nil
}

func (b *bodyBuffer) put(buf []byte) {
	if b == nil {
		return
	}
	for {
		old := b.p.Load()
		if old != nil && cap(*old) >= cap(buf) {
			return
		}
		if b.p.CompareAndSwap(old, &buf) {
			return
		}
	}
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
	inFlight := semaphore.NewWeighted(s.callLimit)
	for {
		msgs, batch, err := readBatch(codec, s.batchLimit, s.logger)
		tooLarge, isTooLarge := errors.AsType[*batchTooLargeError](err)
		if isTooLarge {
			err = nil
		}
		release := codec.takeRelease()
		// Refused and empty batches get an answer too, so they take a slot.
		slots := min(max(int64(len(msgs)), 1), s.callLimit)
		if err == nil {
			err = waitForCallSlots(inFlight, slots, codec.closed())
		}
		if err != nil {
			if release != nil {
				release()
			}
			// The connection is gone, so there is no point in finishing calls that
			// are still being served on it. Cancel them before waiting for them.
			h.cancelRoot()
			h.close(err, nil)
			return
		}
		done := func() {
			if release != nil {
				release()
			}
			inFlight.Release(slots)
		}
		switch {
		case isTooLarge:
			h.handleBatchTooLarge(tooLarge, done)
		case batch:
			h.handleBatch(msgs, done)
		default:
			h.handleMsg(msgs[0], nil, done)
		}
	}
}

func waitForCallSlots(inFlight *semaphore.Weighted, slots int64, closed <-chan any) error {
	if inFlight.TryAcquire(slots) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callSlotWait)
	defer cancel()
	go func() {
		select {
		case <-closed:
			cancel()
		case <-ctx.Done():
		}
	}()
	return inFlight.Acquire(ctx, slots)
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
		h.handleBatchTooLarge(tooLarge, codec.takeRelease())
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
	release := codec.takeRelease()
	if batch {
		h.handleBatch(reqs, release)
	} else {
		h.handleMsg(reqs[0], stream, release)
	}
	return nil
}

// Stop stops reading new requests and closes all codecs, which cancels pending requests and
// subscriptions.
func (s *Server) Stop() {
	if s.run.CompareAndSwap(true, false) {
		s.logger.Info("RPC server shutting down")
		s.codecs.Each(func(c ServerCodec) bool {
			c.Close()
			return false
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
