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

package attester

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
)

const (
	// handshakeTimeout bounds a connection's set-up.
	handshakeTimeout = 10 * time.Second
	// stopTimeout bounds the wait for open streams when an endpoint stops.
	stopTimeout = 5 * time.Second
)

// EndpointConfig is where composers reach an attester.
type EndpointConfig struct {
	// Listen is the host:port the endpoint listens on.
	Listen string
	// Cert and Key are the PEM files of the certificate it serves, CACert
	// of the authorities signing its clients'. All three are required
	// beyond loopback.
	//
	// Every certificate under CACert, and on loopback every local process,
	// is trusted with the attester's availability: a client can bind every
	// session the attester holds, or evict the retained ones.
	CACert, Cert, Key string
	Admission         Admission
}

// Endpoint serves a Service to composers.
type Endpoint struct {
	addr      *net.TCPAddr
	creds     credentials.TransportCredentials
	admission Admission
	// stop is stopTimeout but in tests.
	stop time.Duration
}

// NewEndpoint returns the endpoint of cfg. Beyond loopback a route must be
// confidential and both its ends authenticated (Rollup0 §6.2).
func NewEndpoint(cfg EndpointConfig) (*Endpoint, error) {
	addr, err := net.ResolveTCPAddr("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("attester: listen address: %w", err)
	}
	if !addr.IP.IsLoopback() && (cfg.CACert == "" || cfg.Cert == "" || cfg.Key == "") {
		return nil, fmt.Errorf("attester: %s is not a loopback address: a certificate, its key and the clients' authorities are required", addr)
	}
	creds, err := grpcutil.TLS(cfg.CACert, cfg.Cert, cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("attester: TLS: %w", err)
	}
	if err := cfg.Admission.validate(); err != nil {
		return nil, fmt.Errorf("attester: %w", err)
	}
	return &Endpoint{addr: addr, creds: creds, admission: cfg.Admission, stop: stopTimeout}, nil
}

// Listen opens the listener Serve takes.
func (e *Endpoint) Listen(ctx context.Context) (net.Listener, error) {
	return (&net.ListenConfig{}).Listen(ctx, "tcp", e.addr.String())
}

// Serve serves s on lis until ctx ends.
func (e *Endpoint) Serve(ctx context.Context, s *Service, lis net.Listener) error {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(int(min(s.limits.Bytes, maxRequestMessage))),
		grpc.MaxSendMsgSize(maxReply),
		grpc.MaxConcurrentStreams(uint32(e.admission.Streams)),
		grpc.ConnectionTimeout(handshakeTimeout),
	}
	if e.creds != nil {
		opts = append(opts, grpc.Creds(e.creds))
	}
	server := grpc.NewServer(opts...)
	defer server.Stop()
	provepb.RegisterProverServer(server, &guarded{svc: s, clients: newClients(e.admission, s.logger)})
	defer context.AfterFunc(ctx, func() {
		// GracefulStop waits for every stream, idle ones included.
		defer time.AfterFunc(e.stop, server.Stop).Stop()
		server.GracefulStop()
	})()
	s.logger.Info("[eez] attester listening", "event", "eez.proof_signer.listening", "addr", lis.Addr(), "tls", e.creds != nil,
		"rollup", s.profile.rollupID, "proofSystem", s.profile.proofSystem, "shadow", s.signer == nil)
	if err := server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// InProcess returns s as the server of a composer in the same process.
func (s *Service) InProcess() provepb.ProverServer {
	return &guarded{svc: s, clients: newClients(DefaultAdmission, s.logger)}
}

// guarded is a Service under admission.
type guarded struct {
	provepb.UnimplementedProverServer
	svc     *Service
	clients *clients
}

func (g *guarded) ProveStream(stream provepb.Prover_ProveStreamServer) error {
	id, name := identify(stream.Context())
	ctx, a, err := g.clients.admit(stream.Context(), id, name, time.Now())
	if err != nil {
		rejections(status.Code(err)).Inc()
		g.svc.logger.Debug("[eez] stream refused", "event", "eez.proof_signer.stream_refused", "client", name, "err", err)
		return err
	}
	defer a.leave()
	return g.svc.run(ctx, stream, a)
}
