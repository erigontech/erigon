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

	"github.com/erigontech/erigon/common/log/v3"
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
	CACert, Cert, Key string
	Admission         Admission
	Logger            log.Logger
}

// Endpoint serves a Service to composers.
type Endpoint struct {
	addr    *net.TCPAddr
	creds   credentials.TransportCredentials
	clients *clients
	logger  log.Logger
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
	logger := cfg.Logger
	if logger == nil {
		logger = log.Root()
	}
	return &Endpoint{addr: addr, creds: creds, clients: newClients(cfg.Admission, logger), logger: logger, stop: stopTimeout}, nil
}

// Serve serves s until ctx ends.
func (e *Endpoint) Serve(ctx context.Context, s *Service) error {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", e.addr.String())
	if err != nil {
		return err
	}
	return e.serve(ctx, s, lis)
}

func (e *Endpoint) serve(ctx context.Context, s *Service, lis net.Listener) error {
	server := grpcutil.NewServerWithOpts(e.creds,
		grpc.MaxRecvMsgSize(int(min(s.limits.Bytes, maxRequestMessage))),
		grpc.MaxSendMsgSize(maxReply),
		grpc.MaxConcurrentStreams(uint32(e.clients.limits.Streams)),
		grpc.ConnectionTimeout(handshakeTimeout),
		grpc.ChainStreamInterceptor(e.clients.intercept),
	)
	provepb.RegisterProverServer(server, s)
	defer context.AfterFunc(ctx, func() {
		// GracefulStop waits for every stream, idle ones included.
		defer time.AfterFunc(e.stop, server.Stop).Stop()
		server.GracefulStop()
	})()
	e.logger.Info("[eez] attester listening", "event", "eez.proof_signer.listening", "addr", lis.Addr(), "tls", e.creds != nil,
		"rollup", s.profile.rollupID, "proofSystem", s.profile.proofSystem, "shadow", s.signer == nil)
	if err := server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}
