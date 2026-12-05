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

package tracker

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

// Service is a tracker running on a UDP socket this node owns.
type Service struct {
	registry *Registry
	conns    *Connections

	conn net.PacketConn
	port atomic.Int64
	// host is kept so AnnounceURL can be built after the socket closes
	// without reaching into it.
	host string

	closeOnce sync.Once
	done      chan struct{}
}

// Start binds addr and serves until the context is done or Close is called.
func Start(ctx context.Context, addr string) (*Service, error) {
	var lc net.ListenConfig
	conn, err := lc.ListenPacket(ctx, "udp", addr)
	if err != nil {
		return nil, fmt.Errorf("tracker: listening on %s: %w", addr, err)
	}
	local, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("tracker: %s is not a udp address", conn.LocalAddr())
	}

	svc := &Service{
		registry: NewRegistry(DefaultAnnounceTTL),
		conns:    NewConnections(ConnectionIDTTL),
		conn:     conn,
		host:     local.IP.String(),
		done:     make(chan struct{}),
	}
	svc.port.Store(int64(local.Port))

	go func() {
		defer close(svc.done)
		// Clear the port before the socket goes, so nothing advertises a
		// tracker that has stopped answering.
		defer svc.port.Store(0)
		<-ctx.Done()
		svc.conn.Close()
	}()
	go func() {
		_ = Serve(ctx, conn, svc.registry, svc.conns)
		svc.port.Store(0)
	}()
	return svc, nil
}

// Port is the bound port, or 0 once it has stopped. A caller advertising this
// must treat 0 as "do not advertise": peers would dial nothing.
func (s *Service) Port() int { return int(s.port.Load()) }

func (s *Service) Registry() *Registry { return s.registry }

// AnnounceURL is where a peer announces to this tracker.
func (s *Service) AnnounceURL() string {
	return fmt.Sprintf("udp://%s/announce", net.JoinHostPort(s.host, fmt.Sprint(s.Port())))
}

func (s *Service) Close() error {
	s.closeOnce.Do(func() {
		s.port.Store(0)
		s.conn.Close()
	})
	return nil
}
