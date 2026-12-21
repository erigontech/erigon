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

// Package inproc runs gRPC streams whose two ends are in one process.
package inproc

import (
	"context"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Stream runs serve on the server end of a stream and returns the client end.
// Messages pass by pointer, so neither side may change one once sent. The
// client end fails once ctx ends, whether or not serve has returned.
func Stream[Req, Res any](ctx context.Context, serve func(*Server[Req, Res]) error) *Client[Req, Res] {
	s := &stream[Req, Res]{requests: make(chan *Req), replies: make(chan *Res), ended: make(chan struct{})}
	// The handler's end cancels its context only: the client reads how it ended.
	served, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		defer close(s.ended)
		s.err = io.EOF
		if err := serve(&Server[Req, Res]{stream: s, ctx: served}); err != nil {
			st, ok := status.FromError(err)
			if !ok {
				st = status.FromContextError(err)
			}
			s.err = st.Err()
		}
	}()
	return &Client[Req, Res]{stream: s, ctx: ctx}
}

type stream[Req, Res any] struct {
	requests chan *Req
	replies  chan *Res
	// ended is closed once the handler has ended the stream with err.
	ended chan struct{}
	err   error
}

// Server is the server end of a stream.
type Server[Req, Res any] struct {
	grpc.ServerStream
	stream *stream[Req, Res]
	ctx    context.Context
}

func (s *Server[Req, Res]) Context() context.Context { return s.ctx }

func (s *Server[Req, Res]) Recv() (*Req, error) {
	select {
	case m, ok := <-s.stream.requests:
		if !ok {
			return nil, io.EOF
		}
		return m, nil
	case <-s.ctx.Done():
		return nil, status.FromContextError(s.ctx.Err()).Err()
	}
}

func (s *Server[Req, Res]) Send(m *Res) error {
	select {
	case s.stream.replies <- m:
		return nil
	case <-s.ctx.Done():
		return status.FromContextError(s.ctx.Err()).Err()
	}
}

// Client is the client end of a stream. As on a gRPC stream, Send and
// CloseSend may not run at once.
type Client[Req, Res any] struct {
	grpc.ClientStream
	stream *stream[Req, Res]
	ctx    context.Context
	// halfClosed is set once CloseSend has closed the requests.
	halfClosed bool
}

func (c *Client[Req, Res]) Context() context.Context { return c.ctx }

// Trailer returns none: a handler in process sends its details in messages.
func (c *Client[Req, Res]) Trailer() metadata.MD { return nil }

// Send returns io.EOF once the stream has ended; Recv tells how.
func (c *Client[Req, Res]) Send(m *Req) error {
	if c.halfClosed {
		return status.Error(codes.Internal, "Send called after CloseSend")
	}
	select {
	case c.stream.requests <- m:
		return nil
	case <-c.stream.ended:
	case <-c.ctx.Done():
	}
	return io.EOF
}

func (c *Client[Req, Res]) CloseSend() error {
	if !c.halfClosed {
		c.halfClosed = true
		close(c.stream.requests)
	}
	return nil
}

func (c *Client[Req, Res]) Recv() (*Res, error) {
	select {
	case m := <-c.stream.replies:
		return m, nil
	case <-c.stream.ended:
		return nil, c.stream.err
	case <-c.ctx.Done():
		return nil, status.FromContextError(c.ctx.Err()).Err()
	}
}
