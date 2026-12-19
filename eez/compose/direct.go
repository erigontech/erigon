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

package compose

import (
	"context"
	"io"

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/eez/compose/composepb"
)

// directClient is the client of a server in the same process.
type directClient struct{ server composepb.ComposeServer }

// NewDirectClient returns the client of server in the same process. A call is
// a method call and messages pass by pointer, so neither side may change one
// once sent; call options have no effect.
func NewDirectClient(server composepb.ComposeServer) composepb.ComposeClient {
	return directClient{server}
}

func (c directClient) Submit(ctx context.Context, a *composepb.Answer, _ ...grpc.CallOption) (*composepb.SubmitReply, error) {
	return c.server.Submit(ctx, a)
}

func (c directClient) Blocks(ctx context.Context, r *composepb.BlocksRequest, _ ...grpc.CallOption) (*composepb.BlocksReply, error) {
	return c.server.Blocks(ctx, r)
}

func (c directClient) Subscribe(ctx context.Context, r *composepb.SubscribeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[composepb.Frame], error) {
	ctx, cancel := context.WithCancel(ctx)
	s := &directStream{ctx: ctx, frames: make(chan *composepb.Frame), ended: make(chan struct{})}
	go func() {
		// Ends a Send still waiting for its frame to be received.
		defer cancel()
		defer close(s.ended)
		if s.err = c.server.Subscribe(r, directServerStream{directStream: s}); s.err == nil {
			s.err = io.EOF
		}
	}()
	return directClientStream{directStream: s}, nil
}

// directStream is a subscription between the two ends below.
type directStream struct {
	ctx    context.Context
	frames chan *composepb.Frame
	// ended is closed once the server has ended the subscription with err.
	ended chan struct{}
	err   error
}

type directServerStream struct {
	*directStream
	grpc.ServerStream
}

func (s directServerStream) Context() context.Context { return s.ctx }

func (s directServerStream) Send(f *composepb.Frame) error {
	select {
	case s.frames <- f:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

type directClientStream struct {
	*directStream
	grpc.ClientStream
}

func (s directClientStream) Context() context.Context { return s.ctx }

func (s directClientStream) Recv() (*composepb.Frame, error) {
	select {
	case f := <-s.frames:
		return f, nil
	case <-s.ended:
		return nil, s.err
	}
}
