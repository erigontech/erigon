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

package prove

import (
	"context"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// NewInProcess returns a client of the prover server in the same process, as
// Dial does of a remote one. Messages pass by pointer, so neither side may
// change one once sent.
func NewInProcess(server provepb.ProverServer, attester common.Address, vkey common.Hash) *Client {
	return newClient(directProver{server}, attester, vkey)
}

// directProver is the client of a server in the same process; call options
// have no effect.
type directProver struct{ server provepb.ProverServer }

func (p directProver) ProveStream(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame], error) {
	s := &directStream{requests: make(chan *provepb.ClientFrame), replies: make(chan *provepb.ServerFrame), ended: make(chan struct{})}
	// The handler's end cancels its context only: the client reads how it ended.
	served, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		defer close(s.ended)
		s.err = io.EOF
		if err := p.server.ProveStream(directServerStream{directStream: s, ctx: served}); err != nil {
			st, ok := status.FromError(err)
			if !ok {
				st = status.FromContextError(err)
			}
			s.err = st.Err()
		}
	}()
	return directClientStream{directStream: s, ctx: ctx}, nil
}

// directStream is a stream between the two ends below.
type directStream struct {
	requests chan *provepb.ClientFrame
	replies  chan *provepb.ServerFrame
	// ended is closed once the handler has ended the stream with err.
	ended chan struct{}
	err   error
}

type directServerStream struct {
	*directStream
	grpc.ServerStream
	ctx context.Context
}

func (s directServerStream) Context() context.Context { return s.ctx }

func (s directServerStream) Recv() (*provepb.ClientFrame, error) {
	select {
	case f, ok := <-s.requests:
		if !ok {
			return nil, io.EOF
		}
		return f, nil
	case <-s.ctx.Done():
		return nil, status.FromContextError(s.ctx.Err()).Err()
	}
}

func (s directServerStream) Send(f *provepb.ServerFrame) error {
	select {
	case s.replies <- f:
		return nil
	case <-s.ctx.Done():
		return status.FromContextError(s.ctx.Err()).Err()
	}
}

type directClientStream struct {
	*directStream
	grpc.ClientStream
	ctx context.Context
}

func (s directClientStream) Context() context.Context { return s.ctx }

// Trailer returns none: a handler in process sends its details in frames.
func (s directClientStream) Trailer() metadata.MD { return nil }

// Send returns io.EOF once the stream has ended; Recv tells how.
func (s directClientStream) Send(f *provepb.ClientFrame) error {
	select {
	case s.requests <- f:
		return nil
	case <-s.ended:
	case <-s.ctx.Done():
	}
	return io.EOF
}

func (s directClientStream) CloseSend() error {
	close(s.requests)
	return nil
}

func (s directClientStream) Recv() (*provepb.ServerFrame, error) {
	select {
	case f := <-s.replies:
		return f, nil
	case <-s.ended:
		return nil, s.err
	case <-s.ctx.Done():
		return nil, status.FromContextError(s.ctx.Err()).Err()
	}
}
