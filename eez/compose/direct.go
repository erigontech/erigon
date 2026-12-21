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

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/internal/inproc"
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
	return inproc.Stream(ctx, func(s *inproc.Server[composepb.SubscribeRequest, composepb.Frame]) error {
		return c.server.Subscribe(r, s)
	}), nil
}
