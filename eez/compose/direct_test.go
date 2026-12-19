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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/eez/compose/composepb"
)

// oneSubscription is a server whose subscriptions run serve.
type oneSubscription struct {
	composepb.UnimplementedComposeServer
	serve func(grpc.ServerStreamingServer[composepb.Frame]) error
}

func (s oneSubscription) Subscribe(_ *composepb.SubscribeRequest, stream grpc.ServerStreamingServer[composepb.Frame]) error {
	return s.serve(stream)
}

// TestDirectSubscription: a subscription in process delivers each frame as
// the server sent it, then how the server ended it, on every read after: its
// status, or the end of the stream.
func TestDirectSubscription(t *testing.T) {
	frame := &composepb.Frame{}
	for want, end := range map[error]error{io.EOF: nil, status.Error(codes.Aborted, "replaced"): status.Error(codes.Aborted, "replaced")} {
		stream, err := NewDirectClient(oneSubscription{serve: func(s grpc.ServerStreamingServer[composepb.Frame]) error {
			if err := s.Send(frame); err != nil {
				return err
			}
			return end
		}}).Subscribe(t.Context(), nil)
		require.NoError(t, err)
		f, err := stream.Recv()
		require.NoError(t, err)
		require.Same(t, frame, f)
		for range 2 {
			_, err = stream.Recv()
			require.Equal(t, want, err)
		}
		require.Error(t, stream.Context().Err())
	}
}

// TestDirectSubscriptionCancelled: a subscriber that leaves ends a send no
// one receives and the subscription's context.
func TestDirectSubscriptionCancelled(t *testing.T) {
	sent := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	stream, err := NewDirectClient(oneSubscription{serve: func(s grpc.ServerStreamingServer[composepb.Frame]) error {
		sent <- s.Send(&composepb.Frame{})
		return s.Context().Err()
	}}).Subscribe(ctx, nil)
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, receive(t, sent), context.Canceled)
	_, err = stream.Recv()
	require.ErrorIs(t, err, context.Canceled)
}
