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
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// oneStream is a prover whose streams run serve.
type oneStream struct {
	provepb.UnimplementedProverServer
	serve func(provepb.Prover_ProveStreamServer) error
}

func (p oneStream) ProveStream(s provepb.Prover_ProveStreamServer) error { return p.serve(s) }

// TestProveInProcess: a client of the prover in its process proves as one
// that dialled it: the next window resumes the session, and a prover that
// stops answering, then Close, end the stream.
func TestProveInProcess(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	c := NewInProcess(p, f.Attester, f.VKey)
	proveOK(t, c, f, f.span(397, 399, nil))
	proveOK(t, c, f, f.span(400, 402, nil))
	require.Equal(t, 2, p.count())
	require.Equal(t, []string{"resume", "block 0", "block 1", "block 2", "finalize"}, kinds(p.stream(1)))

	p.stall = func(f *provepb.ClientFrame) bool { return f.GetFinalize() != nil }
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := c.Prove(ctx, f.span(397, 402, nil))
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	require.NoError(t, c.Close())
	_, err = c.Prove(t.Context(), f.window())
	require.Error(t, err)
	require.False(t, Charged(err), "%v", err)
}

// TestInProcessStreamEnds: the client reads how the prover ended the stream,
// a failure as a status, on every read after, and sends no more.
func TestInProcessStreamEnds(t *testing.T) {
	for _, c := range []struct {
		name     string
		end      error
		want     error
		wantCode codes.Code
	}{
		{"done", nil, io.EOF, codes.Unknown},
		{"status", status.Error(codes.Aborted, "replaced"), nil, codes.Aborted},
		{"context", context.Canceled, nil, codes.Canceled},
		{"failure", errors.New("failed"), nil, codes.Unknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			reply := &provepb.ServerFrame{}
			s, err := directProver{oneStream{serve: func(s provepb.Prover_ProveStreamServer) error {
				if _, err := s.Recv(); err != nil {
					return err
				}
				if err := s.Send(reply); err != nil {
					return err
				}
				return c.end
			}}}.ProveStream(t.Context())
			require.NoError(t, err)
			require.NoError(t, s.Send(&provepb.ClientFrame{}))
			r, err := s.Recv()
			require.NoError(t, err)
			require.Same(t, reply, r)
			for range 2 {
				_, err = s.Recv()
				require.Equal(t, c.wantCode, status.Code(err))
				if c.want != nil {
					require.Equal(t, c.want, err)
				} else {
					require.ErrorContains(t, err, status.Convert(c.end).Message())
				}
			}
			require.Equal(t, io.EOF, s.Send(&provepb.ClientFrame{}))
			require.NoError(t, s.Context().Err())
		})
	}
}

// TestInProcessStreamLeft: a client that half-closes ends the prover's
// reads, one that leaves ends its reads, its replies and its own reads,
// whatever the prover is busy with.
func TestInProcessStreamLeft(t *testing.T) {
	results := make(chan error, 1)
	open := func(ctx context.Context, op func(provepb.Prover_ProveStreamServer) error) grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame] {
		s, err := directProver{oneStream{serve: func(s provepb.Prover_ProveStreamServer) error {
			results <- op(s)
			<-s.Context().Done()
			return s.Context().Err()
		}}}.ProveStream(ctx)
		require.NoError(t, err)
		return s
	}
	result := func() error {
		select {
		case err := <-results:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("the prover still waits for the client")
			return nil
		}
	}
	recv := func(s provepb.Prover_ProveStreamServer) error { _, err := s.Recv(); return err }
	send := func(s provepb.Prover_ProveStreamServer) error { return s.Send(&provepb.ServerFrame{}) }

	require.NoError(t, open(t.Context(), recv).CloseSend())
	require.Equal(t, io.EOF, result())
	for _, op := range []func(provepb.Prover_ProveStreamServer) error{recv, send} {
		ctx, cancel := context.WithCancel(t.Context())
		s := open(ctx, op)
		cancel()
		require.Equal(t, codes.Canceled, status.Code(result()))
		_, err := s.Recv()
		require.Equal(t, codes.Canceled, status.Code(err), "%v", err)
		require.Equal(t, io.EOF, s.Send(&provepb.ClientFrame{}))
	}
	release := make(chan struct{})
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	s := open(ctx, func(provepb.Prover_ProveStreamServer) error { <-release; return nil })
	cancel()
	left := make(chan error, 1)
	go func() { _, err := s.Recv(); left <- err }()
	select {
	case err := <-left:
		require.Equal(t, codes.Canceled, status.Code(err), "%v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the client still waits for the prover")
	}
}

// TestProveInProcessRefused: a refusal's details reach the client.
func TestProveInProcessRefused(t *testing.T) {
	f := anchor402(t)
	want := Refused{Outbound: true, Index: 1, Hash: common.Hash{7}}
	c := NewInProcess(newSessions(func(int) (*provepb.Proof, *provepb.Rejected, error) {
		return nil, &provepb.Rejected{Code: int32(codes.FailedPrecondition), Message: "no", Details: refusalDetails(t, want)}, nil
	}), f.Attester, f.VKey)
	defer c.Close()
	_, err := c.Prove(t.Context(), f.window())
	got, ok := Refusal(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, want, got)
}
