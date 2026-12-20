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
package inproc

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestStreamHalfClosed: as on a gRPC stream, a second CloseSend does nothing
// and a Send after one fails, the replies still coming.
func TestStreamHalfClosed(t *testing.T) {
	c := Stream(t.Context(), func(s *Server[int, int]) error {
		m, err := s.Recv()
		if err != nil {
			return err
		}
		if _, err := s.Recv(); !errors.Is(err, io.EOF) {
			return status.Errorf(codes.Unknown, "after the half-close: %v", err)
		}
		return s.Send(m)
	})
	n := 7
	require.NoError(t, c.Send(&n))
	require.NoError(t, c.CloseSend())
	require.NoError(t, c.CloseSend())
	require.Equal(t, codes.Internal, status.Code(c.Send(&n)))
	m, err := c.Recv()
	require.NoError(t, err)
	require.Equal(t, n, *m)
	_, err = c.Recv()
	require.ErrorIs(t, err, io.EOF)
}
