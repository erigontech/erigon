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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/eez/prove/provepb"
)

func TestAdmission(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	c := newClients(Admission{Streams: 3, StreamRate: 1, Malformed: 2, Ban: time.Minute})
	leave, err := c.admit("a", now)
	require.NoError(t, err)
	for range 2 {
		_, err = c.admit("b", now)
		require.NoError(t, err)
	}
	_, err = c.admit("a", now)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "the streams of every client count")
	leave()
	leave, err = c.admit("a", now)
	require.NoError(t, err)

	leave()
	for range 8 {
		leave, err = c.admit("a", now)
		require.NoError(t, err)
		leave()
	}
	_, err = c.admit("a", now)
	require.ErrorContains(t, err, "too many streams opened", "a burst of ten")
	leave, err = c.admit("a", now.Add(time.Second))
	require.NoError(t, err)
	leave()

	require.False(t, c.refused("a", now))
	require.False(t, c.refused("a", now))
	require.True(t, c.refused("a", now), "the third malformed request of the minute")
	_, err = c.admit("a", now.Add(59*time.Second))
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	leave, err = c.admit("a", now.Add(time.Minute))
	require.NoError(t, err, "the ban is over")
	leave()

	// b's streams are open, so b is remembered; c's is closed.
	leave, err = c.admit("c", now.Add(2*time.Minute))
	require.NoError(t, err)
	leave()
	c.byID["c"].seen = now.Add(2 * time.Minute)
	c.mu.Lock()
	c.sweep(now.Add(time.Hour))
	c.mu.Unlock()
	require.NotContains(t, c.byID, "c")
	require.Contains(t, c.byID, "b")
}

// TestMalformedRequestsBan: a client past its malformed requests loses its
// stream and opens no other; refused candidates ban nobody.
func TestMalformedRequestsBan(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	cfg := w.config(t)
	cfg.Admission.Malformed = 2
	client := dialProver(t, listenConfig(t, cfg))
	s, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: uint64(i), Kind: &provepb.ClientFrame_Finalize{Finalize: &provepb.Finalize{}}}))
		f, err := s.Recv()
		require.NoError(t, err)
		require.Equal(t, int32(codes.InvalidArgument), f.GetRejected().GetCode())
	}
	_, err = s.Recv()
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	s, err = client.ProveStream(t.Context())
	if err == nil {
		_, err = s.Recv()
	}
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	cfg = w.config(t)
	cfg.Admission.Malformed = 1
	client = dialProver(t, listenConfig(t, cfg))
	s, err = client.ProveStream(t.Context())
	require.NoError(t, err)
	for i := range 5 {
		require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: uint64(i), Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{RollupId: 2}}}))
		f, err := s.Recv()
		require.NoError(t, err)
		require.Equal(t, int32(codes.Unimplemented), f.GetRejected().GetCode())
	}
}
