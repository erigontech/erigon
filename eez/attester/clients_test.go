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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

func TestAdmission(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	c := newClients(Admission{Streams: 4, ClientStreams: 2, StreamRate: 1, Malformed: 2, Ban: time.Minute}, log.New())
	admit := func(id string, now time.Time) (context.Context, *admitted, error) {
		return c.admit(t.Context(), id, id, now)
	}
	_, a1, err := admit("a", now)
	require.NoError(t, err)
	_, a2, err := admit("a", now)
	require.NoError(t, err)
	_, _, err = admit("a", now)
	require.ErrorContains(t, err, "of the client")
	_, b1, err := admit("b", now)
	require.NoError(t, err)
	_, _, err = admit("b", now)
	require.NoError(t, err)
	_, _, err = admit("c", now)
	require.ErrorContains(t, err, "too many streams", "the streams of every client count")
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	b1.leave()
	a1.leave()
	a2.leave()

	for range 8 {
		_, a, err := admit("a", now)
		require.NoError(t, err)
		a.leave()
	}
	_, _, err = admit("a", now)
	require.ErrorContains(t, err, "too many streams opened", "a burst of ten")
	ctx1, a1, err := admit("a", now.Add(2*time.Second))
	require.NoError(t, err)
	ctx2, a2, err := admit("a", now.Add(2*time.Second))
	require.NoError(t, err)

	require.False(t, a1.malformed(now))
	require.False(t, a2.malformed(now))
	require.NoError(t, ctx1.Err())
	require.True(t, a1.malformed(now), "the third malformed request of the minute")
	require.ErrorIs(t, context.Cause(ctx1), errBanned)
	require.ErrorIs(t, context.Cause(ctx2), errBanned, "the ban ends the client's other streams")
	a1.leave()
	a2.leave()
	_, _, err = admit("a", now.Add(59*time.Second))
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, a1, err = admit("a", now.Add(time.Minute))
	require.NoError(t, err, "the ban is over")
	a1.leave()

	// b has a stream open, so it is remembered; a is back at its limits.
	c.mu.Lock()
	c.sweep(now.Add(time.Hour))
	c.mu.Unlock()
	require.NotContains(t, c.byID, "a")
	require.Contains(t, c.byID, "b")
}

// TestAdmissionWithoutCertificate: a stream without a certificate is a
// client of its own, so that one ban does not reach the next.
func TestAdmissionWithoutCertificate(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	c := newClients(Admission{Streams: 3, ClientStreams: 1, StreamRate: 1, Malformed: 1, Ban: time.Minute}, log.New())
	ctx1, a1, err := c.admit(t.Context(), "", "x", now)
	require.NoError(t, err)
	ctx2, a2, err := c.admit(t.Context(), "", "x", now)
	require.NoError(t, err)
	require.False(t, a1.malformed(now))
	require.True(t, a1.malformed(now))
	require.ErrorIs(t, context.Cause(ctx1), errBanned)
	require.NoError(t, ctx2.Err())
	a1.leave()
	a2.leave()
	require.Empty(t, c.byID)
	for range 100 {
		_, a, err := c.admit(t.Context(), "", "x", now)
		require.NoError(t, err)
		a.leave()
	}
}

func TestAdmissionValidate(t *testing.T) {
	require.NoError(t, DefaultAdmission.validate())
	for name, edit := range map[string]func(*Admission){
		"no streams":         func(a *Admission) { a.Streams = 0 },
		"no client streams":  func(a *Admission) { a.ClientStreams = 0 },
		"overflowing burst":  func(a *Admission) { a.StreamRate = 1 << 62 },
		"negative malformed": func(a *Admission) { a.Malformed = -1 },
		"no ban":             func(a *Admission) { a.Ban = 0 },
	} {
		a := DefaultAdmission
		edit(&a)
		require.Error(t, a.validate(), name)
	}
}

// TestMalformedRequestsEndTheStream: a client past its malformed requests
// loses its stream, the last one unanswered; refused candidates and a block
// contradicting a validated one ban nobody.
func TestMalformedRequestsEndTheStream(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	admission := DefaultAdmission
	admission.Malformed = 2
	client := dialProver(t, listenUnder(t, newService(t, w, DefaultLimits), admission))
	s, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: uint64(i), Kind: &provepb.ClientFrame_Finalize{Finalize: &provepb.Finalize{}}}))
		f, err := s.Recv()
		if i == 2 {
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			break
		}
		require.NoError(t, err)
		require.Equal(t, int32(codes.InvalidArgument), f.GetRejected().GetCode())
	}

	admission.Malformed = 1
	client = dialProver(t, listenUnder(t, newService(t, w, DefaultLimits), admission))
	s, err = client.ProveStream(t.Context())
	require.NoError(t, err)
	pre, root := w.anchor(t)
	require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{
		RollupId: 1, AnchorNumber: w.blocks[0].NumberU64() - 1, AnchorHash: pre[:], AnchorStateRoot: root[:],
	}}}))
	ready, err := s.Recv()
	require.NoError(t, err)
	sibling := w.frame(0)
	send := func(data *provepb.BlockWitness) *provepb.ServerFrame {
		require.NoError(t, s.Send(&provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: 2, Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: data}}}))
		f, err := s.Recv()
		require.NoError(t, err)
		return f
	}
	require.NotNil(t, send(sibling).GetValidated())
	sibling = w.frame(0)
	sibling.Hash = make([]byte, 32)
	for range 5 {
		require.Equal(t, int32(codes.InvalidArgument), send(sibling).GetRejected().GetCode())
	}
}

// TestEndpointTransport: beyond loopback an endpoint needs its certificate
// and the authorities of its clients'.
func TestEndpointTransport(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "localhost:0", "[::1]:0"} {
		e, err := NewEndpoint(EndpointConfig{Listen: addr, Admission: DefaultAdmission})
		require.NoError(t, err, addr)
		require.Nil(t, e.creds)
	}
	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "192.0.2.1:0"} {
		_, err := NewEndpoint(EndpointConfig{Listen: addr, Admission: DefaultAdmission})
		require.ErrorContains(t, err, "not a loopback address", addr)
		_, err = NewEndpoint(EndpointConfig{Listen: addr, Cert: "cert.pem", Key: "key.pem", Admission: DefaultAdmission})
		require.ErrorContains(t, err, "not a loopback address", addr)
	}
}

// TestEndpointStops: a stream left open does not hold a stopping endpoint.
func TestEndpointStops(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	svc := newService(t, w, DefaultLimits)
	e, err := NewEndpoint(EndpointConfig{Listen: "127.0.0.1:0", Admission: DefaultAdmission, Logger: svc.logger})
	require.NoError(t, err)
	e.stop = 100 * time.Millisecond
	lis := localListener(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.serve(ctx, svc, lis) }()
	s, err := dialProver(t, lis.Addr().String()).ProveStream(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: 1}))
	_, err = s.Recv()
	require.NoError(t, err)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the endpoint does not stop")
	}
}
