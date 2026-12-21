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
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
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

	banned := loadMetrics().banned.GetValueUint64()
	a1.malformed(now)
	a2.malformed(now)
	require.NoError(t, ctx1.Err())
	a1.malformed(now)
	require.Equal(t, banned+1, loadMetrics().banned.GetValueUint64(), "the third malformed request of the minute")
	require.ErrorIs(t, context.Cause(ctx1), errMalformed)
	require.ErrorIs(t, context.Cause(ctx2), errMalformed, "the ban ends the client's other streams")
	a2.malformed(now.Add(time.Second))
	require.Equal(t, banned+1, loadMetrics().banned.GetValueUint64(), "a ban is not extended")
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
	banned := loadMetrics().banned.GetValueUint64()
	a1.malformed(now)
	a1.malformed(now)
	require.Equal(t, banned, loadMetrics().banned.GetValueUint64())
	require.ErrorIs(t, context.Cause(ctx1), errMalformed)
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

// TestPanicIsInternal: a panic under a request ends its stream INTERNAL,
// without its stack, and frees the session.
func TestPanicIsInternal(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	cfg.L1 = panicking{cfg.L1}
	client := dialProver(t, listenConfig(t, cfg))
	for range 2 {
		c, err := client.ProveStream(t.Context())
		require.NoError(t, err)
		_, err = w.settle(t, c, w.terminal().Time)
		require.Equal(t, codes.Internal, status.Code(err), "%v", err)
		require.NotContains(t, err.Error(), "no L1")
	}
}

type panicking struct{ L1 }

func (panicking) CallAt(context.Context, l1.Call, common.Hash) ([]byte, error) { panic("no L1") }

// banning is an L1 that gets the client whose window it is read for banned.
type banning struct {
	L1
	ban func()
}

func (b *banning) CallAt(ctx context.Context, call l1.Call, at common.Hash) ([]byte, error) {
	b.ban()
	return b.L1.CallAt(ctx, call, at)
}

// pipe is a stream without a transport, whose sides are pipeServer and
// pipeClient.
type pipe struct {
	ctx context.Context
	in  chan *provepb.ClientFrame
	out chan *provepb.ServerFrame
}

type pipeServer struct {
	grpc.ServerStream
	*pipe
}

func (p pipeServer) Context() context.Context          { return p.ctx }
func (p pipeServer) Send(f *provepb.ServerFrame) error { p.out <- f; return nil }
func (p pipeServer) Recv() (*provepb.ClientFrame, error) {
	select {
	case f := <-p.in:
		return f, nil
	case <-p.ctx.Done():
		return nil, p.ctx.Err()
	}
}

type pipeClient struct {
	grpc.ClientStream
	*pipe
	ended chan error
}

func (p pipeClient) Send(f *provepb.ClientFrame) error { p.in <- f; return nil }
func (p pipeClient) Recv() (*provepb.ServerFrame, error) {
	select {
	case f := <-p.out:
		return f, nil
	case err := <-p.ended:
		return nil, err
	}
}

// TestBanTakesTheReplyBack: a client banned while its window is checked is
// sent no answer to its Finalize.
func TestBanTakesTheReplyBack(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	b := &banning{L1: cfg.L1}
	cfg.L1 = b
	svc, err := New(t.Context(), cfg)
	require.NoError(t, err)
	admission := DefaultAdmission
	admission.Malformed = 1
	synctest.Test(t, func(t *testing.T) {
		ctx, a, err := newClients(admission, log.New()).admit(t.Context(), "a", "a", time.Now())
		require.NoError(t, err)
		b.ban = func() {
			a.malformed(time.Now())
			a.malformed(time.Now())
		}
		p := &pipe{ctx: ctx, in: make(chan *provepb.ClientFrame), out: make(chan *provepb.ServerFrame, 1)}
		ended := make(chan error, 1)
		go func() { ended <- svc.run(ctx, pipeServer{pipe: p}, a) }()
		f, err := w.settle(t, pipeClient{pipe: p, ended: ended}, w.terminal().Time)
		require.ErrorIs(t, err, errMalformed, "%v", f)
		synctest.Wait()
		require.Empty(t, p.out)
		a.leave()
	})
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
	w := loadWindow(t, "native-devnet-mixed-210")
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
	require.NoError(t, s.Send(w.begin(t)))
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
	w := loadWindow(t, "native-devnet-mixed-210")
	svc := newService(t, w, DefaultLimits)
	e, err := NewEndpoint(EndpointConfig{Listen: "127.0.0.1:0", Admission: DefaultAdmission})
	require.NoError(t, err)
	e.stop = 100 * time.Millisecond
	lis := localListener(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Serve(ctx, svc, lis) }()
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

// TestUncertifiedClientsShareWarnings: streams without a certificate, each a
// client of its own, take their refusal warnings from one budget, and those
// of their ends for malformed requests from another.
func TestUncertifiedClientsShareWarnings(t *testing.T) {
	logger := log.New()
	records := make(chan *log.Record, 256)
	logger.SetHandler(log.ChannelHandler(records))
	admission := DefaultAdmission
	admission.Malformed = 1
	c := newClients(admission, logger)
	now := time.Now()
	_, a1, err := c.admit(t.Context(), "", "a1", now)
	require.NoError(t, err)
	for range refusalWarnings {
		require.True(t, a1.warn(now))
	}
	for i := range refusalWarnings + 1 {
		_, a, err := c.admit(t.Context(), "", "a", now)
		require.NoError(t, err)
		require.False(t, a.warn(now))
		a.malformed(now)
		a.malformed(now)
		a.leave()
		require.Len(t, records, 1, "end %d", i)
		r := <-records
		require.Equal(t, "[eez] stream ended for malformed requests", r.Msg)
		if i < refusalWarnings {
			require.Equal(t, log.LvlWarn, r.Lvl, "end %d", i)
		} else {
			require.Equal(t, log.LvlDebug, r.Lvl)
		}
	}
}

// TestUnboundFramesAfterARefusedOpener: frames sent unbound after a Begin,
// Resume or Rewind the attester refused are refused as such, and do not
// count toward the client's malformed requests.
func TestUnboundFramesAfterARefusedOpener(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	admission := DefaultAdmission
	admission.Malformed = 2
	client := dialProver(t, listenUnder(t, newService(t, w, DefaultLimits), admission))
	s, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Send(w.begin(t)))
	ready, err := s.Recv()
	require.NoError(t, err)
	require.NotNil(t, ready.GetReady())
	rewind := &provepb.ClientFrame{SessionId: ready.SessionId, Epoch: ready.Epoch, RequestId: 2, Kind: &provepb.ClientFrame_Rewind{Rewind: &provepb.Rewind{AncestorHash: make([]byte, 32)}}}
	require.NoError(t, s.Send(rewind))
	f, err := s.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(codes.FailedPrecondition), f.GetRejected().GetCode())
	for i := range 3 {
		require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: uint64(3 + i), Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: w.frame(0)}}}))
		f, err := s.Recv()
		require.NoError(t, err, "frame %d", i)
		require.Equal(t, int32(codes.InvalidArgument), f.GetRejected().GetCode(), "frame %d", i)
	}
}
