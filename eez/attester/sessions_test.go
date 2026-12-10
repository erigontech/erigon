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
	"errors"
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/types"
)

func resume(id []byte, request uint64) *provepb.ClientFrame {
	return &provepb.ClientFrame{SessionId: id, RequestId: request, Kind: &provepb.ClientFrame_Resume{Resume: &provepb.Resume{}}}
}

// openStream opens a stream on client that ends after 10 s, failing an
// exchange the service never answers.
func openStream(t *testing.T, client provepb.ProverClient) provepb.Prover_ProveStreamClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	s, err := client.ProveStream(ctx)
	require.NoError(t, err)
	return s
}

// exchange sends f on s and returns the reply.
func exchange(t *testing.T, s provepb.Prover_ProveStreamClient, f *provepb.ClientFrame) *provepb.ServerFrame {
	t.Helper()
	require.NoError(t, s.Send(f))
	r, err := s.Recv()
	require.NoError(t, err)
	return r
}

// validate sends w's blocks on a, bound to session id at epoch.
func (w *window) validate(t *testing.T, a *attachment, id []byte, epoch uint64) {
	t.Helper()
	for i := range w.blocks {
		r, _ := a.handle(t.Context(), w.block(id, epoch, uint64(2+i), i))
		require.NotNil(t, r.GetValidated(), "%v", r)
	}
}

// TestSessionsAtCapacity: at Limits.Sessions a Begin is refused, unbound,
// while every session is bound to a stream, and evicts the one retained
// longest once one is.
func TestSessionsAtCapacity(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	limits := DefaultLimits
	limits.Sessions = 2
	client := serve(t, w, limits)
	end := func(s provepb.Prover_ProveStreamClient) {
		require.NoError(t, s.CloseSend())
		_, err := s.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
	older, newer, bound := openStream(t, client), openStream(t, client), openStream(t, client)
	ids := [][]byte{exchange(t, older, w.begin(t)).SessionId, exchange(t, newer, w.begin(t)).SessionId}
	r := exchange(t, bound, w.begin(t)).GetRejected()
	require.Equal(t, int32(codes.ResourceExhausted), r.GetCode())
	require.Zero(t, r.ValidatedThrough)
	end(older)
	end(newer)
	require.NotNil(t, exchange(t, bound, w.begin(t)).GetReady())
	require.Equal(t, int32(codes.NotFound), exchange(t, openStream(t, client), resume(ids[0], 1)).GetRejected().GetCode(), "the session retained longest is evicted")
	require.NotNil(t, exchange(t, openStream(t, client), resume(ids[1], 1)).GetReady())
}

// TestRetainedSessionsExpire: a session whose stream ended resumes, at the
// tip it reached and a fresh epoch, for Limits.Retain, then is evicted. A
// retention timer that runs after a Resume stopped it evicts nothing.
func TestRetainedSessionsExpire(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	synctest.Test(t, func(t *testing.T) {
		svc := newService(t, w, DefaultLimits)
		a := streamOf(t, svc, "")
		ready, _ := a.handle(t.Context(), w.begin(t))
		w.validate(t, a, ready.SessionId, 1)
		a.detach(false)
		var stale *time.Timer
		svc.locked(func() { stale = a.sess.evict })
		// Retained again later, its first retention ends first.
		time.Sleep(DefaultLimits.Retain / 2)
		b := streamOf(t, svc, "")
		r, _ := b.handle(t.Context(), resume(ready.SessionId, 9))
		require.Equal(t, w.terminal().Number.Uint64(), r.GetReady().GetValidatedThrough())
		tip := w.terminal().Hash()
		require.Equal(t, tip[:], r.GetReady().GetValidatedHash())
		require.Equal(t, ready.SessionId, r.SessionId)
		require.Equal(t, uint64(2), r.Epoch)
		exists := func() bool {
			synctest.Wait()
			return svc.holds(ready.SessionId)
		}
		// The first retention's timer, run despite the Resume's Stop, ends
		// neither the binding nor the next retention.
		stale.Reset(0)
		require.True(t, exists())
		b.detach(false)
		stale.Reset(0)
		require.True(t, exists())
		time.Sleep(DefaultLimits.Retain - time.Nanosecond)
		require.True(t, exists())
		time.Sleep(time.Nanosecond)
		require.False(t, exists())
		r, _ = streamOf(t, svc, "").handle(t.Context(), resume(ready.SessionId, 10))
		require.Equal(t, int32(codes.NotFound), r.GetRejected().GetCode())
	})
}

// TestOnlyTheOwnerResumes: a session resumes for the client that began it;
// for any other it does not exist.
func TestOnlyTheOwnerResumes(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	svc := newService(t, w, DefaultLimits)
	a := streamOf(t, svc, "a")
	ready, _ := a.handle(t.Context(), w.begin(t))
	a.detach(false)
	for _, other := range []string{"b", ""} {
		r, _ := streamOf(t, svc, other).handle(t.Context(), resume(ready.SessionId, 2))
		require.Equal(t, int32(codes.NotFound), r.GetRejected().GetCode(), "client %q", other)
		require.Empty(t, r.SessionId)
	}
	r, _ := streamOf(t, svc, "a").handle(t.Context(), resume(ready.SessionId, 2))
	require.NotNil(t, r.GetReady())
}

// gated is an L1 whose first call waits for release, then fails with err if
// set.
type gated struct {
	*recording.MemoryChain
	entered, release chan struct{}
	err              error
	once             sync.Once
}

func (g *gated) CallAt(ctx context.Context, call l1.Call, at common.Hash) ([]byte, error) {
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.entered)
		select {
		case <-g.release:
			if g.err != nil {
				return nil, g.err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.MemoryChain.CallAt(ctx, call, at)
}

// TestFencedFinalizeSignsNothing: a finalization that a Resume on another
// stream supersedes while it runs is refused ABORTED, however its L1 check
// ends, signs nothing and leaves the session as it was, to finalize on the
// new stream.
func TestFencedFinalizeSignsNothing(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
	}{{"check passes", nil}, {"check fails", l1.ErrReverted}} {
		t.Run(c.name, func(t *testing.T) {
			w := loadWindow(t, "captured-devnet-mixed-774")
			cfg := w.config(t)
			chain := &gated{MemoryChain: cfg.L1.(*recording.MemoryChain), entered: make(chan struct{}), release: make(chan struct{}), err: c.err}
			cfg.L1 = chain
			records := make(chan *log.Record, 256)
			cfg.Logger = log.New()
			cfg.Logger.SetHandler(log.ChannelHandler(records))
			svc, err := New(t.Context(), cfg)
			require.NoError(t, err)
			a := streamOf(t, svc, "")
			ready, _ := a.handle(t.Context(), w.begin(t))
			w.validate(t, a, ready.SessionId, 1)
			signed := svc.metrics.signed.GetValueUint64()
			superseded := make(chan *provepb.ServerFrame)
			go func() {
				r, _ := a.handle(t.Context(), w.finalize(ready.SessionId, 50, w.terminal().Time))
				superseded <- r
			}()
			<-chain.entered
			b := streamOf(t, svc, "")
			r, _ := b.handle(t.Context(), resume(ready.SessionId, 51))
			require.NotNil(t, r.GetReady())
			close(chain.release)
			r = <-superseded
			require.Equal(t, int32(codes.Aborted), r.GetRejected().GetCode(), "%v", r)
			require.Empty(t, r.SessionId)
			require.Equal(t, signed, svc.metrics.signed.GetValueUint64())
			if c.err != nil {
				require.ErrorIs(t, rejectionCause(t, records), c.err, "the log keeps the failure ABORTED replaces")
			}
			f := w.finalize(ready.SessionId, 52, w.terminal().Time)
			f.Epoch = 2
			r, done := b.handle(t.Context(), f)
			require.True(t, done)
			require.Equal(t, w.minedProof, r.GetProof().GetProof())
		})
	}
}

// rejectionCause is the cause logged with the last rejection in records.
func rejectionCause(t *testing.T, records chan *log.Record) error {
	t.Helper()
	var cause error
	for len(records) > 0 {
		r := <-records
		if i := slices.Index(r.Ctx, any("cause")); i >= 0 {
			cause, _ = r.Ctx[i+1].(error)
		}
	}
	return cause
}

// TestComposerResumes: Erigon's composer proves its next window on the
// session it began, resumed on a new stream, without a refusal.
func TestComposerResumes(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	cfg := w.config(t)
	cfg.Logger = log.New()
	records := make(chan *log.Record, 256)
	cfg.Logger.SetHandler(log.ChannelHandler(records))
	client, err := prove.Dial("http://"+listenConfig(t, cfg), cfg.Attester, cfg.VKey, nil)
	require.NoError(t, err)
	defer client.Close()
	for range 2 {
		_, err = client.Prove(t.Context(), w.proved(t))
		require.NoError(t, err)
	}
	events := map[any]int{}
	for len(records) > 0 {
		r := <-records
		if i := slices.Index(r.Ctx, any("event")); i >= 0 {
			events[r.Ctx[i+1]]++
		}
	}
	require.Equal(t, 1, events["eez.proof_signer.session_begun"], "%v", events)
	require.Equal(t, 1, events["eez.proof_signer.session_resumed"], "%v", events)
	require.Zero(t, events["eez.proof_signer.request_rejected"], "%v", events)
}

// TestFencedBlockIsDropped: a block that a Resume on another stream
// supersedes while it waits for a worker is neither executed nor added to
// the session.
func TestFencedBlockIsDropped(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	synctest.Test(t, func(t *testing.T) {
		limits := DefaultLimits
		limits.Workers = 1
		svc := newService(t, w, limits)
		a := streamOf(t, svc, "")
		ready, _ := a.handle(t.Context(), w.begin(t))
		executed := samples(t, svc.metrics.replay)
		svc.workers <- struct{}{}
		superseded := make(chan *provepb.ServerFrame)
		go func() {
			r, _ := a.handle(t.Context(), w.block(ready.SessionId, 1, 2, 0))
			superseded <- r
		}()
		synctest.Wait()
		r, _ := streamOf(t, svc, "").handle(t.Context(), resume(ready.SessionId, 3))
		require.Equal(t, w.blocks[0].NumberU64()-1, r.GetReady().GetValidatedThrough())
		<-svc.workers
		r = <-superseded
		require.Equal(t, int32(codes.Aborted), r.GetRejected().GetCode(), "%v", r)
		require.Equal(t, executed, samples(t, svc.metrics.replay))
		// Nor is one fenced while it executes.
		require.Equal(t, codes.Aborted, refusalOf(a.add(held{})).code)
		svc.locked(func() { require.Empty(t, svc.sessions[common.BytesToHash(ready.SessionId)].blocks) })
	})
}

// locked runs fn with s.mu held.
func (s *Service) locked(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

// holds reports whether s holds session id.
func (s *Service) holds(id []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sessions[common.BytesToHash(id)]
	return ok
}

// samples is the number of observations of s.
func samples(t *testing.T, s metrics.Summary) uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, s.Write(&m))
	return m.GetSummary().GetSampleCount()
}

// TestPanickedBlockFreesItsWorker: a block whose execution panics frees its
// worker slot for the next one.
func TestPanickedBlockFreesItsWorker(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	limits := DefaultLimits
	limits.Workers = 1
	svc := newService(t, w, limits)
	a := streamOf(t, svc, "")
	ready, _ := a.handle(t.Context(), w.begin(t))
	engine := svc.replayer.engine
	svc.replayer.engine = nil
	require.Panics(t, func() { a.handle(t.Context(), w.block(ready.SessionId, 1, 2, 0)) })
	require.Empty(t, svc.workers)
	svc.replayer.engine = engine
	r, _ := a.handle(t.Context(), w.block(ready.SessionId, 1, 3, 0))
	require.NotNil(t, r.GetValidated(), "%v", r)
}

// anchored is a session anchored at block at with n blocks above it, each of
// a byte and a witness item.
func anchored(at uint64, n int) *session {
	parent := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(at)}, nil)
	s := &session{anchorNumber: at, anchorHash: parent.Hash(), anchorRoot: parent.Root(), proved: at}
	for i := 1; i <= n; i++ {
		b := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(at + uint64(i)), ParentHash: parent.Hash(), Root: common.Hash{byte(i)}}, nil)
		s.blocks = append(s.blocks, held{checked: &checked{block: b}, size: 1, items: 1})
		parent = b
	}
	return s
}

// TestFencedBlockOnARetiredSession: a block after the anchor of a proved
// session, sent before another stream resumed the session and it was retired,
// cancelled or evicted, is refused ABORTED, unexecuted.
func TestFencedBlockOnARetiredSession(t *testing.T) {
	for _, c := range []struct {
		name   string
		retire func(t *testing.T, svc *Service, b *attachment)
	}{
		{"cancelled", func(t *testing.T, _ *Service, b *attachment) { require.NoError(t, b.retire()) }},
		{"evicted", func(t *testing.T, svc *Service, b *attachment) {
			b.detach(false)
			n := anchored(0, 0)
			n.id = common.Hash{2}
			require.True(t, streamOf(t, svc, "").hold(n))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := loadWindow(t, "captured-devnet-outbound-630")
			limits := DefaultLimits
			limits.Sessions = 1
			svc := newService(t, w, limits)
			s := anchored(10, 6)
			s.promote(11, 16)
			s.id = common.Hash{1}
			a := streamOf(t, svc, "")
			require.True(t, a.hold(s))
			b := streamOf(t, svc, "")
			r, _ := b.handle(t.Context(), resume(s.id[:], 1))
			require.NotNil(t, r.GetReady(), "%v", r)
			c.retire(t, svc, b)
			require.False(t, svc.holds(s.id[:]))
			f := w.block(s.id[:], a.epoch, 2, 0)
			f.GetBlock().GetData().Number = 11
			executed := samples(t, svc.metrics.replay)
			// What handle runs once current() passed, before the Resume.
			r = a.block(t.Context(), f, f.GetBlock())
			require.Equal(t, int32(codes.Aborted), r.GetRejected().GetCode(), "%v", r)
			require.Equal(t, executed, samples(t, svc.metrics.replay))
		})
	}
}

// TestFencedDuplicateIsAborted: a block the session holds, sent before
// another stream resumed the session, is refused ABORTED; the resuming
// stream's duplicate is validated.
func TestFencedDuplicateIsAborted(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	svc := newService(t, w, DefaultLimits)
	a := streamOf(t, svc, "")
	ready, _ := a.handle(t.Context(), w.begin(t))
	id := ready.SessionId
	r, _ := a.handle(t.Context(), w.block(id, a.epoch, 2, 0))
	require.NotNil(t, r.GetValidated(), "%v", r)
	b := streamOf(t, svc, "")
	r, _ = b.handle(t.Context(), resume(id, 3))
	require.NotNil(t, r.GetReady(), "%v", r)
	r, _ = b.handle(t.Context(), w.block(id, b.epoch, 4, 0))
	require.NotNil(t, r.GetValidated(), "%v", r)
	// What handle runs once current() passed, before the Resume.
	f := w.block(id, a.epoch, 5, 0)
	r = a.block(t.Context(), f, f.GetBlock())
	require.Equal(t, int32(codes.Aborted), r.GetRejected().GetCode(), "%v", r)
	require.Empty(t, r.GetSessionId())
}

// TestSupersededRejectionHasNoDetails: a refusal naming an effect the
// composer can drop loses its ProveFailure when answered ABORTED: the
// superseded operation must not change the composer's candidate.
func TestSupersededRejectionHasNoDetails(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	svc := newService(t, w, DefaultLimits)
	s := anchored(10, 1)
	s.id = common.Hash{1}
	a := streamOf(t, svc, "")
	require.True(t, a.hold(s))
	r, _ := streamOf(t, svc, "").handle(t.Context(), resume(s.id[:], 1))
	require.NotNil(t, r.GetReady(), "%v", r)
	failure := &provepb.ProveFailure{ActionableFailure: &provepb.ProveFailure_Outbound{Outbound: &provepb.OutboundFailure{TransactionIndex: 1}}}
	r = a.reject(w.finalize(s.id[:], 2, w.terminal().Time), true, &refusal{code: codes.FailedPrecondition, err: errors.New("reverted"), detail: failure})
	require.Equal(t, int32(codes.Aborted), r.GetRejected().GetCode(), "%v", r)
	require.Empty(t, r.GetRejected().GetDetails())
}

// TestRewindChargesReplacements: blocks a rewind replaces are unproved, even
// where they replace proved ones.
func TestRewindChargesReplacements(t *testing.T) {
	s := anchored(10, 6)
	s.promote(11, 16)
	require.Equal(t, uint64(17), s.unproved())
	h, ok := s.find(s.at(13).block.Hash())
	require.True(t, ok)
	require.Equal(t, uint64(13), h)
	s.rewind(13)
	require.Equal(t, uint64(14), s.unproved())
	_, _, root := s.tip()
	require.Equal(t, common.Hash{3}, root)
	s.rewind(10)
	require.Empty(t, s.blocks)
	require.Equal(t, uint64(11), s.unproved())
	_, ok = s.find(common.Hash{0xff})
	require.False(t, ok)
}

// TestFinalizedRangeFitsAWindow: a range may span a proof's blocks and
// unproved ones, within one window's limits, and its parent is the block
// before it.
func TestFinalizedRangeFitsAWindow(t *testing.T) {
	s := anchored(10, 6)
	limits := DefaultLimits
	limits.Blocks = 4
	s.promote(11, 13)
	_, _, err := s.window(11, 16, limits)
	require.Equal(t, codes.ResourceExhausted, refusalOf(err).code, "%v", err)
	window, pre, err := s.window(13, 16, limits)
	require.NoError(t, err)
	require.Len(t, window, 4)
	require.Equal(t, s.at(12).block.Hash(), pre)
	s.promote(13, 16)
	require.Equal(t, uint64(12), s.anchorNumber)
	require.Equal(t, s.at(13).block.ParentHash(), s.anchorHash)
	require.Len(t, s.blocks, 4)
	_, _, err = s.window(12, 16, limits)
	require.Equal(t, codes.OutOfRange, refusalOf(err).code, "%v", err)
	_, _, err = s.window(13, 17, limits)
	require.Equal(t, codes.FailedPrecondition, refusalOf(err).code, "%v", err)
}

// TestPanicLeavesTheServiceUp: a stream whose operation panics ends, its
// session retired, and leaves the attester to the other streams.
func TestPanicLeavesTheServiceUp(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	svc := newService(t, w, DefaultLimits)
	client := dialProver(t, listenUnder(t, svc, DefaultAdmission))
	s := openStream(t, client)
	ready := exchange(t, s, w.begin(t))
	// A block held without its execution: reading the session's tip panics.
	svc.locked(func() {
		sess := svc.sessions[common.BytesToHash(ready.SessionId)]
		sess.blocks = append(sess.blocks, held{})
	})
	require.NoError(t, s.Send(w.block(ready.SessionId, 1, 2, 0)))
	_, err := s.Recv()
	require.Equal(t, codes.Internal, status.Code(err), "%v", err)
	r := exchange(t, openStream(t, client), resume(ready.SessionId, 3))
	require.Equal(t, int32(codes.NotFound), r.GetRejected().GetCode(), "%v", r)
	r = exchange(t, openStream(t, client), w.begin(t))
	require.NotNil(t, r.GetReady(), "%v", r)
}

// TestLastBlockHasNoChild: a session through block 2^64-1 finalizes it and
// refuses a block after it, unexecuted.
func TestLastBlockHasNoChild(t *testing.T) {
	s := anchored(math.MaxUint64-1, 1)
	window, pre, err := s.window(math.MaxUint64, math.MaxUint64, DefaultLimits)
	require.NoError(t, err)
	require.Len(t, window, 1)
	require.Equal(t, s.anchorHash, pre)
	w := loadWindow(t, "captured-devnet-outbound-630")
	svc := newService(t, w, DefaultLimits)
	a := streamOf(t, svc, "")
	s.id = common.Hash{1}
	require.True(t, a.hold(s))
	f := w.block(s.id[:], a.epoch, 2, 0)
	f.GetBlock().GetData().Number = 0
	executed := samples(t, svc.metrics.replay)
	r, _ := a.handle(t.Context(), f)
	require.Equal(t, int32(codes.FailedPrecondition), r.GetRejected().GetCode(), "%v", r)
	require.Equal(t, uint64(math.MaxUint64), r.GetRejected().GetValidatedThrough())
	require.Equal(t, executed, samples(t, svc.metrics.replay), "block 0 does not follow 2^64-1")
}

// TestSessionsSize: a block is refused, unexecuted, if the sessions bound to
// streams leave less than its size of Limits.SessionsSize; added, it evicts
// retained sessions holding blocks, the one retained longest first, until it
// fits. An invalid block evicts none.
func TestSessionsSize(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	size := func(i int) uint64 { return uint64(proto.Size(w.frame(i))) }
	limits := DefaultLimits
	limits.SessionsSize = 2*size(0) + size(1) - 1
	svc := newService(t, w, limits)
	e := streamOf(t, svc, "")
	empty, _ := e.handle(t.Context(), w.begin(t))
	e.detach(false)
	a, b := streamOf(t, svc, ""), streamOf(t, svc, "")
	first, _ := a.handle(t.Context(), w.begin(t))
	second, _ := b.handle(t.Context(), w.begin(t))
	r, _ := a.handle(t.Context(), w.block(first.SessionId, 1, 2, 0))
	require.NotNil(t, r.GetValidated(), "%v", r)
	r, _ = b.handle(t.Context(), w.block(second.SessionId, 1, 2, 0))
	require.NotNil(t, r.GetValidated(), "%v", r)
	executed := samples(t, svc.metrics.replay)
	r, _ = b.handle(t.Context(), w.block(second.SessionId, 1, 3, 1))
	require.Equal(t, int32(codes.ResourceExhausted), r.GetRejected().GetCode(), "%v", r)
	require.Equal(t, w.blocks[0].NumberU64(), r.GetRejected().GetValidatedThrough())
	require.Equal(t, executed, samples(t, svc.metrics.replay), "a refused block is not executed")
	a.detach(false)
	invalid := w.block(second.SessionId, 1, 4, 1)
	invalid.GetBlock().GetData().Hash = make([]byte, 32)
	r, _ = b.handle(t.Context(), invalid)
	require.Equal(t, int32(codes.FailedPrecondition), r.GetRejected().GetCode(), "%v", r)
	require.True(t, svc.holds(first.SessionId), "an invalid block evicts nothing")
	r, _ = b.handle(t.Context(), w.block(second.SessionId, 1, 5, 1))
	require.NotNil(t, r.GetValidated(), "%v", r)
	require.False(t, svc.holds(first.SessionId), "the retained session holding blocks is evicted")
	require.True(t, svc.holds(empty.SessionId), "the one holding none is not")
}

// TestReclaim: the sessions make room by evicting retained sessions holding
// blocks, the one retained longest first, no more than they must, and evict
// none when evicting every retained one would not make it.
func TestReclaim(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	limits := DefaultLimits
	limits.SessionsSize = 10
	svc := newService(t, w, limits)
	bound := anchored(0, 1)
	bound.live = &attachment{}
	// Retained in this order, holding 0, 2, 3, 1 and 1 bytes in at most a
	// block each: bytes, not blocks or witness items, are evicted.
	empty, r1, r2, r3, r4 := anchored(0, 0), anchored(0, 1), anchored(0, 1), anchored(0, 1), anchored(0, 1)
	r1.blocks[0].size, r2.blocks[0].size = 2, 3
	kept := func() []*session { return slices.Collect(maps.Values(svc.sessions)) }
	svc.locked(func() {
		// Registered against their retention order.
		for i, sess := range []*session{bound, r4, r3, r2, r1, empty} {
			sess.id = common.Hash{byte(i)}
			svc.sessions[sess.id] = sess
		}
		for _, sess := range []*session{empty, r1, r2, r3, r4} {
			svc.retain(sess)
		}
		require.Equal(t, []*session{empty, r1, r2, r3, r4}, svc.retained())
		require.Error(t, svc.reclaim(10))
		require.Len(t, svc.sessions, 6)
		require.NoError(t, svc.reclaim(1))
		require.Len(t, svc.sessions, 6, "with room to spare none is evicted")
		require.NoError(t, svc.reclaim(2))
		require.Len(t, svc.sessions, 6, "filling Limits.SessionsSize evicts none")
		require.NoError(t, svc.reclaim(3))
		require.ElementsMatch(t, []*session{bound, empty, r2, r3, r4}, kept(), "the one holding blocks retained longest frees more than the excess")
		require.NoError(t, svc.reclaim(8))
		require.ElementsMatch(t, []*session{bound, empty, r4}, kept(), "two sessions free the excess")
		require.NoError(t, svc.reclaim(9))
		require.ElementsMatch(t, []*session{bound, empty}, kept(), "a block may fill what the bound sessions leave")
	})
}

// TestSessionsSizeBoundsConcurrentBlocks: of two blocks the sessions have
// room for one at a time, both executing at once, one is added.
func TestSessionsSizeBoundsConcurrentBlocks(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	synctest.Test(t, func(t *testing.T) {
		limits := DefaultLimits
		limits.Workers = 2
		limits.SessionsSize = uint64(proto.Size(w.frame(0)))
		svc := newService(t, w, limits)
		for range limits.Workers {
			svc.workers <- struct{}{}
		}
		replies := make(chan *provepb.ServerFrame, 2)
		for range 2 {
			a := streamOf(t, svc, "")
			ready, _ := a.handle(t.Context(), w.begin(t))
			go func() {
				r, _ := a.handle(t.Context(), w.block(ready.SessionId, 1, 2, 0))
				replies <- r
			}()
		}
		synctest.Wait()
		for range limits.Workers {
			<-svc.workers
		}
		var validated, refused int
		for range 2 {
			r := <-replies
			switch {
			case r.GetValidated() != nil:
				validated++
			case r.GetRejected().GetCode() == int32(codes.ResourceExhausted):
				refused++
			}
		}
		require.Equal(t, []int{1, 1}, []int{validated, refused})
	})
}
