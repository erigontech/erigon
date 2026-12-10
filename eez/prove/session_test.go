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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// held is a session the test prover retains: its anchor first, then the
// blocks it validated.
type held struct {
	epoch  uint64
	prefix []cursor
}

func (h *held) tip() cursor { return h.prefix[len(h.prefix)-1] }

func (h *held) find(hash common.Hash) int {
	return slices.IndexFunc(h.prefix, func(c cursor) bool { return c.hash == hash })
}

// sessions is a prover of the optional session controls (control-RPC SPEC
// §4): it retains sessions across streams, resumes, rewinds and cancels
// them, and finalizes subranges. Each control can be left unimplemented, as
// a baseline prover leaves it.
type sessions struct {
	provepb.UnimplementedProverServer
	answer                                   func(call int) (*provepb.Proof, *provepb.Rejected, error)
	noResume, noRewind, noCancel, noSubrange bool
	// evicted has Resume answer NOT_FOUND.
	evicted bool
	// lose, when set, ends the stream without the reply to a request.
	lose func(f *provepb.ClientFrame) bool
	// stall, when set, holds the reply to a request until the stream ends.
	stall func(f *provepb.ClientFrame) bool
	// busy, when set, refuses a stream's first request as a prover at its
	// capacity.
	busy func(f *provepb.ClientFrame) bool
	// linger, when set, holds a stream open past its proof until the client
	// ends it, closing linger once the client half-closed: one proof per
	// prover.
	linger chan struct{}

	mu      sync.Mutex
	held    map[string]*held
	streams [][]*provepb.ClientFrame
	calls   int
	next    uint64
}

func newSessions(answer func(int) (*provepb.Proof, *provepb.Rejected, error)) *sessions {
	return &sessions{answer: answer, held: map[string]*held{}}
}

// stream returns the requests of stream i, in order of opening.
func (p *sessions) stream(i int) []*provepb.ClientFrame {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.streams[i]
}

func (p *sessions) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.streams)
}

func reject(r *provepb.ServerFrame, code codes.Code, h *held) *provepb.ServerFrame {
	rej := &provepb.Rejected{Code: int32(code), Message: code.String()}
	if h == nil {
		r.SessionId, r.Epoch = nil, 0
	} else {
		tip := h.tip()
		rej.ValidatedThrough, rej.ValidatedHash = tip.number, tip.hash[:]
	}
	r.Kind = &provepb.ServerFrame_Rejected{Rejected: rej}
	return r
}

func ready(r *provepb.ServerFrame, c cursor) *provepb.ServerFrame {
	r.Kind = &provepb.ServerFrame_Ready{Ready: &provepb.Ready{ValidatedThrough: c.number, ValidatedHash: c.hash[:]}}
	return r
}

func (p *sessions) ProveStream(s provepb.Prover_ProveStreamServer) error {
	p.mu.Lock()
	index := len(p.streams)
	p.streams = append(p.streams, nil)
	p.mu.Unlock()
	var bound []byte
	defer func() {
		// Without Resume, a session lives as long as its stream.
		if p.noResume && bound != nil {
			p.mu.Lock()
			delete(p.held, string(bound))
			p.mu.Unlock()
		}
	}()
	for {
		f, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		p.mu.Lock()
		p.streams[index] = append(p.streams[index], f)
		if bound == nil && p.busy != nil && p.busy(f) {
			p.mu.Unlock()
			return s.Send(reject(&provepb.ServerFrame{RequestId: f.RequestId}, codes.ResourceExhausted, nil))
		}
		r, done := p.serve(f, &bound)
		lose := p.lose != nil && p.lose(f)
		stall := p.stall != nil && p.stall(f)
		p.mu.Unlock()
		if lose {
			return nil
		}
		if stall {
			<-s.Context().Done()
			return s.Context().Err()
		}
		if err := s.Send(r); err != nil {
			return err
		}
		if done {
			if p.linger != nil {
				for _, err := s.Recv(); err == nil; _, err = s.Recv() {
				}
				close(p.linger)
				<-s.Context().Done()
			}
			return nil
		}
	}
}

// serve answers f on a stream bound to session *bound; done ends the
// stream.
func (p *sessions) serve(f *provepb.ClientFrame, bound *[]byte) (*provepb.ServerFrame, bool) {
	r := &provepb.ServerFrame{RequestId: f.RequestId, SessionId: *bound}
	h := p.held[string(*bound)]
	if h != nil {
		r.Epoch = h.epoch
	}
	switch k := f.Kind.(type) {
	case *provepb.ClientFrame_Begin:
		if *bound != nil {
			return reject(r, codes.FailedPrecondition, h), false
		}
		p.next++
		id := binary.BigEndian.AppendUint64(bytes.Repeat([]byte{0x5e}, 24), p.next)
		h = &held{epoch: 1, prefix: []cursor{{k.Begin.AnchorNumber, common.BytesToHash(k.Begin.AnchorHash)}}}
		p.held[string(id)], *bound = h, id
		r.SessionId, r.Epoch = id, h.epoch
		return ready(r, h.tip()), false
	case *provepb.ClientFrame_Resume:
		if p.noResume {
			return reject(r, codes.Unimplemented, nil), false
		}
		h = p.held[string(f.SessionId)]
		if h == nil || p.evicted || *bound != nil {
			return reject(r, codes.NotFound, nil), false
		}
		h.epoch++
		*bound = f.SessionId
		r.SessionId, r.Epoch = f.SessionId, h.epoch
		return ready(r, h.tip()), false
	}
	if h == nil || !bytes.Equal(f.SessionId, *bound) || f.Epoch != h.epoch {
		return reject(r, codes.FailedPrecondition, nil), false
	}
	switch k := f.Kind.(type) {
	case *provepb.ClientFrame_Block:
		d := k.Block.Data
		b := new(types.Block)
		if err := rlp.DecodeBytes(d.Rlp, b); err != nil {
			return reject(r, codes.InvalidArgument, h), false
		}
		c := cursor{d.Number, common.BytesToHash(d.Hash)}
		if i := h.find(c.hash); i < 0 {
			tip := h.tip()
			if d.Number != tip.number+1 || common.BytesToHash(d.ParentHash) != tip.hash {
				return reject(r, codes.FailedPrecondition, h), false
			}
			h.prefix = append(h.prefix, c)
		}
		root := b.Root()
		r.Kind = &provepb.ServerFrame_Validated{Validated: &provepb.Validated{Number: d.Number, Hash: d.Hash, PostStateRoot: root[:]}}
		return r, false
	case *provepb.ClientFrame_Rewind:
		if p.noRewind {
			return reject(r, codes.Unimplemented, h), false
		}
		i := h.find(common.BytesToHash(k.Rewind.AncestorHash))
		if i < 0 {
			return reject(r, codes.FailedPrecondition, h), false
		}
		h.prefix, h.epoch = h.prefix[:i+1], h.epoch+1
		r.Epoch = h.epoch
		return ready(r, h.tip()), false
	case *provepb.ClientFrame_Cancel:
		if p.noCancel {
			return reject(r, codes.Unimplemented, h), false
		}
		delete(p.held, string(*bound))
		r.Kind = &provepb.ServerFrame_Cancelled{Cancelled: &provepb.Cancelled{}}
		return r, true
	case *provepb.ClientFrame_Finalize:
		fin := k.Finalize
		anchor := h.prefix[0].number
		switch {
		case fin.FromBlock <= anchor:
			return reject(r, codes.OutOfRange, h), false
		case p.noSubrange && fin.FromBlock != anchor+1:
			return reject(r, codes.Unimplemented, h), false
		}
		i := h.find(common.BytesToHash(fin.TerminalHash))
		if i < 0 || h.prefix[i].number != fin.ToBlock {
			return reject(r, codes.FailedPrecondition, h), false
		}
		p.calls++
		proof, rej, _ := p.answer(p.calls)
		if rej != nil {
			r.Kind = &provepb.ServerFrame_Rejected{Rejected: rej}
			return r, false
		}
		// The selected predecessor becomes the anchor.
		h.prefix = h.prefix[fin.FromBlock-1-anchor:]
		r.Kind = &provepb.ServerFrame_Proof{Proof: proof}
		return r, true
	}
	return reject(r, codes.Unimplemented, h), false
}

// span is the window from..to of f's blocks, or of blocks where it has them.
func (f *fixture) span(from, to uint64, blocks map[uint64]*types.Block) *Window {
	block := func(n uint64) *types.Block {
		if b, ok := blocks[n]; ok {
			return b
		}
		return f.blocks[n]
	}
	w := f.window()
	w.From, w.To, w.Hashes = from, to, nil
	if from > f.From {
		w.Anchor = block(from - 1).Header()
	}
	for n := from; n <= to; n++ {
		w.Hashes = append(w.Hashes, block(n).Hash())
	}
	w.Block = func(_ context.Context, n uint64) (*types.Block, *Witness, error) {
		return block(n), f.wit[n], nil
	}
	return w
}

// fork returns f's blocks from on, rebuilt as another branch.
func (f *fixture) fork(from uint64) map[uint64]*types.Block {
	out := map[uint64]*types.Block{}
	parent := f.blocks[from].ParentHash()
	for n := from; n <= f.To; n++ {
		h := types.CopyHeader(f.blocks[n].Header())
		h.ParentHash, h.Extra = parent, append(bytes.Clone(h.Extra), 0xf0)
		out[n] = f.blocks[n].WithSeal(h)
		parent = out[n].Hash()
	}
	return out
}

// kinds names the requests of a stream.
func kinds(frames []*provepb.ClientFrame) []string {
	out := make([]string, len(frames))
	for i, f := range frames {
		switch k := f.Kind.(type) {
		case *provepb.ClientFrame_Begin:
			out[i] = "begin"
		case *provepb.ClientFrame_Resume:
			out[i] = "resume"
		case *provepb.ClientFrame_Block:
			out[i] = "block " + string(rune('0'+k.Block.Data.Number%10))
		case *provepb.ClientFrame_Rewind:
			out[i] = "rewind"
		case *provepb.ClientFrame_Finalize:
			out[i] = "finalize"
		case *provepb.ClientFrame_Cancel:
			out[i] = "cancel"
		}
	}
	return out
}

func proveOK(t *testing.T, c *Client, f *fixture, w *Window) {
	t.Helper()
	sig, err := c.Prove(t.Context(), w)
	require.NoError(t, err)
	require.Equal(t, f.proof, sig)
}

// TestProveResumesTheSession: the session a proof leaves is resumed on a new
// stream for the next window, which is finalized as a subrange from the
// last block proven, sending only its own blocks. A prover that resumes no
// session, or no longer holds it, has a new one begun at the window's
// anchor; one that finalizes no subrange has the window backfilled on one.
func TestProveResumesTheSession(t *testing.T) {
	f := anchor402(t) // blocks 397..402
	for _, c := range []struct {
		name  string
		shape func(p *sessions)
		want  []string
	}{
		{"resumed", func(*sessions) {}, []string{"resume", "block 0", "block 1", "block 2", "finalize"}},
		{"no resume", func(p *sessions) { p.noResume = true }, []string{"begin", "block 0", "block 1", "block 2", "finalize"}},
		{"evicted", func(p *sessions) { p.evicted = true }, []string{"begin", "block 0", "block 1", "block 2", "finalize"}},
		{"no subrange", func(p *sessions) { p.noSubrange = true }, []string{"begin", "block 0", "block 1", "block 2", "finalize"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newSessions(f.proves)
			c.shape(p)
			cl := dial(t, serve(t, p), f)
			proveOK(t, cl, f, f.span(397, 399, nil))
			proveOK(t, cl, f, f.span(400, 402, nil))
			last := p.stream(p.count() - 1)
			require.Equal(t, c.want, kinds(last))
			require.Equal(t, uint64(400), last[len(last)-1].GetFinalize().GetFromBlock())
			if c.want[0] == "begin" {
				require.Equal(t, uint64(399), last[0].GetBegin().GetAnchorNumber(), "begun at the window's anchor")
			}
		})
	}
}

// TestProveFinalizesWhatTheSessionHolds: a window the session validated, its
// terminal below the session's last block, is finalized with no block sent.
func TestProveFinalizesWhatTheSessionHolds(t *testing.T) {
	f := anchor402(t)
	p := newSessions(func(call int) (*provepb.Proof, *provepb.Rejected, error) {
		if call == 1 {
			return nil, &provepb.Rejected{Code: int32(codes.InvalidArgument), Message: "not this batch"}, nil
		}
		return f.proves(call)
	})
	cl := dial(t, serve(t, p), f)
	_, err := cl.Prove(t.Context(), f.span(397, 402, nil))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	proveOK(t, cl, f, f.span(397, 399, nil))
	require.Equal(t, 1, p.count(), "the refusal left the stream bound")
	frames := p.stream(0)
	require.Equal(t, []string{"finalize", "finalize"}, kinds(frames[len(frames)-2:]))
	require.Equal(t, uint64(399), frames[len(frames)-1].GetFinalize().GetToBlock())
}

// TestProveRewindsToTheBranch: a window on another branch than the session's
// blocks rewinds the session to the last block they share and sends the
// window's from there; a prover that rewinds nothing has the window
// backfilled on a new session, the old one cancelled.
func TestProveRewindsToTheBranch(t *testing.T) {
	f := anchor402(t)
	branch := f.fork(400)
	for _, c := range []struct {
		name     string
		noRewind bool
		want     []string
	}{
		{"rewound", false, []string{"resume", "rewind", "block 0", "block 1", "block 2", "finalize"}},
		{"no rewind", true, []string{"begin", "block 7", "block 8", "block 9", "block 0", "block 1", "block 2", "finalize"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newSessions(func(call int) (*provepb.Proof, *provepb.Rejected, error) {
				if call == 1 {
					return nil, &provepb.Rejected{Code: int32(codes.Unavailable), Message: "later"}, nil
				}
				return f.proves(call)
			})
			p.noRewind = c.noRewind
			cl := dial(t, serve(t, p), f)
			// The session validates 397..402, and finalizes none of it.
			_, err := cl.Prove(t.Context(), f.span(397, 402, nil))
			require.Equal(t, codes.Unavailable, status.Code(err))
			cl.drop(cl.sess.live)
			proveOK(t, cl, f, f.span(397, 402, branch))
			last := p.stream(p.count() - 1)
			require.Equal(t, c.want, kinds(last))
			if !c.noRewind {
				want := f.blocks[399].Hash()
				require.Equal(t, want[:], last[1].GetRewind().GetAncestorHash())
				return
			}
			require.Equal(t, []string{"resume", "rewind", "cancel"}, kinds(p.stream(p.count()-2)))
		})
	}
}

// TestProveResumesPastALostReply: a block the prover validated whose reply
// was lost is not sent again on the resumed session.
func TestProveResumesPastALostReply(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	p.lose = func(fr *provepb.ClientFrame) bool { return fr.GetBlock().GetData().GetNumber() == 399 }
	cl := dial(t, serve(t, p), f)
	_, err := cl.Prove(t.Context(), f.span(397, 402, nil))
	require.True(t, Retryable(err), err)
	p.mu.Lock()
	p.lose = nil
	p.mu.Unlock()
	proveOK(t, cl, f, f.span(397, 402, nil))
	require.Equal(t, []string{"resume", "block 0", "block 1", "block 2", "finalize"}, kinds(p.stream(p.count()-1)))
}

// TestProveResumesAfterTheProverEndsTheStream: a stream the session kept,
// which the prover then ended, gives way to a resumed one in the same
// request.
func TestProveResumesAfterTheProverEndsTheStream(t *testing.T) {
	f := anchor402(t)
	p := newSessions(func(call int) (*provepb.Proof, *provepb.Rejected, error) {
		if call == 1 {
			return nil, &provepb.Rejected{Code: int32(codes.Unavailable), Message: "later"}, nil
		}
		return f.proves(call)
	})
	cl := dial(t, serve(t, p), f)
	_, err := cl.Prove(t.Context(), f.span(397, 402, nil))
	require.Equal(t, codes.Unavailable, status.Code(err))
	// The prover ends the stream on its next request.
	p.mu.Lock()
	once := true
	p.lose = func(*provepb.ClientFrame) bool {
		lost := once
		once = false
		return lost
	}
	p.mu.Unlock()
	proveOK(t, cl, f, f.span(397, 402, nil))
	require.Equal(t, 2, p.count())
	require.Equal(t, []string{"resume", "finalize"}, kinds(p.stream(1)))
}

// TestProveCancelsAnAbandonedSession: a session given up with its stream
// live is cancelled: when the client closes, or proves another rollup's
// window.
func TestProveCancelsAnAbandonedSession(t *testing.T) {
	f := anchor402(t)
	p := newSessions(func(int) (*provepb.Proof, *provepb.Rejected, error) {
		return nil, &provepb.Rejected{Code: int32(codes.Unavailable), Message: "later"}, nil
	})
	cl := dial(t, serve(t, p), f)
	_, err := cl.Prove(t.Context(), f.span(397, 402, nil))
	require.Error(t, err)
	other := f.span(397, 402, nil)
	other.RollupID++
	_, err = cl.Prove(t.Context(), other)
	require.Error(t, err)
	require.Equal(t, "cancel", kinds(p.stream(0))[len(p.stream(0))-1])
	require.NoError(t, cl.Close())
	require.Equal(t, "cancel", kinds(p.stream(1))[len(p.stream(1))-1])
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Empty(t, p.held)
}

// TestProveRetriesABusyProverOnlyAfterEndingAStream: a prover refusing a
// session at its capacity may still hold a stream the client ended, and is
// asked again within an exchange's wait; with none ended, the refusal
// stands.
func TestProveRetriesABusyProverOnlyAfterEndingAStream(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	cl := dial(t, serve(t, p), f)
	p.mu.Lock()
	p.busy = func(*provepb.ClientFrame) bool { return true }
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := cl.Prove(ctx, f.window())
	require.Equal(t, codes.ResourceExhausted, status.Code(err), err)
	require.Equal(t, 1, p.count(), "refused once, not asked again")
	p.mu.Lock()
	p.busy = nil
	p.mu.Unlock()
	proveOK(t, cl, f, f.window())
	refusals := 0
	p.mu.Lock()
	p.busy = func(*provepb.ClientFrame) bool { refusals++; return refusals <= 2 }
	p.mu.Unlock()
	proveOK(t, cl, f, f.window())
	require.Equal(t, 5, p.count())
	require.Equal(t, "resume", kinds(p.stream(4))[0])
}

// late is a stream whose replies come as their timer fires.
type late struct {
	grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame]
	eof bool
}

func (s late) Recv() (*provepb.ServerFrame, error) {
	time.Sleep(exchange)
	if s.eof {
		return nil, io.EOF
	}
	return &provepb.ServerFrame{RequestId: 1, Kind: &provepb.ServerFrame_Cancelled{Cancelled: &provepb.Cancelled{}}}, nil
}

func (late) CloseSend() error { return nil }

// TestReadAsItsTimerFires: a read its timer ends is a timeout, never one
// with neither a reply nor an error.
func TestReadAsItsTimerFires(t *testing.T) {
	defer func(d time.Duration) { exchange = d }(exchange)
	exchange = time.Millisecond
	c := &Client{life: t.Context()}
	proof := outcome{reply: &provepb.ServerFrame{Kind: &provepb.ServerFrame_Proof{Proof: &provepb.Proof{}}}}
	for range 200 {
		a := &attachment{stream: late{}, cancel: func() {}, endedAt: &c.endedAt}
		r, err := c.recv(a, &pending{frame: &provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Cancel{Cancel: &provepb.Cancel{}}}}, nil, 0)
		require.True(t, r != nil || err != nil, "a reply read with neither")
		c.sess = &retained{sent: map[uint64]common.Hash{}}
		a = &attachment{stream: late{eof: true}, cancel: func() {}, endedAt: &c.endedAt}
		got, err := c.closeAfterProof(t.Context(), a, &Window{From: 1}, proof)
		require.True(t, got != nil || err != nil, "a proof's close with neither")
	}
}

// cancelled is a stream the client cancelled after its last reply.
type cancelled struct {
	grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame]
}

func (cancelled) Recv() (*provepb.ServerFrame, error) {
	return nil, status.Error(codes.Canceled, context.Canceled.Error())
}

func (cancelled) CloseSend() error { return nil }

func (cancelled) Trailer() metadata.MD { return nil }

// TestProofOfARequestEndingAsItCame: a request ending as its proof comes,
// or Close, ends the stream before the prover closes it; the proof, read
// whole, stands.
func TestProofOfARequestEndingAsItCame(t *testing.T) {
	stopped, stop := context.WithCancel(t.Context())
	stop()
	expired, expire := context.WithDeadline(t.Context(), time.Now())
	defer expire()
	for _, c := range []struct {
		name       string
		life, call context.Context
	}{
		{name: "cancelled", life: t.Context(), call: stopped},
		{name: "expired", life: t.Context(), call: expired},
		{name: "closed", life: stopped},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := &Client{life: c.life, sess: &retained{sent: map[uint64]common.Hash{}}}
			a := &attachment{stream: cancelled{}, cancel: func() {}, endedAt: &cl.endedAt}
			if c.call != nil {
				a.end(ended(c.call))
			}
			want := &provepb.Proof{Proof: []byte{1}}
			got, err := cl.closeAfterProof(t.Context(), a, &Window{From: 1}, outcome{reply: &provepb.ServerFrame{Kind: &provepb.ServerFrame_Proof{Proof: want}}})
			require.NoError(t, err)
			require.Same(t, want, got)
		})
	}
}

// TestProveClosedMidRequest: Close, waiting at most a second for a proof
// under way, ends its stream; the request fails as the client's, charged
// to no one.
func TestProveClosedMidRequest(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	p.stall = func(f *provepb.ClientFrame) bool { return f.GetFinalize() != nil }
	cl := dial(t, serve(t, p), f)
	done := make(chan error, 1)
	go func() {
		_, err := cl.Prove(t.Context(), f.window())
		done <- err
	}()
	require.Eventually(t, func() bool {
		return p.count() > 0 && slices.Contains(kinds(p.stream(0)), "finalize")
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, cl.Close())
	err := <-done
	require.Error(t, err)
	require.False(t, Charged(err), "%v", err)
}

// refusing is a stream a status naming an effect ends.
type refusing struct {
	grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame]
	details []byte
}

func (refusing) Recv() (*provepb.ServerFrame, error) {
	return nil, status.Error(codes.FailedPrecondition, "refused")
}

func (refusing) CloseSend() error { return nil }

func (s refusing) Trailer() metadata.MD { return metadata.Pairs(detailsTrailer, string(s.details)) }

// TestProveNamesNoEffectOutsideFinalize: details naming an effect refuse it
// only in the answer to the window's Finalize: not in a block's rejection,
// a status ending the stream at a block, or one after the proof.
func TestProveNamesNoEffectOutsideFinalize(t *testing.T) {
	f := anchor402(t)
	details, err := proto.Marshal(&provepb.ProveFailure{ActionableFailure: &provepb.ProveFailure_Inbound{
		Inbound: &provepb.InboundFailure{EntryIndex: 2, EntryHash: bytes.Repeat([]byte{0xf0}, 32)},
	}})
	require.NoError(t, err)
	for _, c := range []struct {
		name  string
		trail []byte
		reply func(r *provepb.ServerFrame) (*provepb.ServerFrame, error)
	}{
		{name: "rejected", reply: func(r *provepb.ServerFrame) (*provepb.ServerFrame, error) {
			r.Kind = &provepb.ServerFrame_Rejected{Rejected: &provepb.Rejected{Code: int32(codes.FailedPrecondition), Details: details}}
			return r, nil
		}},
		{name: "ended", trail: details, reply: func(*provepb.ServerFrame) (*provepb.ServerFrame, error) {
			return nil, status.Error(codes.FailedPrecondition, "block refused")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := &prover{answer: f.proves, details: c.trail, reply: func(i int, _ *provepb.ClientFrame, r *provepb.ServerFrame) (*provepb.ServerFrame, error) {
				if i == 2 {
					return c.reply(r)
				}
				return r, nil
			}}
			_, err := dial(t, serve(t, p), f).Prove(t.Context(), f.window())
			require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
			_, ok := Refusal(err)
			require.False(t, ok, "a block's refusal")
		})
	}
	t.Run("after the proof", func(t *testing.T) {
		c := &Client{life: t.Context(), sess: &retained{sent: map[uint64]common.Hash{}}}
		a := &attachment{stream: refusing{details: details}, cancel: func() {}, endedAt: &c.endedAt}
		_, err := c.closeAfterProof(t.Context(), a, &Window{From: 1}, outcome{reply: &provepb.ServerFrame{Kind: &provepb.ServerFrame_Proof{Proof: &provepb.Proof{}}}})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
		_, ok := Refusal(err)
		require.False(t, ok, "a refusal after the proof")
	})
}

// TestProveKeepsAProofPastTheRequestsEnd: a prover holding the stream open
// after its proof holds the request only while the request lasts; the
// proof, read whole, stands.
func TestProveKeepsAProofPastTheRequestsEnd(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	p.linger = make(chan struct{})
	cl := dial(t, serve(t, p), f)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-p.linger
		cancel()
	}()
	start := time.Now()
	sig, err := cl.Prove(ctx, f.window())
	require.NoError(t, err)
	require.NotEmpty(t, sig)
	// The wait for the close running out keeps the proof too: only the time
	// shows the request's end ended it.
	require.Less(t, time.Since(start), exchange/2)
}

// TestProveKeepsAProofTheProverLeavesOpen: a prover that never closes the
// stream after its proof holds a live request for the wait for the close;
// the proof, read whole, then stands.
func TestProveKeepsAProofTheProverLeavesOpen(t *testing.T) {
	defer func(d time.Duration) { exchange = d }(exchange)
	exchange = 200 * time.Millisecond
	f := anchor402(t)
	p := newSessions(f.proves)
	p.linger = make(chan struct{})
	cl := dial(t, serve(t, p), f)
	sig, err := cl.Prove(t.Context(), f.window())
	require.NoError(t, err)
	require.NotEmpty(t, sig)
	select {
	case <-p.linger:
	default:
		t.Fatal("the prover never saw the client's half-close")
	}
}

// long is a window of n blocks on f's anchor, each a copy of f's first block
// at its height, linked as a chain.
func (f *fixture) long(n int) *Window {
	blocks := map[uint64]*types.Block{}
	parent := f.anchor.Hash()
	first := f.blocks[f.From]
	w := f.window()
	w.To, w.Hashes = f.From+uint64(n)-1, nil
	for number := f.From; number <= w.To; number++ {
		h := types.CopyHeader(first.Header())
		h.Number.SetUint64(number)
		h.ParentHash = parent
		blocks[number] = first.WithSeal(h)
		parent = blocks[number].Hash()
		w.Hashes = append(w.Hashes, parent)
	}
	w.Block = func(_ context.Context, n uint64) (*types.Block, *Witness, error) {
		return blocks[n], f.wit[f.From], nil
	}
	return w
}

// pipe serves sessions reading requests as they arrive. Before the first
// block it waits for hold requests to be outstanding; a block that finds
// more than limit outstanding is refused with RESOURCE_EXHAUSTED.
type pipe struct {
	*sessions
	hold, limit int
	// most is the most requests outstanding at a block.
	most atomic.Int64
}

func (p *pipe) ProveStream(s provepb.Prover_ProveStreamServer) error {
	p.mu.Lock()
	index := len(p.streams)
	p.streams = append(p.streams, nil)
	p.mu.Unlock()
	var received atomic.Int64
	frames := make(chan *provepb.ClientFrame, 1024)
	go func() {
		defer close(frames)
		for {
			f, err := s.Recv()
			if err != nil {
				return
			}
			received.Add(1)
			frames <- f
		}
	}()
	var bound []byte
	answered, first := int64(0), true
	for f := range frames {
		if f.GetBlock() != nil {
			if first && p.hold > 0 {
				for deadline := time.Now().Add(time.Second); received.Load()-answered < int64(p.hold) && time.Now().Before(deadline); {
					time.Sleep(time.Millisecond)
				}
				// Time for a request beyond the bound to arrive.
				time.Sleep(50 * time.Millisecond)
			}
			first = false
			out := received.Load() - answered
			for m := p.most.Load(); out > m && !p.most.CompareAndSwap(m, out); m = p.most.Load() {
			}
			if p.limit > 0 && out > int64(p.limit) {
				p.mu.Lock()
				r := reject(&provepb.ServerFrame{RequestId: f.RequestId, SessionId: bound, Epoch: p.held[string(bound)].epoch}, codes.ResourceExhausted, p.held[string(bound)])
				p.mu.Unlock()
				answered++
				if err := s.Send(r); err != nil {
					return err
				}
				continue
			}
		}
		p.mu.Lock()
		p.streams[index] = append(p.streams[index], f)
		r, done := p.serve(f, &bound)
		p.mu.Unlock()
		answered++
		if err := s.Send(r); err != nil {
			return err
		}
		if done {
			return nil
		}
	}
	return nil
}

// TestProvePipelinesTheWindow: the window's requests go out ahead of their
// replies, 8 of them at most, as the reference composer sends them.
func TestProvePipelinesTheWindow(t *testing.T) {
	f := anchor402(t)
	p := &pipe{sessions: newSessions(f.proves), hold: 8}
	cl := dial(t, serve(t, p), f)
	proveOK(t, cl, f, f.long(20))
	require.EqualValues(t, 8, p.most.Load())
	require.Len(t, p.stream(0), 22)
}

// TestProveSendsOneAtATimeToAProverThatAsks: a prover refusing requests sent
// ahead has the window sent again on a new session, one request at a time,
// and every later one.
func TestProveSendsOneAtATimeToAProverThatAsks(t *testing.T) {
	f := anchor402(t)
	p := &pipe{sessions: newSessions(f.proves), hold: 2, limit: 1}
	cl := dial(t, serve(t, p), f)
	proveOK(t, cl, f, f.long(12))
	require.True(t, cl.lockstep)
	require.Equal(t, 2, p.count(), "the refused session, then the new one")
	last := p.stream(p.count() - 1)
	require.Equal(t, "begin", kinds(last)[0])
	require.Len(t, last, 14)
}

// prevalidate offers f's blocks from..to to c's session at f's anchor.
func (f *fixture) prevalidate(t *testing.T, c *Client, from, to uint64) []bool {
	t.Helper()
	var out []bool
	for n := from; n <= to; n++ {
		ok, err := c.Prevalidate(t.Context(), f.RollupID, f.anchor, f.blocks[n], f.wit[n])
		require.NoError(t, err)
		out = append(out, ok)
	}
	return out
}

// TestPrevalidateFillsTheSession: blocks prevalidated as they come are not
// sent again by the proof, which finalizes on the same stream.
func TestPrevalidateFillsTheSession(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	cl := dial(t, serve(t, p), f)
	var lines bytes.Buffer
	cl.Logger = log.New()
	cl.Logger.SetHandler(log.StreamHandler(&lines, log.TerminalFormatNoColor()))
	require.Equal(t, []bool{true, true, true, true, true, true}, f.prevalidate(t, cl, 397, 402))
	proveOK(t, cl, f, f.window())
	require.Contains(t, lines.String(), "attester="+f.Attester.Hex()+" event=eez.prover_client.attested from=397 to=402 sent=0 ")
	require.Equal(t, 1, p.count())
	require.Equal(t, []string{"begin", "block 7", "block 8", "block 9", "block 0", "block 1", "block 2", "finalize"}, kinds(p.stream(0)))
}

// TestPrevalidateOnlyExtends: a block that does not extend what the session
// validated, past a gap, already sent or beside one, is not sent; the proof
// sends what the session lacks.
func TestPrevalidateOnlyExtends(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	cl := dial(t, serve(t, p), f)
	require.Equal(t, []bool{true}, f.prevalidate(t, cl, 397, 397))
	require.Equal(t, []bool{false}, f.prevalidate(t, cl, 399, 399), "a gap")
	require.Equal(t, []bool{false}, f.prevalidate(t, cl, 397, 397), "late")
	beside := f.fork(397)[397]
	ok, err := cl.Prevalidate(t.Context(), f.RollupID, f.anchor, beside, f.wit[397])
	require.NoError(t, err)
	require.False(t, ok, "beside a block the session holds")
	proveOK(t, cl, f, f.window())
	require.Equal(t, []string{"begin", "block 7", "block 8", "block 9", "block 0", "block 1", "block 2", "finalize"}, kinds(p.stream(0)))
}

// TestPrevalidateYieldsToAProof: a proof ends a prevalidation stalled on
// its reply, then resumes the session from the block the prover validated,
// without waiting for the reply.
func TestPrevalidateYieldsToAProof(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	p.stall = func(fr *provepb.ClientFrame) bool { return fr.GetBlock().GetData().GetNumber() == 397 }
	cl := dial(t, serve(t, p), f)
	done := make(chan error, 1)
	go func() {
		ok, err := cl.Prevalidate(t.Context(), f.RollupID, f.anchor, f.blocks[397], f.wit[397])
		if ok {
			err = errors.New("validated")
		}
		done <- err
	}()
	require.Eventually(t, func() bool { return p.count() == 1 && len(p.stream(0)) == 2 }, 5*time.Second, time.Millisecond)
	p.mu.Lock()
	p.stall = nil
	p.mu.Unlock()
	start := time.Now()
	proveOK(t, cl, f, f.window())
	require.Less(t, time.Since(start), exchange)
	require.NoError(t, <-done)
	require.Equal(t, []string{"resume", "block 8", "block 9", "block 0", "block 1", "block 2", "finalize"}, kinds(p.stream(1)))
}

// TestPrevalidateDefersToAWaitingProof: a proof waiting for the session
// keeps a prevalidation from starting.
func TestPrevalidateDefersToAWaitingProof(t *testing.T) {
	f := anchor402(t)
	p := newSessions(f.proves)
	cl := dial(t, serve(t, p), f)
	leave := cl.priority.enter()
	require.Equal(t, []bool{false}, f.prevalidate(t, cl, 397, 397))
	leave()
	require.Zero(t, p.count())
	require.Equal(t, []bool{true}, f.prevalidate(t, cl, 397, 397))
}

// TestQuorumPrevalidates: a block goes to each idle member, read once; a
// member busy with an earlier block skips it.
func TestQuorumPrevalidates(t *testing.T) {
	f := anchor402(t)
	pa, pb := newSessions(f.proves), newSessions(f.proves)
	q := &Quorum{Members: []*Member{{Client: dial(t, serve(t, pa), f)}, {Client: dial(t, serve(t, pb), f)}}}
	reads := 0
	load := func(n uint64) func(context.Context) (*types.Header, *types.Block, *Witness, error) {
		return func(context.Context) (*types.Header, *types.Block, *Witness, error) {
			reads++
			return f.anchor, f.blocks[n], f.wit[n], nil
		}
	}
	q.Prevalidate(t.Context(), f.RollupID, 397, load(397))
	q.Members[0].prevalidating.Store(true)
	q.Prevalidate(t.Context(), f.RollupID, 398, load(398))
	q.Members[0].prevalidating.Store(false)
	require.Equal(t, 2, reads)
	require.Equal(t, []string{"begin", "block 7"}, kinds(pa.stream(0)))
	require.Equal(t, []string{"begin", "block 7", "block 8"}, kinds(pb.stream(0)))
	q.Members[0].prevalidating.Store(true)
	q.Members[1].prevalidating.Store(true)
	q.Prevalidate(t.Context(), f.RollupID, 399, load(399))
	require.Equal(t, 2, reads, "no member to read for")
}
