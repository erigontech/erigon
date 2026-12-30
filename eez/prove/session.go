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
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/types"
)

// depth bounds the requests outstanding on a stream, as the reference
// composer bounds them (control-RPC SPEC §4, §5).
const depth = 8

// cursor is a block of a session's validated prefix.
type cursor struct {
	number uint64
	hash   common.Hash
}

// retained is the client's binding to a prover session, kept across proofs
// while the prover retains it (control-RPC SPEC §4).
type retained struct {
	rollupID uint64
	id       []byte
	epoch    uint64
	// live is the stream bound to the session, nil once it ended: a proof
	// ends it, and so does the client when it gives up on a request.
	live *attachment
	// sent maps the blocks sent on the session, a chain from the oldest the
	// prover may still hold; its blocks up to the prover's cursor are the
	// prover's when the cursor is one of them.
	sent map[uint64]common.Hash
}

// keep drops the blocks sent above n.
func (s *retained) keep(n uint64) {
	maps.DeleteFunc(s.sent, func(k uint64, _ common.Hash) bool { return k > n })
}

// at sets the prover's cursor to c: the blocks sent up to it are its prefix
// when c is one of them, else only c is known.
func (s *retained) at(c cursor) {
	if s.sent[c.number] == c.hash {
		s.keep(c.number)
		return
	}
	s.sent = map[uint64]common.Hash{c.number: c.hash}
}

// attachment is a stream bound, or being bound, to a session.
type attachment struct {
	stream grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame]
	cancel context.CancelFunc
	// endedAt records when the client ended a stream.
	endedAt *atomic.Int64
	mu      sync.Mutex
	// cause is why the client ended the stream: what a request fails with
	// rather than the status the stream then reports.
	cause error
	// cursor is the last block the prover acknowledged on the stream, and
	// replies counts its replies.
	cursor  cursor
	replies int
}

// end ends the stream for cause, the first one given.
func (a *attachment) end(cause error) {
	a.mu.Lock()
	first := a.cause == nil
	if first {
		a.cause = cause
		if cause == nil {
			a.cause = errEnded
		}
	}
	a.mu.Unlock()
	if first {
		a.endedAt.Store(time.Now().UnixNano())
	}
	a.cancel()
}

func (a *attachment) ended() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cause
}

var (
	errEnded = status.Error(codes.Unavailable, "stream ended by the client")
	// errClosed fails a request whose stream Close ended, which records no
	// cause: the request outlived the wait for it.
	errClosed = status.Error(codes.Canceled, "prover client closed")
	// errYielded ends a prevalidation for a proof.
	errYielded = errors.New("prevalidation yielded to a proof")
	// errFallback reports a session that cannot serve a request as it
	// stands: the client begins a new one.
	errFallback = errors.New("session cannot serve the request")
)

// pending is a request sent on a stream and what its reply must be.
type pending struct {
	frame *provepb.ClientFrame
	// block is a Block's data and root the state root it leaves.
	block *provepb.BlockWitness
	root  common.Hash
	// finalize marks a Finalize, the request a refusal may name an effect
	// of.
	finalize bool
	// newEpoch marks a request whose Ready carries a new epoch.
	newEpoch bool
}

func (p *pending) name() string {
	switch p.frame.Kind.(type) {
	case *provepb.ClientFrame_Begin:
		return "Begin"
	case *provepb.ClientFrame_Resume:
		return "Resume"
	case *provepb.ClientFrame_Block:
		return fmt.Sprintf("block %d", p.block.Number)
	case *provepb.ClientFrame_Rewind:
		return "Rewind"
	case *provepb.ClientFrame_Finalize:
		return "Finalize"
	case *provepb.ClientFrame_Cancel:
		return "Cancel"
	}
	return "request"
}

// outcome is how an exchange ended: the last reply read and the request it
// answers, a rejection's included.
type outcome struct {
	reply *provepb.ServerFrame
	req   *pending
}

// rejected returns the outcome's rejection and its code.
func (o outcome) rejected() (*provepb.Rejected, codes.Code) {
	r := o.reply.GetRejected()
	if r == nil {
		return nil, codes.OK
	}
	return r, codes.Code(r.Code)
}

// unbound reports a rejection the prover could not bind to the session.
func (o outcome) unbound() bool {
	return o.reply.GetRejected() != nil && len(o.reply.SessionId) == 0 && o.reply.Epoch == 0
}

// exchange sends n requests on a, next building request i, at most width
// outstanding, and checks each reply against its request. It stops at a
// rejection, ending the stream when requests follow the rejected one. A
// block validated moves the attachment's cursor. id and epoch bind the
// requests; nil binds none.
func (c *Client) exchange(ctx context.Context, a *attachment, id []byte, epoch uint64, width, n int, next func(ctx context.Context, i int) (*pending, error)) (outcome, error) {
	var wg sync.WaitGroup
	defer wg.Wait()
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	// A request ending ends its stream: replies would come for nothing.
	unwatch := context.AfterFunc(ctx, func() { a.end(ended(ctx)) })
	defer unwatch()
	slots := make(chan struct{}, width)
	sent := make(chan *pending, n)
	failed := make(chan error, 1)
	wg.Go(func() {
		for i := range n {
			select {
			case slots <- struct{}{}:
			case <-lctx.Done():
				return
			}
			p, err := next(lctx, i)
			if err != nil {
				// A recv awaiting an earlier reply fails with err, not a
				// charged DeadlineExceeded.
				err = &buildError{err}
				a.end(err)
				failed <- err
				return
			}
			c.request++
			p.frame.SessionId, p.frame.RequestId, p.frame.Epoch = id, c.request, epoch
			sent <- p
			// After io.EOF, Recv returns the status that ended the stream.
			if err := a.stream.Send(p.frame); err != nil && !errors.Is(err, io.EOF) {
				failed <- err
				return
			}
		}
	})
	var out outcome
	for i := range n {
		var p *pending
		select {
		case p = <-sent:
		case err := <-failed:
			a.end(nil)
			return out, err
		case <-ctx.Done():
			a.end(ended(ctx))
			return out, a.ended()
		}
		r, err := c.recv(a, p, id, epoch)
		if err != nil {
			a.end(nil)
			return out, err
		}
		a.replies++
		<-slots
		out.reply, out.req = r, p
		if rej := r.GetRejected(); rej != nil {
			// A bound rejection reports the prover's cursor.
			if len(r.SessionId) > 0 && len(rej.ValidatedHash) == length.Hash {
				a.cursor = cursor{rej.ValidatedThrough, common.BytesToHash(rej.ValidatedHash)}
			}
			if i+1 < n {
				// The requests after it are answered for nothing.
				stop()
				a.end(nil)
			}
			return out, nil
		}
		if p.block != nil {
			a.cursor = cursor{p.block.Number, common.BytesToHash(p.block.Hash)}
		}
	}
	return out, nil
}

// buildError is the client's failure to build a request, not the stream's.
type buildError struct{ err error }

func (e *buildError) Error() string { return e.err.Error() }
func (e *buildError) Unwrap() error { return e.err }

// ended is the cause of a stream ended by its request's end.
func ended(ctx context.Context) error {
	if cause := context.Cause(ctx); errors.Is(cause, errYielded) {
		return errYielded
	}
	return status.FromContextError(ctx.Err()).Err()
}

// recv returns the reply to p, which it checks answers p, within one
// exchange's wait.
func (c *Client) recv(a *attachment, p *pending, id []byte, epoch uint64) (*provepb.ServerFrame, error) {
	timeout := status.Errorf(codes.DeadlineExceeded, "no reply to %s within %v", p.name(), exchange)
	t := time.AfterFunc(exchange, func() { a.end(timeout) })
	r, err := a.stream.Recv()
	// A timer that fired has ended the stream, whatever came back, though it
	// may not have recorded why yet.
	if !t.Stop() {
		a.end(timeout)
		return nil, a.ended()
	}
	switch {
	case err == nil:
	case a.ended() != nil:
		return nil, a.ended()
	case c.life.Err() != nil:
		return nil, errClosed
	case errors.Is(err, io.EOF):
		return nil, status.Errorf(codes.Unavailable, "stream ended before the reply to %s", p.name())
	default:
		// A status received while the request still ran is the prover's.
		return nil, sentByProver(received(err, a.stream.Trailer(), p.finalize))
	}
	// A rejection the prover cannot bind to the session carries none.
	unbound := r.GetRejected() != nil && len(r.SessionId) == 0 && r.Epoch == 0
	switch {
	case r.RequestId != p.frame.RequestId:
		return nil, fmt.Errorf("%w: reply to request %d, not %d", ErrReply, r.RequestId, p.frame.RequestId)
	case id != nil && !unbound && !bytes.Equal(r.SessionId, id):
		return nil, fmt.Errorf("%w: reply of session %x, not %x", ErrReply, r.SessionId, id)
	case id != nil && !unbound && !p.newEpoch && r.Epoch != epoch:
		return nil, fmt.Errorf("%w: reply of epoch %d, not %d", ErrReply, r.Epoch, epoch)
	case r.GetRejected() != nil:
		return r, nil
	}
	switch k := p.frame.Kind.(type) {
	case *provepb.ClientFrame_Begin, *provepb.ClientFrame_Resume, *provepb.ClientFrame_Rewind:
		ready := r.GetReady()
		switch {
		case ready == nil:
			return nil, fmt.Errorf("%w: %s answered by %T", ErrReply, p.name(), r.GetKind())
		case len(r.SessionId) != 32 || r.Epoch == 0:
			return nil, fmt.Errorf("%w: session of %d-byte ID, epoch %d", ErrReply, len(r.SessionId), r.Epoch)
		case len(ready.ValidatedHash) != length.Hash:
			return nil, fmt.Errorf("%w: ready at a %d-byte hash", ErrReply, len(ready.ValidatedHash))
		}
	case *provepb.ClientFrame_Block:
		v, b := r.GetValidated(), k.Block.Data
		switch {
		case v == nil:
			return nil, fmt.Errorf("%w: block %d answered by %T", ErrReply, b.Number, r.GetKind())
		case v.Number != b.Number || !bytes.Equal(v.Hash, b.Hash) || !bytes.Equal(v.PostStateRoot, p.root[:]):
			return nil, fmt.Errorf("%w: block %d %x of root %x validated as %d %x of root %x", ErrReply, b.Number, b.Hash, p.root, v.Number, v.Hash, v.PostStateRoot)
		}
	case *provepb.ClientFrame_Finalize:
		if r.GetProof() == nil {
			return nil, fmt.Errorf("%w: Finalize answered by %T", ErrReply, r.GetKind())
		}
	case *provepb.ClientFrame_Cancel:
		if r.GetCancelled() == nil {
			return nil, fmt.Errorf("%w: Cancel answered by %T", ErrReply, r.GetKind())
		}
	}
	return r, nil
}

// open opens a stream with first, a Begin or a Resume of session id, and
// returns it with the reply.
func (c *Client) open(ctx context.Context, first *pending, id []byte) (*attachment, outcome, error) {
	if c.conn != nil {
		c.conn.ResetConnectBackoff()
	}
	// The stream outlives the request: the session's next request reuses it.
	sctx, cancel := context.WithCancel(c.life)
	unwatch := context.AfterFunc(ctx, cancel)
	stream, err := c.prover.ProveStream(sctx)
	unwatch()
	if err != nil {
		cancel()
		if ctx.Err() != nil {
			return nil, outcome{}, ended(ctx)
		}
		return nil, outcome{}, err
	}
	a := &attachment{stream: stream, cancel: cancel, endedAt: &c.endedAt}
	out, err := c.exchange(ctx, a, id, 0, 1, 1, func(context.Context, int) (*pending, error) { return first, nil })
	if err != nil {
		return nil, out, err
	}
	return a, out, nil
}

// attach returns the stream bound to the client's session for rollupID,
// resuming the session on a new stream after its last ended. Without a
// session, or when the prover no longer holds it or resumes none, it begins
// one at anchor; began reports that.
func (c *Client) attach(ctx context.Context, rollupID uint64, anchor *types.Header) (a *attachment, began bool, err error) {
	if s := c.sess; s != nil && s.rollupID != rollupID {
		c.discard()
	}
	at := cursor{anchor.Number.Uint64(), anchor.Hash()}
	begin := &provepb.Begin{RollupId: rollupID, AnchorNumber: at.number, AnchorHash: at.hash[:], AnchorStateRoot: anchor.Root[:]}
	for {
		s := c.sess
		if s != nil && s.live != nil {
			return s.live, false, nil
		}
		first := &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Begin{Begin: begin}}, newEpoch: true}
		var id []byte
		if s != nil {
			first.frame.Kind, id = &provepb.ClientFrame_Resume{Resume: &provepb.Resume{}}, s.id
		}
		a, out, err := c.open(ctx, first, id)
		if err != nil {
			return nil, false, err
		}
		rej, code := out.rejected()
		switch {
		case rej == nil && s != nil:
			s.epoch, s.live = out.reply.Epoch, a
			ready := out.reply.GetReady()
			a.cursor = cursor{ready.ValidatedThrough, common.BytesToHash(ready.ValidatedHash)}
			s.at(a.cursor)
			c.log().Debug("[eez] prover session resumed", "event", "eez.prover_client.session.resumed", "cursor", a.cursor.number)
			return a, false, nil
		case rej == nil:
			ready := out.reply.GetReady()
			if ready.ValidatedThrough != at.number || !bytes.Equal(ready.ValidatedHash, at.hash[:]) {
				a.end(nil)
				return nil, false, fmt.Errorf("%w: ready at %d %x, not the anchor %d %x", ErrReply, ready.ValidatedThrough, ready.ValidatedHash, at.number, at.hash)
			}
			a.cursor = at
			c.sess = &retained{rollupID: rollupID, id: out.reply.SessionId, epoch: out.reply.Epoch, live: a, sent: map[uint64]common.Hash{at.number: at.hash}}
			c.log().Debug("[eez] prover session begun", "event", "eez.prover_client.session.begun", "anchor", at.number)
			return a, true, nil
		}
		// A refused stream binds no session: the prover holds nothing of it,
		// so its end does not count as one the client ended.
		a.cancel()
		switch {
		case s != nil && (code == codes.NotFound || code == codes.Unimplemented):
			c.sess = nil
			c.log().Debug("[eez] prover session not resumed, beginning another", "event", "eez.prover_client.session.fallback", "op", "Resume", "code", code)
			continue
		// A prover of one session may still hold the stream the client just
		// ended.
		case code != codes.ResourceExhausted || time.Since(time.Unix(0, c.endedAt.Load())) > exchange:
			return nil, false, rejection(rej, false)
		}
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, false, ended(ctx)
		case <-t.C:
		}
	}
}

// discard gives up the client's session: the prover retires it when it
// takes a Cancel on its stream, else evicts it in time.
func (c *Client) discard() {
	s := c.sess
	c.sess = nil
	if s == nil || s.live == nil {
		return
	}
	a := s.live
	defer a.end(nil)
	if a.ended() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(c.life, min(exchange, time.Second))
	defer cancel()
	out, err := c.exchange(ctx, a, s.id, s.epoch, 1, 1, func(context.Context, int) (*pending, error) {
		return &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Cancel{Cancel: &provepb.Cancel{}}}}, nil
	})
	if err == nil && out.reply.GetCancelled() != nil {
		c.log().Debug("[eez] prover session cancelled", "event", "eez.prover_client.session.cancelled")
	}
}

// drop forgets the stream of the client's session, which ended; the next
// request resumes the session.
func (c *Client) drop(a *attachment) {
	if s := c.sess; s != nil && s.live == a {
		s.live = nil
	}
	a.end(nil)
}

// reconcile has the session hold w's blocks up to one before from, the
// first block to send: To+1 when the session holds them all. It rewinds the
// session to the last block w shares with it, or to w's anchor; errFallback
// reports one that cannot.
func (c *Client) reconcile(ctx context.Context, a *attachment, w *Window) (uint64, error) {
	s, cur := c.sess, a.cursor
	anchor := w.From - 1
	hash := func(n uint64) common.Hash {
		if n == anchor {
			return w.Anchor.Hash()
		}
		return w.Hashes[n-w.From]
	}
	if cur.number < anchor {
		return 0, errFallback
	}
	to := anchor
	switch {
	case s.sent[cur.number] == cur.hash:
		// The blocks sent up to the cursor are the prover's: the deepest
		// one on w's chain is where they part.
		n := min(cur.number, w.To)
		for ; n > anchor && s.sent[n] != hash(n); n-- {
		}
		if s.sent[n] != hash(n) {
			break
		}
		if n == cur.number || n == w.To {
			return n + 1, nil
		}
		to = n
	case cur.number <= w.To && hash(cur.number) == cur.hash:
		return cur.number + 1, nil
	}
	target := cursor{to, hash(to)}
	out, err := c.exchange(ctx, a, s.id, s.epoch, 1, 1, func(context.Context, int) (*pending, error) {
		return &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Rewind{Rewind: &provepb.Rewind{AncestorHash: target.hash[:]}}}, newEpoch: true}, nil
	})
	if err != nil {
		return 0, err
	}
	if rej, code := out.rejected(); rej != nil {
		if code == codes.FailedPrecondition || code == codes.Unimplemented {
			c.log().Debug("[eez] prover session not rewound, beginning another", "event", "eez.prover_client.session.fallback", "op", "Rewind", "code", code)
			return 0, errFallback
		}
		return 0, rejection(rej, false)
	}
	ready := out.reply.GetReady()
	if ready.ValidatedThrough != target.number || !bytes.Equal(ready.ValidatedHash, target.hash[:]) {
		return 0, fmt.Errorf("%w: rewound to %d %x, not %d %x", ErrReply, ready.ValidatedThrough, ready.ValidatedHash, target.number, target.hash)
	}
	c.log().Debug("[eez] prover session rewound", "event", "eez.prover_client.session.rewound", "from", cur.number, "to", target.number)
	s.epoch, a.cursor = out.reply.Epoch, target
	s.keep(target.number)
	return target.number + 1, nil
}

// prove has the session validate w's blocks from from and finalize w, by
// start unless it is zero.
func (c *Client) prove(ctx context.Context, a *attachment, w *Window, from uint64, settlement *provepb.SettlementInput, start time.Time) (outcome, error) {
	s := c.sess
	if from <= w.To {
		s.keep(from - 1)
	}
	terminal := w.Hashes[len(w.Hashes)-1]
	n := int(w.To-from+1) + 1
	parent := a.cursor.hash
	width := depth
	if c.lockstep {
		width = 1
	}
	// Between two requests the pipeline waits for the prover's replies: the
	// prover's delay, not the node's.
	var waited time.Duration
	last := time.Now()
	return c.exchange(ctx, a, s.id, s.epoch, width, n, func(ctx context.Context, i int) (*pending, error) {
		waited += time.Since(last)
		defer func() { last = time.Now() }()
		if i == n-1 {
			if late := time.Since(start) - waited; !start.IsZero() && late > 0 {
				return nil, fmt.Errorf("%w: blocks ready %v past it", ErrTooLate, late.Round(time.Millisecond))
			}
			return &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Finalize{Finalize: &provepb.Finalize{
				FromBlock: w.From, ToBlock: w.To, TerminalHash: terminal[:], Settlement: settlement,
			}}}, finalize: true}, nil
		}
		number := from + uint64(i)
		chunk, root, err := windowBlock(ctx, w, number, parent)
		if err == nil && !bytes.Equal(chunk.Hash, w.Hashes[number-w.From][:]) {
			err = fmt.Errorf("hash %x, not the window's %x", chunk.Hash, w.Hashes[number-w.From])
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, ended(ctx)
			}
			return nil, fmt.Errorf("window block %d: %w", number, err)
		}
		parent = common.BytesToHash(chunk.Hash)
		s.sent[number] = parent
		return &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: chunk}}}, block: chunk, root: root}, nil
	})
}

// proveOnSession proves w on the client's session. Where the session cannot
// serve w as it stands, a session it resumes the prover no longer holds, a
// rewind it refuses, a window starting where it cannot finalize, it begins
// one at w's anchor and backfills w, the same request (control-RPC SPEC §1,
// §4).
// It returns the proof with the number of blocks it sent.
func (c *Client) proveOnSession(ctx context.Context, w *Window, settlement *provepb.SettlementInput, start time.Time) (*provepb.Proof, uint64, error) {
	for tries := 0; ; tries++ {
		kept := c.sess != nil && c.sess.live != nil && c.sess.rollupID == w.RollupID
		a, began, err := c.attach(ctx, w.RollupID, w.Anchor)
		if err != nil {
			return nil, 0, err
		}
		replies := a.replies
		from, err := c.reconcile(ctx, a, w)
		var out outcome
		if err == nil {
			out, err = c.prove(ctx, a, w, from, settlement, start)
		}
		retry := tries < 3
		_, unbuilt := errors.AsType[*buildError](err)
		switch {
		case errors.Is(err, errFallback) && !began && retry:
			c.discard()
			continue
		case errors.Is(err, ErrReply):
			c.drop(a)
			c.sess = nil
			return nil, 0, err
		// The stream the session kept had ended at the prover's end: the
		// session resumes on a new one.
		case err != nil && !unbuilt && kept && a.replies == replies && ctx.Err() == nil && retry:
			c.drop(a)
			continue
		case err != nil:
			c.drop(a)
			return nil, 0, err
		}
		rej, code := out.rejected()
		if rej == nil {
			proof, err := c.closeAfterProof(ctx, a, w, out)
			return proof, w.To + 1 - from, err
		}
		switch {
		case out.unbound() || code == codes.NotFound:
			// The prover holds no such session.
			c.drop(a)
			c.sess = nil
		case out.req.finalize && !began && retry && (code == codes.OutOfRange || code == codes.Unimplemented):
			c.log().Debug("[eez] prover session cannot finalize the window, beginning another", "event", "eez.prover_client.session.fallback", "op", "Finalize", "code", code, "from", w.From)
			c.discard()
			continue
		case code == codes.ResourceExhausted && !began && retry:
			// An abandoned prefix the session holds may fill its quota.
			c.log().Debug("[eez] prover session over its limits, beginning another", "event", "eez.prover_client.session.fallback", "op", out.req.name(), "code", code)
			c.discard()
			continue
		case code == codes.ResourceExhausted && out.req.block != nil && !c.lockstep && retry:
			// A prover taking one request at a time.
			c.log().Info("[eez] prover refuses requests sent ahead, sending one at a time", "event", "eez.prover_client.lockstep", "code", code)
			c.lockstep = true
			c.discard()
			continue
		case a.ended() != nil:
			c.drop(a)
		}
		return nil, 0, rejection(rej, out.req.finalize)
	}
}

// closeAfterProof reads the end of the stream a proof closes (control-RPC
// SPEC §2) and returns the proof. The Proof frame alone attests; closing
// the stream is the prover's part, so a prover that never closes it, ended
// by the request's end or an exchange's wait, leaves the proof standing for
// the caller to verify.
func (c *Client) closeAfterProof(ctx context.Context, a *attachment, w *Window, out outcome) (*provepb.Proof, error) {
	s := c.sess
	s.live = nil
	defer a.end(nil)
	// The request ending ends the wait for the stream's end.
	unwatch := context.AfterFunc(ctx, func() { a.end(ended(ctx)) })
	defer unwatch()
	_ = a.stream.CloseSend()
	timeout := status.Errorf(codes.DeadlineExceeded, "stream not ended within %v of the proof", exchange)
	t := time.AfterFunc(exchange, func() { a.end(timeout) })
	r, err := a.stream.Recv()
	switch {
	case !t.Stop():
		c.log().Warn("[eez] prover kept the stream open past its proof, which stands", "event", "eez.prover_client.unclosed",
			"from", w.From, "to", w.To, "within", exchange)
	case err == nil:
		c.sess = nil
		return nil, fmt.Errorf("%w: %T after the proof", ErrReply, r.GetKind())
	case errors.Is(err, io.EOF):
	case a.ended() != nil, c.life.Err() != nil:
		// The request ended, or the client closed, as the proof came, ending
		// the stream: the proof was read whole.
	default:
		return nil, sentByProver(received(err, a.stream.Trailer(), false))
	}
	// The prover keeps the window's anchor and what follows it.
	maps.DeleteFunc(s.sent, func(k uint64, _ common.Hash) bool { return k+1 < w.From })
	return out.reply.GetProof(), nil
}

// priority counts the proofs waiting for the session or holding it, which
// prevalidation yields to.
type priority struct {
	mu sync.Mutex
	n  int
	// busy is closed while n > 0.
	busy chan struct{}
}

func (p *priority) channel() chan struct{} {
	if p.busy == nil {
		p.busy = make(chan struct{})
	}
	return p.busy
}

// enter counts a proof until the function it returns is called.
func (p *priority) enter() func() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n++; p.n == 1 {
		close(p.channel())
	}
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.n--; p.n == 0 {
			p.busy = nil
		}
	}
}

// proofs returns a channel closed once a proof waits for the session or
// holds it.
func (p *priority) proofs() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.channel()
}

// Prevalidate sends block b, with its witness, to the client's session for
// rollupID ahead of a proof, beginning a session at anchor without one. It
// is best effort: it yields to a proof, ending the stream it is on, and
// sends b only when b extends the blocks the session validated; a proof
// backfills what it skips. It reports whether the prover validated b.
func (c *Client) Prevalidate(ctx context.Context, rollupID uint64, anchor *types.Header, b *types.Block, wit *Witness) (bool, error) {
	proofs := c.priority.proofs()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		select {
		case <-proofs:
			cancel(errYielded)
		case <-ctx.Done():
		}
	}()
	n := b.NumberU64()
	yielded := func(err error) (bool, error) {
		if errors.Is(err, errYielded) || errors.Is(context.Cause(ctx), errYielded) {
			c.log().Debug("[eez] prevalidation yielded to a proof, which backfills the block", "event", "eez.prover_client.prevalidation_yielded", "number", n)
			return false, nil
		}
		return false, err
	}
	if err := c.acquire(ctx); err != nil {
		return yielded(ended(ctx))
	}
	defer c.release()
	// The goroutine may not have cancelled ctx for a proof already waiting.
	select {
	case <-proofs:
		return yielded(errYielded)
	case <-ctx.Done():
		return yielded(ended(ctx))
	default:
	}
	a, _, err := c.attach(ctx, rollupID, anchor)
	if err != nil {
		return yielded(err)
	}
	// A block late, beside one the session holds, or past a gap: a proof
	// reconciles or backfills it.
	if cur := a.cursor; n != cur.number+1 || b.ParentHash() != cur.hash {
		if n > cur.number+1 {
			c.log().Debug("[eez] prevalidation skips a gap, which the proof backfills", "event", "eez.prover_client.prevalidation_gap", "number", n, "validated", cur.number)
		}
		return false, nil
	}
	chunk, root, err := blockWitness(b, wit)
	if err != nil {
		return false, err
	}
	s := c.sess
	s.keep(n - 1)
	s.sent[n] = b.Hash()
	out, err := c.exchange(ctx, a, s.id, s.epoch, 1, 1, func(context.Context, int) (*pending, error) {
		return &pending{frame: &provepb.ClientFrame{Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: chunk}}}, block: chunk, root: root}, nil
	})
	if err != nil {
		c.drop(a)
		if errors.Is(err, ErrReply) {
			c.sess = nil
		}
		return yielded(err)
	}
	if rej, code := out.rejected(); rej != nil {
		if out.unbound() || code == codes.NotFound {
			c.drop(a)
			c.sess = nil
		}
		return false, rejection(rej, false)
	}
	return true, nil
}
