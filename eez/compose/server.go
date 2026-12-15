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
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

const (
	// MaxMessageBytes caps one message, on encode and on decode.
	MaxMessageBytes = 16 << 20
	// maxBlocksPerReply bounds the blocks of one Blocks reply: the
	// follower's fetch batch.
	maxBlocksPerReply = 64
	// blockFieldOverhead is room for a block's field tag and length prefix
	// in a BlocksReply.
	blockFieldOverhead = 16
	// subscriberQueue bounds the frames queued for one subscriber.
	subscriberQueue = 64
	// sendWait is how long a writer waits for room in its subscriber's
	// queue before it ends the subscription.
	sendWait = 5 * time.Second
	// keepaliveInterval and keepaliveTimeout notice a dead peer in about 3 s.
	keepaliveInterval = time.Second
	keepaliveTimeout  = 2 * time.Second
)

// Heads is where the sequencer's signed heads are watched.
type Heads interface {
	// Watch returns the latest signed head, false before the first, and a
	// channel closed once a newer one is signed.
	Watch() (seqsig.Envelope, bool, <-chan struct{})
}

// Blocks reads the sequencer's canonical blocks.
type Blocks interface {
	// CanonicalBlock returns the canonical block of hash, nil for none.
	CanonicalBlock(ctx context.Context, hash common.Hash) (*types.Block, error)
}

// Server serves compose.v1 to the composers of remote. A subscriber whose
// config matches gets a welcome, the latest signed head and then the newest
// one each time its writer finds a newer one, and its session's tickets and
// frames. A head replaced before the writer reads it is skipped; a subscriber
// that misses one fetches the blocks under the next with Blocks.
type Server struct {
	composepb.UnimplementedComposeServer
	config    Config
	sequencer common.Address
	heads     Heads
	blocks    Blocks
	remote    *Remote
	// reads holds a token for each Blocks read running, one per composer.
	reads  chan struct{}
	logger log.Logger
}

// NewServer returns the server of remote's composers, which follow the
// heads sequencer signs into heads and read blocks.
func NewServer(config Config, sequencer common.Address, heads Heads, blocks Blocks, remote *Remote, logger log.Logger) *Server {
	return &Server{config: config, sequencer: sequencer, heads: heads, blocks: blocks, remote: remote, reads: make(chan struct{}, MaxComposers), logger: logger}
}

// GRPC returns a gRPC server serving s, with compose.v1's message cap and
// keepalive, under creds when set, else in plaintext.
func (s *Server) GRPC(creds credentials.TransportCredentials) *grpc.Server {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes), grpc.MaxSendMsgSize(MaxMessageBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: keepaliveInterval, Timeout: keepaliveTimeout}),
		// Composers ping every keepaliveInterval, with or without a stream.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: keepaliveInterval / 2, PermitWithoutStream: true}),
	}
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	g := grpc.NewServer(opts...)
	composepb.RegisterComposeServer(g, s)
	return g
}

// Subscribe serves a composer's subscription until it ends: refused for a
// config that differs from the sequencer's, aborted when the same process
// subscribes again, its frames overflow, or its queue stays full.
func (s *Server) Subscribe(r *composepb.SubscribeRequest, stream grpc.ServerStreamingServer[composepb.Frame]) error {
	remote := "unknown"
	if p, ok := peer.FromContext(stream.Context()); ok {
		remote = p.Addr.String()
	}
	refuse := func(err error) error {
		st := status.Convert(err)
		s.logger.Warn("[eez] composer's subscription refused", "event", "eez.sequencer.composer.refused",
			"remote", remote, "code", st.Code(), "reason", st.Message())
		return err
	}
	composer, err := ConfigOf(r)
	if err != nil {
		return refuse(err)
	}
	if err := fixed("secret", r.GetSecret(), make([]byte, length.Hash)); err != nil {
		return refuse(err)
	}
	if m := s.config.Mismatches(composer); len(m) > 0 {
		return refuse(status.Error(codes.FailedPrecondition, Describe(m)))
	}
	instance := InstanceOf(r.GetSecret())
	j, err := s.remote.subscribe(instance, r.GetName())
	if err != nil {
		return refuse(err)
	}
	defer s.remote.unsubscribe(j.id)
	s.logger.Info("[eez] composer subscribed to the signed heads", "event", "eez.sequencer.composer.connected",
		"remote", remote, "instance", instance, "name", j.name, "numbering", j.numbering)
	version := uint32(Version)
	welcome := &composepb.Frame{RollupId: &s.config.RollupID, Kind: &composepb.Frame_Welcome{Welcome: &composepb.Welcome{
		Version: &version, Sequencer: s.sequencer[:], Instance: s.remote.instance[:], Numbering: &j.numbering,
	}}}
	w := &writer{server: s, stream: stream, joined: j, remote: remote, frames: make(chan *composepb.Frame, subscriberQueue), failed: make(chan error, 1)}
	return w.run(welcome)
}

// Submit takes a composer's answer to a ticket.
func (s *Server) Submit(_ context.Context, a *composepb.Answer) (*composepb.SubmitReply, error) {
	return s.remote.answer(a), nil
}

// Acknowledge drops the frames a composer process applied.
func (s *Server) Acknowledge(_ context.Context, a *composepb.Acknowledgement) (*composepb.Unit, error) {
	var sequencer Instance
	if err := fixed("secret", a.GetSecret(), make([]byte, length.Hash)); err != nil {
		return nil, err
	}
	if err := fixed("sequencer_instance", a.GetSequencerInstance(), sequencer[:]); err != nil {
		return nil, err
	}
	switch {
	case a.Numbering == nil:
		return nil, status.Error(codes.InvalidArgument, "numbering is missing")
	case a.Through == nil:
		return nil, status.Error(codes.InvalidArgument, "through is missing")
	}
	if err := s.remote.acknowledge(a.GetSecret(), sequencer, a.GetNumbering(), a.GetThrough()); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &composepb.Unit{}, nil
}

// Blocks returns up to count canonical blocks from from_hash down, newest
// first; at most maxBlocksPerReply, MaxComposers reads at once.
func (s *Server) Blocks(ctx context.Context, r *composepb.BlocksRequest) (*composepb.BlocksReply, error) {
	var from common.Hash
	if err := fixed("from_hash", r.GetFromHash(), from[:]); err != nil {
		return nil, err
	}
	switch {
	case r.Count == nil:
		return nil, status.Error(codes.InvalidArgument, "count is missing")
	case r.GetCount() == 0:
		return nil, status.Error(codes.InvalidArgument, "count is 0")
	}
	select {
	case s.reads <- struct{}{}:
		defer func() { <-s.reads }()
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "%d Blocks reads are running; ask again", MaxComposers)
	}
	blocks, err := s.blocksBack(ctx, from, min(r.GetCount(), maxBlocksPerReply))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("[eez] blocks served to a composer", "event", "eez.sequencer.composer.blocks_served", "from", from, "count", r.GetCount(), "served", len(blocks))
	return &composepb.BlocksReply{Blocks: blocks}, nil
}

// blocksBack returns up to count canonical blocks from from down by hash,
// newest first, as consensus RLP; fewer where the walk leaves the canonical
// chain or the message cap ends it.
func (s *Server) blocksBack(ctx context.Context, from common.Hash, count uint64) ([][]byte, error) {
	var blocks [][]byte
	size, hash := 0, from
	for uint64(len(blocks)) < count {
		b, err := s.blocks.CanonicalBlock(ctx, hash)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "reading block %x: %v", hash, err)
		}
		if b == nil {
			break
		}
		enc, err := rlp.EncodeToBytes(b)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "encoding block %x: %v", hash, err)
		}
		if size += len(enc) + blockFieldOverhead; size > MaxMessageBytes {
			if len(blocks) == 0 {
				return nil, status.Errorf(codes.ResourceExhausted, "block %x alone is %d bytes, above the %d-byte message cap", hash, len(enc), MaxMessageBytes)
			}
			break
		}
		blocks, hash = append(blocks, enc), b.ParentHash()
	}
	return blocks, nil
}

// writer writes one subscription: the welcome, then the newest signed head
// each time it changes, the outcome and dispose frames, and each ticket
// after the head of its parent and the frames pushed before it. It reads the
// head, or the time a ticket has left, when it queues the frame: a ticket
// waiting unread in the queue states the time left when it was queued. A
// ticket whose parent's head has not gone out by its deadline, or that a
// newer ticket replaces, is dropped, logged. A queue full for sendWait ends
// the subscription.
type writer struct {
	server *Server
	stream grpc.ServerStreamingServer[composepb.Frame]
	joined joined
	remote string
	// frames is the subscriber's queue, which send drains; failed takes its
	// send error.
	frames chan *composepb.Frame
	failed chan error
	// lastHead is the block of the last head sent; signed closes at the
	// next head signed.
	lastHead *common.Hash
	signed   <-chan struct{}
	// pushed closes at the next frame pushed; sentThrough is the last
	// outcome or dispose frame sent.
	pushed      <-chan struct{}
	sentThrough uint64
	// waiting is a ticket whose parent's head has not been sent yet.
	waiting *ticketOut
	// ended: the subscriber closed the subscription.
	ended bool
}

// run writes the subscription until it ends, and returns how it ended.
func (w *writer) run(welcome *composepb.Frame) error {
	done := make(chan struct{})
	defer close(done)
	go w.send(done)
	if err := w.queue(welcome); err != nil {
		return err
	}
	headChanged := true
	for {
		if headChanged {
			if err := w.sendHead(); err != nil {
				return err
			}
		}
		if err := w.sendFrames(); err != nil {
			return err
		}
		if out := w.waiting; out != nil && w.lastHead != nil && common.BytesToHash(out.ticket.GetParent().GetHash()) == *w.lastHead {
			w.waiting = nil
			if err := w.sendTicket(*out); err != nil {
				return err
			}
		}
		headChanged = false
		var withhold <-chan time.Time
		var timer *time.Timer
		if w.waiting != nil {
			timer = time.NewTimer(time.Until(w.waiting.deadline))
			withhold = timer.C
		}
		err := w.wait(withhold, &headChanged)
		if timer != nil {
			timer.Stop()
		}
		if err != nil || w.ended {
			return err
		}
	}
}

// wait waits for the next thing to write: a head, a ticket, a frame, the
// withholding of the waiting ticket at withhold, or the subscription's end,
// which sets w.ended.
func (w *writer) wait(withhold <-chan time.Time, headChanged *bool) error {
	ctx := w.stream.Context()
	select {
	case <-w.signed:
		*headChanged = true
	case out := <-w.joined.tickets:
		if w.waiting != nil {
			w.withheld(*w.waiting)
		}
		w.waiting = &out
	case <-withhold:
		w.withheld(*w.waiting)
		w.waiting = nil
	case <-w.pushed:
	case reason := <-w.joined.ended:
		return status.Error(codes.Aborted, reason)
	case err := <-w.failed:
		w.disconnected()
		return err
	case <-ctx.Done():
		w.disconnected()
		w.ended = true
	}
	return nil
}

// send hands the queued frames to the stream until done or a send fails.
func (w *writer) send(done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		case f := <-w.frames:
			if err := w.stream.Send(f); err != nil {
				w.failed <- err
				return
			}
		}
	}
}

// queue queues f for the subscriber once there is room, waiting at most
// sendWait; an error once the subscription is over.
func (w *writer) queue(f *composepb.Frame) error {
	timer := time.NewTimer(sendWait)
	defer timer.Stop()
	select {
	case w.frames <- f:
		return nil
	case reason := <-w.joined.ended:
		return status.Error(codes.Aborted, reason)
	case err := <-w.failed:
		w.disconnected()
		return err
	case <-w.stream.Context().Done():
		w.disconnected()
		return w.stream.Context().Err()
	case <-timer.C:
		w.server.logger.Warn("[eez] composer's queue stayed full; its subscription ended", "event", "eez.sequencer.composer.dropped_slow",
			"remote", w.remote, "queue", subscriberQueue, "waitMs", sendWait.Milliseconds())
		reason := fmt.Sprintf("this subscription's queue of %d frames stayed full for %d ms; subscribe again", subscriberQueue, sendWait.Milliseconds())
		w.server.remote.endSubscription(w.joined.id, reason)
		return status.Error(codes.Aborted, reason)
	}
}

// sendHead queues the newest signed head, if one is newer than the last sent.
func (w *writer) sendHead() error {
	e, ok, signed := w.server.heads.Watch()
	w.signed = signed
	if !ok || (w.lastHead != nil && *w.lastHead == e.Head.BlockHash) {
		return nil
	}
	enc, err := seqsig.Encode(e)
	if err != nil {
		w.server.logger.Warn("[eez] signed head not sent to a composer", "event", "eez.sequencer.composer.head_skipped",
			"remote", w.remote, "number", e.Head.Number, "err", err)
		return nil
	}
	if err := w.queue(&composepb.Frame{RollupId: &w.server.config.RollupID, Kind: &composepb.Frame_Head{Head: enc}}); err != nil {
		return err
	}
	hash := e.Head.BlockHash
	w.lastHead = &hash
	return nil
}

// sendFrames queues the outcome and dispose frames not sent yet; an error
// once the subscription is over or replaced.
func (w *writer) sendFrames() error {
	w.pushed = w.server.remote.pushedChan()
	frames, ok := w.server.remote.framesAfter(w.joined.id, w.sentThrough)
	if !ok {
		// Ended by a newer subscription or a refusal, which logged it.
		select {
		case reason := <-w.joined.ended:
			return status.Error(codes.Aborted, reason)
		default:
			return status.Error(codes.Aborted, "the composer's subscription ended")
		}
	}
	for _, f := range frames {
		if err := w.queue(f); err != nil {
			return err
		}
		w.sentThrough = f.GetSeq()
	}
	return nil
}

// sendTicket queues out's ticket with the time left to its deadline, or
// withholds it once that has passed.
func (w *writer) sendTicket(out ticketOut) error {
	left := time.Until(out.deadline)
	if left <= 0 {
		w.withheld(out)
		return nil
	}
	t := proto.Clone(out.ticket).(*composepb.Ticket)
	ms := uint64(left.Milliseconds())
	t.TimeLeftMs = &ms
	return w.queue(&composepb.Frame{RollupId: &w.server.config.RollupID, Kind: &composepb.Frame_Ticket{Ticket: t}})
}

// withheld logs out's ticket, dropped unsent: the head of its parent had not
// gone out by its deadline, or a newer ticket came first. One replaced
// before its deadline after it closed is not logged.
func (w *writer) withheld(out ticketOut) {
	t := out.ticket
	if time.Now().Before(out.deadline) && !w.server.remote.isOpen(t.GetId()) {
		return
	}
	var last any = "none"
	if w.lastHead != nil {
		last = *w.lastHead
	}
	w.server.logger.Warn("[eez] ticket not sent to a composer: the head of its parent had not gone out by its deadline, or before the next ticket",
		"event", "eez.sequencer.composer.ticket_withheld", "remote", w.remote, "ticket", t.GetId(),
		"parent", t.GetParent().GetNumber(), "parentHash", common.BytesToHash(t.GetParent().GetHash()), "lastHead", last)
}

// disconnected logs a subscription the subscriber closed.
func (w *writer) disconnected() {
	if w.server.remote.isCurrent(w.joined.id) {
		w.server.logger.Warn("[eez] composer closed its subscription", "event", "eez.sequencer.composer.disconnected", "remote", w.remote)
	}
}
