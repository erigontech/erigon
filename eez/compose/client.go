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
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/execution/types"
)

const (
	// reconnectMin is the wait before the first resubscription; it doubles
	// up to reconnectMax and starts over after a welcomed subscription.
	reconnectMin = 250 * time.Millisecond
	reconnectMax = 5 * time.Second
	// submitTimeout bounds a Submit or an Acknowledge call, blocksTimeout a
	// Blocks call.
	submitTimeout = 2 * time.Second
	blocksTimeout = 5 * time.Second
	// builtBlocks bounds the blocks this process built that Blocks serves
	// from memory.
	builtBlocks = 16
)

// ErrRefused reports a sequencer that refused this composer: for its
// config, for frames it left unacknowledged, or with a welcome of another
// version, rollup or signer. No retry fixes it.
var ErrRefused = errors.New("the sequencer refused this composer")

// FrameNumber is an outcome or dispose frame's place in the numbering of
// the sequencer process that sent it.
type FrameNumber struct {
	Sequencer Instance
	Numbering uint64
	Seq       uint64
}

// Request is an outcome or dispose frame for the producer, or what it must
// know of their numbering, in the order the client took them. Exactly one of
// Outcome, Dispose, Resent and Restarted is set.
type Request struct {
	Frame   FrameNumber
	Outcome *composepb.Outcome
	Dispose *composepb.Dispose
	// Resent is a frame taken before, sent again: it is acknowledged again
	// once applied.
	Resent bool
	// Restarted says why nothing the sequencer sends from now on says what
	// became of what this process holds in flight: another sequencer process
	// took the place of the last one, or the same one numbers this process's
	// frames afresh.
	Restarted string
}

// framePosition is how far the client got in one sequencer process's
// numbering of this process's frames.
type framePosition struct {
	// sequencer is zero before the first welcome: instances are hashes.
	sequencer Instance
	numbering uint64
	// through is the last sequence number taken.
	through uint64
}

// follow takes the frames sequencer numbers in numbering, counting from 1
// unless they are the numbering taken last, and returns why the producer
// must drop what it holds in flight, empty when it need not.
func (p *framePosition) follow(sequencer Instance, numbering uint64) string {
	var reason string
	switch {
	case p.sequencer == Instance{}:
	case p.sequencer != sequencer:
		reason = fmt.Sprintf("sequencer process %s took the place of %s", sequencer, p.sequencer)
	case p.numbering != numbering:
		reason = fmt.Sprintf("sequencer process %s numbers this process's frames afresh in numbering %d; frames of numbering %d after %d are lost",
			sequencer, numbering, p.numbering, p.through)
	default:
		return ""
	}
	*p = framePosition{sequencer: sequencer, numbering: numbering}
	return reason
}

// Client is a composer process's side of compose.v1. Follow takes the
// sequencer's signed heads, tickets and frames; Submit answers a ticket,
// Acknowledge the frames applied, and Blocks reads the blocks under a head.
type Client struct {
	target    string
	conn      *grpc.ClientConn
	rpc       composepb.ComposeClient
	config    Config
	sequencer common.Address
	domain    seqsig.Domain
	// secret proves this process's session; neither side logs it.
	secret   []byte
	instance Instance
	name     string
	logger   log.Logger
	// welcomed reports a subscription the sequencer welcomed and that has
	// not ended.
	welcomed atomic.Bool

	// built are the blocks this process built that the sequencer accepted,
	// oldest first: a signed head naming one needs no request.
	mu    sync.Mutex
	built []*types.Block
}

// NewClient returns a client of the sequencer at url, http://host:port, or
// https://host:port reached under tlsConfig, whose heads sequencer signs
// under domain, subscribing as config with name, empty for the sequencer to
// name it after its instance. It connects on first use.
func NewClient(url string, tlsConfig *tls.Config, config Config, sequencer common.Address, domain seqsig.Domain, name string, logger log.Logger) (*Client, error) {
	target, secure, err := prove.Target(url)
	if err != nil {
		return nil, err
	}
	creds := insecure.NewCredentials()
	switch {
	case secure != (tlsConfig != nil):
		return nil, fmt.Errorf("sequencer %s: an https sequencer takes mutual TLS, an http one plaintext", target)
	case secure:
		creds = credentials.NewTLS(tlsConfig)
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMessageBytes), grpc.MaxCallRecvMsgSize(MaxMessageBytes)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveInterval, Timeout: keepaliveTimeout, PermitWithoutStream: true}),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: grpcbackoff.Config{BaseDelay: reconnectMin, Multiplier: 2, Jitter: 0.2, MaxDelay: reconnectMax}}))
	if err != nil {
		return nil, fmt.Errorf("sequencer %s: %w", target, err)
	}
	secret := make([]byte, length.Hash)
	if _, err := rand.Read(secret); err != nil {
		conn.Close()
		return nil, err
	}
	return &Client{
		target: target, conn: conn, rpc: composepb.NewComposeClient(conn), config: config, sequencer: sequencer, domain: domain,
		secret: secret, instance: InstanceOf(secret), name: name, logger: logger,
	}, nil
}

// Instance is this composer process as the sequencer knows it.
func (c *Client) Instance() Instance { return c.instance }

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Follow feeds the sequencer's verified heads to heads, its tickets to
// newest, each in place of the one not taken, and its outcome and dispose
// frames to requests, each once, and subscribes again after every lost
// subscription. It returns once ctx ends, and ErrRefused once the sequencer
// refuses this composer.
func (c *Client) Follow(ctx context.Context, heads chan<- *seqsig.VerifiedHead, requests chan<- Request, newest *NewestTicket) error {
	var position framePosition
	retry := reconnectMin
	for {
		err := c.subscribe(ctx, heads, requests, newest, &position)
		welcomed := c.welcomed.Swap(false)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrRefused) {
			c.logger.Error("[eez] the sequencer refused this composer", "event", "eez.composer.sequencer.refused", "target", c.target, "err", err)
			return err
		}
		if welcomed {
			retry = reconnectMin
		}
		c.logger.Warn("[eez] no subscription to the sequencer, retrying", "event", "eez.composer.sequencer.disconnected",
			"target", c.target, "err", err, "retryIn", retry)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retry):
		}
		retry = min(2*retry, reconnectMax)
		// A connection in its own backoff fails the next subscription without
		// dialling: this retry schedule is the link's.
		c.conn.ResetConnectBackoff()
	}
}

// subscribe runs one subscription, from the welcome until it ends, and
// returns why it ended; welcomed is set while it is past the welcome.
func (c *Client) subscribe(ctx context.Context, heads chan<- *seqsig.VerifiedHead, requests chan<- Request, newest *NewestTicket, position *framePosition) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := c.config.Request(c.secret)
	r.Name = c.name
	stream, err := c.rpc.Subscribe(ctx, r)
	if err != nil {
		return refusedErr(err)
	}
	first, err := stream.Recv()
	if err != nil {
		return refusedErr(err)
	}
	sequencer, numbering, err := c.checkWelcome(first)
	if err != nil {
		return err
	}
	if reason := position.follow(sequencer, numbering); reason != "" {
		if !send(ctx, requests, Request{Restarted: reason}) {
			return ctx.Err()
		}
	}
	c.welcomed.Store(true)
	c.logger.Info("[eez] subscribed to the sequencer's signed heads", "event", "eez.composer.sequencer.connected",
		"target", c.target, "sequencer", c.sequencer, "instance", c.instance, "numbering", numbering)
	for {
		f, err := stream.Recv()
		if err != nil {
			return refusedErr(err)
		}
		if f.GetRollupId() != c.config.RollupID {
			return fmt.Errorf("a frame for rollup %d", f.GetRollupId())
		}
		switch k := f.GetKind().(type) {
		case *composepb.Frame_Head:
			c.head(k.Head, heads)
		case *composepb.Frame_Ticket:
			c.handOver(sequencer, k.Ticket, newest)
		case *composepb.Frame_Outcome, *composepb.Frame_Dispose:
			if err := c.take(ctx, f, position, requests); err != nil {
				return err
			}
		case *composepb.Frame_Welcome:
			return errors.New("a second welcome")
		default:
			return errors.New("a frame without a kind")
		}
	}
}

// refusedErr marks a FAILED_PRECONDITION status, which no retry fixes, as
// ErrRefused.
func refusedErr(err error) error {
	if status.Code(err) == codes.FailedPrecondition {
		return fmt.Errorf("%w: %s", ErrRefused, status.Convert(err).Message())
	}
	return err
}

// checkWelcome returns the sequencer process and frame numbering f
// welcomes this composer with; ErrRefused for another version, rollup or
// signer.
func (c *Client) checkWelcome(f *composepb.Frame) (Instance, uint64, error) {
	w := f.GetWelcome()
	if w == nil {
		return Instance{}, 0, errors.New("the first frame is not a welcome")
	}
	var instance Instance
	var sequencer common.Address
	switch {
	case f.RollupId == nil || w.Version == nil || w.Numbering == nil:
		return Instance{}, 0, errors.New("malformed welcome: rollup_id, version or numbering is missing")
	case len(w.GetInstance()) != len(instance) || len(w.GetSequencer()) != len(sequencer):
		return Instance{}, 0, errors.New("malformed welcome: instance or sequencer is not of its length")
	}
	copy(instance[:], w.GetInstance())
	copy(sequencer[:], w.GetSequencer())
	if m := mismatches(
		mismatch("version", uint32(Version), w.GetVersion()),
		mismatch("rollup_id", c.config.RollupID, f.GetRollupId()),
		mismatch("sequencer", c.sequencer, sequencer),
	); len(m) > 0 {
		return Instance{}, 0, fmt.Errorf("%w: welcomed with %s", ErrRefused, Describe(m))
	}
	return instance, w.GetNumbering(), nil
}

// head hands enc, a signed head, to heads once verified; a full queue drops
// it, logged. The follower's tracker drops duplicate, stale and future heads,
// so one dropped here is handed over when the sequencer sends it again.
func (c *Client) head(enc []byte, heads chan<- *seqsig.VerifiedHead) {
	e, err := seqsig.Decode(enc)
	var h *seqsig.VerifiedHead
	if err == nil {
		h, err = e.Verify(c.domain, c.sequencer)
	}
	if err != nil {
		c.logger.Warn("[eez] signed head rejected", "event", "eez.composer.sequencer.head_rejected", "target", c.target, "err", err)
		return
	}
	select {
	case heads <- h:
	default:
		c.logger.Warn("[eez] the follower's head queue is full, head dropped", "event", "eez.composer.sequencer.head_dropped",
			"number", h.Head.Number, "counter", h.Head.Counter)
	}
}

// handOver puts t, a ticket of sequencer process sequencer received now,
// in newest, logging the ticket it supersedes; a malformed one is dropped,
// logged.
func (c *Client) handOver(sequencer Instance, t *composepb.Ticket, newest *NewestTicket) {
	received := time.Now()
	if t.Id == nil || t.TimeLeftMs == nil || t.Timestamp == nil || len(t.GetParent().GetHash()) != length.Hash || t.GetKind() == nil {
		c.logger.Warn("[eez] malformed ticket dropped", "event", "eez.composer.ticket.malformed", "target", c.target, "id", t.GetId())
		return
	}
	in := &ticketIn{Ticket: t, Sequencer: sequencer, Deadline: received.Add(time.Duration(t.GetTimeLeftMs()) * time.Millisecond)}
	if old := newest.put(in); old != nil {
		superseded(c.logger, old, t.GetId())
	}
}

// take passes an outcome or dispose frame f on once: a frame sent again is
// skipped, passed on to be acknowledged again when it is the last one taken;
// a gap ends the subscription so that the sequencer sends what is missing.
// A malformed frame is skipped, logged.
func (c *Client) take(ctx context.Context, f *composepb.Frame, position *framePosition, requests chan<- Request) error {
	seq := f.GetSeq()
	if seq == 0 {
		return fmt.Errorf("an outcome or dispose frame numbered %v, not from 1", f.Seq)
	}
	n := FrameNumber{Sequencer: position.sequencer, Numbering: position.numbering, Seq: seq}
	switch {
	case seq <= position.through:
		if seq == position.through && !send(ctx, requests, Request{Frame: n, Resent: true}) {
			return ctx.Err()
		}
		return nil
	case seq != position.through+1:
		c.logger.Error("[eez] frames missing, subscribing again", "event", "eez.composer.sequencer.frames_missing", "seq", seq, "through", position.through)
		return fmt.Errorf("frame %d arrived after %d", seq, position.through)
	}
	r := Request{Frame: n, Outcome: f.GetOutcome(), Dispose: f.GetDispose()}
	if err := wellFormed(r); err != nil {
		c.logger.Error("[eez] malformed frame skipped", "event", "eez.composer.sequencer.frame_malformed", "seq", seq, "err", err)
		position.through = seq
		return nil
	}
	if !send(ctx, requests, r) {
		return ctx.Err()
	}
	position.through = seq
	return nil
}

// wellFormed reports why r's outcome or dispose frame is malformed: a field
// missing, or a hash not 32 bytes, which the held pool would pad into
// another.
func wellFormed(r Request) error {
	isHash := func(b []byte) bool { return len(b) == length.Hash }
	if o := r.Outcome; o != nil {
		switch {
		case o.TicketId == nil || o.GetBlock() == nil || o.GetKind() == nil:
			return errors.New("an outcome without its ticket, block or kind")
		case !isHash(o.GetBlock().GetHash()):
			return errors.New("an outcome's block hash is not 32 bytes")
		}
		switch k := o.GetKind().(type) {
		case *composepb.Outcome_Staged:
			if !isHash(k.Staged) {
				return errors.New("a staged batch id is not 32 bytes")
			}
		case *composepb.Outcome_Rejected:
			if c := k.Rejected.GetCulprit(); len(c) > 0 && !isHash(c) {
				return errors.New("a culprit is not 32 bytes")
			}
		}
	}
	for _, b := range r.Dispose.GetDispositions() {
		if !isHash(b.GetBatchId()) {
			return errors.New("a disposed batch id is not 32 bytes")
		}
		for _, tx := range b.GetTxs() {
			if !isHash(tx.GetHash()) {
				return errors.New("a disposed transaction hash is not 32 bytes")
			}
		}
	}
	return nil
}

// send sends r on requests unless ctx ends first.
func send(ctx context.Context, requests chan<- Request, r Request) bool {
	select {
	case requests <- r:
		return true
	case <-ctx.Done():
		return false
	}
}

// Submit answers a ticket with this process's secret.
func (c *Client) Submit(ctx context.Context, a *composepb.Answer) (*composepb.SubmitReply, error) {
	a.Secret = c.secret
	ctx, cancel := context.WithTimeout(ctx, submitTimeout)
	defer cancel()
	return c.rpc.Submit(ctx, a)
}

// Acknowledge acknowledges every frame through n. A failed call is logged;
// the next acknowledgement covers it.
func (c *Client) Acknowledge(ctx context.Context, n FrameNumber) {
	ctx, cancel := context.WithTimeout(ctx, submitTimeout)
	defer cancel()
	_, err := c.rpc.Acknowledge(ctx, &composepb.Acknowledgement{Through: &n.Seq, SequencerInstance: n.Sequencer[:], Numbering: &n.Numbering, Secret: c.secret})
	if err != nil {
		c.logger.Warn("[eez] frame not acknowledged", "event", "eez.composer.sequencer.acknowledge_failed", "target", c.target, "seq", n.Seq, "err", err)
	}
}

// Peers counts the sequencer as the one peer while subscribed to it.
func (c *Client) Peers() uint64 {
	if c.welcomed.Load() {
		return 1
	}
	return 0
}

// Remember keeps b, a block this process built and the sequencer accepted,
// for Blocks to serve when a signed head names it.
func (c *Client) Remember(b *types.Block) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.built) == builtBlocks {
		c.built = slices.Delete(c.built, 0, 1)
	}
	c.built = append(c.built, b)
}

// remembered returns the block with hash this process built, nil for none.
func (c *Client) remembered(hash common.Hash) *types.Block {
	c.mu.Lock()
	defer c.mu.Unlock()
	if i := slices.IndexFunc(c.built, func(b *types.Block) bool { return b.Hash() == hash }); i >= 0 {
		return c.built[i]
	}
	return nil
}

// Blocks returns up to count blocks from from down through parent hashes,
// newest first: those this process built from memory, the rest as the
// sequencer serves them.
func (c *Client) Blocks(ctx context.Context, from common.Hash, count uint64) ([]*types.Block, error) {
	var blocks []*types.Block
	for b := c.remembered(from); b != nil && uint64(len(blocks)) < count; b = c.remembered(from) {
		blocks, from = append(blocks, b), b.ParentHash()
	}
	if len(blocks) > 0 {
		return blocks, nil
	}
	ctx, cancel := context.WithTimeout(ctx, blocksTimeout)
	defer cancel()
	r, err := c.rpc.Blocks(ctx, &composepb.BlocksRequest{FromHash: from[:], Count: &count})
	if err != nil {
		return nil, fmt.Errorf("%s: Blocks: %w", c.target, err)
	}
	blocks = make([]*types.Block, 0, len(r.GetBlocks()))
	want := from
	for _, enc := range r.GetBlocks() {
		b, err := seqsig.DecodeBlock(enc)
		if err != nil {
			return nil, fmt.Errorf("%s: block where %x was expected: %w", c.target, want, err)
		}
		if b.Hash() != want {
			return nil, fmt.Errorf("%s: asked for block %x, got %x", c.target, want, b.Hash())
		}
		blocks, want = append(blocks, b), b.ParentHash()
	}
	return blocks, nil
}
