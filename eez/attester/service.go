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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime/debug"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/prove/provepb"
	eezrules "github.com/erigontech/erigon/eez/rules"
	"github.com/erigontech/erigon/execution/chain"
)

// Limits bound a session (proof-signer SPEC §3.1, §4.1) and the sessions an
// attester holds (control-RPC SPEC §5).
type Limits struct {
	// Blocks, Bytes and WitnessItems bound a session's unproved blocks and,
	// apart, those of its last proof. WitnessItems also bounds the trie
	// nodes a block's execution decodes.
	Blocks, Bytes, WitnessItems uint64
	// Sessions bounds the sessions held, bound to a stream or retained, and
	// SessionsSize the bytes of their blocks; Retain is how long one is
	// retained after its stream ends.
	Sessions     int
	SessionsSize uint64
	Retain       time.Duration
	// Workers bounds the blocks executing at once.
	Workers int
	// Idle bounds each wait for the client, to send a frame or to take a
	// reply. Request bounds each block's validation and each finalization:
	// late work is not interrupted, its result is dropped. A session must
	// advance, by its binding or a newly validated block, within Idle and
	// its slowest operation since.
	Idle, Request time.Duration
}

// DefaultLimits are the proof-signer SPEC's defaults, with control-RPC
// SPEC §5's workers. SessionsSize holds Sessions sessions of two windows of
// Bytes each.
var DefaultLimits = Limits{Blocks: 512, Bytes: 512 << 20, WitnessItems: 1_000_000, Sessions: 4, SessionsSize: 4 << 30, Retain: 10 * time.Minute, Workers: 4, Idle: 120 * time.Second, Request: 600 * time.Second}

// maxRequestMessage caps a decoded request whatever Bytes allows, maxReply a
// reply (proof-signer SPEC §4.1), well within the composer's 64 KiB frames
// (control-RPC SPEC).
const (
	maxRequestMessage = 256 << 20
	maxReply          = 1024
	maxMessage        = 256
)

// maxCalldata caps a settlement's calldata, which takes many times its size
// to decode. An L1 transaction pays at least 10 gas a calldata byte
// (EIP-7623): no block of 160M gas holds more.
const maxCalldata = 16 << 20

const l1ChainIDTimeout = 10 * time.Second

// Config is what an attester attests under.
type Config struct {
	// Chain is the L2's chain configuration, whose l2 section names the
	// rollup and its rule set.
	Chain       *chain.Config
	ProofSystem common.Address
	// VKey is the proof system's verification key in the rollup manager.
	VKey     common.Hash
	Key      *ecdsa.PrivateKey
	Attester common.Address
	// Shadow validates and logs the windows without a key: no Finalize gets
	// a proof. The manager need not register the proof system, but a
	// composer may send windows to the registered ones only.
	Shadow bool
	// L1 shows the block the registry settled the rollup at.
	L1     L1
	Limits Limits
	Logger log.Logger
}

// Service runs the sessions an Endpoint admits, each bound to a stream at a
// time, its blocks executed in order, and retained between streams for
// Resume (control-RPC SPEC §1, §4).
type Service struct {
	profile  profile
	replayer replayer
	l1       provenance
	// signer is nil in shadow mode.
	signer  *signer
	limits  Limits
	logger  log.Logger
	metrics *attesterMetrics
	// workers holds a slot per block executing.
	workers chan struct{}
	// mu guards sessions and the state of each.
	mu       sync.Mutex
	sessions map[common.Hash]*session
}

// New returns the attester service of cfg, whose L1 must be the rollup's.
func New(ctx context.Context, cfg Config) (*Service, error) {
	switch {
	case cfg.Chain == nil || cfg.Chain.ChainID == nil || cfg.Chain.L2 == nil:
		return nil, errors.New("attester: no L2 chain configuration")
	case cfg.L1 == nil:
		return nil, errors.New("attester: no L1 to check a window's parent against")
	case cfg.ProofSystem == (common.Address{}) || cfg.VKey == (common.Hash{}):
		return nil, errors.New("attester: proof system and verification key must be nonzero")
	case cfg.Limits.Blocks == 0 || cfg.Limits.Bytes == 0 || cfg.Limits.WitnessItems == 0 || cfg.Limits.Sessions <= 0 || cfg.Limits.SessionsSize == 0 || cfg.Limits.Retain <= 0 ||
		cfg.Limits.Workers <= 0 || cfg.Limits.Idle <= 0 || cfg.Limits.Request <= 0:
		return nil, errors.New("attester: every limit must be nonzero")
	}
	var err error
	// The gates recognize rollup0's system transactions and EEZL2 only:
	// another rule set's effects could go unchecked.
	section, ok := cfg.Chain.L2.(*config.L2Config)
	if !ok || section.RuleSet() != config.Rollup0 {
		return nil, errors.New("attester: only the rollup0 rule set is supported")
	}
	var sg *signer
	if cfg.Shadow {
		if cfg.Key != nil || cfg.Attester != (common.Address{}) {
			return nil, errors.New("attester: a shadow attester has no key and no address")
		}
	} else if sg, err = newSigner(cfg.Key, cfg.Attester); err != nil {
		return nil, fmt.Errorf("attester: %w", err)
	}
	engine, err := eezrules.New(cfg.Chain)
	if err != nil {
		return nil, fmt.Errorf("attester: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, l1ChainIDTimeout)
	defer cancel()
	switch id, err := cfg.L1.ChainID(ctx); {
	case err != nil:
		return nil, fmt.Errorf("attester: L1 chain id: %w", err)
	case id != section.L1ChainID:
		return nil, fmt.Errorf("attester: the L1 node is of chain %d, not the L1 %d", id, section.L1ChainID)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Root()
	}
	return &Service{
		profile:  profile{rollupID: section.RollupID, proofSystem: cfg.ProofSystem, vkey: cfg.VKey, chainID: cfg.Chain.ChainID.Uint64()},
		replayer: replayer{config: cfg.Chain, engine: engine, maxNodes: int(min(cfg.Limits.WitnessItems, math.MaxInt))},
		l1:       provenance{l1: cfg.L1, registry: section.Registry},
		signer:   sg,
		limits:   cfg.Limits,
		logger:   logger,
		metrics:  loadMetrics(),
		workers:  make(chan struct{}, cfg.Limits.Workers),
		sessions: map[common.Hash]*session{},
	}, nil
}

type received struct {
	frame *provepb.ClientFrame
	err   error
}

// run serves a stream of client, bound to a session by its Begin or
// Resume, until a Proof ends it.
func (s *Service) run(ctx context.Context, stream provepb.Prover_ProveStreamServer, client *admitted) (err error) {
	defer func() {
		if p := recover(); p != nil {
			rejections(codes.Internal).Inc()
			s.logger.Error("[eez] attester panicked", "event", "eez.proof_signer.panicked", "client", client.name(), "panic", p, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal error")
		}
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	frames := make(chan received)
	go func() {
		for {
			f, err := stream.Recv()
			select {
			case frames <- received{f, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	a := &attachment{svc: s, client: client}
	defer a.detach()
	// A stream must advance, by its binding or a newly validated block,
	// within Idle and its slowest operation since: refused frames cannot keep
	// it open, and a late refusal leaves time for its retry.
	advanced, slowest := time.Now(), time.Duration(0)
	idle := time.NewTimer(s.limits.Idle)
	defer idle.Stop()
	for {
		wait := min(s.limits.Idle, time.Until(advanced.Add(s.limits.Idle+slowest)))
		if wait <= 0 {
			return status.Error(codes.DeadlineExceeded, "stream idle")
		}
		idle.Reset(wait)
		select {
		case <-ctx.Done():
			return ended(ctx)
		case <-idle.C:
			return status.Error(codes.DeadlineExceeded, "stream idle")
		case r := <-frames:
			if errors.Is(r.err, io.EOF) {
				return nil
			}
			if r.err != nil {
				return r.err
			}
			opCtx, cancelOp := context.WithTimeout(ctx, s.limits.Request)
			progress, start := a.progress, time.Now()
			reply, done := a.handle(opCtx, r.frame)
			cancelOp()
			if a.progress > progress {
				advanced, slowest = time.Now(), 0
			} else {
				slowest = max(slowest, time.Since(start))
			}
			// A ban during the operation takes its reply back.
			if ctx.Err() != nil {
				return ended(ctx)
			}
			if err := s.send(ctx, stream, reply); err != nil {
				return err
			}
			if done {
				return nil
			}
		}
	}
}

// send bounds stream.Send, which waits for a client that does not read;
// returning from the handler releases it.
func (s *Service) send(ctx context.Context, stream provepb.Prover_ProveStreamServer, reply *provepb.ServerFrame) error {
	sent := make(chan error, 1)
	go func() { sent <- stream.Send(reply) }()
	late := time.NewTimer(s.limits.Idle)
	defer late.Stop()
	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		return ended(ctx)
	case <-late.C:
		return status.Error(codes.DeadlineExceeded, "replies are not read")
	}
}

// ended is the status a stream whose ctx ended ends with.
func ended(ctx context.Context) error {
	if cause, ok := status.FromError(context.Cause(ctx)); ok {
		return cause.Err()
	}
	return status.FromContextError(ctx.Err()).Err()
}

// attachment is a stream's binding to a session: the session it began or
// resumed, at the epoch its frames carry. Another stream's Resume fences
// it: the session no longer answers it (control-RPC SPEC §4).
type attachment struct {
	svc    *Service
	client *admitted
	sess   *session
	epoch  uint64
	// progress counts the stream's bindings and newly validated blocks.
	progress int
}

// locked runs fn with s.mu held, released however fn ends: run recovers a
// stream's panic, which must leave the lock to the other streams.
func (s *Service) locked(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

// bound runs fn locked, unless another stream fenced the stream's binding.
func (a *attachment) bound(fn func() error) (err error) {
	a.svc.locked(func() {
		if a.sess.live != a {
			err = fenced()
			return
		}
		err = fn()
	})
	return err
}

// current refuses the operations of a binding another stream fenced.
func (a *attachment) current() error { return a.bound(func() error { return nil }) }

// detach retains the session of a stream that ends bound to it.
func (a *attachment) detach() {
	if a.sess == nil {
		return
	}
	a.svc.locked(func() {
		if a.sess.live == a {
			a.svc.retain(a.sess)
		}
	})
}

// handle answers f, ctx being the operation's; done ends the stream.
func (a *attachment) handle(ctx context.Context, f *provepb.ClientFrame) (*provepb.ServerFrame, bool) {
	const notSupported = "operation not supported"
	if f.GetKind() == nil {
		// Refused ahead of the session checks: an operation newer than this
		// build decodes into unknown fields, and its session rules are unknown.
		// Without unknown fields the frame carries no operation: malformed.
		var err error
		if len(f.ProtoReflect().GetUnknown()) > 0 {
			err = unsupported(notSupported)
		} else {
			err = &refusal{code: codes.Unimplemented, err: errors.New("frame without an operation"), malformed: true}
		}
		return a.reject(f, a.owns(f), err), false
	}
	if a.sess == nil {
		switch f.GetKind().(type) {
		case *provepb.ClientFrame_Begin:
			return a.begin(f, f.GetBegin()), false
		case *provepb.ClientFrame_Resume:
			return a.resume(f), false
		}
		return a.reject(f, false, foreign(f, "the first frame must be Begin or Resume")), false
	}
	if f.GetBegin() != nil || f.GetResume() != nil {
		return a.reject(f, false, malformed("the stream already has a session")), false
	}
	if !a.owns(f) {
		return a.reject(f, false, foreign(f, "not this stream's session")), false
	}
	if err := a.current(); err != nil {
		return a.reject(f, false, err), false
	}
	switch k := f.GetKind().(type) {
	case *provepb.ClientFrame_Block:
		return a.block(ctx, f, k.Block), false
	case *provepb.ClientFrame_Finalize:
		return a.finalize(ctx, f, k.Finalize)
	case *provepb.ClientFrame_Rewind:
		return a.rewind(f, k.Rewind), false
	case *provepb.ClientFrame_Cancel:
		return a.cancel(f)
	default:
		return a.reject(f, true, unsupported(notSupported)), false
	}
}

// owns reports whether f names the stream's binding.
func (a *attachment) owns(f *provepb.ClientFrame) bool {
	return a.sess != nil && bytes.Equal(f.GetSessionId(), a.sess.id[:]) && f.GetEpoch() == a.epoch
}

// foreign refuses f, an operation outside the stream's session:
// PERMISSION_DENIED, but INVALID_ARGUMENT for a session id not of 32 bytes.
func foreign(f *provepb.ClientFrame, what string) error {
	if len(f.GetSessionId()) != length.Hash {
		return malformed("%s", what)
	}
	return &refusal{code: codes.PermissionDenied, err: errors.New(what), malformed: true}
}

// fenced refuses an operation of a binding another stream fenced, which a
// composer may have pipelined before it resumed the session elsewhere.
func fenced() error { return expect(codes.Aborted, "the session is bound to another stream") }

func (a *attachment) begin(f *provepb.ClientFrame, b *provepb.Begin) *provepb.ServerFrame {
	switch {
	case len(f.GetSessionId()) != 0 || f.GetEpoch() != 0:
		return a.reject(f, false, malformed("Begin carries no session"))
	case b.GetRollupId() != a.svc.profile.rollupID:
		return a.reject(f, false, refuse(codes.Unimplemented, "rollup %d is not served", b.GetRollupId()))
	case b.GetAnchorNumber() == math.MaxUint64:
		return a.reject(f, false, malformed("anchor %d has no child", b.GetAnchorNumber()))
	case len(b.GetAnchorHash()) != 32 || len(b.GetAnchorStateRoot()) != 32:
		return a.reject(f, false, malformed("anchor hash and state root must be 32 bytes"))
	}
	sess := &session{owner: a.client.owner(), anchorNumber: b.GetAnchorNumber(), proved: b.GetAnchorNumber(), anchorHash: common.BytesToHash(b.GetAnchorHash()), anchorRoot: common.BytesToHash(b.GetAnchorStateRoot())}
	if _, err := rand.Read(sess.id[:]); err != nil {
		return a.reject(f, false, refuse(codes.Internal, "session id: %w", err))
	}
	s := a.svc
	s.locked(func() {
		if s.hold(sess) {
			a.sess, a.epoch = sess, sess.attach(a)
		}
	})
	if a.sess == nil {
		return a.reject(f, false, expect(codes.ResourceExhausted, "%d sessions, each bound to a stream", s.limits.Sessions))
	}
	a.progress++
	s.logger.Debug("[eez] session begun", "event", "eez.proof_signer.session_begun", "client", a.client.name(), "session", sess.id, "anchor", b.GetAnchorNumber())
	return a.reply(f, &provepb.ServerFrame_Ready{Ready: &provepb.Ready{ValidatedThrough: b.GetAnchorNumber(), ValidatedHash: b.GetAnchorHash()}})
}

// resume binds the stream to the client's retained session f names, at a
// fresh epoch, fencing the stream it was bound to (control-RPC SPEC §4).
func (a *attachment) resume(f *provepb.ClientFrame) *provepb.ServerFrame {
	if len(f.GetSessionId()) != length.Hash || f.GetEpoch() != 0 {
		return a.reject(f, false, malformed("Resume names a session, at epoch zero"))
	}
	var (
		s    = a.svc
		tip  uint64
		hash common.Hash
	)
	s.locked(func() {
		if sess := s.sessions[common.BytesToHash(f.GetSessionId())]; sess != nil && sess.owner == a.client.owner() {
			a.sess, a.epoch = sess, sess.attach(a)
			tip, hash, _ = sess.tip()
		}
	})
	if a.sess == nil {
		return a.reject(f, false, expect(codes.NotFound, "no session %x", f.GetSessionId()))
	}
	a.progress++
	s.logger.Debug("[eez] session resumed", "event", "eez.proof_signer.session_resumed", "client", a.client.name(), "session", a.sess.id, "epoch", a.epoch, "tip", tip)
	return a.reply(f, &provepb.ServerFrame_Ready{Ready: &provepb.Ready{ValidatedThrough: tip, ValidatedHash: hash[:]}})
}

func (a *attachment) block(ctx context.Context, f *provepb.ClientFrame, b *provepb.Block) *provepb.ServerFrame {
	w := b.GetData()
	switch {
	case w == nil || w.GetWitness() == nil:
		return a.reject(f, true, malformed("a block needs its data and witness"))
	case len(w.GetHash()) != 32 || len(w.GetParentHash()) != 32:
		return a.reject(f, true, malformed("block hash and parent hash must be 32 bytes"))
	}
	n := w.GetNumber()
	s, sess := a.svc, a.sess
	h := held{frame: w, size: uint64(proto.Size(w)), items: uint64(len(w.Witness.State) + len(w.Witness.Codes) + len(w.Witness.Keys) + len(w.Witness.Headers))}
	var (
		tip               uint64
		tipHash, tipRoot  common.Hash
		prev              held
		repeated, extends bool
		full              error
	)
	s.locked(func() {
		tip, tipHash, tipRoot = sess.tip()
		// No block follows 2^64-1.
		extends = tip < math.MaxUint64 && n == tip+1
		if repeated = n > sess.anchorNumber && n <= tip; repeated {
			prev = *sess.at(n)
		} else if extends {
			full = s.admit(sess, h)
		}
	})
	switch {
	case repeated:
		// An exact duplicate is idempotent; anything else at a validated
		// height contradicts it.
		if proto.Equal(prev.frame, w) {
			return a.validated(f, prev.checked)
		}
		return a.reject(f, true, refuse(codes.InvalidArgument, "block %d contradicts the validated one", n))
	case !extends:
		return a.reject(f, true, refuse(codes.FailedPrecondition, "block %d does not extend the validated prefix at %d", n, tip))
	case full != nil:
		return a.reject(f, true, full)
	}
	c, err := a.execute(ctx, w, tipHash, tipRoot)
	if err != nil {
		return a.reject(f, true, err)
	}
	if ctx.Err() != nil {
		return a.reject(f, true, late(n))
	}
	h.checked = c
	// Only the bound stream extends the session: its tip is still c's parent.
	// Other sessions grew meanwhile.
	if err := a.bound(func() error {
		if err := s.admit(sess, h); err != nil {
			return err
		}
		sess.blocks = append(sess.blocks, h)
		return nil
	}); err != nil {
		return a.reject(f, true, err)
	}
	a.progress++
	s.metrics.validated.Inc()
	s.logger.Debug("[eez] block validated", "event", "eez.proof_signer.block_validated", "number", n, "hash", c.block.Hash())
	return a.validated(f, c)
}

// execute replays w on the block of hash parent and state root, on a worker
// slot, unless ctx ends or another stream fences the binding while it waits
// for one.
func (a *attachment) execute(ctx context.Context, w *provepb.BlockWitness, parent, root common.Hash) (*checked, error) {
	s := a.svc
	select {
	case s.workers <- struct{}{}:
	case <-ctx.Done():
		return nil, late(w.GetNumber())
	}
	defer func() { <-s.workers }()
	if ctx.Err() != nil {
		return nil, late(w.GetNumber())
	}
	if err := a.current(); err != nil {
		return nil, err
	}
	defer s.metrics.replay.ObserveDuration(time.Now())
	return s.replayer.check(w, parent, root)
}

// late refuses block n past its validation deadline.
func late(n uint64) error { return refuse(codes.DeadlineExceeded, "block %d: validation deadline", n) }

// rewind truncates the session after an ancestor, the anchor or a validated
// block, at a fresh epoch (control-RPC SPEC §4).
func (a *attachment) rewind(f *provepb.ClientFrame, r *provepb.Rewind) *provepb.ServerFrame {
	if len(r.GetAncestorHash()) != length.Hash {
		return a.reject(f, true, malformed("ancestor hash must be 32 bytes"))
	}
	ancestor := common.BytesToHash(r.GetAncestorHash())
	s, sess := a.svc, a.sess
	var n uint64
	if err := a.bound(func() error {
		var ok bool
		if n, ok = sess.find(ancestor); !ok {
			return expect(codes.FailedPrecondition, "%x is neither the anchor nor a validated block", ancestor)
		}
		a.epoch = sess.rewind(n)
		return nil
	}); err != nil {
		return a.reject(f, true, err)
	}
	s.logger.Debug("[eez] session rewound", "event", "eez.proof_signer.session_rewound", "client", a.client.name(), "session", sess.id, "epoch", a.epoch, "to", n)
	return a.reply(f, &provepb.ServerFrame_Ready{Ready: &provepb.Ready{ValidatedThrough: n, ValidatedHash: ancestor[:]}})
}

// cancel retires the session and ends the stream (control-RPC SPEC §4).
func (a *attachment) cancel(f *provepb.ClientFrame) (*provepb.ServerFrame, bool) {
	if err := a.bound(func() error {
		a.svc.retire(a.sess, "eez.proof_signer.session_cancelled")
		return nil
	}); err != nil {
		return a.reject(f, true, err), false
	}
	return a.reply(f, &provepb.ServerFrame_Cancelled{Cancelled: &provepb.Cancelled{}}), true
}

func (a *attachment) validated(f *provepb.ClientFrame, c *checked) *provepb.ServerFrame {
	hash, root := c.block.Hash(), c.block.Root()
	return a.reply(f, &provepb.ServerFrame_Validated{Validated: &provepb.Validated{Number: c.block.NumberU64(), Hash: hash[:], PostStateRoot: root[:]}})
}

func (a *attachment) finalize(ctx context.Context, f *provepb.ClientFrame, fin *provepb.Finalize) (*provepb.ServerFrame, bool) {
	in := fin.GetSettlement()
	from, to := fin.GetFromBlock(), fin.GetToBlock()
	switch {
	case len(fin.GetTerminalHash()) != 32:
		return a.reject(f, true, malformed("terminal hash must be 32 bytes")), false
	case in == nil:
		return a.reject(f, true, malformed("no settlement input")), false
	case from == 0 || to < from:
		return a.reject(f, true, malformed("range %d..%d", from, to)), false
	}
	read, err := readInput(in)
	if err != nil {
		return a.reject(f, true, at("post_batch_calldata", err)), false
	}
	var (
		s, sess = a.svc, a.sess
		window  []*checked
		pre     common.Hash
	)
	s.locked(func() { window, pre, err = sess.window(from, to, s.limits) })
	if err != nil {
		return a.reject(f, true, err), false
	}
	if h := window[len(window)-1].block.Hash(); h != common.BytesToHash(fin.GetTerminalHash()) {
		return a.reject(f, true, refuse(codes.FailedPrecondition, "terminal %x, validated %x", fin.GetTerminalHash(), h)), false
	}
	hash, err := s.attest(ctx, window, pre, read)
	if err != nil {
		return a.reject(f, true, err), false
	}
	// Only the bound stream signs: a fenced one's finalization is
	// superseded.
	var sig []byte
	if err := a.bound(func() (err error) {
		if s.signer != nil {
			if sig, err = s.signer.sign(hash); err != nil {
				return refuse(codes.Internal, "signing: %w", err)
			}
		}
		sess.promote(from, to)
		return nil
	}); err != nil {
		return a.reject(f, true, err), false
	}
	if sig == nil {
		s.metrics.valid.Inc()
		s.logger.Info("[eez] window valid, not signed in shadow mode", "event", "eez.proof_signer.window_validated", "from", from, "to", to, "hash", hash)
		// UNIMPLEMENTED would ask the composer for the window again, on a
		// new session (control-RPC SPEC §5). The stream ends as after a
		// proof.
		return a.reject(f, true, expect(codes.PermissionDenied, "the window is valid; a shadow attester signs none")), true
	}
	s.metrics.signed.Inc()
	s.logger.Info("[eez] window signed", "event", "eez.proof_signer.window_signed", "from", from, "to", to, "hash", hash)
	return a.reply(f, &provepb.ServerFrame_Proof{Proof: &provepb.Proof{PublicInputsHash: hash[:], Proof: sig}}), true
}

// attest runs every gate over window, which pre parents, and in, L1's last,
// and returns the public-inputs hash a finalization signs.
func (s *Service) attest(ctx context.Context, window []*checked, pre common.Hash, in *input) (common.Hash, error) {
	start := time.Now()
	defer func() { s.metrics.finalize.ObserveDuration(start) }()
	st, hash, err := settle(&s.profile, window, pre, in)
	if err != nil {
		return common.Hash{}, err
	}
	err = at("l1_provenance", s.l1.check(ctx, st, s.signer))
	// A late check fails by the deadline, whatever it answers.
	if ctx.Err() != nil {
		return common.Hash{}, refuse(codes.DeadlineExceeded, "finalization deadline")
	}
	if err != nil {
		return common.Hash{}, err
	}
	return hash, nil
}

func (a *attachment) reply(f *provepb.ClientFrame, kind any) *provepb.ServerFrame {
	out := &provepb.ServerFrame{SessionId: bytes.Clone(a.sess.id[:]), RequestId: f.GetRequestId(), Epoch: a.epoch}
	switch k := kind.(type) {
	case *provepb.ServerFrame_Ready:
		out.Kind = k
	case *provepb.ServerFrame_Validated:
		out.Kind = k
	case *provepb.ServerFrame_Proof:
		out.Kind = k
	case *provepb.ServerFrame_Cancelled:
		out.Kind = k
	}
	return out
}

// reject answers f with err's code; bound refers the rejection to the
// stream's binding and the session's validated cursor, unless fenced.
func (a *attachment) reject(f *provepb.ClientFrame, bound bool, err error) *provepb.ServerFrame {
	rf := refusalOf(err)
	if rf.malformed {
		a.client.malformed(time.Now())
	}
	r := &provepb.Rejected{Code: int32(rf.code), Message: truncate(err.Error())}
	if rf.detail != nil {
		if d, merr := proto.Marshal(rf.detail); merr == nil {
			r.Details = d
		}
	}
	out := &provepb.ServerFrame{RequestId: f.GetRequestId(), Kind: &provepb.ServerFrame_Rejected{Rejected: r}}
	if bound && a.sess != nil {
		a.svc.locked(func() {
			if a.sess.live == a {
				tip, hash, _ := a.sess.tip()
				out.SessionId, out.Epoch = bytes.Clone(a.sess.id[:]), a.epoch
				r.ValidatedThrough, r.ValidatedHash = tip, hash[:]
			}
		})
	}
	logf := a.svc.logger.Debug
	if !rf.expected {
		rejections(rf.code).Inc()
		if a.client.warn(time.Now()) {
			logf = a.svc.logger.Warn
		}
	}
	logf("[eez] request rejected", "event", "eez.proof_signer.request_rejected", "client", a.client.name(), "request", f.GetRequestId(), "phase", phase(f), "gate", rf.gate, "code", rf.code, "err", err)
	return out
}

// phase names the operation f asks for.
func phase(f *provepb.ClientFrame) string {
	m := f.ProtoReflect()
	if op := m.WhichOneof(m.Descriptor().Oneofs().ByName("kind")); op != nil {
		return string(op.Name())
	}
	return "none"
}

func truncate(s string) string {
	if len(s) > maxMessage {
		return s[:maxMessage]
	}
	return s
}
