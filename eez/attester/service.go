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

// Limits bound one session (proof-signer SPEC §3.1, §4.1).
type Limits struct {
	// WitnessItems also bounds the trie nodes a block's execution decodes.
	Blocks, Bytes, WitnessItems uint64
	// Idle bounds each wait for the client, to send a frame or to take a
	// reply. Request bounds each block's validation and each finalization:
	// late work is not interrupted, its result is dropped. A session must
	// advance, by its binding or a newly validated block, within Idle and
	// its slowest operation since.
	Idle, Request time.Duration
}

// DefaultLimits are the proof-signer SPEC's defaults.
var DefaultLimits = Limits{Blocks: 512, Bytes: 512 << 20, WitnessItems: 1_000_000, Idle: 120 * time.Second, Request: 600 * time.Second}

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

// Service runs the sessions an Endpoint admits as a baseline prover: one
// session at a time, its blocks executed in order, Resume, Rewind, Cancel
// and subrange finalization unsupported (control-RPC SPEC §1).
type Service struct {
	profile  profile
	replayer replayer
	l1       provenance
	// signer is nil in shadow mode.
	signer  *signer
	limits  Limits
	logger  log.Logger
	metrics *attesterMetrics
	// slot holds the one active session.
	slot chan struct{}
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
	case cfg.Limits.Blocks == 0 || cfg.Limits.Bytes == 0 || cfg.Limits.WitnessItems == 0 || cfg.Limits.Idle <= 0 || cfg.Limits.Request <= 0:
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
		slot:     make(chan struct{}, 1),
	}, nil
}

type received struct {
	frame *provepb.ClientFrame
	err   error
}

// run serves one session of client: Begin, Blocks, then a Finalize whose
// Proof ends the stream.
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
	sess := &session{svc: s, client: client}
	defer sess.release()
	// A session must advance, by its binding or a newly validated block,
	// within Idle and its slowest operation since: refused frames cannot keep
	// the one slot, and a late refusal leaves time for its retry.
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
			progress, start := sess.progress(), time.Now()
			reply, done := sess.handle(opCtx, r.frame)
			cancelOp()
			if sess.progress() > progress {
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

// session is a stream's baseline session: its anchor and validated prefix.
type session struct {
	svc    *Service
	client *admitted
	bound  bool
	id     []byte
	// anchor is the execution parent; prefix the blocks validated on it, in
	// order, with the frames they came in.
	anchorNumber        uint64
	anchorHash          common.Hash
	anchorRoot          common.Hash
	prefix              []*checked
	frames              []*provepb.BlockWitness
	bytes, witnessItems uint64
	held                bool
}

// epoch is the baseline's constant fencing epoch.
const epoch = 1

func (ss *session) release() {
	if ss.held {
		<-ss.svc.slot
		ss.held = false
	}
}

// progress counts the session's binding and its validated blocks.
func (ss *session) progress() int {
	if !ss.bound {
		return 0
	}
	return 1 + len(ss.prefix)
}

// tip is the last validated block's number and hash.
func (ss *session) tip() (uint64, common.Hash, common.Hash) {
	if len(ss.prefix) == 0 {
		return ss.anchorNumber, ss.anchorHash, ss.anchorRoot
	}
	b := ss.prefix[len(ss.prefix)-1].block
	return b.NumberU64(), b.Hash(), b.Root()
}

// handle answers f, ctx being the operation's; done ends the stream.
func (ss *session) handle(ctx context.Context, f *provepb.ClientFrame) (*provepb.ServerFrame, bool) {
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
		return ss.reject(f, ss.owns(f), err), false
	}
	if !ss.bound {
		if b := f.GetBegin(); b != nil {
			return ss.begin(f, b), false
		}
		if f.GetResume() != nil {
			return ss.reject(f, false, unsupported("Resume is not supported")), false
		}
		return ss.reject(f, false, foreign(f, "the first frame must be Begin")), false
	}
	if f.GetBegin() != nil || f.GetResume() != nil {
		return ss.reject(f, false, malformed("the stream already has a session")), false
	}
	if !ss.owns(f) {
		return ss.reject(f, false, foreign(f, "not this stream's session")), false
	}
	switch k := f.GetKind().(type) {
	case *provepb.ClientFrame_Block:
		return ss.block(ctx, f, k.Block), false
	case *provepb.ClientFrame_Finalize:
		return ss.finalize(ctx, f, k.Finalize)
	default:
		return ss.reject(f, true, unsupported(notSupported)), false
	}
}

// owns reports whether f names the stream's session.
func (ss *session) owns(f *provepb.ClientFrame) bool {
	return bytes.Equal(f.GetSessionId(), ss.id) && f.GetEpoch() == epoch
}

// foreign refuses f, an operation outside the stream's session:
// PERMISSION_DENIED, but INVALID_ARGUMENT for a session id not of 32 bytes.
func foreign(f *provepb.ClientFrame, what string) error {
	if len(f.GetSessionId()) != length.Hash {
		return malformed("%s", what)
	}
	return &refusal{code: codes.PermissionDenied, err: errors.New(what), malformed: true}
}

func (ss *session) begin(f *provepb.ClientFrame, b *provepb.Begin) *provepb.ServerFrame {
	switch {
	case len(f.GetSessionId()) != 0 || f.GetEpoch() != 0:
		return ss.reject(f, false, malformed("Begin carries no session"))
	case b.GetRollupId() != ss.svc.profile.rollupID:
		return ss.reject(f, false, refuse(codes.Unimplemented, "rollup %d is not served", b.GetRollupId()))
	case b.GetAnchorNumber() == math.MaxUint64:
		return ss.reject(f, false, malformed("anchor %d has no child", b.GetAnchorNumber()))
	case len(b.GetAnchorHash()) != 32 || len(b.GetAnchorStateRoot()) != 32:
		return ss.reject(f, false, malformed("anchor hash and state root must be 32 bytes"))
	}
	select {
	case ss.svc.slot <- struct{}{}:
		ss.held = true
	default:
		return ss.reject(f, false, expect(codes.ResourceExhausted, "a session is active"))
	}
	ss.id = make([]byte, 32)
	if _, err := rand.Read(ss.id); err != nil {
		ss.release()
		return ss.reject(f, false, refuse(codes.Internal, "session id: %w", err))
	}
	ss.bound = true
	ss.anchorNumber, ss.anchorHash, ss.anchorRoot = b.GetAnchorNumber(), common.BytesToHash(b.GetAnchorHash()), common.BytesToHash(b.GetAnchorStateRoot())
	return ss.reply(f, &provepb.ServerFrame_Ready{Ready: &provepb.Ready{ValidatedThrough: ss.anchorNumber, ValidatedHash: ss.anchorHash[:]}})
}

func (ss *session) block(ctx context.Context, f *provepb.ClientFrame, b *provepb.Block) *provepb.ServerFrame {
	w := b.GetData()
	switch {
	case w == nil || w.GetWitness() == nil:
		return ss.reject(f, true, malformed("a block needs its data and witness"))
	case len(w.GetHash()) != 32 || len(w.GetParentHash()) != 32:
		return ss.reject(f, true, malformed("block hash and parent hash must be 32 bytes"))
	}
	n := w.GetNumber()
	tip, tipHash, tipRoot := ss.tip()
	switch {
	case n > ss.anchorNumber && n <= tip:
		// An exact duplicate is idempotent; anything else at a validated
		// height contradicts it.
		if prev := ss.frames[n-ss.anchorNumber-1]; proto.Equal(prev, w) {
			return ss.validated(f, ss.prefix[n-ss.anchorNumber-1])
		}
		return ss.reject(f, true, refuse(codes.InvalidArgument, "block %d contradicts the validated one", n))
	case n != tip+1:
		return ss.reject(f, true, refuse(codes.FailedPrecondition, "block %d does not extend the validated prefix at %d", n, tip))
	}
	items := uint64(len(w.Witness.State) + len(w.Witness.Codes) + len(w.Witness.Keys) + len(w.Witness.Headers))
	size := uint64(proto.Size(w))
	l := ss.svc.limits
	if uint64(len(ss.prefix))+1 > l.Blocks || ss.bytes+size > l.Bytes || ss.witnessItems+items > l.WitnessItems {
		return ss.reject(f, true, refuse(codes.ResourceExhausted, "session limits: %d blocks, %d bytes, %d witness items", l.Blocks, l.Bytes, l.WitnessItems))
	}
	start := time.Now()
	c, err := ss.svc.replayer.check(w, tipHash, tipRoot)
	ss.svc.metrics.replay.ObserveDuration(start)
	if err != nil {
		return ss.reject(f, true, err)
	}
	if ctx.Err() != nil {
		return ss.reject(f, true, refuse(codes.DeadlineExceeded, "block %d: validation deadline", n))
	}
	ss.svc.metrics.validated.Inc()
	ss.svc.logger.Debug("[eez] block validated", "event", "eez.proof_signer.block_validated", "number", n, "hash", c.block.Hash())
	ss.prefix, ss.frames = append(ss.prefix, c), append(ss.frames, w)
	ss.bytes, ss.witnessItems = ss.bytes+size, ss.witnessItems+items
	return ss.validated(f, c)
}

func (ss *session) validated(f *provepb.ClientFrame, c *checked) *provepb.ServerFrame {
	hash, root := c.block.Hash(), c.block.Root()
	return ss.reply(f, &provepb.ServerFrame_Validated{Validated: &provepb.Validated{Number: c.block.NumberU64(), Hash: hash[:], PostStateRoot: root[:]}})
}

func (ss *session) finalize(ctx context.Context, f *provepb.ClientFrame, fin *provepb.Finalize) (*provepb.ServerFrame, bool) {
	in := fin.GetSettlement()
	switch {
	case len(fin.GetTerminalHash()) != 32:
		return ss.reject(f, true, malformed("terminal hash must be 32 bytes")), false
	case in == nil:
		return ss.reject(f, true, malformed("no settlement input")), false
	case fin.GetFromBlock() == 0 || fin.GetToBlock() < fin.GetFromBlock():
		return ss.reject(f, true, malformed("range %d..%d", fin.GetFromBlock(), fin.GetToBlock())), false
	}
	read, err := readInput(in)
	if err != nil {
		return ss.reject(f, true, at("post_batch_calldata", err)), false
	}
	tip, _, _ := ss.tip()
	switch {
	case fin.GetFromBlock() <= ss.anchorNumber:
		return ss.reject(f, true, refuse(codes.OutOfRange, "range %d..%d starts at or below the anchor %d", fin.GetFromBlock(), fin.GetToBlock(), ss.anchorNumber)), false
	case fin.GetToBlock() > tip:
		return ss.reject(f, true, refuse(codes.FailedPrecondition, "range %d..%d past the validated block %d", fin.GetFromBlock(), fin.GetToBlock(), tip)), false
	case fin.GetFromBlock() != ss.anchorNumber+1:
		return ss.reject(f, true, unsupported("subrange finalization is not supported")), false
	}
	window := ss.prefix[:fin.GetToBlock()-ss.anchorNumber]
	if h := window[len(window)-1].block.Hash(); h != common.BytesToHash(fin.GetTerminalHash()) {
		return ss.reject(f, true, refuse(codes.FailedPrecondition, "terminal %x, validated %x", fin.GetTerminalHash(), h)), false
	}
	hash, sig, err := ss.svc.attest(ctx, window, ss.anchorHash, read)
	if err != nil {
		return ss.reject(f, true, err), false
	}
	if sig == nil {
		ss.svc.metrics.valid.Inc()
		ss.svc.logger.Info("[eez] window valid, not signed in shadow mode", "event", "eez.proof_signer.window_validated", "from", fin.GetFromBlock(), "to", fin.GetToBlock(), "hash", hash)
		// UNIMPLEMENTED would ask the composer for the window again, on a
		// new session (control-RPC SPEC §5). The stream ends as after a
		// proof: the next window is a subrange of this session.
		return ss.reject(f, true, expect(codes.PermissionDenied, "the window is valid; a shadow attester signs none")), true
	}
	ss.svc.metrics.signed.Inc()
	ss.svc.logger.Info("[eez] window signed", "event", "eez.proof_signer.window_signed", "from", fin.GetFromBlock(), "to", fin.GetToBlock(), "hash", hash)
	return ss.reply(f, &provepb.ServerFrame_Proof{Proof: &provepb.Proof{PublicInputsHash: hash[:], Proof: sig}}), true
}

// attest runs every gate over window, which pre parents, and in, L1's last,
// and signs the public-inputs hash it returns; the signature is nil in
// shadow mode. Nothing else signs.
func (s *Service) attest(ctx context.Context, window []*checked, pre common.Hash, in *input) (common.Hash, []byte, error) {
	start := time.Now()
	defer func() { s.metrics.finalize.ObserveDuration(start) }()
	st, hash, err := settle(&s.profile, window, pre, in)
	if err != nil {
		return common.Hash{}, nil, err
	}
	err = at("l1_provenance", s.l1.check(ctx, st, s.signer))
	// A late check fails by the deadline, whatever it answers.
	if ctx.Err() != nil {
		return common.Hash{}, nil, refuse(codes.DeadlineExceeded, "finalization deadline")
	}
	if err != nil {
		return common.Hash{}, nil, err
	}
	if s.signer == nil {
		return hash, nil, nil
	}
	sig, err := s.signer.sign(hash)
	if err != nil {
		return common.Hash{}, nil, refuse(codes.Internal, "signing: %w", err)
	}
	return hash, sig, nil
}

func (ss *session) reply(f *provepb.ClientFrame, kind any) *provepb.ServerFrame {
	out := &provepb.ServerFrame{SessionId: ss.id, RequestId: f.GetRequestId(), Epoch: epoch}
	switch k := kind.(type) {
	case *provepb.ServerFrame_Ready:
		out.Kind = k
	case *provepb.ServerFrame_Validated:
		out.Kind = k
	case *provepb.ServerFrame_Proof:
		out.Kind = k
	}
	return out
}

// reject answers f with err's code; bound refers the rejection to the
// session and its validated cursor.
func (ss *session) reject(f *provepb.ClientFrame, bound bool, err error) *provepb.ServerFrame {
	rf := refusalOf(err)
	if rf.malformed {
		ss.client.malformed(time.Now())
	}
	r := &provepb.Rejected{Code: int32(rf.code), Message: truncate(err.Error())}
	if rf.detail != nil {
		if d, merr := proto.Marshal(rf.detail); merr == nil {
			r.Details = d
		}
	}
	out := &provepb.ServerFrame{RequestId: f.GetRequestId(), Kind: &provepb.ServerFrame_Rejected{Rejected: r}}
	if bound && ss.bound {
		tip, hash, _ := ss.tip()
		out.SessionId, out.Epoch = ss.id, epoch
		r.ValidatedThrough, r.ValidatedHash = tip, hash[:]
	}
	logf := ss.svc.logger.Debug
	if !rf.expected {
		rejections(rf.code).Inc()
		if ss.client.warn(time.Now()) {
			logf = ss.svc.logger.Warn
		}
	}
	logf("[eez] request rejected", "event", "eez.proof_signer.request_rejected", "client", ss.client.name(), "request", f.GetRequestId(), "phase", phase(f), "gate", rf.gate, "code", rf.code, "err", err)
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
