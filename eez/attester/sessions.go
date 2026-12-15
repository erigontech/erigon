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
	"cmp"
	"math"
	"slices"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

const sessionEvicted = "eez.proof_signer.session_evicted"

// session is a prover session: an anchor and the blocks validated on it.
// It answers one stream at a time and is retained between them for Resume
// (control-RPC SPEC §4). Service.mu guards it, but for id and owner.
type session struct {
	id common.Hash
	// owner is the certificate hash of the client that began it, empty for
	// clients without one: only its owner resumes it.
	owner string
	// epoch is the current binding's; live is the stream bound at it, nil
	// while the session is retained.
	epoch uint64
	live  *attachment
	// anchorNumber, anchorHash and anchorRoot are the execution parent of
	// blocks, validated on it in order. Those through proved, the anchor or
	// a validated block, are a proof's range, bounded apart from the
	// unproved suffix (control-RPC SPEC §5).
	anchorNumber           uint64
	anchorHash, anchorRoot common.Hash
	blocks                 []held
	proved                 uint64
	// retention orders the session's last retention among the service's;
	// evict ends it Retain after.
	retention uint64
	evict     *time.Timer
}

// held is a validated block with the frame it came in.
type held struct {
	*checked
	frame       *provepb.BlockWitness
	size, items uint64
}

// usage is what blocks take of a session's limits.
type usage struct{ blocks, bytes, items uint64 }

func (u usage) add(h held) usage { return usage{u.blocks + 1, u.bytes + h.size, u.items + h.items} }

// exceeds reports whether u is past a window's limits.
func (u usage) exceeds(l Limits) bool {
	return u.blocks > l.Blocks || u.bytes > l.Bytes || u.items > l.WitnessItems
}

// tip is the last validated block's number, hash and state root.
func (s *session) tip() (uint64, common.Hash, common.Hash) {
	if len(s.blocks) == 0 {
		return s.anchorNumber, s.anchorHash, s.anchorRoot
	}
	b := s.blocks[len(s.blocks)-1].block
	return b.NumberU64(), b.Hash(), b.Root()
}

// at is validated block n, above the anchor.
func (s *session) at(n uint64) *held { return &s.blocks[n-s.anchorNumber-1] }

// span is the validated blocks from..to, from above the anchor and to at
// most the tip, by position: a block number wraps past 2^64-1.
func (s *session) span(from, to uint64) []held {
	return s.blocks[from-s.anchorNumber-1 : to-s.anchorNumber]
}

// sum is what blocks take.
func sum(blocks []held) usage {
	var u usage
	for _, h := range blocks {
		u = u.add(h)
	}
	return u
}

// unproved is the first block of the unproved suffix.
func (s *session) unproved() uint64 { return s.proved + 1 }

// window is the validated blocks from..to, within a window's limits, and
// their parent: the anchor or a validated block (control-RPC SPEC §2, §5).
func (s *session) window(from, to uint64, l Limits) ([]*checked, common.Hash, error) {
	tip, _, _ := s.tip()
	switch {
	case from <= s.anchorNumber:
		return nil, common.Hash{}, refuse(codes.OutOfRange, "range %d..%d starts at or below the anchor %d", from, to, s.anchorNumber)
	case to > tip:
		return nil, common.Hash{}, refuse(codes.FailedPrecondition, "range %d..%d past the validated block %d", from, to, tip)
	}
	span := s.span(from, to)
	if sum(span).exceeds(l) {
		return nil, common.Hash{}, refuse(codes.ResourceExhausted, "range %d..%d exceeds a window: %d blocks, %d bytes, %d witness items", from, to, l.Blocks, l.Bytes, l.WitnessItems)
	}
	window := make([]*checked, len(span))
	for i := range span {
		window[i] = span[i].checked
	}
	pre := s.anchorHash
	if from > s.anchorNumber+1 {
		pre = s.at(from - 1).block.Hash()
	}
	return window, pre, nil
}

// find is the number of the anchor or validated block of hash.
func (s *session) find(hash common.Hash) (uint64, bool) {
	if hash == s.anchorHash {
		return s.anchorNumber, true
	}
	for i := range s.blocks {
		if s.blocks[i].block.Hash() == hash {
			return s.anchorNumber + uint64(i) + 1, true
		}
	}
	return 0, false
}

// drop drops the blocks after n, the anchor or a validated block; their
// replacements are unproved (control-RPC SPEC §4, §5).
func (s *session) drop(n uint64) {
	s.blocks = slices.Delete(s.blocks, int(n-s.anchorNumber), len(s.blocks))
	s.proved = min(s.proved, n)
}

// rewind drops the blocks after n at a fresh epoch, which it returns.
func (s *session) rewind(n uint64) uint64 {
	s.drop(n)
	s.epoch++
	return s.epoch
}

// promote makes from-1, the predecessor of the finalized range from..to,
// the anchor, releasing the blocks before it, and the range proved
// (control-RPC SPEC §2).
func (s *session) promote(from, to uint64) {
	if p := from - 1; p > s.anchorNumber {
		h := s.at(p)
		k := p - s.anchorNumber
		s.anchorNumber, s.anchorHash, s.anchorRoot = p, h.block.Hash(), h.block.Root()
		s.blocks = slices.Delete(s.blocks, 0, int(k))
	}
	s.proved = max(s.proved, to)
}

// attach binds a to the session, at a fresh epoch, fencing the stream bound
// before.
func (s *session) attach(a *attachment) {
	s.epoch++
	s.live = a
	s.stopEviction()
	a.sess, a.epoch = s, s.epoch
}

func (s *session) stopEviction() {
	if s.evict != nil {
		s.evict.Stop()
		s.evict = nil
	}
}

// fits refuses h after the tip of sess past its unproved suffix's limits,
// or past Limits.SessionsSize with every retained session evicted. It
// evicts none. Called with s.mu held.
func (s *Service) fits(sess *session, h held) error {
	l := s.limits
	tip, _, _ := sess.tip()
	if sum(sess.span(sess.unproved(), tip)).add(h).exceeds(l) {
		return refuse(codes.ResourceExhausted, "session limits: %d blocks, %d bytes, %d witness items", l.Blocks, l.Bytes, l.WitnessItems)
	}
	return s.room(s.bound(), h.size)
}

// room refuses n more bytes if bound, the bytes the sessions bound to streams
// hold, leaves less than n of Limits.SessionsSize.
func (s *Service) room(bound, n uint64) error {
	if bound+n > s.limits.SessionsSize {
		return expect(codes.ResourceExhausted, "%d bytes of sessions bound to streams", s.limits.SessionsSize)
	}
	return nil
}

// reclaim evicts retained sessions holding blocks, the one retained longest
// first, until the sessions have room for n more bytes; it evicts none if
// they cannot have it. Called with s.mu held.
func (s *Service) reclaim(n uint64) error {
	total, bound := s.size()
	if err := s.room(bound, n); err != nil {
		return err
	}
	if total+n <= s.limits.SessionsSize {
		return nil
	}
	over := total + n - s.limits.SessionsSize
	for _, o := range s.retained() {
		b := sum(o.blocks).bytes
		if b == 0 {
			continue
		}
		s.retire(o, sessionEvicted)
		if b >= over {
			break
		}
		over -= b
	}
	return nil
}

// retained are the retained sessions, the one retained longest first.
// Called with s.mu held.
func (s *Service) retained() []*session {
	var r []*session
	for _, sess := range s.sessions {
		if sess.live == nil {
			r = append(r, sess)
		}
	}
	slices.SortFunc(r, func(a, b *session) int { return cmp.Compare(a.retention, b.retention) })
	return r
}

// size is the bytes of the blocks all sessions hold, and of those the
// sessions bound to streams hold. Called with s.mu held.
func (s *Service) size() (total, bound uint64) {
	for _, sess := range s.sessions {
		b := sum(sess.blocks).bytes
		total += b
		if sess.live != nil {
			bound += b
		}
	}
	return total, bound
}

// bound is the second result of size, without summing the blocks of retained
// sessions. Called with s.mu held.
func (s *Service) bound() uint64 {
	var b uint64
	for _, sess := range s.sessions {
		if sess.live != nil {
			b += sum(sess.blocks).bytes
		}
	}
	return b
}

// retain keeps sess, whose stream ended, for Retain. Called with s.mu held.
func (s *Service) retain(sess *session) {
	sess.live = nil
	s.retentions++
	sess.retention = s.retentions
	var evict *time.Timer
	// The callback locks s.mu, held here: it reads evict once assigned.
	evict = time.AfterFunc(s.limits.Retain, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// Stop does not cancel a callback already waiting for s.mu.
		if sess.evict == evict {
			s.retire(sess, sessionEvicted)
		}
	})
	sess.evict = evict
}

// retire forgets sess, fencing any stream bound to it. Called with s.mu
// held.
func (s *Service) retire(sess *session, event string) {
	delete(s.sessions, sess.id)
	sess.live = nil
	// A stream it fenced may still read it: proved must not pass the tip.
	sess.blocks, sess.proved = nil, sess.anchorNumber
	sess.stopEviction()
	s.logger.Debug("[eez] session retired", "event", event, "session", sess.id)
}

// fence refuses the operations of a binding another stream fenced, which a
// composer may have pipelined before it resumed the session elsewhere.
// Called with s.mu held.
func (a *attachment) fence() error {
	if a.sess.live != a {
		return expect(codes.Aborted, "the session is bound to another stream")
	}
	return nil
}

// The methods below hold s.mu until they return, however they end: run
// recovers a stream's panic, which must leave the lock to the other streams.

// current is fence, locked.
func (a *attachment) current() error {
	a.svc.mu.Lock()
	defer a.svc.mu.Unlock()
	return a.fence()
}

// detach retains the session of a stream that ends bound to it, or retires
// it if the stream panicked: its state may be what panicked.
func (a *attachment) detach(panicked bool) {
	if a.sess == nil {
		return
	}
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.fence() != nil {
		return
	}
	if panicked {
		s.retire(a.sess, sessionEvicted)
		return
	}
	s.retain(a.sess)
}

// hold registers sess and binds the stream to it, evicting the session
// retained longest at Limits.Sessions; it reports false when every session
// is bound.
func (a *attachment) hold(sess *session) bool {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.sessions) >= s.limits.Sessions {
		r := s.retained()
		if len(r) == 0 {
			return false
		}
		s.retire(r[0], sessionEvicted)
	}
	s.sessions[sess.id] = sess
	sess.attach(a)
	return true
}

// resumeTarget is the target of a Resume at number and hash: none, its zero
// kind, a checkpoint or an expected tip (control-RPC SPEC §4).
type resumeTarget struct {
	kind   targetKind
	number uint64
	hash   common.Hash
}

type targetKind uint8

const (
	// toCheckpoint resumes at the anchor or a validated block, dropping the
	// blocks after it.
	toCheckpoint targetKind = iota + 1
	// atExpectedTip resumes only at that tip.
	atExpectedTip
)

// take binds the stream to session id if its client owns it and target
// holds, fencing the stream bound before, and returns the session's tip.
func (a *attachment) take(id common.Hash, target resumeTarget) (tip uint64, hash common.Hash, err error) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[id]
	if sess == nil || sess.owner != a.client.owner() {
		return 0, common.Hash{}, expect(codes.NotFound, "no session %x", id)
	}
	// A target that does not hold leaves the stream bound before attached.
	tip, hash, _ = sess.tip()
	switch target.kind {
	case toCheckpoint:
		if n, ok := sess.find(target.hash); !ok || n != target.number {
			return 0, common.Hash{}, expect(codes.FailedPrecondition, "checkpoint %d (%x) is not retained", target.number, target.hash)
		}
	case atExpectedTip:
		if tip != target.number || hash != target.hash {
			return 0, common.Hash{}, expect(codes.FailedPrecondition, "the tip is %d (%x), not %d (%x)", tip, hash, target.number, target.hash)
		}
	}
	sess.attach(a)
	if target.kind == toCheckpoint {
		sess.drop(target.number)
	}
	tip, hash, _ = sess.tip()
	return tip, hash, nil
}

// parent is the validated block n, if any, else the hash and state root of
// its parent, the session's tip, if h fits.
func (a *attachment) parent(n uint64, h held) (*held, common.Hash, common.Hash, error) {
	s, sess := a.svc, a.sess
	s.mu.Lock()
	defer s.mu.Unlock()
	tip, hash, root := sess.tip()
	switch {
	case n > sess.anchorNumber && n <= tip:
		// A duplicate is answered from the session alone, past no later
		// fence check.
		if err := a.fence(); err != nil {
			return nil, common.Hash{}, common.Hash{}, err
		}
		p := *sess.at(n)
		return &p, common.Hash{}, common.Hash{}, nil
	// No block follows 2^64-1.
	case tip == math.MaxUint64 || n != tip+1:
		return nil, common.Hash{}, common.Hash{}, refuse(codes.FailedPrecondition, "block %d does not extend the validated prefix at %d", n, tip)
	}
	if err := s.fits(sess, h); err != nil {
		return nil, common.Hash{}, common.Hash{}, err
	}
	return nil, hash, root, nil
}

// add appends h, validated on the session's tip, evicting retained sessions
// to hold it, unless another stream fenced the binding: the session's tip is
// then not h's parent. parent checked the session's own limits, which only
// this stream changes.
func (a *attachment) add(h held) error {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return err
	}
	if err := s.reclaim(h.size); err != nil {
		return err
	}
	a.sess.blocks = append(a.sess.blocks, h)
	return nil
}

// truncate rewinds the session to ancestor, the anchor or a validated
// block, unless another stream fenced the binding, and returns its number.
func (a *attachment) truncate(ancestor common.Hash) (uint64, error) {
	a.svc.mu.Lock()
	defer a.svc.mu.Unlock()
	if err := a.fence(); err != nil {
		return 0, err
	}
	n, ok := a.sess.find(ancestor)
	if !ok {
		return 0, expect(codes.FailedPrecondition, "%x is neither the anchor nor a validated block", ancestor)
	}
	a.epoch = a.sess.rewind(n)
	return n, nil
}

// retire retires the session at its client's Cancel, unless another stream
// fenced the binding.
func (a *attachment) retire() error {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return err
	}
	s.retire(a.sess, "eez.proof_signer.session_cancelled")
	return nil
}

// window is the session's validated blocks from..to and their parent.
func (a *attachment) window(from, to uint64) ([]*checked, common.Hash, error) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	return a.sess.window(from, to, s.limits)
}

// sign signs hash, the public-inputs hash of the session's blocks from..to,
// and makes them its proof, unless another stream fenced the binding: its
// finalization is superseded. The signature is nil in shadow mode.
func (a *attachment) sign(from, to uint64, hash common.Hash) (sig []byte, err error) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return nil, err
	}
	if s.signer != nil {
		if sig, err = s.signer.sign(hash); err != nil {
			return nil, refuse(codes.Internal, "signing: %w", err)
		}
	}
	a.sess.promote(from, to)
	return sig, nil
}

// refer stamps out, a rejection, with the stream's binding and the session's
// validated cursor, or returns fence's refusal if another stream fenced the
// binding.
func (a *attachment) refer(out *provepb.ServerFrame) error {
	a.svc.mu.Lock()
	defer a.svc.mu.Unlock()
	if err := a.fence(); err != nil {
		return err
	}
	tip, hash, _ := a.sess.tip()
	r := out.GetRejected()
	out.SessionId, out.Epoch = bytes.Clone(a.sess.id[:]), a.epoch
	r.ValidatedThrough, r.ValidatedHash = tip, hash[:]
	return nil
}
