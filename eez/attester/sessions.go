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
	"math"
	"slices"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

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
	// detached is when the session was last retained; evict ends that
	// retention Retain after.
	detached time.Time
	evict    *time.Timer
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

// usage is what the validated blocks from..to take.
func (s *session) usage(from, to uint64) usage {
	var u usage
	for _, h := range s.span(from, to) {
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
	if s.usage(from, to).exceeds(l) {
		return nil, common.Hash{}, refuse(codes.ResourceExhausted, "range %d..%d exceeds a window: %d blocks, %d bytes, %d witness items", from, to, l.Blocks, l.Bytes, l.WitnessItems)
	}
	span := s.span(from, to)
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

// rewind drops the blocks after n, the anchor or a validated block, at a
// fresh epoch, which it returns; their replacements are unproved
// (control-RPC SPEC §4, §5).
func (s *session) rewind(n uint64) uint64 {
	s.blocks = slices.Delete(s.blocks, int(n-s.anchorNumber), len(s.blocks))
	s.proved = min(s.proved, n)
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
	s.keep()
	a.sess, a.epoch = s, s.epoch
}

// keep stops the session's eviction.
func (s *session) keep() {
	if s.evict != nil {
		s.evict.Stop()
		s.evict = nil
	}
}

// admit makes room for h after the tip of sess, within its unproved
// suffix's limits and, evicting the sessions retained longest, within
// Limits.SessionsSize. Called with s.mu held.
func (s *Service) admit(sess *session, h held) error {
	l := s.limits
	tip, _, _ := sess.tip()
	if sess.usage(sess.unproved(), tip).add(h).exceeds(l) {
		return refuse(codes.ResourceExhausted, "session limits: %d blocks, %d bytes, %d witness items", l.Blocks, l.Bytes, l.WitnessItems)
	}
	if !s.reclaim(func() bool { return s.size()+h.size <= l.SessionsSize }) {
		return expect(codes.ResourceExhausted, "%d bytes of sessions, each bound to a stream", l.SessionsSize)
	}
	return nil
}

// reclaim evicts retained sessions, the one retained longest first, until
// fits; it reports whether it does. Called with s.mu held.
func (s *Service) reclaim(fits func() bool) bool {
	for !fits() {
		var oldest *session
		for _, o := range s.sessions {
			if o.live == nil && (oldest == nil || o.detached.Before(oldest.detached)) {
				oldest = o
			}
		}
		if oldest == nil {
			return false
		}
		s.retire(oldest, "eez.proof_signer.session_evicted")
	}
	return true
}

// size is the bytes of the blocks all sessions hold. Called with s.mu held.
func (s *Service) size() uint64 {
	var n uint64
	for _, sess := range s.sessions {
		for _, h := range sess.blocks {
			n += h.size
		}
	}
	return n
}

// retain keeps sess, whose stream ended, for Retain. Called with s.mu held.
func (s *Service) retain(sess *session) {
	sess.live = nil
	sess.detached = time.Now()
	var evict *time.Timer
	// The callback locks s.mu, held here: it reads evict once assigned.
	evict = time.AfterFunc(s.limits.Retain, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if sess.evict == evict {
			s.retire(sess, "eez.proof_signer.session_evicted")
		}
	})
	sess.evict = evict
}

// retire forgets sess, fencing any stream bound to it. Called with s.mu
// held.
func (s *Service) retire(sess *session, event string) {
	delete(s.sessions, sess.id)
	sess.live = nil
	sess.blocks = nil
	sess.keep()
	s.logger.Debug("[eez] session retired", "event", event, "session", sess.id)
}

// The methods below hold s.mu until they return, however they end: run
// recovers a stream's panic, which must leave the lock to the other streams.

// fence refuses the operations of a binding another stream fenced, which a
// composer may have pipelined before it resumed the session elsewhere.
// Called with s.mu held.
func (a *attachment) fence() error {
	if a.sess.live != a {
		return expect(codes.Aborted, "the session is bound to another stream")
	}
	return nil
}

// current is fence, locked.
func (a *attachment) current() error {
	a.svc.mu.Lock()
	defer a.svc.mu.Unlock()
	return a.fence()
}

// detach retains the session of a stream that ends bound to it.
func (a *attachment) detach() {
	if a.sess == nil {
		return
	}
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.sess.live == a {
		s.retain(a.sess)
	}
}

// hold registers sess and binds the stream to it, evicting the session
// retained longest at Limits.Sessions; it reports false when every session
// is bound.
func (a *attachment) hold(sess *session) bool {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.reclaim(func() bool { return len(s.sessions) < s.limits.Sessions }) {
		return false
	}
	s.sessions[sess.id] = sess
	sess.attach(a)
	return true
}

// take binds the stream to its client's session id, and returns its tip; ok
// is false without one.
func (a *attachment) take(id common.Hash) (tip uint64, hash common.Hash, ok bool) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[id]
	if sess == nil || sess.owner != a.client.owner() {
		return 0, common.Hash{}, false
	}
	sess.attach(a)
	tip, hash, _ = sess.tip()
	return tip, hash, true
}

// parent is the hash and state root of block n's parent, the session's tip,
// if h fits the session; prev is the validated block n, if any.
func (a *attachment) parent(n uint64, h held) (prev *held, hash, root common.Hash, err error) {
	s, sess := a.svc, a.sess
	s.mu.Lock()
	defer s.mu.Unlock()
	tip, hash, root := sess.tip()
	switch {
	case n > sess.anchorNumber && n <= tip:
		p := *sess.at(n)
		return &p, common.Hash{}, common.Hash{}, nil
	// No block follows 2^64-1.
	case tip == math.MaxUint64 || n != tip+1:
		return nil, common.Hash{}, common.Hash{}, refuse(codes.FailedPrecondition, "block %d does not extend the validated prefix at %d", n, tip)
	}
	if err := s.admit(sess, h); err != nil {
		return nil, common.Hash{}, common.Hash{}, err
	}
	return nil, hash, root, nil
}

// add appends h, validated on the session's tip, unless another stream
// fenced the binding: the session's tip is then not h's parent.
func (a *attachment) add(h held) error {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return err
	}
	// Other sessions grew meanwhile.
	if err := s.admit(a.sess, h); err != nil {
		return err
	}
	a.sess.blocks = append(a.sess.blocks, h)
	return nil
}

// truncate rewinds the session to ancestor, the anchor or a validated
// block, unless another stream fenced the binding, and returns its number.
func (a *attachment) truncate(ancestor common.Hash) (uint64, error) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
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

// retire retires the session, unless another stream fenced the binding.
func (a *attachment) retire(event string) error {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return err
	}
	s.retire(a.sess, event)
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
func (a *attachment) sign(from, to uint64, hash common.Hash) ([]byte, error) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := a.fence(); err != nil {
		return nil, err
	}
	var sig []byte
	if s.signer != nil {
		var err error
		if sig, err = s.signer.sign(hash); err != nil {
			return nil, refuse(codes.Internal, "signing: %w", err)
		}
	}
	a.sess.promote(from, to)
	return sig, nil
}

// refer refers out, a rejection, to the stream's binding and the session's
// validated cursor, unless another stream fenced the binding.
func (a *attachment) refer(out *provepb.ServerFrame) {
	s := a.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.fence() != nil {
		return
	}
	tip, hash, _ := a.sess.tip()
	r := out.GetRejected()
	out.SessionId, out.Epoch = bytes.Clone(a.sess.id[:]), a.epoch
	r.ValidatedThrough, r.ValidatedHash = tip, hash[:]
}
