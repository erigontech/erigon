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
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/execution/types"
)

// DefaultTicketTimeout is the default RemoteConfig.Timeout.
const DefaultTicketTimeout = 500 * time.Millisecond

// RemoteConfig sets the composers of a sequencer.
type RemoteConfig struct {
	RollupID uint64
	// Timeout bounds the wait for a Live, Future or plain Sync block's
	// answers; zero is DefaultTicketTimeout.
	Timeout time.Duration
	// Inputs returns the header inputs of the block on parent.
	Inputs func(parent *types.Header) deriver.HeaderInputs
	// Refused reports a transaction this sequencer refuses in a block on
	// parent, a block's number.
	Refused func(hash common.Hash, parent uint64) bool
	// DABudget bounds the DA bytes of a Live, Future or plain Sync block's
	// transactions (sequencer.DABudget), so that a slot settles in one
	// batch; zero for no bound.
	DABudget int
	// Import imports block without moving the head, failing
	// deriver.ErrRejected for a block the node refuses.
	Import func(ctx context.Context, block *types.Block) error
	// Header returns the canonical header of block n.
	Header func(ctx context.Context, n uint64) (*types.Header, error)
	// L1ChainID is the chain an inbound L1 transaction may name; L2ChainID
	// is the rollup's.
	L1ChainID, L2ChainID uint64
}

// Remote is the sequencer's composers: the composer processes subscribed to
// it, up to MaxComposers, each in a session of its own, asked for blocks with
// tickets and told what became of their rich Sync blocks. Server hands it
// every subscription and acknowledgement.
type Remote struct {
	// instance is chosen at random when the process starts; answers and
	// acknowledgements naming another are refused.
	instance Instance
	cfg      RemoteConfig
	logger   log.Logger

	mu       sync.Mutex
	sessions sessions
	// lastTicket is the id of the last ticket issued; the first is 1.
	lastTicket uint64
	openTicket *openTicket
	// closed are the closed tickets, oldest first.
	closed []closedTicket
	// syncAnswers are the rich Sync answers of the slot the settlement is
	// deciding; batchBuilders the composer that built each staged batch,
	// until its last disposition.
	syncAnswers   *syncAnswers
	batchBuilders map[common.Hash]*batchBuilder
	// pushed is closed when an outcome or dispose frame is pushed to any
	// session, or a subscription is ended, then replaced: each writer looks
	// at its own session then.
	pushed chan struct{}
}

// NewRemote returns the composers of the sequencer of cfg.
func NewRemote(cfg RemoteConfig, logger log.Logger) *Remote {
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultTicketTimeout
	}
	r := &Remote{cfg: cfg, logger: logger, pushed: make(chan struct{}), batchBuilders: map[common.Hash]*batchBuilder{}}
	_, _ = rand.Read(r.instance[:])
	return r
}

// Instance returns the sequencer process, as its welcome names it.
func (r *Remote) Instance() Instance { return r.instance }

// notify wakes every writer; r.mu is held.
func (r *Remote) notify() {
	close(r.pushed)
	r.pushed = make(chan struct{})
}

// pushedChan returns the channel closed at the next frame pushed or
// subscription ended.
func (r *Remote) pushedChan() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pushed
}

// subscribe serves composer process instance, named name, on a new
// subscription in its own session, ending its older one.
func (r *Remote) subscribe(instance Instance, name string) (joined, error) {
	r.mu.Lock()
	j, err := r.sessions.subscribe(instance, name, r.lastTicket+1)
	if err != nil {
		r.mu.Unlock()
		return joined{}, err
	}
	connected := len(r.sessions.connected())
	if j.replaced != nil {
		j.replaced.close(fmt.Sprintf("composer process %s subscribed again on another connection", instance))
		r.notify()
	}
	r.mu.Unlock()
	if j.replaced != nil {
		r.logger.Warn("[eez] composer subscribed again, its older subscription ended", "event", "eez.sequencer.composer.replaced",
			"instance", instance, "name", j.name)
	}
	if e := j.evicted; e != nil {
		r.logger.Warn("[eez] disconnected composer's session dropped to make room, with its unacknowledged frames", "event", "eez.sequencer.composer.left",
			"instance", e.instance, "name", e.name, "frames", len(e.outbox.frames))
	}
	if j.fresh {
		r.logger.Info("[eez] composer joined; its blocks rank behind established composers' until it is established", "event", "eez.sequencer.composer.joined",
			"instance", instance, "name", j.name, "numbering", j.numbering, "firstTicket", j.firstTicket,
			"establishedFrom", j.firstTicket+NewlyJoinedTickets, "sessions", connected)
	}
	return j, nil
}

// pushFrame queues f for composer process composer in its session of
// numbering and returns its sequence number. False when that session is
// gone, also when the process came back in a new session, whose numbering
// says nothing of the old one's blocks and batches; or when the process left
// MaxUnacknowledged frames unacknowledged: then its session goes and it is
// refused until it restarts.
func (r *Remote) pushFrame(composer Instance, numbering uint64, f *composepb.Frame) (uint64, bool) {
	r.mu.Lock()
	s := r.sessions.get(composer)
	if s == nil || s.outbox.numbering != numbering {
		r.mu.Unlock()
		r.logger.Warn("[eez] frame for a composer dropped: its session is gone", "event", "eez.sequencer.composer.frame_dropped",
			"composer", composer, "numbering", numbering)
		return 0, false
	}
	seq, ok := s.outbox.push(r.cfg.RollupID, f)
	if !ok {
		r.sessions.refuse(composer)
		s.end(fmt.Sprintf("this composer process left %d outcome and dispose frames unacknowledged and missed the ones after; restart it", MaxUnacknowledged))
	}
	r.notify()
	r.mu.Unlock()
	if !ok {
		r.logger.Error("[eez] composer left too many frames unacknowledged; its session dropped, refused until it restarts", "event", "eez.sequencer.composer.frames_overflowed",
			"instance", composer, "frames", len(s.outbox.frames)+1, "max", MaxUnacknowledged)
	}
	return seq, ok
}

// isOpen reports whether ticket id is being answered.
func (r *Remote) isOpen(id uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.openTicket != nil && r.openTicket.ticket.GetId() == id
}

// isCurrent reports whether subscription id is its session's latest and open.
func (r *Remote) isCurrent(id uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions.current(id) != nil
}

// framesAfter returns the outcome and dispose frames after seq after for
// subscription id; false once it is no longer its session's latest.
func (r *Remote) framesAfter(id, after uint64) ([]*composepb.Frame, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sessions.current(id)
	if s == nil {
		return nil, false
	}
	return s.outbox.after(after), true
}

// acknowledge drops the frames through through that the composer process
// holding secret applied, of those sequencer process sequencer sent in
// numbering. Any mismatch is logged and refused.
func (r *Remote) acknowledge(secret []byte, sequencer Instance, numbering, through uint64) error {
	refused := func(reason string) error {
		r.logger.Warn("[eez] acknowledgement refused", "event", "eez.sequencer.composer.acknowledgement_refused",
			"sequencer", sequencer, "numbering", numbering, "through", through, "reason", reason)
		return fmt.Errorf("%s", reason)
	}
	if sequencer != r.instance {
		return refused(fmt.Sprintf("it acknowledges frames of sequencer process %s; this is %s", sequencer, r.instance))
	}
	r.mu.Lock()
	s := r.sessions.get(InstanceOf(secret))
	if s == nil {
		r.mu.Unlock()
		return refused("no session of this sequencer process belongs to the secret")
	}
	ok, current := s.outbox.acknowledge(numbering, through), s.outbox.numbering
	r.mu.Unlock()
	if !ok {
		return refused(fmt.Sprintf("the frames are in numbering %d, not %d", current, numbering))
	}
	return nil
}

// endSubscription ends subscription id's stream with reason while it is its
// session's latest; the session stays, disconnected.
func (r *Remote) endSubscription(id uint64, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.sessions.current(id); s != nil {
		s.end(reason)
	}
}

// unsubscribe records that subscription id ended; its session stays,
// disconnected.
func (r *Remote) unsubscribe(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions.unsubscribe(id)
}
