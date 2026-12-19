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

package sequencer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider"
)

// DefaultMaxDepth is the default MaxDepth.
const DefaultMaxDepth = 64

// offGridStall is the number of consecutive Sync blocks skipped off the grid
// that logs a stall.
const offGridStall = 3

// Kind is the role of a produced block in its slot.
type Kind uint8

const (
	// Live blocks are produced on the L2 cadence.
	Live Kind = iota
	// Future blocks are produced ahead of their timestamps while the proof
	// runs.
	Future
	// Sync is the slot's last block, which the next L1 block settles.
	Sync
)

func (k Kind) String() string {
	switch k {
	case Future:
		return "future"
	case Sync:
		return "sync"
	}
	return "live"
}

// ErrComposerUnavailable reports a block no composer gave.
var ErrComposerUnavailable = errors.New("no block from a composer")

// BlockBuilder asks composers for the Live, Future and plain Sync blocks.
type BlockBuilder interface {
	// Build returns the kind child of parent at ts, imported without moving
	// the head. within, when positive, is the most it waits for composers,
	// which may be less than it would otherwise wait. It fails
	// ErrComposerUnavailable when no composer gave a block it took.
	Build(ctx context.Context, kind Kind, parent *types.Header, ts uint64, within time.Duration) (*types.Block, error)
}

// Mode is how a Sync slot is composed.
type Mode uint8

const (
	// ModeSteady is a slot on time: its batch targets the L1 block after the
	// anchor.
	ModeSteady Mode = iota
	// ModeCatchup is a slot of a head behind the schedule: its Sync block
	// carries no cross-chain content.
	ModeCatchup
	// ModeEmpty is a slot too late for its proof to reach the next L1 block,
	// or a Sync height whose timestamp came before its trigger: its Sync block
	// is empty and settles in a later batch.
	ModeEmpty
)

func (m Mode) String() string {
	switch m {
	case ModeCatchup:
		return "catchup"
	case ModeEmpty:
		return "empty"
	}
	return "steady"
}

// Composed is a composer's answer for a Sync slot.
type Composed struct {
	// Block, when set, is the Sync block.
	Block *types.Block
	// Empty, without Block, has the sequencer build an empty Sync block;
	// with neither, it fills the block from the pool, empty in a late slot.
	Empty bool
}

// SyncSlotComposer composes the Sync blocks of a sequencer's slots.
type SyncSlotComposer interface {
	// ComposeSyncSlot answers for the Sync block on parent with timestamp
	// ts, its batch built on L1 block l1Parent and aimed at the next one,
	// or in ModeEmpty at the next one available.
	ComposeSyncSlot(ctx context.Context, parent *types.Header, ts uint64, l1Parent L1Ref, mode Mode) Composed
	// SyncCommitted takes the Sync block committed for the slot composed
	// last, on the sequencer's goroutine before its next trigger and outside
	// the follower's loop; the composer posts its batch here. The block's
	// witness may be missing, its capture having failed. A block of
	// Substitute is not handed back.
	SyncCommitted(ctx context.Context, sync *types.Header)
	// RecoverFailed handles the bundles that failed on L1, replacing each
	// failed Sync block through Sequencer.Substitute. It runs before every
	// trigger reads the head, which it may move.
	RecoverFailed(ctx context.Context)
	// AwaitsVerdict reports whether a posted batch that L1 may yet fail, or
	// settle in part, would then have its Sync block replaced, with the blocks
	// above it.
	AwaitsVerdict() bool
}

// Committer is the follower seen by the sequencer.
type Committer interface {
	// Head returns the header of the head block.
	Head(ctx context.Context) (*types.Header, error)
	// Produce builds the block of inputs in on the head from txs and makes
	// it the head, running hook when set. follower.ErrStaleParent reports a
	// head that has moved.
	Produce(ctx context.Context, in deriver.HeaderInputs, txs txnprovider.TxnProvider, hook follower.CommitHook) (*types.BlockWithReceipts, error)
	// Insert makes blocks, the first a child of the head, the head, running
	// hook when set. follower.ErrStaleParent reports a head that has moved.
	Insert(ctx context.Context, blocks []*types.Block, hook follower.CommitHook) error
	// HeadBefore moves the head back to the parent of block and returns it;
	// follower.ErrBelowSafe reports a block at or below the safe block,
	// follower.ErrNotCanonical one another block has replaced.
	HeadBefore(ctx context.Context, block *types.Header) (*types.Header, error)
	// Settled returns the block the latest settlement ended at.
	Settled() uint64
}

// Witnesses captures the execution witness of each produced block.
type Witnesses interface {
	// Pin snapshots the head's state for the witness of its child.
	Pin(ctx context.Context) (interface{ Close() }, error)
	// Record builds and keeps the witness of block h, a child of pin's head.
	Record(ctx context.Context, pin interface{ Close() }, h *types.Header) error
}

// Announcements signs each produced block.
type Announcements interface {
	// Announce signs and keeps the announcement of block h alone, a block
	// about to become the head.
	Announce(ctx context.Context, h *types.Header) error
	// Record signs and keeps the announcement of block h, the head, and those
	// of the unsettled blocks below it that lack one, as far back as it keeps
	// announcements, a bounded number per call.
	Record(ctx context.Context, h *types.Header) error
}

// Config tunes a Sequencer.
type Config struct {
	Timing Timing
	// FeeRecipient is the beneficiary of produced blocks; zero selects the
	// chain's fee collector.
	FeeRecipient common.Address
	// MaxDepth pauses a steady slot once the head runs that many blocks past
	// the latest settlement; zero disables it. The next trigger is a catch-up,
	// which ignores it: pausing that too would stop a slot whose settlement
	// failed from being produced again. It bounds no depth through a stall.
	MaxDepth uint64
	// DABudget bounds the DA bytes of each block's transactions; zero is
	// DABudget(K, MaxBatchGas).
	DABudget int
	// Witnesses, when set, captures each produced block's witness.
	Witnesses Witnesses
	// Announcements, when set, signs each produced block.
	Announcements Announcements
	// Composer, when set, composes the Sync blocks.
	Composer SyncSlotComposer
	// Builder, when set, asks composers for the other blocks; the sequencer
	// builds a block itself from the pool when none gives one.
	Builder BlockBuilder
	// Held, when set, reports a transaction the composer holds: blocks take
	// it only from the composer, though a replaced block returned it to the
	// pool.
	Held func(common.Hash) bool
	// Refused, when set, reports a cross-chain transaction of a block a fork
	// choice dropped, which no block on parent, of that number, carries
	// within its window (deriver.RefusedBlocks).
	Refused func(hash common.Hash, parent uint64) bool
	// Now, when set, is the clock.
	Now func() time.Time
}

// Sequencer produces an EEZ chain's blocks from the pool on the triggers of
// its schedule.
type Sequencer struct {
	cfg         Config
	l2          *config.L2Config
	beneficiary common.Address
	committer   Committer
	pool        txnprovider.TxnProvider
	logger      log.Logger
	now         func() time.Time
	// latest is the latest trigger; nil before the first.
	latest *SyncSlot
	// offGrid counts consecutive Sync blocks skipped off the grid.
	offGrid int
	// fallbacks counts the blocks built since a composer's last.
	fallbacks uint64
	// replacing is a substitution whose sibling failed to build, kept in
	// memory as the composer's recovery is.
	replacing *replacement

	statusMu sync.Mutex
	status   Status
}

// Status is a snapshot of a sequencer's production.
type Status struct {
	// Produced counts the blocks produced per Kind.
	Produced [3]uint64
	// Last is the latest produced block.
	Last *types.Header
	// SyncHeight is the Sync block of the latest trigger.
	SyncHeight uint64
	// OffGridSkips counts consecutive Sync blocks skipped off the grid.
	OffGridSkips int
}

// New returns a sequencer of the chain cc, producing on committer from pool.
// Only the rollup0 rule set is supported.
func New(cc *chain.Config, cfg Config, committer Committer, pool txnprovider.TxnProvider, logger log.Logger) (*Sequencer, error) {
	l2, ok := cc.L2.(*config.L2Config)
	if !ok {
		return nil, fmt.Errorf("chain %s is not an EEZ chain", cc.ChainName)
	}
	if l2.RollupX != nil {
		return nil, errors.New("the sequencer produces rollup0 chains only")
	}
	if err := cfg.Timing.Validate(); err != nil {
		return nil, err
	}
	if want := time.Duration(l2.BlockInterval) * time.Second; cfg.Timing.L2 != want {
		return nil, fmt.Errorf("%w: L2 block time %s, the chain's is %s", ErrTiming, cfg.Timing.L2, want)
	}
	if cfg.DABudget == 0 {
		cfg.DABudget = DABudget(cfg.Timing.K(), MaxBatchGas)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Sequencer{cfg: cfg, l2: l2, beneficiary: beneficiaryOf(cc, cfg.FeeRecipient), committer: committer, pool: pool, logger: logger, now: cfg.Now}, nil
}

// Status returns the sequencer's production so far. It is safe to call
// concurrently with Run.
func (s *Sequencer) Status() Status {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	return s.status
}

// Run handles the events of events until ctx ends or events closes. A
// failed trigger is logged; the next one starts from the head again.
func (s *Sequencer) Run(ctx context.Context, events <-chan Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-events:
			if !ok {
				s.logger.Error("[eez] sequencer schedule closed, sequencer stops", "event", "eez.sequencer.schedule_rx.closed")
				return
			}
			if err := s.handle(ctx, e, func() bool { return len(events) > 0 }); err != nil && ctx.Err() == nil {
				loadMetrics().triggerFailed.Inc()
				s.logger.Error("[eez] sequencer trigger failed", "event", "eez.sequencer.advance.failed", "err", err)
			}
		}
	}
}

// Handle produces what e asks for.
func (s *Sequencer) Handle(ctx context.Context, e Event) error {
	return s.handle(ctx, e, func() bool { return false })
}

// handle produces what e asks for; waiting reports an event behind it.
func (s *Sequencer) handle(ctx context.Context, e Event, waiting func() bool) error {
	if c := s.cfg.Composer; c != nil {
		c.RecoverFailed(ctx)
	}
	if err := s.pending(ctx); err != nil {
		return err
	}
	var err error
	switch e := e.(type) {
	case LiveTick:
		err = s.liveTick(ctx, waiting)
	case SyncSlot:
		err = s.syncSlot(ctx, e)
	}
	if errors.Is(err, follower.ErrStaleParent) {
		// Derivation moved the head under the trigger; the next one starts
		// from the new head.
		s.logger.Debug("[eez] head moved under the sequencer", "event", "eez.sequencer.stale_parent", "err", err)
		return nil
	}
	return err
}

// liveTick builds every block whose timestamp has arrived, returning after
// one when an event waits. It builds none before the first trigger, whose
// Sync height gives the grid, nor on a block L1's verdict may replace.
func (s *Sequencer) liveTick(ctx context.Context, waiting func() bool) error {
	if s.latest == nil {
		return nil
	}
	if c := s.cfg.Composer; c != nil && c.AwaitsVerdict() {
		s.logger.Debug("[eez] batch awaits its L1 verdict, Live tick builds nothing", "event", "eez.sequencer.live_tick.awaits_l1_verdict")
		return nil
	}
	for {
		head, err := s.dueChild(ctx)
		if err != nil || head == nil {
			return err
		}
		if waiting() {
			s.logger.Debug("[eez] Live tick yields to the next event", "event", "eez.sequencer.live_tick.yielded", "head", head.Number.Uint64())
			return nil
		}
	}
}

// dueChild commits the head's child once its timestamp has arrived and
// returns it: a Live block, or on a Sync height no trigger built, the empty
// block a batch can end at. Nil when none is due or the depth pauses it.
func (s *Sequencer) dueChild(ctx context.Context) (*types.Header, error) {
	head, err := s.committer.Head(ctx)
	if err != nil {
		return nil, err
	}
	height, ts := head.Number.Uint64()+1, head.Time+s.l2.BlockInterval
	if time.Unix(int64(ts), 0).After(s.now()) || s.paused(head) {
		return nil, nil
	}
	if !s.cfg.Timing.OnSyncGrid(height, s.latest.Height) {
		return s.produce(ctx, Live, head)
	}
	s.logger.Info("[eez] no trigger built the Sync height by its timestamp, its block is empty", "event", "eez.sequencer.live_tick.empty_sync_height",
		"height", height, "time", ts, "latestSyncHeight", s.latest.Height)
	return s.syncBlock(ctx, head, ts, s.latest.L1Head, ModeEmpty)
}

// syncSlot produces the rest of the slot: its Live, Future and Sync blocks,
// or a Catchup toward it whose Sync block keeps its grid.
func (s *Sequencer) syncSlot(ctx context.Context, slot SyncSlot) error {
	s.latest = &slot
	head, err := s.committer.Head(ctx)
	if err != nil {
		return err
	}
	c := s.cfg.Timing.Compose(head.Number.Uint64(), slot.Height, MaxCatchup)
	s.logger.Info("[eez] Sync slot", "event", "eez.sequencer.sync_slot.composition", "head", head.Number.Uint64(), "height", slot.Height,
		"time", slot.Time, "l1Head", slot.L1Head.Number, "shape", c.Shape, "live", c.Live, "future", c.Future)
	s.statusMu.Lock()
	s.status.SyncHeight = slot.Height
	s.statusMu.Unlock()
	switch c.Shape {
	case Catchup:
		// Each block commits on the one before it, so the Sync block keeps its
		// height; a head moved by derivation fails the next with ErrStaleParent.
		if head, err = s.catchup(ctx, head, c.Live); err != nil {
			return err
		}
		if _, err = s.syncBlock(ctx, head, head.Time+s.l2.BlockInterval, slot.L1Head, ModeCatchup); err != nil {
			return err
		}
		s.setOffGrid(0)
	case Slot:
		// Each block may wait its share of the time left to the Sync block's
		// compose deadline.
		if head, err = s.produceN(ctx, Live, head, c.Live, slot.Time, c.Future); err != nil || head == nil {
			return err
		}
		if head, err = s.produceN(ctx, Future, head, c.Future, slot.Time, 0); err != nil || head == nil {
			return err
		}
		if s.paused(head) {
			return nil
		}
		// A Sync block off the grid would settle a root derivation does not
		// rebuild.
		if next := head.Time + s.l2.BlockInterval; next != slot.Time {
			s.offGridSkip("parent + L2 block time is not the slot's timestamp", "head", head.Number.Uint64(), "expected", next, "time", slot.Time)
			return nil
		}
		mode := ModeSteady
		if s.late(slot.Time) {
			mode = ModeEmpty
			s.logger.Warn("[eez] Sync slot too late for the next L1 block", "event", "eez.sequencer.sync_slot.deferred_late",
				"height", slot.Height, "time", slot.Time, "l1Head", slot.L1Head.Number)
		}
		if _, err = s.syncBlock(ctx, head, slot.Time, slot.L1Head, mode); err != nil {
			return err
		}
		s.setOffGrid(0)
	}
	return nil
}

// Substitute replaces failed, a Sync block whose bundle failed on L1, with an
// empty Sync block on its parent; a composer calls it from RecoverFailed. It
// fails with follower.ErrBelowSafe once L1 settled that height,
// follower.ErrNotCanonical once another block replaced failed, and
// follower.ErrStaleParent when derivation moves the head between the
// rollback and the sibling. A sibling that fails to build leaves the head on
// the parent, where the triggers produce nothing until a retry builds it.
func (s *Sequencer) Substitute(ctx context.Context, failed *types.Header) (*types.Header, error) {
	parent, err := s.parentOf(ctx, failed)
	if err != nil {
		return nil, err
	}
	h, err := s.build(ctx, Sync, parent, noTxns{})
	if err != nil {
		s.replacing = &replacement{failed: failed.Hash(), parent: parent.Hash(), err: err}
		return nil, err
	}
	s.replacing = nil
	s.logger.Warn("[eez] failed Sync block substituted with its empty sibling", "event", "eez.composer.recovery.substituted",
		"number", h.Number.Uint64(), "hash", h.Hash())
	return h, nil
}

// replacement is a substitution of the block failed whose sibling failed to
// build on parent with err.
type replacement struct {
	failed, parent common.Hash
	err            error
}

// ErrSubstitutionPending fails a trigger while a failed Sync block's sibling
// has yet to build on the head.
var ErrSubstitutionPending = errors.New("failed Sync block's sibling not built yet")

// parentOf moves the head back to the parent of failed and returns it. A
// substitution of failed whose sibling failed to build left it there.
func (s *Sequencer) parentOf(ctx context.Context, failed *types.Header) (*types.Header, error) {
	if r := s.replacing; r != nil && r.failed == failed.Hash() {
		head, err := s.committer.Head(ctx)
		if err != nil {
			return nil, err
		}
		if head.Hash() == r.parent {
			return head, nil
		}
	}
	return s.committer.HeadBefore(ctx, failed)
}

// pending fails with ErrSubstitutionPending while a substitution's sibling
// has yet to build on the head, where the trigger produces nothing until a
// retry builds it; one the head moved away from is dropped.
func (s *Sequencer) pending(ctx context.Context) error {
	r := s.replacing
	if r == nil {
		return nil
	}
	head, err := s.committer.Head(ctx)
	if err != nil {
		return err
	}
	if head.Hash() != r.parent {
		s.replacing = nil
		return nil
	}
	return fmt.Errorf("%w: block %d replacing %x: %w", ErrSubstitutionPending, head.Number.Uint64()+1, r.failed, r.err)
}

// late reports whether a proof started now reaches L1 after the submission
// deadline of the Sync block at ts.
func (s *Sequencer) late(ts uint64) bool {
	deadline := time.Unix(int64(ts), 0).Add(-s.cfg.Timing.Slack)
	return s.now().Add(s.cfg.Timing.Proof).After(deadline)
}

// syncBlock commits the Sync block on parent: the composer's, else one from
// the pool, empty when the composer asks or in ModeEmpty, and hands it to the
// composer.
func (s *Sequencer) syncBlock(ctx context.Context, parent *types.Header, ts uint64, l1Parent L1Ref, mode Mode) (*types.Header, error) {
	var answer Composed
	c := s.cfg.Composer
	if c != nil {
		answer = c.ComposeSyncSlot(ctx, parent, ts, l1Parent, mode)
	}
	var (
		sync *types.Header
		err  error
	)
	switch {
	case answer.Block != nil:
		sync, err = s.insert(ctx, Sync, answer.Block)
	case answer.Empty || mode == ModeEmpty:
		sync, err = s.build(ctx, Sync, parent, noTxns{})
	default:
		sync, err = s.produce(ctx, Sync, parent)
	}
	if err != nil {
		return nil, err
	}
	if c != nil {
		c.SyncCommitted(ctx, sync)
	}
	return sync, nil
}

// catchup produces the n Live blocks of a Catchup on head.
func (s *Sequencer) catchup(ctx context.Context, head *types.Header, n uint64) (*types.Header, error) {
	sync := head.Number.Uint64() + n + 1
	for range n {
		var err error
		if head, err = s.fill(ctx, Live, head, sync); err != nil {
			return nil, err
		}
	}
	return head, nil
}

// fill produces the block of kind on parent below the Sync block at sync.
// With a composer, a block on its grid is empty, as a Sync block is: a range
// over one posting's limits settles in chunks, each ending at an empty grid
// block.
func (s *Sequencer) fill(ctx context.Context, kind Kind, parent *types.Header, sync uint64) (*types.Header, error) {
	if s.cfg.Composer != nil && s.cfg.Timing.OnSyncGrid(parent.Number.Uint64()+1, sync) {
		return s.build(ctx, kind, parent, noTxns{})
	}
	return s.produce(ctx, kind, parent)
}

// produceN produces n blocks of kind on head, followed by after more before
// the Sync block at slot, and returns the new head; nil when the depth
// pauses it.
func (s *Sequencer) produceN(ctx context.Context, kind Kind, head *types.Header, n, slot, after uint64) (*types.Header, error) {
	for i := range n {
		if s.paused(head) {
			return nil, nil
		}
		var err error
		share, ok := s.cfg.Timing.Share(s.now(), slot, n-i+after)
		if head, err = s.compose(ctx, kind, head, share, ok); err != nil {
			return nil, err
		}
	}
	return head, nil
}

// produce builds the block of kind after parent: a composer's, else its own.
func (s *Sequencer) produce(ctx context.Context, kind Kind, parent *types.Header) (*types.Header, error) {
	return s.compose(ctx, kind, parent, 0, false)
}

// compose commits the block of kind after parent that a composer gives, else
// one it builds from the pool. With bounded, a composer gets within, and
// none is asked with less than MinTicket.
func (s *Sequencer) compose(ctx context.Context, kind Kind, parent *types.Header, within time.Duration, bounded bool) (*types.Header, error) {
	b := s.cfg.Builder
	if b == nil {
		return s.own(ctx, kind, parent)
	}
	if bounded && within < MinTicket {
		head, err := s.own(ctx, kind, parent)
		if err == nil {
			s.logger.Info("[eez] too little time for a ticket, block built from the pool", "event", "eez.sequencer.block.built_without_ticket",
				"kind", kind, "number", head.Number.Uint64(), "hash", head.Hash(), "givenMs", within.Milliseconds())
		}
		return head, err
	}
	block, err := b.Build(ctx, kind, parent, s.Inputs(parent).Time, within)
	switch {
	case err == nil:
		s.fallbacks = 0
		return s.insert(ctx, kind, block)
	case !errors.Is(err, ErrComposerUnavailable):
		return nil, err
	}
	head, ownErr := s.own(ctx, kind, parent)
	if ownErr != nil {
		return nil, ownErr
	}
	s.fallbacks++
	lvl := log.LvlWarn
	// A composer that misses a Sync trigger's shorter tickets but serves the
	// other blocks stays under one slot's blocks.
	if s.fallbacks >= s.cfg.Timing.K() {
		lvl = log.LvlError
	}
	s.logger.Log(lvl, "[eez] no block from a composer, built from the pool", "event", "eez.sequencer.block.fallback",
		"kind", kind, "number", head.Number.Uint64(), "hash", head.Hash(), "inARow", s.fallbacks, "reason", err)
	return head, nil
}

// own builds the block of kind after parent from the pool.
func (s *Sequencer) own(ctx context.Context, kind Kind, parent *types.Header) (*types.Header, error) {
	txs, err := blockTxns(ctx, s.pool, parent, s.cfg.DABudget, s.cfg.Held, s.cfg.Refused, s.logger)
	if err != nil {
		return nil, err
	}
	return s.build(ctx, kind, parent, txs)
}

// build builds the block of kind after parent from txs.
func (s *Sequencer) build(ctx context.Context, kind Kind, parent *types.Header, txs txnprovider.TxnProvider) (*types.Header, error) {
	in := s.Inputs(parent)
	return s.commit(ctx, kind, in.Number, func(ctx context.Context, hook follower.CommitHook) (*types.Block, error) {
		built, err := s.committer.Produce(ctx, in, txs, hook)
		if err != nil {
			return nil, err
		}
		return built.Block, nil
	})
}

// insert commits block, a composer's block of kind, on the head.
func (s *Sequencer) insert(ctx context.Context, kind Kind, block *types.Block) (*types.Header, error) {
	if a := s.cfg.Announcements; a != nil {
		// Its hash is known: followers find the announcement with the head. A
		// failure is retried once the block is the head, and the blocks below
		// wait for that too: derivation may be replacing them now.
		_ = a.Announce(ctx, block.Header())
	}
	return s.commit(ctx, kind, block.NumberU64(), func(ctx context.Context, hook follower.CommitHook) (*types.Block, error) {
		return block, s.committer.Insert(ctx, []*types.Block{block}, hook)
	})
}

// Inputs returns the header inputs of the block the sequencer builds on
// parent.
func (s *Sequencer) Inputs(parent *types.Header) deriver.HeaderInputs {
	return nextInputs(s.l2, s.beneficiary, parent)
}

// commit runs put, which makes block number the head and runs hook, which
// records the block's witness.
func (s *Sequencer) commit(ctx context.Context, kind Kind, number uint64, put func(ctx context.Context, hook follower.CommitHook) (*types.Block, error)) (*types.Header, error) {
	// The witness belongs to the block, which can commit after ctx ends.
	wctx := context.WithoutCancel(ctx)
	var pin interface{ Close() }
	var pinErr error
	defer func() {
		if pin != nil {
			pin.Close()
		}
	}()
	// Before derivation resumes: a block it replaces has no witness to build.
	record := func(h *types.Header) {
		// Before the witness: followers read the head as soon as it moves.
		if a := s.cfg.Announcements; a != nil {
			if err := a.Record(wctx, h); err != nil {
				loadMetrics().announceFailed.Inc()
				s.logger.Error("[eez] produced block without an announcement", "event", "eez.sequencer.announcement.failed", "number", number, "err", err)
			}
		}
		switch {
		case pinErr != nil:
			s.witnessFailed(number, pinErr)
		case pin != nil:
			if err := s.cfg.Witnesses.Record(wctx, pin, h); err != nil {
				s.witnessFailed(number, err)
			}
		}
	}
	// The pin must hold the parent's state: taken in the command, on the
	// parent before the block commits, so no read transaction waits for it.
	hook := func() func(*types.Header) {
		if w := s.cfg.Witnesses; w != nil {
			pin, pinErr = w.Pin(wctx)
		}
		return record
	}
	b, err := put(ctx, hook)
	if err != nil {
		return nil, err
	}
	h := b.Header()
	s.logger.Info("[eez] produced block", "event", "eez.sequencer.block.produced", "kind", kind, "number", h.Number.Uint64(),
		"hash", h.Hash(), "time", h.Time, "txs", len(b.Transactions()))
	s.statusMu.Lock()
	s.status.Produced[kind]++
	s.status.Last = h
	s.statusMu.Unlock()
	m := loadMetrics()
	m.produced[kind].Inc()
	m.head.SetUint64(h.Number.Uint64())
	return h, nil
}

// witnessFailed logs a block left without a witness, which no attester can
// prove.
func (s *Sequencer) witnessFailed(number uint64, err error) {
	loadMetrics().witnessFailed.Inc()
	s.logger.Error("[eez] produced block without a witness", "event", "eez.sequencer.witness.failed", "number", number, "err", err)
}

// paused reports whether head has reached the cap on blocks ahead of the
// latest settlement.
func (s *Sequencer) paused(head *types.Header) bool {
	if s.cfg.MaxDepth == 0 {
		return false
	}
	settled := s.committer.Settled()
	depth := head.Number.Uint64() - min(head.Number.Uint64(), settled)
	if depth < s.cfg.MaxDepth {
		return false
	}
	s.logger.Debug("[eez] sequencer paused at the speculative cap", "event", "eez.sequencer.speculative.paused", "head", head.Number.Uint64(),
		"settled", settled, "depth", depth, "max", s.cfg.MaxDepth)
	return true
}

// offGridSkip records a Sync block skipped off the grid; a run of them is a
// stall.
func (s *Sequencer) offGridSkip(why string, ctx ...any) {
	s.setOffGrid(s.offGrid + 1)
	loadMetrics().offGridSkips.Inc()
	s.logger.Warn("[eez] Sync block skipped off the grid: "+why, append([]any{"event", "eez.sequencer.sync_slot.off_grid_skipped"}, ctx...)...)
	if s.offGrid >= offGridStall {
		s.logger.Error("[eez] consecutive Sync blocks skipped off the grid, production is not advancing", "event", "eez.sequencer.sync_slot.off_grid_stalled",
			"skips", s.offGrid)
	}
}

func (s *Sequencer) setOffGrid(n int) {
	s.offGrid = n
	s.statusMu.Lock()
	s.status.OffGridSkips = n
	s.statusMu.Unlock()
}
