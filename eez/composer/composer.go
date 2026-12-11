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

package composer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/post"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

// errOverBudget reports a batch whose posting exceeds the gas limit.
var errOverBudget = errors.New("posting over the gas limit")

// DefaultL1Read is the default of Config.L1Read.
const DefaultL1Read = 2 * time.Second

// Chain is the local chain a composer settles; a height without a canonical
// block reads as nil.
type Chain interface {
	BlockByNumber(ctx context.Context, number uint64) (*types.Block, error)
	HeaderByNumber(ctx context.Context, number uint64) (*types.Header, error)
}

// Witnesses holds the witnesses of the sequencer's blocks.
type Witnesses interface {
	Get(ctx context.Context, number uint64, hash common.Hash) (json.RawMessage, error)
}

// Prover gathers the attestations of settlement windows.
type Prover interface {
	ProveBy(ctx context.Context, w *prove.Window, start time.Time, per time.Duration) ([]prove.Attestation, error)
}

// Prevalidator sends committed blocks to the provers ahead of their proofs;
// load reads one, its witness and the anchor a session begins at.
type Prevalidator interface {
	Prevalidate(ctx context.Context, rollupID, number uint64, load func(ctx context.Context) (*types.Header, *types.Block, *prove.Witness, error))
}

// Poster signs postings and sends them to L1.
type Poster interface {
	Sign(ctx context.Context, input []byte, gas uint64) (types.Transaction, error)
	Send(ctx context.Context, txs []types.Transaction, target post.Target) (post.Sent, error)
}

// Config sets a composer.
type Config struct {
	Batcher *Batcher
	// K is the number of blocks between Sync blocks.
	K uint64
	// MaxBlocks bounds the blocks of a batch, a multiple of K.
	MaxBlocks uint64
	// MaxGas is the gas limit of a posting.
	MaxGas uint64
	// Proof is the time a proof takes; Slack the time a bundle needs to
	// reach the builder before its block.
	Proof, Slack time.Duration
	// L1Read bounds an L1 read on the sequencer's goroutine, so that a node
	// that stops answering does not hold block production; zero is
	// DefaultL1Read.
	L1Read time.Duration
	// Poster is the address the composer posts from; ExpectExternal
	// reports settlements from other posters as expected, not as errors.
	Poster         common.Address
	ExpectExternal bool
}

// Composer settles the sequencer's blocks on L1 with anchor-only batches:
// one batch in flight at a time, from derivation's cursor to an empty Sync
// block, or to an empty grid block when the backlog exceeds MaxBlocks.
type Composer struct {
	cfg       Config
	chain     Chain
	witnesses Witnesses
	prover    Prover
	poster    Poster
	observer  *Observer
	// cursor is derivation's last settled block, finalized its last final
	// one, l1Finalized L1's last finalized block.
	cursor, finalized, l1Finalized func() uint64
	// headTo moves the head back to a block.
	headTo func(ctx context.Context, hash common.Hash) error
	// local applies outcomes and dispositions to the held transactions;
	// substitute replaces a failed Sync block with an empty one.
	local      *Local
	substitute func(ctx context.Context, failed *types.Header) (*types.Header, error)
	// x, when set, composes cross-chain effects in steady slots.
	x      *CrossChain
	logger log.Logger
	// now times a composition against its slot's proof start.
	now func() time.Time

	ledger *Ledger[*Held]
	// pending is the posting ComposeSyncSlot decided for SyncCommitted.
	pending emission
	// tickets counts the tickets issued. answered is the composition and
	// block the last rich answer carries, which the settlement's ledger
	// records until it keeps compose.v1's transactions.
	tickets  uint64
	answered emission
	// importBlock imports a rich Sync block and records its witness without
	// committing it; importing is the block being proven, which reads of
	// its height serve.
	importBlock func(ctx context.Context, block *types.Block) error
	importing   atomic.Pointer[types.Block]
	// last is the cursor RecoverFailed saw last.
	last uint64
	// settlements returns derivation's settlements of a range of blocks.
	// Once attribution started, attributed holds the settlements attributed
	// that derivation keeps, oldest first, and attributedTo the block
	// attribution resumes after when none is left.
	settlements        func(from, to uint64) []deriver.Record
	attributed         []deriver.Record
	attributedTo       uint64
	attributionStarted bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// closing, set by Close under closeMu, stops prevalidations starting.
	closeMu sync.Mutex
	closing bool
}

var _ sequencer.SyncSlotComposer = (*Composer)(nil)

// New returns a composer of chain, whose sends and observers run until
// Close. headTo rewinds the chain below a block with no witness, which no
// batch can prove.
func New(cfg Config, chain Chain, witnesses Witnesses, prover Prover, poster Poster, observer *Observer, cursor, finalized, l1Finalized func() uint64, headTo func(context.Context, common.Hash) error, logger log.Logger) *Composer {
	if cfg.L1Read == 0 {
		cfg.L1Read = DefaultL1Read
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Composer{
		cfg: cfg, chain: chain, witnesses: witnesses, prover: prover, poster: poster, observer: observer,
		cursor: cursor, finalized: finalized, l1Finalized: l1Finalized, headTo: headTo, logger: logger,
		ledger: NewLedger[*Held](), ctx: ctx, cancel: cancel, now: time.Now,
	}
}

// Recover sets what a failed batch carrying held transactions is recovered
// with: the pool that holds them, and the sequencer's substitution of its
// Sync block.
func (c *Composer) Recover(pool *HeldPool, substitute func(ctx context.Context, failed *types.Header) (*types.Header, error)) {
	c.hold(pool)
	c.substitute = substitute
}

// hold has the held transactions of pool answered and disposed of.
func (c *Composer) hold(pool *HeldPool) {
	if pool != nil && (c.local == nil || c.local.pool != pool) {
		c.local = NewLocal(pool, c.logger)
	}
}

// Settlements sets derivation's index of settlements, which returns those
// that settled blocks from..to in order, and attributes each one
// derivation passes to its poster.
func (c *Composer) Settlements(settlements func(from, to uint64) []deriver.Record) {
	c.settlements = settlements
}

// Close stops the observers and prevalidations.
func (c *Composer) Close() {
	c.closeMu.Lock()
	c.closing = true
	c.closeMu.Unlock()
	c.cancel()
	c.wg.Wait()
}

// Prevalidate offers block h, whose witness the node just recorded, to the
// provers' sessions without waiting; a session begins at the settled cursor.
func (c *Composer) Prevalidate(h *types.Header) {
	p, ok := c.prover.(Prevalidator)
	if !ok {
		return
	}
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closing {
		return
	}
	n, hash := h.Number.Uint64(), h.Hash()
	c.wg.Go(func() {
		p.Prevalidate(c.ctx, c.cfg.Batcher.RollupID, n, func(ctx context.Context) (*types.Header, *types.Block, *prove.Witness, error) {
			cursor := c.cursor()
			if n <= cursor {
				return nil, nil, nil, nil
			}
			anchor, err := c.header(ctx, cursor)
			if err != nil {
				return nil, nil, nil, err
			}
			b, wit, err := c.windowBlock(ctx, n)
			// A block replaced since is not offered.
			if err != nil || b.Hash() != hash {
				return nil, nil, nil, err
			}
			return anchor, b, wit, nil
		})
	})
}

type emitKind uint8

const (
	emitNone emitKind = iota
	// emitAnchor settles cursor+1..sync.
	emitAnchor
	// emitChunk settles cursor+1 to an empty grid block below sync.
	emitChunk
	// emitEffects settles cursor+1..sync, a Sync block with effects.
	emitEffects
)

// emission is what a Sync slot posts once its block commits.
type emission struct {
	kind         emitKind
	cursor, sync uint64
	// target is the L1 block of the bundle; time pins a steady slot's.
	target post.Target
	// fx, with emitEffects, is the Sync block's composition, block its hash
	// and re the rich Sync block as the settlement read it; batch, proven,
	// and bundle, its signed posting then its triggers, are staged for the
	// block's commit.
	fx     *effects
	block  common.Hash
	re     *richEffects
	batch  *protocol.ProofSystemBatch
	bundle []types.Transaction
}

// decide returns the posting of the Sync slot at sync on cursor: none while
// a batch is in flight; a chunk when the backlog exceeds MaxBlocks, which an
// empty slot posts too; else an anchor, unpinned in a catch-up slot. target
// is the L1 block the sequencer aims the slot at, zero for any. A catch-up
// anchor aims at target too: an idle builder bids on no bundle queued before
// its block's building started, as one for a later block is.
func (c *Composer) decide(cursor, sync, ts, target uint64, mode sequencer.Mode, inFlight bool) emission {
	switch {
	case inFlight:
		return emission{}
	case sync-cursor > c.cfg.MaxBlocks:
		return emission{kind: emitChunk, cursor: cursor, sync: sync, target: post.Target{Block: target}}
	case mode == sequencer.ModeEmpty:
		return emission{}
	case mode == sequencer.ModeCatchup:
		return emission{kind: emitAnchor, cursor: cursor, sync: sync, target: post.Target{Block: target}}
	}
	return emission{kind: emitAnchor, cursor: cursor, sync: sync, target: post.Target{Block: target, Time: ts}}
}

// ComposeSyncSlot answers the sealed Sync block in a steady slot that
// composes held transactions, else an empty Sync block: an anchor-only
// batch carries no actions, from which derivation would rebuild its
// transactions. A composition whose block fails to assemble waits, uncharged.
func (c *Composer) ComposeSyncSlot(ctx context.Context, parent *types.Header, ts uint64, l1Parent sequencer.L1Ref, mode sequencer.Mode) sequencer.Composed {
	target := l1Parent.Number + 1
	if mode == sequencer.ModeEmpty {
		target = 0
	}
	c.abandon()
	c.logger.Info("[eez] Sync slot", "event", "eez.composer.sync_slot.invoked", "timestamp", ts, "mode", mode, "target", target)
	cursor := c.settle(ctx)
	sync := parent.Number.Uint64() + 1
	at, inFlight := c.ledger.Blocking(cursor)
	if inFlight {
		lvl := log.LvlInfo
		if sync-cursor > 2*c.cfg.MaxBlocks {
			lvl = log.LvlWarn
		}
		c.logger.Log(lvl, "[eez] batch in flight, Sync slot posts nothing", "event", "eez.composer.sync_slot.bundle_in_flight",
			"sync", sync, "cursor", cursor, "inFlight", at)
	}
	c.pending = c.decide(cursor, sync, ts, target, mode, inFlight)
	if e := &c.pending; c.x != nil && e.kind == emitAnchor && e.target.Time != 0 {
		if rich := c.Ticket(ctx, c.syncTicket(e, parent, ts, l1Parent)).GetRich(); rich != nil {
			return c.takeAnswer(ctx, e, rich, ts)
		}
	}
	return sequencer.Composed{Empty: true}
}

// syncTicket returns the rich Sync ticket of e, the slot of the Sync block on
// parent at ts, its bundle built on l1Parent. It is answered by the slot's
// proof start.
func (c *Composer) syncTicket(e *emission, parent *types.Header, ts uint64, l1Parent sequencer.L1Ref) *composepb.Ticket {
	c.tickets++
	id, left := c.tickets, time.Unix(int64(ts), 0).Add(-c.cfg.Slack-c.cfg.Proof).Sub(c.now())
	leftMs := uint64(max(left, 0).Milliseconds())
	return &composepb.Ticket{
		Id: &id, Parent: blockRef(parent.Number.Uint64(), parent.Hash()), Timestamp: &ts, TimeLeftMs: &leftMs,
		Kind: &composepb.Ticket_Sync{Sync: &composepb.SyncTicket{
			L1Parent: &composepb.L1BlockRef{Number: &l1Parent.Number, Hash: l1Parent.Hash[:], Timestamp: &l1Parent.Time},
			Target:   &composepb.BundleTarget{Kind: &composepb.BundleTarget_Exact{Exact: &composepb.ExactTarget{Block: &e.target.Block, Timestamp: &e.target.Time}}},
			Budget:   c.budget(),
			Cursor:   &e.cursor,
		}},
	}
}

// budget is the batch budget of a rich Sync ticket: the held transactions a
// Sync block takes, the posting's gas limit, the proof systems that may
// attest it, its data in calldata.
func (c *Composer) budget() *composepb.BatchBudget {
	maxTxs, maxGas, attesters := uint64(c.x.MaxTxs), c.cfg.MaxGas, uint64(len(c.cfg.Batcher.ProofSystems))
	return &composepb.BatchBudget{MaxUserTxs: &maxTxs, MaxGas: &maxGas, Attesters: &attesters, Blob: &composepb.BatchBudget_Calldata{Calldata: &composepb.Unit{}}}
}

// Ticket answers t, a rich Sync ticket, within its time left: the Sync block
// of the held transactions that compose, sealed and answered rich; nothing
// when none does, a transaction's effect failing at assembly evicting it;
// failed when the block fails to assemble, its transactions waiting
// uncharged.
func (c *Composer) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	id := t.GetId()
	a := &composepb.Answer{TicketId: &id}
	fail := func(err error) *composepb.Answer {
		a.Kind = &composepb.Answer_Failed{Failed: err.Error()}
		return a
	}
	nothing := func() *composepb.Answer {
		a.Kind = &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}
		return a
	}
	s := t.GetSync()
	if s == nil {
		return fail(errors.New("only rich Sync tickets are composed"))
	}
	parent, err := c.header(ctx, t.GetParent().GetNumber())
	if err != nil {
		return fail(err)
	}
	if want := common.BytesToHash(t.GetParent().GetHash()); parent.Hash() != want {
		return fail(fmt.Errorf("block %d is %x, not the parent %x", parent.Number.Uint64(), parent.Hash(), want))
	}
	l1 := s.GetL1Parent()
	l1Parent := sequencer.L1Ref{Number: l1.GetNumber(), Hash: common.BytesToHash(l1.GetHash()), Time: l1.GetTimestamp()}
	cctx, cancel := context.WithTimeout(ctx, time.Duration(t.GetTimeLeftMs())*time.Millisecond)
	fx := c.compose(cctx, s.GetCursor(), parent, l1Parent, s.GetTarget().GetExact().GetTimestamp(), s.GetBudget())
	cancel()
	if fx == nil {
		return nothing()
	}
	built, err := c.x.Assemble(ctx, parent, fx.txs)
	var rich *composepb.RichSyncBlock
	if err == nil {
		if culprit, failed := fx.failedEffect(built.Receipts); failed {
			c.evictFailed(parent.Number.Uint64()+1, fx, culprit)
			return nothing()
		}
		rich, err = fx.richBlock(built.Block, c.cfg.Batcher.RollupID)
	}
	if err != nil {
		c.logger.Warn("[eez] composed Sync block not assembled, its transactions wait", "event", "eez.composer.sync.unassembled",
			"sync", parent.Number.Uint64()+1, "held", len(fx.held), "err", err)
		c.x.Pool.PushFront(fx.held)
		return fail(err)
	}
	c.local.answer(built.Block, fx.held)
	c.answered = emission{fx: fx, block: built.Block.Hash()}
	a.Kind = &composepb.Answer_Rich{Rich: rich}
	return a
}

// takeAnswer takes rich, the answer to e's rich Sync ticket, for the slot
// of the Sync block at ts, and proves it before the sequencer commits it:
// staged, e becomes its emission. One the settlement refuses or cannot
// post is told so at once and answered by an empty Sync block.
func (c *Composer) takeAnswer(ctx context.Context, e *emission, rich *composepb.RichSyncBlock, ts uint64) sequencer.Composed {
	answered := emission{kind: emitEffects, cursor: e.cursor, sync: e.sync, target: e.target, fx: c.answered.fx, block: c.answered.block}
	c.answered = emission{}
	if err := c.stage(ctx, &answered, rich, ts); err != nil {
		c.logger.Warn("[eez] composed Sync block not posted", "event", "eez.composer.effects.failed",
			"sync", e.sync, "held", len(answered.fx.held), "err", err)
		c.outcome(answered, failed(err))
		return sequencer.Composed{Empty: true}
	}
	post := answered.bundle[0].Hash()
	c.outcome(answered, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post[:]}})
	*e = answered
	return sequencer.Composed{Block: answered.re.block}
}

// stage takes rich into e, imports its block and stages its batch.
func (c *Composer) stage(ctx context.Context, e *emission, rich *composepb.RichSyncBlock, ts uint64) error {
	re, err := c.take(*e, rich, ts)
	if err != nil {
		return err
	}
	e.re = re
	if c.importBlock == nil {
		return errors.New("no import of rich Sync blocks")
	}
	c.importing.Store(re.block)
	defer c.importing.Store(nil)
	if err := c.importBlock(ctx, re.block); err != nil {
		return err
	}
	return c.stageEffects(ctx, e)
}

// ImportWith has the composer import a rich Sync block through f, which
// records its witness, before the sequencer commits it.
func (c *Composer) ImportWith(f func(ctx context.Context, block *types.Block) error) {
	c.importBlock = f
}

// evictFailed evicts culprit, the held transaction whose effect failed in
// the Sync block sync assembled of fx, with the rest of its nonce chain,
// and returns fx's others to the pool uncharged; all are charged when the
// failed transaction carries none of them.
func (c *Composer) evictFailed(sync uint64, fx *effects, culprit *Held) {
	c.logger.Error("[eez] composed Sync block has a failed effect, not answered", "event", "eez.composer.sync.effect_failed",
		"sync", sync, "held", len(fx.held), "culprit", culprit != nil)
	rest := slices.Clone(fx.held)
	if culprit != nil {
		rest = eject(c.x.Pool, c.logger, rest, culprit)
	} else {
		rest = charge(c.x.Pool, c.logger, rest)
	}
	c.x.Pool.PushFront(rest)
}

// SyncCommitted posts what ComposeSyncSlot decided for sync.
func (c *Composer) SyncCommitted(ctx context.Context, sync *types.Header) {
	e := c.pending
	c.pending = emission{}
	if e.kind == emitNone {
		return
	}
	if n := sync.Number.Uint64(); n != e.sync {
		c.logger.Warn("[eez] committed Sync block is not the composed one", "event", "eez.composer.sync.mismatch", "number", n, "composed", e.sync)
		c.pending = e
		c.abandon()
		return
	}
	if e.kind == emitEffects {
		if sync.Hash() != e.block {
			c.logger.Warn("[eez] committed Sync block is not the staged one", "event", "eez.composer.sync.mismatch", "number", e.sync, "hash", sync.Hash(), "staged", e.block)
			c.pending = e
			c.abandon()
			return
		}
		c.send(emitEffects, e.cursor, sync, e.batch, e.bundle, e.target, e.fx.held)
		return
	}
	var unproven *missingWitness
	if e.kind == emitAnchor {
		start, per := time.Now().Add(c.cfg.Proof), time.Duration(0)
		if e.target.Time != 0 {
			start, per = time.Unix(int64(e.target.Time), 0).Add(-c.cfg.Slack-c.cfg.Proof), c.cfg.Proof
		}
		err := c.post(ctx, emitAnchor, e.cursor, sync, e.target, start, per)
		if err == nil {
			return
		}
		errors.As(err, &unproven)
		c.logger.Warn("[eez] anchor batch not posted, posting a chunk", "event", "eez.composer.anchor.failed",
			"cursor", e.cursor, "sync", e.sync, "err", err)
		e.cursor, e.target = c.cursor(), post.Target{Block: e.target.Block}
	}
	if err := c.chunk(ctx, e.cursor, e.sync, e.target); err != nil {
		if unproven == nil {
			errors.As(err, &unproven)
		}
		c.logger.Warn("[eez] historical chunk not posted", "event", "eez.composer.chunk.failed",
			"cursor", e.cursor, "sync", e.sync, "err", err)
	}
	if unproven != nil {
		// Rebuilt, the block's witness is captured again.
		err := c.headTo(ctx, unproven.parent)
		c.logger.Error("[eez] block has no witness, head moved back to rebuild it", "event", "eez.composer.witness.missing",
			"number", unproven.number, "err", err)
	}
}

// abandon disposes of a staged batch whose Sync block never committed, its
// bundle never sent: its transactions return to the pool uncharged.
func (c *Composer) abandon() {
	e := c.pending
	c.pending = emission{}
	if e.fx == nil {
		return
	}
	c.logger.Warn("[eez] staged Sync block not committed, its transactions wait", "event", "eez.composer.sync.uncommitted",
		"sync", e.sync, "held", len(e.fx.held))
	c.dispose(Posted[*Held]{Height: e.sync, Post: e.bundle[0].Hash(), Txs: e.fx.held}, false, func(*Held) composepb.TxDisposition {
		return composepb.TxDisposition_TX_DISPOSITION_REQUEUE
	})
}

// outcome sends o, what became of e's Sync block.
func (c *Composer) outcome(e emission, o *composepb.Outcome) {
	o.Block = blockRef(e.sync, e.block)
	c.local.Outcome(o)
}

// missingWitness reports a block whose witness the store lacks.
type missingWitness struct {
	number uint64
	parent common.Hash
}

func (e *missingWitness) Error() string { return fmt.Sprintf("no witness of block %d", e.number) }

// chunk posts the largest batch from cursor to an empty grid block below
// sync within MaxBlocks and the gas limit.
func (c *Composer) chunk(ctx context.Context, cursor, sync uint64, target post.Target) error {
	boundary, err := ChunkBoundary(cursor, sync, c.cfg.K, c.cfg.MaxBlocks)
	if err != nil {
		return err
	}
	blocks, err := c.blocks(ctx, cursor, boundary)
	if err != nil {
		return err
	}
	down := make([]*types.Header, len(blocks))
	for i, b := range blocks {
		down[len(blocks)-1-i] = b.Header()
	}
	ends := EmptyBoundaries(down, c.cfg.K)
	// A chunk's gas grows with its terminal: the highest within the limit is
	// found without pricing every one above it.
	lo, hi := 0, len(ends)
	for lo < hi {
		m := (lo + hi) / 2
		fits, err := c.fits(blocks[:ends[m]-cursor])
		if err != nil {
			return err
		}
		if fits {
			hi = m
		} else {
			lo = m + 1
		}
	}
	if lo == len(ends) {
		return fmt.Errorf("no empty grid block above cursor %d within the gas limit", cursor)
	}
	return c.postBlocks(ctx, emitChunk, cursor, blocks[:ends[lo]-cursor], target, time.Now().Add(c.cfg.Proof), 0)
}

// fits reports whether the anchor-only batch of blocks posts within the gas
// limit.
func (c *Composer) fits(blocks []*types.Block) (bool, error) {
	batch, err := c.cfg.Batcher.AnchorBatch(blocks[0].ParentHash(), blocks)
	if err != nil {
		return false, err
	}
	gas, err := PostBatchGas(batch)
	return gas <= c.cfg.MaxGas, err
}

// blocks returns the blocks cursor+1..to.
func (c *Composer) blocks(ctx context.Context, cursor, to uint64) ([]*types.Block, error) {
	blocks := make([]*types.Block, 0, to-cursor)
	for n := cursor + 1; n <= to; n++ {
		b, err := c.block(ctx, n)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, b)
	}
	return blocks, nil
}

// blockHashes returns the hashes of blocks.
func blockHashes(blocks []*types.Block) []common.Hash {
	hashes := make([]common.Hash, len(blocks))
	for i, b := range blocks {
		hashes[i] = b.Hash()
	}
	return hashes
}

// post proves, signs and sends the anchor-only batch of cursor+1..terminal,
// an anchor or a chunk by kind, proving with start and per as ProveBy takes
// them, and watches it.
func (c *Composer) post(ctx context.Context, kind emitKind, cursor uint64, terminal *types.Header, target post.Target, start time.Time, per time.Duration) error {
	blocks, err := c.blocks(ctx, cursor, terminal.Number.Uint64())
	if err != nil {
		return err
	}
	if last := blocks[len(blocks)-1].Hash(); last != terminal.Hash() {
		return fmt.Errorf("block %d is %x, not the terminal %x", terminal.Number.Uint64(), last, terminal.Hash())
	}
	return c.postBlocks(ctx, kind, cursor, blocks, target, start, per)
}

// postBlocks proves, signs and sends the anchor-only batch of blocks, the
// chain from the cursor's child, and watches it.
func (c *Composer) postBlocks(ctx context.Context, kind emitKind, cursor uint64, blocks []*types.Block, target post.Target, start time.Time, per time.Duration) error {
	terminal := blocks[len(blocks)-1].Header()
	to := terminal.Number.Uint64()
	// The window's blocks are canonical, so the first one's parent is the cursor.
	batch, err := c.cfg.Batcher.AnchorBatch(blocks[0].ParentHash(), blocks)
	if err != nil {
		return err
	}
	gas, err := PostBatchGas(batch)
	if err != nil {
		return err
	}
	if gas > c.cfg.MaxGas {
		return fmt.Errorf("%w: %d over %d", errOverBudget, gas, c.cfg.MaxGas)
	}
	anchor, err := c.anchor(ctx, blocks[0])
	if err != nil {
		return err
	}
	w := &prove.Window{RollupID: c.cfg.Batcher.RollupID, Batch: batch, Anchor: anchor, From: cursor + 1, To: to, Hashes: blockHashes(blocks), Block: c.windowBlock}
	atts, err := c.prover.ProveBy(ctx, w, start, per)
	if err != nil {
		return fmt.Errorf("prove %d..%d: %w", cursor+1, to, err)
	}
	attach(batch, atts)
	input, err := protocol.EncodePostAndVerifyBatch(batch)
	if err != nil {
		return err
	}
	if floor := FloorGas(input); floor > c.cfg.MaxGas {
		return fmt.Errorf("%w: calldata floor %d over %d", errOverBudget, floor, c.cfg.MaxGas)
	}
	sctx, cancel := context.WithTimeout(ctx, c.cfg.L1Read)
	tx, err := c.poster.Sign(sctx, input, c.cfg.MaxGas)
	cancel()
	if err != nil {
		return err
	}
	c.send(kind, cursor, terminal, batch, []types.Transaction{tx}, target, nil)
	return nil
}

// dispatched names the event of a sent posting of kind.
var dispatched = map[emitKind]string{
	emitAnchor:  "eez.composer.phase1.bundle.dispatched",
	emitChunk:   "eez.composer.emission.historical_chunk",
	emitEffects: "eez.composer.bundle.dispatched",
}

// send records the posting bundle[0] of batch, cursor+1..terminal, carrying
// held, then sends bundle for target and watches it, off the sequencer's
// goroutine: a builder that hangs holds the verdict, not the chain.
func (c *Composer) send(kind emitKind, cursor uint64, terminal *types.Header, batch *protocol.ProofSystemBatch, bundle []types.Transaction, target post.Target, held []*Held) {
	to, hash := terminal.Number.Uint64(), bundle[0].Hash()
	judged := *batch
	judged.CallData, judged.Proofs = nil, nil
	watch := c.ledger.Begin(Posted[*Held]{Height: to, Post: hash, Terminal: terminal, Batch: &judged, Txs: held})
	c.wg.Go(func() {
		sent, err := c.poster.Send(c.ctx, bundle, target)
		unsure := errors.Is(err, post.ErrUnsure)
		switch {
		case unsure:
			// Failing it would have the next posting take the following nonce
			// from the same cursor while this one may still land; no builder
			// accepted it, so its failure is not charged.
			c.logger.Warn("[eez] batch may have been sent, watching it", "event", "eez.composer.batch.unsure", "to", to, "post", hash,
				"l1Block", sent.Block, "err", err)
		case err != nil:
			// A bundle the builder refused may be refused for what it holds.
			c.ledger.Report(to, hash, watch, Failed, !errors.Is(err, post.ErrBundleRefused))
			c.logger.Warn("[eez] batch not sent", "event", "eez.composer.bundle.observe_failed", "to", to, "post", hash, "err", err)
			return
		default:
			c.logger.Info("[eez] batch posted", "event", dispatched[kind], "from", cursor+1, "to", to, "post", hash,
				"l1Block", sent.Block, "pinned", sent.Time != 0, "triggers", len(bundle)-1)
		}
		c.observe(to, hash, watch, batch, terminal, sent, unsure)
	})
}

// anchor returns the header of first's parent, the block a window
// starting at first settles from.
func (c *Composer) anchor(ctx context.Context, first *types.Block) (*types.Header, error) {
	n := first.NumberU64() - 1
	h, err := c.header(ctx, n)
	if err != nil {
		return nil, err
	}
	if h.Hash() != first.ParentHash() {
		return nil, fmt.Errorf("block %d is not the parent %x of block %d", n, first.ParentHash(), n+1)
	}
	return h, nil
}

// observe records the verdict of watch, a watch of hash, the posting of
// batch, sent as sent, whose terminal block is terminal. A failure is not
// owed to the batch's transactions when free, or when the slot it was
// pinned to went missed.
func (c *Composer) observe(to uint64, hash common.Hash, watch uint64, batch *protocol.ProofSystemBatch, terminal *types.Header, sent post.Sent, free bool) {
	verdict, err := c.observer.Watch(c.ctx, hash, batch, terminal.Hash(), sent)
	if err != nil {
		return
	}
	failed := verdict == Failed || verdict == Dropped
	c.ledger.Report(to, hash, watch, verdict, failed && (free || c.missed(sent)))
	lvl := log.LvlInfo
	switch {
	case verdict == SettledPartial:
		lvl = log.LvlWarn
	case failed:
		lvl = log.LvlError
	}
	c.logger.Log(lvl, "[eez] batch verdict", "event", "eez.composer.bundle.observed", "to", to, "post", hash, "verdict", verdict)
}

// block returns block n, failing when it is not canonical: the follower may
// have rewound the chain since the slot was decided.
func (c *Composer) block(ctx context.Context, n uint64) (*types.Block, error) {
	if b := c.importing.Load(); b != nil && b.NumberU64() == n {
		return b, nil
	}
	b, err := c.chain.BlockByNumber(ctx, n)
	if err == nil && b == nil {
		err = fmt.Errorf("no canonical block %d", n)
	}
	return b, err
}

// header returns the header of block n, failing as block does.
func (c *Composer) header(ctx context.Context, n uint64) (*types.Header, error) {
	h, err := c.chain.HeaderByNumber(ctx, n)
	if err == nil && h == nil {
		err = fmt.Errorf("no canonical block %d", n)
	}
	return h, err
}

// missed reports a posting pinned to an L1 slot no block took: the block
// of its number has another time, or reads none.
func (c *Composer) missed(sent post.Sent) bool {
	if sent.Time == 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.L1Read)
	defer cancel()
	h, err := c.observer.Node.HeaderByNumber(ctx, sent.Block)
	return err != nil || h == nil || h.Time != sent.Time
}

// windowBlock returns block n with its witness from the store.
func (c *Composer) windowBlock(ctx context.Context, n uint64) (*types.Block, *prove.Witness, error) {
	b, err := c.block(ctx, n)
	if err != nil {
		return nil, nil, err
	}
	raw, err := c.witnesses.Get(ctx, n, b.Hash())
	if err != nil {
		return nil, nil, err
	}
	if raw == nil {
		return nil, nil, &missingWitness{number: n, parent: b.ParentHash()}
	}
	var w struct {
		State, Codes, Keys, Headers []hexutil.Bytes
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, nil, fmt.Errorf("witness of block %d: %w", n, err)
	}
	return b, &prove.Witness{State: plain(w.State), Codes: plain(w.Codes), Keys: plain(w.Keys), Headers: plain(w.Headers)}, nil
}

func plain(in []hexutil.Bytes) [][]byte {
	out := make([][]byte, len(in))
	for i, b := range in {
		out[i] = b
	}
	return out
}

// RecoverFailed applies derivation's cursor and finality to the ledger. An
// anchor-only batch that failed is dropped: its blocks stay, and the next
// slot posts them again.
func (c *Composer) RecoverFailed(ctx context.Context) {
	c.settle(ctx)
	if p, ok := c.ledger.TakeFailed(c.last); ok {
		if len(p.Txs) == 0 {
			c.logger.Warn("[eez] batch failed on L1, the next Sync slot posts again", "event", "eez.composer.batch.failed",
				"to", p.Height, "post", p.Post)
		} else {
			c.logger.Warn("[eez] batch failed on L1, its Sync block is replaced", "event", "eez.composer.recovery.rolled_back",
				"to", p.Height, "post", p.Post, "txs", len(p.Txs))
			c.recoverHeld(ctx, p)
		}
	}
	l1Final := c.l1Finalized()
	for _, p := range c.ledger.TakeFinalized(c.finalized(), l1Final) {
		c.wg.Go(func() { c.audit(p, l1Final) })
	}
}

// recoverHeld undoes p, a failed batch carrying held transactions: its Sync
// block is replaced by an empty one, the triggers that landed on L1 are let
// go, the rest go back to the front of the pool.
func (c *Composer) recoverHeld(ctx context.Context, p Posted[*Held]) {
	// An outbound transaction lands in the Sync block replaced.
	landed, _, err := c.landed(ctx, bundled(p.Txs))
	if err != nil {
		c.ledger.ReinsertFailed(p)
		return
	}
	_, err = c.substitute(ctx, p.Terminal)
	switch {
	case errors.Is(err, follower.ErrBelowSafe):
		// L1 settled the height after all: once derivation passes it, the
		// batch is disposed of by what ran.
		c.ledger.ReinsertFailed(p)
		return
	case err != nil && !errors.Is(err, follower.ErrNotCanonical):
		// Derivation moving the head between the rollback and the sibling
		// (ErrStaleParent) may have settled the block after all: the next
		// trigger finds it below safe, or replaced.
		c.ledger.ReinsertFailed(p)
		return
	}
	ran := func(tx *Held) bool { _, ok := landed[tx.Hash]; return ok }
	var spent []*Held
	for _, tx := range p.Txs {
		if ran(tx) {
			spent = append(spent, tx)
		}
	}
	c.burned(spent)
	c.dispose(p, false, func(tx *Held) composepb.TxDisposition {
		switch {
		case ran(tx):
			return composepb.TxDisposition_TX_DISPOSITION_RELEASE
		case p.SlotSkipped:
			return composepb.TxDisposition_TX_DISPOSITION_REQUEUE
		case p.Excluded:
			return composepb.TxDisposition_TX_DISPOSITION_EXCLUDE
		}
		return composepb.TxDisposition_TX_DISPOSITION_CHARGE
	})
}

// dispose sends the dispositions of p's transactions, how returning each
// one's; none leaves it with the ledger. The batch is named by its posting.
// keepReleased keeps the bodies of those released, which the ledger still
// holds.
func (c *Composer) dispose(p Posted[*Held], keepReleased bool, how func(*Held) composepb.TxDisposition) {
	if c.local == nil || len(p.Txs) == 0 || p.Post == (common.Hash{}) {
		return
	}
	d := &composepb.BatchDisposition{BatchId: p.Post[:], KeepReleased: &keepReleased}
	for _, tx := range p.Txs {
		if disposition := how(tx); disposition != composepb.TxDisposition_TX_DISPOSITION_UNSPECIFIED {
			d.Txs = append(d.Txs, &composepb.DisposedTx{Hash: tx.Hash[:], Disposition: disposition})
		}
	}
	c.local.Dispose(&composepb.Dispose{Dispositions: []*composepb.BatchDisposition{d}})
}

// release has the transactions of each of ps, batches derivation settled,
// released; the ledger keeps them until finality.
func (c *Composer) release(ps []Posted[*Held]) {
	for _, p := range ps {
		c.dispose(p, true, func(*Held) composepb.TxDisposition { return composepb.TxDisposition_TX_DISPOSITION_RELEASE })
	}
}

// settle applies derivation's cursor to the ledger and returns it. A
// settlement whose posting left L1, rolled out by an L1 reorg that moved the
// cursor back or dropped before derivation saw it, is watched again, its
// transactions left released: back in the node's pool, the posting may land
// again on the nonce the next posting would take; if it does not, recovery
// requeues them uncharged. One derivation has yet to see fails, uncharged,
// once L1 includes its posting again without the settlement.
func (c *Composer) settle(ctx context.Context) uint64 {
	cursor := c.cursor()
	if cursor < c.last {
		for _, p := range c.ledger.RolledOut(cursor) {
			c.rewatch(p)
		}
	}
	c.last = cursor
	c.attribute(cursor)
	rctx, cancel := context.WithTimeout(ctx, c.cfg.L1Read)
	defer cancel()
	for _, p := range c.ledger.SettledAbove(cursor) {
		r, err := c.observer.Node.Receipt(rctx, p.Post)
		switch {
		case err != nil:
		case r == nil:
			c.rewatch(p)
		default:
			if v, ok := c.observer.verdict(rctx, r, p.Post, p.Batch, p.Terminal.Hash()); ok && v == Failed && c.ledger.Unsettle(p.Height, p.Post) {
				c.logger.Warn("[eez] settled batch's posting is on L1 again without the settlement", "event", "eez.composer.batch.unsettled",
					"to", p.Height, "post", p.Post)
			}
		}
	}
	c.release(c.ledger.ResolveBelowCursor(cursor))
	for {
		p, ok := c.ledger.PartialToDispose(cursor)
		if !ok {
			break
		}
		if !c.disposePartial(ctx, p) {
			break
		}
	}
	return cursor
}

// rewatch has p, a settlement whose posting left L1, pending again under a
// new watch, as a posting the node may hold in its pool from L1's head on.
// The watch waits for that head: its grace counts from it.
func (c *Composer) rewatch(p Posted[*Held]) {
	watch, ok := c.ledger.Repend(p.Height, p.Post)
	if !ok {
		return
	}
	c.logger.Warn("[eez] settled batch's posting left L1, watching it again", "event", "eez.composer.batch.rolled_out", "to", p.Height, "post", p.Post)
	c.wg.Go(func() {
		if from, ok := c.head(); ok {
			c.observe(p.Height, p.Post, watch, p.Batch, p.Terminal, post.Sent{Block: from, Pooled: true}, true)
		}
	})
}

// head reads L1's head, each read within L1Read, until one answers or the
// composer closes.
func (c *Composer) head() (uint64, bool) {
	for {
		ctx, cancel := context.WithTimeout(c.ctx, c.cfg.L1Read)
		h, err := c.observer.Node.Head(ctx)
		cancel()
		if err == nil {
			return h.Number, true
		}
		select {
		case <-c.ctx.Done():
			return 0, false
		case <-time.After(c.observer.Every):
		}
	}
}

// attribute logs the poster of each settlement derivation passed up to
// cursor since the last call: this composer, by the posting its ledger
// recorded or, for one posted before a restart, by its address; else
// another poster, an error unless ExpectExternal. A settlement an L1 reorg
// replaced is attributed again with those after it, whether or not the
// cursor was seen to move back. Settlements before the first call are not
// attributed.
func (c *Composer) attribute(cursor uint64) {
	if c.settlements == nil {
		return
	}
	if !c.attributionStarted {
		c.attributionStarted, c.attributedTo = true, cursor
		return
	}
	for _, r := range c.settlements(c.lastAttributedBlock(cursor)+1, cursor) {
		// A settlement derivation has yet to pass whole waits for a later
		// call.
		if r.LastL2Block > cursor {
			break
		}
		c.attributed = append(c.attributed, r)
		if c.ledger.Posts(r.LastL2Block, r.TxHash) {
			c.confirmed(r)
			continue
		}
		c.wg.Go(func() { c.attributeByReceipt(r) })
	}
}

// lastAttributedBlock drops from attributed the settlements L1 finalized
// and those derivation no longer holds as attributed, and returns the last
// block attributed, which attribution resumes after. A reorg replaces the
// latest settlements: the last one held as attributed, so are those before
// it. Finality, not a settlement missing below the cursor, marks one final:
// derivation drops those a reorg retreats from before it moves the cursor
// back.
func (c *Composer) lastAttributedBlock(cursor uint64) uint64 {
	finalized := c.finalized()
	for len(c.attributed) > 0 && c.attributed[0].LastL2Block <= finalized {
		c.attributedTo, c.attributed = c.attributed[0].LastL2Block, c.attributed[1:]
	}
	for len(c.attributed) > 0 {
		r := c.attributed[len(c.attributed)-1]
		if now, ok := c.settledBy(r.LastL2Block); ok && now == r && r.LastL2Block <= cursor {
			return r.LastL2Block
		}
		c.attributed = c.attributed[:len(c.attributed)-1]
	}
	c.attributedTo = min(c.attributedTo, cursor)
	return c.attributedTo
}

// attributeByReceipt attributes r, a settlement the ledger did not post, by
// the sender of its posting.
func (c *Composer) attributeByReceipt(r deriver.Record) {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.L1Read)
	defer cancel()
	receipt, err := c.observer.Node.Receipt(ctx, r.TxHash)
	switch {
	case err != nil || receipt == nil:
		c.logger.Warn("[eez] settlement's poster unknown", "event", "eez.composer.batch.unattributed", "to", r.LastL2Block, "post", r.TxHash, "err", err)
	case receipt.From == c.cfg.Poster:
		c.confirmed(r)
	case c.cfg.ExpectExternal:
		c.logger.Info("[eez] another poster settled the chain", "event", "eez.composer.batch.external",
			"to", r.LastL2Block, "post", r.TxHash, "poster", receipt.From, "l1Block", r.L1Block)
	default:
		c.logger.Error("[eez] another poster settled the chain, which no composer expects", "event", "eez.composer.batch.external.unexpected",
			"to", r.LastL2Block, "post", r.TxHash, "poster", receipt.From, "l1Block", r.L1Block)
	}
}

func (c *Composer) confirmed(r deriver.Record) {
	c.logger.Info("[eez] settlement confirmed", "event", "eez.composer.batch.confirmed", "to", r.LastL2Block, "post", r.TxHash, "l1Block", r.L1Block)
}

// superseded reports whether another posting than p's settled its height.
func (c *Composer) superseded(p Posted[*Held]) bool {
	r, ok := c.settledBy(p.Height)
	return ok && r.TxHash != p.Post
}

// burned logs txs, whose nonces a failed or partial batch spent: they do
// not return to the pool, and one that reverted must be sent again.
func (c *Composer) burned(txs []*Held) {
	for _, tx := range txs {
		c.logger.Warn("[eez] held transaction's nonce spent, not requeued", "event", "eez.composer.recovery.nonce_burned",
			"hash", tx.Hash, "sender", tx.Sender, "direction", tx.Direction, "nonce", tx.Nonce)
	}
}

// audit settles the transactions of p, a batch whose height L1 finalized.
// A posting of the composer's that landed and is no longer on L1, which no
// other settlement superseded, is a reorg the follower did not see: all of
// p returns to the pool for the next drain to revalidate, as it does when L1
// or the chain cannot be read. Otherwise the final chain decides, whichever
// posting settled the height and whatever a reorg made of the settlement
// since it was confirmed: what the block at its height holds, and the
// triggers L1 has, ran and are final; the rest returns to the pool. A
// trigger whose receipt the node holds above l1Final, the follower's L1
// finality read before the receipts, may still roll out: p keeps it for an
// audit once L1 finalizes the receipt's block, which finds it final, moved
// or gone; when that audit cannot read L1, p keeps it for one once L1
// finality advances, as requeued it would no longer be tracked.
func (c *Composer) audit(p Posted[*Held], l1Final uint64) {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.L1Read)
	defer cancel()
	requeue := func(event, msg string, args ...any) {
		c.logger.Error(msg, append([]any{"event", event, "to", p.Height, "post", p.Post, "held", len(p.Txs)}, args...)...)
		c.dispose(p, false, func(*Held) composepb.TxDisposition { return composepb.TxDisposition_TX_DISPOSITION_REQUEUE })
	}
	checkFailed := func(err error) {
		if p.AuditAt > 0 {
			c.logger.Warn("[eez] finality audit failed, retried once L1 finality advances", "event", "eez.composer.finality_audit.check_failed",
				"to", p.Height, "post", p.Post, "held", len(p.Txs), "err", err)
			p.AuditAt = l1Final + 1
			c.ledger.ReinsertFinalized(p)
			return
		}
		requeue("eez.composer.finality_audit.check_failed", "[eez] finality audit failed, its transactions are requeued", "err", err)
	}
	if p.Landed {
		r, err := c.observer.Node.Receipt(ctx, p.Post)
		switch {
		case err != nil:
			checkFailed(err)
			return
		case r == nil && !p.Superseded && !c.superseded(p):
			requeue("eez.composer.finality_audit.rolled_out", "[eez] finalized settlement's posting is not on L1")
			return
		}
	}
	if c.local == nil || len(p.Txs) == 0 {
		return
	}
	at, _, err := c.ranAt(ctx, p.Txs, p.Height)
	if err != nil {
		checkFailed(err)
		return
	}
	how := map[common.Hash]composepb.TxDisposition{}
	var unfinal []*Held
	var auditAt, requeued uint64
	for _, tx := range p.Txs {
		switch b, ok := at[tx.Hash]; {
		case !ok:
			how[tx.Hash] = composepb.TxDisposition_TX_DISPOSITION_REQUEUE
			requeued++
		case b > l1Final:
			unfinal = append(unfinal, tx)
			auditAt = max(auditAt, b)
		default:
			how[tx.Hash] = composepb.TxDisposition_TX_DISPOSITION_FORGET
		}
	}
	if requeued > 0 {
		c.logger.Warn("[eez] finalized height left transactions out, requeued", "event", "eez.composer.finality_audit.requeued",
			"to", p.Height, "post", p.Post, "requeued", requeued)
	}
	c.dispose(p, false, func(tx *Held) composepb.TxDisposition { return how[tx.Hash] })
	if len(unfinal) > 0 {
		p.Txs, p.Landed, p.AuditAt = unfinal, false, auditAt
		c.ledger.ReinsertFinalized(p)
	}
}

// ranAt returns the transactions of txs that ran in the batch settled at
// height, each with the L1 block holding it: the outbound ones the block
// derivation rebuilt there holds, at 0, the triggers L1 has a receipt of,
// at the receipt's block; and whether one of those triggers reverted.
func (c *Composer) ranAt(ctx context.Context, txs []*Held, height uint64) (map[common.Hash]uint64, bool, error) {
	at, reverted, err := c.landed(ctx, bundled(txs))
	if err != nil {
		return nil, false, err
	}
	if slices.ContainsFunc(txs, func(tx *Held) bool { return tx.Direction == Outbound }) {
		b, err := c.block(ctx, height)
		if err != nil {
			return nil, false, err
		}
		rebuilt := make(map[common.Hash]bool, len(b.Transactions()))
		for _, t := range b.Transactions() {
			rebuilt[t.Hash()] = true
		}
		for _, tx := range txs {
			if tx.Direction == Outbound && rebuilt[tx.Hash] {
				at[tx.Hash] = 0
			}
		}
	}
	return at, reverted, nil
}

// receiptReads bounds the receipt reads a recovery runs at once.
const receiptReads = 16

// landed returns the L1 block of the receipt of each of txs L1 has one of,
// and whether one of those reverted, read receiptReads at a time, all
// within one L1Read: the sequencer waits on L1 for one L1Read at most, and
// a node answering each read in time is not held to all of them.
func (c *Composer) landed(ctx context.Context, txs []*Held) (map[common.Hash]uint64, bool, error) {
	rctx, cancel := context.WithTimeout(ctx, c.cfg.L1Read)
	defer cancel()
	g, gctx := errgroup.WithContext(rctx)
	g.SetLimit(receiptReads)
	receipts := make([]*l1.Receipt, len(txs))
	for i, tx := range txs {
		g.Go(func() error {
			var err error
			receipts[i], err = c.observer.Node.Receipt(gctx, tx.Hash)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, false, err
	}
	out := make(map[common.Hash]uint64, len(txs))
	reverted := false
	for i, r := range receipts {
		if r != nil {
			out[txs[i].Hash] = r.BlockNumber
			reverted = reverted || r.Status != 1
		}
	}
	return out, reverted, nil
}

// bundled returns the transactions of txs a bundle carries to L1: an
// outbound one is the rollup's, in the Sync block.
func bundled(txs []*Held) []*Held {
	var out []*Held
	for _, tx := range txs {
		if tx.Direction != Outbound {
			out = append(out, tx)
		}
	}
	return out
}

// settledBy returns derivation's settlement record covering block n, if it
// holds one.
func (c *Composer) settledBy(n uint64) (deriver.Record, bool) {
	if c.settlements != nil {
		if rs := c.settlements(n, n); len(rs) > 0 {
			return rs[0], true
		}
	}
	return deriver.Record{}, false
}

// partialCulprit returns the transaction where L1 stopped a partial batch of
// txs, given those spent: its first unspent outbound transaction, else its
// first inbound one when unspent, as one behind a spent trigger may only be
// stuck behind it. Nil names none.
func partialCulprit(txs []*Held, spent func(*Held) bool) *Held {
	for _, tx := range txs {
		if tx.Direction == Outbound && !spent(tx) {
			return tx
		}
	}
	for _, tx := range txs {
		if tx.Direction == Inbound {
			if spent(tx) {
				return nil
			}
			return tx
		}
	}
	return nil
}

// disposePartial disposes of p, a batch L1 kept part of, by what ran: the
// outbound transactions in the block derivation rebuilt at its height and
// the triggers L1 has are spent and let go, kept with p for a later reorg;
// the rest return to the pool, the one where L1 stopped charged when the
// composer's own posting settled the batch: another posting, or a
// settlement record derivation no longer holds, names no culprit. A batch its own posting settled
// whole, derivation passing it before its verdict, is only released. False
// leaves p for the next call, a read having failed or derivation having
// replaced or rolled out the settlement during the reads.
func (c *Composer) disposePartial(ctx context.Context, p Posted[*Held]) bool {
	settlement, derived := c.settledBy(p.Height)
	spent, reverted, err := c.ranAt(ctx, p.Txs, p.Height)
	if err != nil {
		return false
	}
	isSpent := func(tx *Held) bool { _, ok := spent[tx.Hash]; return ok }
	var ran, rest []*Held
	for _, tx := range p.Txs {
		if isSpent(tx) {
			ran = append(ran, tx)
		} else {
			rest = append(rest, tx)
		}
	}
	if now, ok := c.settledBy(p.Height); c.cursor() < p.Height || ok != derived || now != settlement {
		return false
	}
	own := derived && settlement.TxHash == p.Post
	// A reorg during the reads may have taken the batch and requeued it, or
	// the verdict settled it whole, for the cursor to release.
	if !c.ledger.ClaimPartial(p.Height, p.Post, ran, derived && !own) {
		return true
	}
	release := func(tx *Held) composepb.TxDisposition {
		if isSpent(tx) {
			return composepb.TxDisposition_TX_DISPOSITION_RELEASE
		}
		return composepb.TxDisposition_TX_DISPOSITION_REQUEUE
	}
	if own && len(rest) == 0 && !reverted {
		// Derivation passed the batch before its verdict: it settled whole.
		c.dispose(p, true, release)
		return true
	}
	var culprit *Held
	if own {
		culprit = partialCulprit(p.Txs, isSpent)
	}
	charged := common.Hash{}
	if culprit != nil {
		charged = culprit.Hash
	}
	c.logger.Info("[eez] partial settlement disposed of", "event", "eez.composer.recovery.settled_partial",
		"to", p.Height, "post", p.Post, "txs", len(p.Txs), "spent", len(ran), "charged", charged)
	c.burned(ran)
	c.dispose(p, true, func(tx *Held) composepb.TxDisposition {
		if tx == culprit {
			return composepb.TxDisposition_TX_DISPOSITION_CHARGE
		}
		return release(tx)
	})
	return true
}
