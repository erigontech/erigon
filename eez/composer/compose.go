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
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

// defaultMaxTxs bounds the held transactions one Sync block takes.
const defaultMaxTxs = 50

// maxDeferrals is how many compositions a held transaction waits out for a
// predecessor sent elsewhere to land on L1, or for a window that leaves it
// room.
const maxDeferrals = 32

// errNoRoom defers a transaction only a lighter window leaves room for.
var errNoRoom = errors.New("no room behind the window")

// CrossChain is what a composer composes cross-chain effects with.
type CrossChain struct {
	Pool *HeldPool
	// L1 reads L1's state at a block, L1Config is its chain configuration,
	// L1Head returns the L1 node's best block, L1Hash its canonical block
	// hashes; Manager is EEZ on it.
	L1Head   func(ctx context.Context) (*l1.Header, error)
	L1       l1.States
	L1Config *chain.Config
	L1Hash   func(ctx context.Context, number uint64) (common.Hash, error)
	Manager  common.Address
	// L2 runs read on what the block after parent executes on; Header
	// returns the header the sequencer's Sync block on parent gets, roots
	// aside.
	L2     func(ctx context.Context, parent *types.Header, read func(PreState) error) error
	Header func(parent *types.Header, headers rules.ChainHeaderReader) (*types.Header, error)
	// Assemble seals the Sync block of exactly txs on parent, the head,
	// without committing it, with its receipts.
	Assemble func(ctx context.Context, parent *types.Header, txs []types.Transaction) (*types.BlockWithReceipts, error)
	// Prefixes has an answer name the blocks of its Sync block's prefixes,
	// each assembled, for a sequencer that takes them from its composer; an
	// Erigon one reads them from the block's witness.
	Prefixes bool
	L2Config *chain.Config
	Engine   rules.Engine
	Sync     protocol.SyncTxContext
	// L2Nonces returns the rollup's nonces of addrs after canonical block n.
	L2Nonces func(ctx context.Context, n uint64, addrs []common.Address) (map[common.Address]uint64, error)
	// Escrow returns the rollup's ether held by the manager at an L1 block,
	// what its outbound calls can carry.
	Escrow func(ctx context.Context, block common.Hash) (*uint256.Int, error)
}

// Composer composes the cross-chain effects of held transactions into rich
// Sync blocks on a sequencer's tickets, and charges the held pool for what
// the sequencer says became of them.
type Composer struct {
	batcher *Batcher
	chain   Chain
	x       *CrossChain
	logger  log.Logger
	// last is the latest Sync slot answered.
	last atomic.Pointer[SyncSlot]
}

// SlotOutcome is how a rich Sync ticket was answered.
type SlotOutcome string

const (
	// SlotBuilt: with a rich Sync block.
	SlotBuilt SlotOutcome = "built"
	// SlotNothing: with nothing, none of the held transactions composing.
	SlotNothing SlotOutcome = "nothing"
	// SlotLate: with nothing, what composed being dropped past the ticket's
	// deadline.
	SlotLate SlotOutcome = "late"
	// SlotNotReady: as not ready, a parent of the Sync block not being here
	// before the ticket's deadline.
	SlotNotReady SlotOutcome = "not_ready"
	// SlotFailed: as failed, a chain not being read or the block not
	// assembled.
	SlotFailed SlotOutcome = "failed"
)

// SlotOutcomes are the values of SlotOutcome.
var SlotOutcomes = []SlotOutcome{SlotBuilt, SlotNothing, SlotLate, SlotNotReady, SlotFailed}

// SyncSlot is a rich Sync ticket a composer answered.
type SyncSlot struct {
	// Number and Time are the Sync block's.
	Number, Time, Ticket uint64
	Outcome              SlotOutcome
	// Held counts the held transactions composed.
	Held     int
	Answered time.Time
}

// Status is what a composer holds and its latest Sync slot, nil before the
// first.
type Status struct {
	Held     [2]HeldCount
	SyncSlot *SyncSlot
}

// Status returns c's held pool and latest Sync slot.
func (c *Composer) Status() Status { return Status{Held: c.x.Pool.Count(), SyncSlot: c.last.Load()} }

var _ compose.RichComposer = (*Composer)(nil)

// NewComposer returns the composer of x's held transactions on chain;
// batcher prices the postings of the windows it composes for.
func NewComposer(batcher *Batcher, chain Chain, x *CrossChain, logger log.Logger) *Composer {
	return &Composer{batcher: batcher, chain: chain, x: x, logger: logger}
}

// errLate reports a composition dropped past its ticket's deadline.
var errLate = errors.New("composition past its ticket's deadline")

// effects is a Sync block's composition: the held transactions it settles,
// their deliveries and its transactions.
type effects struct {
	held []*Held
	// outbound are the outbound groups, one per user transaction, an entry
	// per sibling call.
	outbound   [][]protocol.ExecutionEntry
	deliveries []*Delivery
	// owners are the held transactions the deliveries are made for, one
	// per delivery.
	owners []*Held
	txs    []types.Transaction
	// anchor is the L1 block the transactions were simulated on, the parent
	// of the one the bundle aims at.
	anchor common.Hash
	// projected is the posting's gas as the drain projected it; targetGas
	// is the gas of the outbound calls the posting makes on L1.
	projected, targetGas uint64
}

// compose simulates held transactions on L1 state at l1Parent, in the
// context of its child at ts, and composes their effects into a draft of the
// Sync block on parent, outbound before inbound, while the block and the gas
// of the posting settling the window from cursor hold them. It drains those
// no block on parent's chain carries and whose nonce their network has not
// passed; none leaves the pool but by an eviction. A poison transaction, or
// one an empty block or a posting of the Sync block alone cannot hold, is
// evicted with the rest of its nonce chain; one whose value the manager
// cannot pay waits with the rest of its chain until its attempts run out. Up
// to maxDeferrals compositions, a transaction whose nonce is ahead of its
// sender's waits with the rest of its chain, out of the drain's count, and so
// does one only a lighter window has room for, in the count, while others
// behind it compose. An outbound transaction popped after a trigger ran waits
// for the next slot, in the count. The drain charges against budget, the
// slot's batch's. Nil when none composes, or when the L1 node's best block is
// not l1Parent, the block the bundle is built on; errLate when ctx ended
// after one composed; another error when the chains cannot be read for the
// drain. ticket is the rich Sync ticket it answers.
func (c *Composer) compose(ctx context.Context, ticket, cursor uint64, parent *types.Header, l1Parent sequencer.L1Ref, ts uint64, budget *composepb.BatchBudget) (*effects, error) {
	held := c.x.Pool.Len()
	drained := func(d Drained) {
		c.logger.Info("[eez] held transactions drained", "event", "eez.composer.sync_slot.drain", "cursor", cursor, "parent", parent.Number.Uint64(),
			"pool", held, "drained", len(d.Usable), "standing", d.Standing, "waiting", d.Waiting, "skipped", d.Skipped, "max", budget.GetMaxUserTxs())
	}
	// Read ahead of the state views, which hold the chain's read transactions.
	stands := c.standing(parent)
	if !c.x.Pool.OutsideStanding(stands) {
		drained(Drained{Standing: held})
		return nil, nil
	}
	switch at, err := c.onL1Parent(ctx, l1Parent); {
	case err != nil:
		return nil, err
	case !at:
		return nil, nil
	}
	// Before anything is prepared: transactions that wait for finality alone
	// have every slot drain.
	d, err := c.x.Pool.Drain(stands, func(chains []HeldChain) (map[HeldChain]uint64, error) {
		return c.nonces(ctx, chains, parent.Number.Uint64(), func(senders []common.Address) (map[common.Address]uint64, error) {
			return c.x.L1.Nonces(ctx, l1Parent.Hash, senders)
		})
	})
	if err != nil {
		return nil, fmt.Errorf("read the chains for the drain: %w", err)
	}
	drained(d)
	if len(d.Usable) == 0 {
		return nil, nil
	}
	maxGas, attesters := budget.GetMaxGas(), int(budget.GetAttesters())
	k := &composition{c: c, ctx: ctx, fx: &effects{anchor: l1Parent.Hash}, maxTxs: int(budget.GetMaxUserTxs()), usable: d.Usable}
	fx, composing := k.fx, false
	err = func() error {
		window, err := blockRange(ctx, cursor, parent.Number.Uint64(), func(ctx context.Context, n uint64) (*types.Block, error) {
			return canonical(ctx, c.chain, n)
		})
		if err != nil {
			return err
		}
		return c.x.L1.ViewState(ctx, fx.anchor, func(anchor *types.Header, reader state.StateReader) error {
			blockHash := func(n uint64) (common.Hash, error) { return c.x.L1Hash(ctx, n) }
			k.src = NewSource(c.x.L1Config, child(c.x.L1Config, anchor, ts), reader, blockHash, c.x.Manager, protocol.MainnetRollupID)
			if err := k.src.startBlock(anchor, c.logger); err != nil {
				return err
			}
			k.src.Posting(maxGas)
			return c.x.L2(ctx, parent, func(pre PreState) error {
				composing = true
				header, err := c.x.Header(parent, pre.Headers)
				if err != nil {
					return err
				}
				if k.draft, err = NewDraft(c.x.L2Config, c.x.Engine, header, pre); err != nil {
					return err
				}
				k.draft.ctx = ctx
				// The posting carries the window's blocks before any effect; the
				// bundle's block may have 1/1024 less gas than the anchor.
				block := anchor.GasLimit - anchor.GasLimit/1024
				// The posting is signed with the ceiling as its gas limit.
				if maxGas > block {
					return fmt.Errorf("posting gas limit %d over the L1 block's %d", maxGas, block)
				}
				sync := types.NewBlockWithHeader(header, nil)
				if k.gas, err = windowBudget(c.batcher, attesters, maxGas, block, append(window, sync)); err != nil {
					return err
				}
				// The lightest window a posting of effects settles.
				if k.alone, err = windowBudget(c.batcher, attesters, maxGas, block, []*types.Block{sync}); err != nil {
					return err
				}
				return k.drain()
			})
		})
	}()
	c.x.Pool.KeepCounts(k.counted)
	waiting := len(k.deferred) + len(k.rest) + len(k.usable)
	switch {
	case err == nil:
	case !composing:
		return nil, fmt.Errorf("read the chains for the composition: %w", err)
	case full(err):
		event := "eez.composer.sync_slot.gas_budget_cut"
		if errors.Is(err, ErrFull) {
			event = "eez.composer.sync_slot.block_gas_cut"
		}
		c.logger.Info("[eez] Sync block full, the rest waits for the next slot", "event", event,
			"composed", len(fx.held), "waiting", waiting, "reason", err)
	default:
		c.logger.Warn("[eez] composition stopped, the rest waits for the next slot", "event", "eez.composer.phase2.transient",
			"composed", len(fx.held), "waiting", waiting, "err", err)
	}
	if len(fx.held) == 0 {
		return nil, nil
	}
	if ctx.Err() != nil {
		// Committed past its deadline, the Sync block could not be proven in
		// time.
		c.logger.Warn("[eez] composition past its deadline dropped, its transactions wait", "event", "eez.composer.compose.late",
			"ticket", ticket, "composed", len(fx.held))
		return nil, errLate
	}
	fx.projected, fx.targetGas = k.gas.projected, k.gas.target
	c.logger.Info("[eez] Sync block composed", "event", "eez.composer.sync_slot.built", "ticket", ticket, "held", len(fx.held), "outbound", len(fx.outbound),
		"inbound", len(fx.deliveries), "txs", len(fx.txs), "waiting", waiting, "postingGas", fx.projected, "heldTxs", hashesOf(fx.held))
	return fx, nil
}

// standing reads which of the blocks held transactions are built into are on
// the chain of parent, canonical. One it cannot read is taken to stand: its
// transactions wait for the next slot.
func (c *Composer) standing(parent *types.Header) func(seqsig.BlockID) bool {
	left := map[seqsig.BlockID]bool{}
	for _, b := range c.x.Pool.Blocks() {
		left[b] = b.Number > parent.Number.Uint64() || !c.x.Pool.mayStand(b)
	}
	return func(b seqsig.BlockID) bool { return !left[b] }
}

// child returns the context of the block on parent at time as far as it is
// known before the block is built: its number, time, base fee and excess
// blob gas; its parent beacon root, not known, is zero and the rest parent's.
func child(config *chain.Config, parent *types.Header, time uint64) *types.Header {
	h := types.CopyHeader(parent)
	h.ParentHash = parent.Hash()
	h.Number.AddUint64(&parent.Number, 1)
	h.Time, h.GasUsed = time, 0
	if config.IsLondon(h.Number.Uint64()) {
		h.BaseFee = misc.CalcBaseFee(config, parent)
	}
	if config.IsCancun(time) {
		excess := misc.CalcExcessBlobGas(config, parent, time)
		h.ExcessBlobGas, h.BlobGasUsed, h.ParentBeaconBlockRoot = &excess, new(uint64), new(common.Hash)
	}
	return h
}

// full reports a Sync block or a posting without room for one more held
// transaction.
func full(err error) bool { return errors.Is(err, ErrFull) || errors.Is(err, errOverBudget) }

// proverFailure is the provers' failure to prove a composition, charged
// to its transactions when they answer for it.
type proverFailure struct {
	err     error
	charged bool
}

func (e *proverFailure) Error() string { return e.err.Error() }
func (e *proverFailure) Unwrap() error { return e.err }

// failed returns the outcome of a rich Sync block whose batch failed with
// err: a refusal naming a culprit, or naming none when charged; a block the
// node refused to import; the provers' failure, charged when owed; else, as for
// a batch that cannot be built, not posted, uncharged.
func failed(err error) compose.SyncOutcome {
	if r, ok := errors.AsType[*refusal](err); ok {
		return compose.SyncOutcome{Kind: compose.Rejected, Culprit: r.culprit}
	}
	if errors.Is(err, deriver.ErrRejected) {
		return compose.SyncOutcome{Kind: compose.BlockRefused}
	}
	if f, ok := errors.AsType[*proverFailure](err); ok {
		if _, refused := prove.Refusal(err); refused && f.charged {
			return compose.SyncOutcome{Kind: compose.Rejected}
		}
		return compose.SyncOutcome{Kind: compose.ProverFailed, Charge: f.charged}
	}
	return compose.SyncOutcome{Kind: compose.NotPosted}
}

// blockRef names Sync block hash at height n.
func blockRef(n uint64, hash common.Hash) *composepb.BlockRef {
	return &composepb.BlockRef{Number: &n, Hash: hash[:]}
}

// l1Position is where the L1 node's best block stands to a ticket's L1
// parent.
type l1Position uint8

const (
	l1AtParent l1Position = iota
	// l1Behind is below the parent: the node may yet reach it.
	l1Behind
	// l1Elsewhere is past the parent or beside it, or unread.
	l1Elsewhere
)

// l1Relative returns where the L1 node's best block stands to p, and that
// block.
func (c *Composer) l1Relative(ctx context.Context, p sequencer.L1Ref) (l1Position, *l1.Header, error) {
	head, err := c.x.L1Head(ctx)
	switch {
	case err != nil:
		return l1Elsewhere, nil, err
	case head.Number < p.Number:
		return l1Behind, head, nil
	case head.Number == p.Number && head.Hash == p.Hash:
		return l1AtParent, head, nil
	}
	return l1Elsewhere, head, nil
}

// onL1Parent reports whether the L1 node's best block is p: composed on
// another, the bundle would not land on its target.
func (c *Composer) onL1Parent(ctx context.Context, p sequencer.L1Ref) (bool, error) {
	at, head, err := c.l1Relative(ctx, p)
	switch {
	case err != nil:
		return false, fmt.Errorf("read the L1 node's best block: %w", err)
	case at != l1AtParent:
		c.logger.Warn("[eez] L1 parent is not the L1 node's best block, nothing drained", "event", "eez.composer.l1_parent.unavailable",
			"number", p.Number, "hash", p.Hash, "head", head.Number, "headHash", head.Hash)
		return false, nil
	}
	return true, nil
}

// AwaitsL1Parent reports whether a rich Sync ticket on p should wait for
// the L1 node: the composer holds a transaction a drain may take, and the
// node's best block is below p.
func (c *Composer) AwaitsL1Parent(ctx context.Context, p sequencer.L1Ref) bool {
	if !c.x.Pool.Drainable() {
		return false
	}
	at, _, _ := c.l1Relative(ctx, p)
	return at == l1Behind
}

// Ticket answers t, a rich Sync ticket, within its time left: the Sync block
// of the held transactions that compose, sealed and answered rich; nothing
// when none does, a transaction's effect failing at assembly evicting it;
// not ready when t's parent is not canonical here; failed when a chain cannot
// be read or the block fails to assemble, its transactions waiting uncharged.
func (c *Composer) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	a, outcome := c.ticket(ctx, t)
	c.answered(t, outcome, len(a.GetRich().GetTxs()))
	return a
}

// Declined records a, the producer's answer to rich Sync ticket t in the
// composer's place.
func (c *Composer) Declined(t *composepb.Ticket, a *composepb.Answer) {
	outcome := SlotNotReady
	if a.GetFailed() != "" {
		outcome = SlotFailed
	}
	c.answered(t, outcome, 0)
}

// answered records that t was answered with outcome, held transactions
// composed.
func (c *Composer) answered(t *composepb.Ticket, outcome SlotOutcome, held int) {
	c.last.Store(&SyncSlot{
		Number: t.GetParent().GetNumber() + 1, Time: t.GetSync().GetTarget().GetExact().GetTimestamp(), Ticket: t.GetId(),
		Outcome: outcome, Held: held, Answered: time.Now(),
	})
	syncSlotAnswered(outcome)
}

func (c *Composer) ticket(ctx context.Context, t *composepb.Ticket) (*composepb.Answer, SlotOutcome) {
	id := t.GetId()
	a := &composepb.Answer{TicketId: &id}
	fail := func(err error) (*composepb.Answer, SlotOutcome) {
		a.Kind = &composepb.Answer_Failed{Failed: err.Error()}
		return a, SlotFailed
	}
	nothing := func(outcome SlotOutcome) (*composepb.Answer, SlotOutcome) {
		a.Kind = &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}
		return a, outcome
	}
	s := t.GetSync()
	if s == nil {
		return fail(errors.New("only rich Sync tickets are composed"))
	}
	parent, err := c.chain.HeaderByNumber(ctx, t.GetParent().GetNumber())
	if err != nil {
		return fail(err)
	}
	if want := common.BytesToHash(t.GetParent().GetHash()); parent == nil || parent.Hash() != want {
		c.logger.Warn("[eez] ticket's parent is not canonical here, nothing drained", "event", "eez.composer.drain.parent_not_canonical",
			"number", t.GetParent().GetNumber(), "hash", want)
		a.Kind = &composepb.Answer_NotReady{NotReady: fmt.Sprintf("the parent %d %x is not this composer's canonical block", t.GetParent().GetNumber(), want)}
		return a, SlotNotReady
	}
	l1 := s.GetL1Parent()
	l1Parent := sequencer.L1Ref{Number: l1.GetNumber(), Hash: common.BytesToHash(l1.GetHash()), Time: l1.GetTimestamp()}
	// The ticket's time bounds the assembly too: past it the sequencer would
	// wait on a block it can no longer prove.
	ctx, cancel := context.WithTimeout(ctx, time.Duration(t.GetTimeLeftMs())*time.Millisecond)
	defer cancel()
	fx, err := c.compose(ctx, id, s.GetCursor(), parent, l1Parent, s.GetTarget().GetExact().GetTimestamp(), s.GetBudget())
	switch {
	case errors.Is(err, errLate):
		return nothing(SlotLate)
	case err != nil:
		return fail(err)
	case fx == nil:
		return nothing(SlotNothing)
	}
	built, err := c.x.Assemble(ctx, parent, fx.txs)
	var rich *composepb.RichSyncBlock
	if err == nil {
		if culprit, failed := fx.failedEffect(built.Receipts); failed {
			c.evictFailed(built.Block, fx, culprit)
			return nothing(SlotNothing)
		}
		if rich, err = fx.richBlock(built.Block, c.batcher.RollupID); err == nil && c.x.Prefixes {
			err = c.prefixes(ctx, rich, parent, fx.txs, built.Block)
		}
	}
	if err != nil {
		c.logger.Warn("[eez] composed Sync block not assembled, its transactions wait", "event", "eez.composer.sync.unassembled",
			"sync", parent.Number.Uint64()+1, "held", len(fx.held), "err", err)
		return fail(err)
	}
	c.x.Pool.RecordBlock(fx.held, seqsig.BlockID{Number: built.Block.NumberU64(), Hash: built.Block.Hash()})
	a.Kind = &composepb.Answer_Rich{Rich: rich}
	return a, SlotBuilt
}

// evictFailed evicts culprit, the held transaction whose effect failed in
// sync, the Sync block assembled of fx, with the rest of its nonce chain; all
// of fx's are charged when the failed transaction carries none of them.
func (c *Composer) evictFailed(sync *types.Block, fx *effects, culprit *Held) {
	block := seqsig.BlockID{Number: sync.NumberU64(), Hash: sync.Hash()}
	var charged, evicted int
	if culprit != nil {
		evicted = len(c.x.Pool.Evict(culprit.Hash, nil, exitCannotCompose))
	} else {
		charged, evicted = charge(c.x.Pool, c.logger, hashesOf(fx.held), block, false)
	}
	c.logger.Error("[eez] composed Sync block has a failed effect, not answered", "event", "eez.composer.sync.effect_failed",
		"sync", block.Number, "held", len(fx.held), "culprit", culprit != nil, "charged", charged, "evicted", evicted)
}

// failedEffect returns the held transaction whose effect failed in
// receipts, those of the Sync block of fx's transactions, and whether one
// failed: nil when the failed transaction carries none of them.
func (fx *effects) failedEffect(receipts types.Receipts) (*Held, bool) {
	i := slices.IndexFunc(receipts, func(r *types.Receipt) bool { return r.Status != types.ReceiptStatusSuccessful })
	if i < 0 || i >= len(fx.txs) {
		return nil, i >= 0
	}
	hash := fx.txs[i].Hash()
	if j := slices.IndexFunc(fx.deliveries, func(d *Delivery) bool { return d.Tx.Hash() == hash }); j >= 0 {
		return fx.owners[j], true
	}
	if j := slices.IndexFunc(fx.held, func(h *Held) bool { return h.Hash == hash }); j >= 0 {
		return fx.held[j], true
	}
	return nil, true
}

// refusal is a composition refused for culprit, one of its held
// transactions: by the provers, or by the settlement for a trigger its
// poster sent.
type refusal struct {
	culprit common.Hash
	err     error
}

func (e *refusal) Error() string { return e.err.Error() }
func (e *refusal) Unwrap() error { return e.err }

// errPostersTrigger reports a held inbound transaction sent by the poster.
var errPostersTrigger = errors.New("held transaction sent by the poster")

// postersTrigger refuses re's batch for a trigger the poster sent: the
// posting takes the poster's next nonce, so the bundle never runs both.
func (s *Settlement) postersTrigger(re *richEffects) error {
	for _, tx := range re.txs {
		if tx.GetDirection() == composepb.Direction_DIRECTION_INBOUND && bytes.Equal(tx.GetSender(), s.cfg.Poster[:]) {
			hash := common.BytesToHash(tx.GetHash())
			return &refusal{culprit: hash, err: fmt.Errorf("%w: %x", errPostersTrigger, hash)}
		}
	}
	return nil
}

// errUnresolved reports a refused effect no held transaction made.
var errUnresolved = errors.New("no held transaction made the effect")

// culprit returns the held transaction r names in the request proving
// batch: an outbound one by its index and hash in the Sync block, an inbound
// one by the index and hash of its entry in batch, anchor first, then the
// outbound entries.
func (re *richEffects) culprit(r prove.Refused, batch *protocol.ProofSystemBatch) (common.Hash, error) {
	if r.Outbound {
		txs := re.block.Transactions()
		if int(r.Index) >= len(txs) {
			return common.Hash{}, fmt.Errorf("transaction %d of %d", r.Index, len(txs))
		}
		if h := txs[r.Index].Hash(); h != r.Hash {
			return common.Hash{}, fmt.Errorf("transaction %d is %x", r.Index, h)
		}
		for _, tx := range re.txs {
			if tx.GetDirection() == composepb.Direction_DIRECTION_OUTBOUND && common.BytesToHash(tx.GetHash()) == r.Hash {
				return r.Hash, nil
			}
		}
		return common.Hash{}, errUnresolved
	}
	if int(r.Index) >= len(batch.Entries) {
		return common.Hash{}, fmt.Errorf("entry %d of %d", r.Index, len(batch.Entries))
	}
	h, err := protocol.ExecutionEntryHash(&batch.Entries[r.Index])
	switch {
	case err != nil:
		return common.Hash{}, err
	case h != r.Hash:
		return common.Hash{}, fmt.Errorf("entry %d is %x", r.Index, h)
	}
	if i := int(r.Index) - 1 - len(re.fx.Outbound); i >= 0 && i < len(re.inboundOf) {
		return re.inboundOf[i], nil
	}
	return common.Hash{}, errUnresolved
}

// refused returns err, the provers' refusal of e's window naming r, as a
// refusal for the held transaction r names, or as it is when r does not
// match the request.
func (s *Settlement) refused(err error, r prove.Refused, e emission, re *richEffects, batch *protocol.ProofSystemBatch) error {
	culprit, cerr := re.culprit(r, batch)
	switch {
	case errors.Is(cerr, errUnresolved):
		s.logger.Error("[eez] refused effect matches no held transaction, all are charged", "event", "eez.composer.prover.actionable_unresolved",
			"sync", e.sync, "refused", r)
		return err
	case cerr != nil:
		s.logger.Error("[eez] refused effect does not match the request, all are charged", "event", "eez.composer.prover.actionable_invalid",
			"sync", e.sync, "refused", r, "err", cerr)
		return err
	}
	return &refusal{culprit: culprit, err: err}
}

// take checks the rich Sync block answered as e, ts its slot's time, before
// the sequencer commits it, and returns it as the settlement reads it: one
// ready past the proof start, malformed or carrying a trigger the poster
// sent is refused.
func (s *Settlement) take(e emission, rich *composepb.RichSyncBlock, ts uint64) (*richEffects, error) {
	if start := time.Unix(int64(ts), 0).Add(-s.cfg.Slack - s.cfg.Proof); !s.now().Before(start) {
		return nil, fmt.Errorf("%w: Sync block %d ready past the proof start", prove.ErrTooLate, e.sync)
	}
	re, err := readRich(rich, s.cfg.Batcher.RollupID)
	if err != nil {
		return nil, err
	}
	if err := s.postersTrigger(re); err != nil {
		return nil, err
	}
	return re, nil
}

// stageEffects builds, proves and signs the batch of e, whose rich Sync
// block is imported and not yet committed: e then carries the bundle
// SyncCommitted sends once the block commits.
func (s *Settlement) stageEffects(ctx context.Context, e *emission) error {
	re := e.re
	block, w, err := s.windowBlock(ctx, e.sync)
	if err != nil {
		return err
	}
	if block.Hash() != re.block.Hash() {
		return fmt.Errorf("block %d is not the imported one", e.sync)
	}
	candidates, err := Candidates(s.cfg.L2Config, s.cfg.Engine, block, &stateless.Witness{State: w.State, Codes: w.Codes, Headers: w.Headers}, systemtx.GroupEnds(block.Transactions()))
	if err != nil {
		return err
	}
	blocks, err := s.blocks(ctx, e.cursor, e.sync)
	if err != nil {
		return err
	}
	batch, err := s.cfg.Batcher.Batch(blocks[0].ParentHash(), blocks, re.fx, candidates, true)
	if err != nil {
		return err
	}
	gas, err := postingGas(batch, re.targetGas)
	if err != nil {
		return err
	}
	if gas > s.cfg.MaxGas {
		return fmt.Errorf("%w: %d over %d", errOverBudget, gas, s.cfg.MaxGas)
	}
	anchor, err := s.anchor(ctx, blocks[0])
	if err != nil {
		return err
	}
	start := time.Unix(int64(e.target.Time), 0).Add(-s.cfg.Slack - s.cfg.Proof)
	w2 := &prove.Window{
		RollupID: s.cfg.Batcher.RollupID, Batch: batch, Anchor: anchor, From: e.cursor + 1, To: e.sync, Hashes: blockHashes(blocks), Block: s.windowBlock,
		L1Parent: re.l1Parent, Time: re.l1Time,
	}
	atts, err := s.prover.ProveBy(ctx, w2, start, s.cfg.Proof)
	if err != nil {
		switch charged := prove.Charged(err); {
		case charged:
			if r, ok := prove.Refusal(err); ok {
				err = s.refused(err, r, *e, re, batch)
			}
			err = &proverFailure{err: err, charged: true}
		case !errors.Is(err, prove.ErrTooLate):
			// Past the proof start, no proof started: not the provers'.
			err = &proverFailure{err: err}
		}
		return fmt.Errorf("prove %d..%d: %w", e.cursor+1, e.sync, err)
	}
	attach(batch, atts)
	input, err := protocol.EncodePostAndVerifyBatch(batch)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, s.cfg.L1Read)
	tx, err := s.poster.Sign(sctx, input, s.cfg.MaxGas)
	cancel()
	if err != nil {
		return err
	}
	e.batch, e.bundle = batch, append([]types.Transaction{tx}, re.triggers...)
	return nil
}
