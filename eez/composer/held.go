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
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/seqsig"
)

// Direction is the way a held transaction crosses.
type Direction uint8

const (
	// Inbound is an L1 transaction calling into the rollup.
	Inbound Direction = iota
	// Outbound is a rollup transaction calling L1.
	Outbound
)

func (d Direction) String() string {
	if d == Outbound {
		return "outbound"
	}
	return "inbound"
}

// Held is a cross-chain transaction held from its submission until its nonce,
// or the block it is built into, is final.
type Held struct {
	// Raw is the signed transaction, EIP-2718 encoded; Hash its hash.
	Raw  []byte
	Hash common.Hash
	// Attempts counts the failed settlements, proofs and fundings it was
	// charged; Exclusions the bundles that carried it and missed their target.
	Attempts, Exclusions uint32
	// Deferred counts the compositions it waited out since it last composed:
	// its nonce ahead of its sender's on its network, or no room behind the
	// window.
	Deferred  uint32
	Sender    common.Address
	Nonce     uint64
	Direction Direction
	MaxFee    uint256.Int
	Tip       uint256.Int
	// Cost is its upfront cost: value plus gas limit times max fee.
	Cost uint256.Int
}

// NonceError refuses a transaction whose nonce does not extend its sender's
// chain: Expected is the next one, OnChain the sender's on its network.
type NonceError struct{ Expected, OnChain uint64 }

func (e *NonceError) Error() string {
	return fmt.Sprintf("nonce out of order: expected %d, %d on chain", e.Expected, e.OnChain)
}

// FundsError refuses a transaction whose sender's balance does not cover
// the upfront cost of its held chain with it: Need.
type FundsError struct{ Balance, Need uint256.Int }

func (e *FundsError) Error() string {
	return fmt.Sprintf("balance %s short of the %s its held transactions need", &e.Balance, &e.Need)
}

// UnderpricedError refuses a replacement that does not raise both fees by
// replaceBump percent.
type UnderpricedError struct {
	MaxFee, RequiredMaxFee, Tip, RequiredTip uint256.Int
}

func (e *UnderpricedError) Error() string {
	return fmt.Sprintf("replacement underpriced: max fee %s, %s required; tip %s, %s required", &e.MaxFee, &e.RequiredMaxFee, &e.Tip, &e.RequiredTip)
}

// HeldChain names the held transactions of a sender in a direction, whose
// nonces are contiguous.
type HeldChain struct {
	Sender    common.Address
	Direction Direction
}

const (
	// heldSlotSize is the size of a slot: a transaction takes one for each
	// heldSlotSize bytes of its encoding, rounded up.
	heldSlotSize = 32 << 10
	// MaxHeldTxSize is the largest transaction encoding the pool holds, the
	// largest L1 transaction pools take.
	MaxHeldTxSize = 4 * heldSlotSize
	// maxHeldSlots bounds the transactions no block has taken: 4,096 of them
	// at most, 128 MiB of encodings at most. With those a block has taken, or
	// whose nonce has passed, which wait for finality alone, the pool holds
	// twice that: room for the full Sync blocks L1 takes to finalize one, and
	// a bound while it finalizes none.
	maxHeldSlots = 4096
	// maxHeldPerChain is the most transactions a sender's chain holds that its
	// network has yet to pass: the per-account slots of the transaction pool.
	maxHeldPerChain = 16
)

var (
	// ErrHeldTooLarge refuses a transaction over MaxHeldTxSize.
	ErrHeldTooLarge = fmt.Errorf("transaction encoding over %d bytes", MaxHeldTxSize)
	// ErrHeldChainFull refuses a transaction its sender's chain has no room
	// for.
	ErrHeldChainFull = fmt.Errorf("the sender holds %d transactions, the most a sender may: wait for some to settle", maxHeldPerChain)
	// ErrHeldPoolFull refuses a transaction the pool has no room for.
	ErrHeldPoolFull = errors.New("held pool full: resubmit later")
)

// slotsOf returns the slots of a transaction encoded as raw.
func slotsOf(raw []byte) int { return max(1, (len(raw)+heldSlotSize-1)/heldSlotSize) }

// Canonical returns the hash of the rollup's canonical block at a height,
// false above the head.
type Canonical func(number uint64) (common.Hash, bool, error)

// heldEntry is a held transaction and what the pool knows of it.
type heldEntry struct {
	Held
	// block is the block this composer built it into, until a drain finds
	// that block off its ticket's chain; nil for none.
	block *seqsig.BlockID
	// waiting: the last drain that read its sender's nonce found it passed.
	waiting bool
	// received is when the pool took it.
	received time.Time
}

// queued reports whether e waits for a block, no block having taken it nor its
// nonce passed.
func (e *heldEntry) queued() bool { return e.block == nil && !e.waiting }

// copied returns the transaction as the pool hands it out.
func (e *heldEntry) copied() *Held {
	tx := e.Held
	return &tx
}

// in reports whether e is built into b.
func (e *heldEntry) in(b seqsig.BlockID) bool { return e.block != nil && *e.block == b }

// HeldPool holds cross-chain transactions in admission order, each sender's
// nonces contiguous per direction. One keeps its place until an eviction or
// the finality sweep removes it. The pool records the block this composer
// built each into; whether that block stands, and whether a nonce has passed,
// is read from the chains.
//
// The lock is not held over the chain reads of a drain or a sweep, which
// apply what they read only to a transaction still as it was then.
type HeldPool struct {
	canonical Canonical
	logger    log.Logger

	mu      sync.Mutex
	entries []*heldEntry
	byHash  map[common.Hash]*heldEntry
	// slots bounds the slots of the transactions no block has taken, twice it
	// those of all.
	slots int
}

// replaceBump is the percentage a replacement raises both fees by.
const replaceBump = 10

// minReplacement is the least fee replacing one of fee.
func minReplacement(fee *uint256.Int) uint256.Int {
	bump := new(uint256.Int).Div(new(uint256.Int).Mul(fee, uint256.NewInt(replaceBump)), uint256.NewInt(100))
	if bump.IsZero() {
		bump.SetOne()
	}
	sum, overflow := new(uint256.Int).AddOverflow(fee, bump)
	if overflow {
		sum.SetAllOne()
	}
	return *sum
}

// NewHeldPool returns an empty pool of the rollup whose chain canonical
// reads.
func NewHeldPool(canonical Canonical, logger log.Logger) *HeldPool {
	heldGauges()
	return &HeldPool{canonical: canonical, logger: logger, byHash: map[common.Hash]*heldEntry{}, slots: maxHeldSlots}
}

// stands reports whether b is canonical.
func (p *HeldPool) stands(b seqsig.BlockID) bool {
	hash, ok, err := p.canonical(b.Number)
	return err == nil && ok && hash == b.Hash
}

// mayStand reports whether b is canonical or its height cannot be read.
func (p *HeldPool) mayStand(b seqsig.BlockID) bool {
	hash, ok, err := p.canonical(b.Number)
	if err != nil {
		p.logger.Warn("[eez] canonical block not read, the held transactions built at its height stay as they are", "event", "eez.composer.drain.canonical_unread",
			"number", b.Number, "hash", b.Hash, "err", err)
	}
	return err != nil || ok && hash == b.Hash
}

// replaceable reports whether another transaction may take e's nonce: no
// block holds e, or another one is canonical at its block's height.
func (p *HeldPool) replaceable(e *heldEntry) bool {
	if e.block == nil {
		return true
	}
	hash, ok, err := p.canonical(e.block.Number)
	return err == nil && ok && hash != e.block.Hash
}

// Push admits tx, whose sender has nonce onChain on its network: the next
// nonce of its chain, or a replacement of a held one raising both fees,
// within the size, chain and pool limits. A transaction already held is
// admitted again without effect, also once its nonce is spent: it stays held
// until that is final.
func (p *HeldPool) Push(tx *Held, onChain uint64) error { return p.push(tx, onChain, nil) }

// PushFunded admits tx as Push does while balance, its sender's on its
// network, covers the upfront cost of its chain from onChain with it, a
// replaced one's aside.
func (p *HeldPool) PushFunded(tx *Held, onChain uint64, balance *uint256.Int) error {
	return p.push(tx, onChain, balance)
}

func (p *HeldPool) push(tx *Held, onChain uint64, balance *uint256.Int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.byHash[tx.Hash] != nil {
		return nil
	}
	if len(tx.Raw) > MaxHeldTxSize {
		return ErrHeldTooLarge
	}
	k := tx.chain()
	next, ok := p.nextNonce(k, onChain)
	refused := &NonceError{Expected: next, OnChain: onChain}
	if !ok {
		refused.Expected = ^uint64(0)
	}
	if tx.Nonce < onChain {
		return refused
	}
	at := slices.IndexFunc(p.entries, func(e *heldEntry) bool { return e.chain() == k && e.Nonce == tx.Nonce })
	if at >= 0 {
		old := p.entries[at]
		if !p.replaceable(old) {
			return refused
		}
		maxFee, tip := minReplacement(&old.MaxFee), minReplacement(&old.Tip)
		if tx.MaxFee.Lt(&maxFee) || tx.Tip.Lt(&tip) {
			return &UnderpricedError{MaxFee: tx.MaxFee, RequiredMaxFee: maxFee, Tip: tx.Tip, RequiredTip: tip}
		}
		if err := p.funds(k, onChain, old, tx, balance); err != nil {
			return err
		}
		if !p.fits(tx, old) {
			return ErrHeldPoolFull
		}
		delete(p.byHash, old.Hash)
		p.entries[at] = &heldEntry{Held: *tx, received: time.Now()}
		p.byHash[tx.Hash] = p.entries[at]
		p.publish()
		return nil
	}
	switch {
	case !ok || tx.Nonce != next:
		return refused
	case p.unpassed(k, onChain) >= maxHeldPerChain:
		return ErrHeldChainFull
	case !p.fits(tx, nil):
		return ErrHeldPoolFull
	}
	if err := p.funds(k, onChain, nil, tx, balance); err != nil {
		return err
	}
	e := &heldEntry{Held: *tx, received: time.Now()}
	p.entries, p.byHash[tx.Hash] = append(p.entries, e), e
	p.publish()
	return nil
}

// funds checks that balance, when set, covers the upfront cost of k's chain
// from onChain with tx, replaced aside.
func (p *HeldPool) funds(k HeldChain, onChain uint64, replaced *heldEntry, tx *Held, balance *uint256.Int) error {
	if balance == nil {
		return nil
	}
	need, overflow := tx.Cost, false
	for _, e := range p.entries {
		if e.chain() == k && e.Nonce >= onChain && e != replaced && !overflow {
			_, overflow = need.AddOverflow(&need, &e.Cost)
		}
	}
	if overflow {
		need.SetAllOne()
	}
	if overflow || balance.Lt(&need) {
		return &FundsError{Balance: *balance, Need: need}
	}
	return nil
}

// fits reports whether the pool has the slots for tx, replaced aside.
func (p *HeldPool) fits(tx *Held, replaced *heldEntry) bool {
	open := slotsOf(tx.Raw)
	all := open
	for _, e := range p.entries {
		if e == replaced {
			continue
		}
		n := slotsOf(e.Raw)
		all += n
		if e.queued() {
			open += n
		}
	}
	return open <= p.slots && all <= 2*p.slots
}

// unpassed returns how many transactions k's chain holds from onChain on.
func (p *HeldPool) unpassed(k HeldChain, onChain uint64) int {
	n := 0
	for _, e := range p.entries {
		if e.chain() == k && e.Nonce >= onChain {
			n++
		}
	}
	return n
}

func (tx *Held) chain() HeldChain { return HeldChain{Sender: tx.Sender, Direction: tx.Direction} }

// nextNonce is the nonce that extends k's chain on onChain: one past its
// highest held nonce at or above onChain, else onChain; false past the last
// nonce.
func (p *HeldPool) nextNonce(k HeldChain, onChain uint64) (uint64, bool) {
	next, ok := onChain, true
	for _, e := range p.entries {
		if e.chain() == k && e.Nonce >= onChain && e.Nonce >= next {
			next, ok = e.Nonce+1, e.Nonce != ^uint64(0)
			if !ok {
				return 0, false
			}
		}
	}
	return next, ok
}

// Drained is what a drain found among the held transactions.
type Drained struct {
	// Usable are copies of those a Sync block may carry, in admission order.
	Usable []*Held
	// Standing counts those whose block stands on the ticket's chain, Waiting
	// those whose nonce has passed, Skipped those whose sender's nonce could
	// not be read.
	Standing, Waiting, Skipped int
}

// found is what a drain found of one held transaction.
type found uint8

const (
	foundUsable found = iota
	foundStanding
	foundWaiting
	foundUnread
)

// Drain classifies every held transaction for a Sync ticket. One whose block
// stands on the ticket's parent's chain is not usable. Of the others, nonces
// reads the senders' next nonces on their networks at the ticket's parent: one
// passed waits, held, and one nonces leaves out is skipped. A usable
// transaction above a lower nonce of its chain that is neither passed nor
// usable is not taken: it cannot run without it. Nothing leaves the pool, and
// nothing changes in it when nonces fails.
func (p *HeldPool) Drain(stands func(seqsig.BlockID) bool, nonces func([]HeldChain) (map[HeldChain]uint64, error)) (Drained, error) {
	p.mu.Lock()
	held := make([]heldEntry, len(p.entries))
	for i, e := range p.entries {
		held[i] = *e
	}
	p.mu.Unlock()
	type class struct {
		block *seqsig.BlockID
		found found
	}
	classes := make(map[common.Hash]class, len(held))
	asked := map[HeldChain]struct{}{}
	for i := range held {
		e := &held[i]
		if e.block != nil && stands(*e.block) {
			classes[e.Hash] = class{e.block, foundStanding}
		} else {
			asked[e.chain()] = struct{}{}
		}
	}
	next, err := nonces(slices.Collect(maps.Keys(asked)))
	if err != nil {
		return Drained{}, err
	}
	for i := range held {
		e := &held[i]
		if _, ok := classes[e.Hash]; ok {
			continue
		}
		c := class{e.block, foundUsable}
		switch n, ok := next[e.chain()]; {
		case !ok:
			c.found = foundUnread
		case n > e.Nonce:
			c.found = foundWaiting
		}
		classes[e.Hash] = c
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	var d Drained
	// left are the chains with a nonce, not passed, this drain leaves.
	left := map[HeldChain]bool{}
	for _, e := range p.entries {
		k := e.chain()
		c, ok := classes[e.Hash]
		// Admitted, replaced or built into another block meanwhile, it waits for
		// the next drain.
		known := ok && c.block == e.block
		taken := known && c.found == foundUsable && !left[k]
		if n, ok := next[k]; !taken && ok && n <= e.Nonce {
			left[k] = true
		}
		if !known {
			continue
		}
		switch c.found {
		case foundStanding:
			d.Standing++
		case foundUnread:
			d.Skipped++
		case foundWaiting:
			if !e.waiting {
				p.logger.Info("[eez] held transaction's nonce has passed, held until that is final", "event", "eez.composer.held.waiting",
					"hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce, "onChain", next[k])
			}
			e.block, e.waiting = nil, true
			d.Waiting++
		case foundUsable:
			if e.block != nil {
				p.logger.Info("[eez] held transaction usable again: the block that carried it is not on the ticket's chain", "event", "eez.composer.held.returned",
					"hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce, "block", e.block.Number, "blockHash", e.block.Hash)
			}
			e.block, e.waiting = nil, false
			if taken {
				d.Usable = append(d.Usable, e.copied())
			}
		}
	}
	p.publish()
	return d, nil
}

// RecordBlock records block as the one this composer built txs into, in
// place of any recorded before.
func (p *HeldPool) RecordBlock(txs []*Held, block seqsig.BlockID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		if e := p.byHash[tx.Hash]; e != nil {
			e.block, e.waiting = &block, false
		}
	}
	p.publish()
}

// BuiltInto returns copies of the held transactions built into block, in
// admission order.
func (p *HeldPool) BuiltInto(block seqsig.BlockID) []*Held {
	p.mu.Lock()
	defer p.mu.Unlock()
	var txs []*Held
	for _, e := range p.entries {
		if e.in(block) {
			txs = append(txs, e.copied())
		}
	}
	return txs
}

// KeepCounts records the counts of txs, copies a composition charged or
// deferred.
func (p *HeldPool) KeepCounts(txs []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		if e := p.byHash[tx.Hash]; e != nil {
			e.Attempts, e.Exclusions, e.Deferred = tx.Attempts, tx.Exclusions, tx.Deferred
		}
	}
}

// Charge counts a failure about block, an exclusion or else an attempt,
// against the held transaction hash, unless it is built into another block,
// and returns a copy as counted: nil when it is not held, or with the block
// that holds it when it was not counted.
func (p *HeldPool) Charge(hash common.Hash, block seqsig.BlockID, exclusion bool) (*Held, *seqsig.BlockID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.byHash[hash]
	switch {
	case e == nil:
		return nil, nil
	case e.block != nil && *e.block != block:
		return e.copied(), e.block
	case exclusion:
		e.Exclusions++
	default:
		e.Attempts++
	}
	return e.copied(), nil
}

// Evict removes the held transaction hash with the later nonces of its
// chain, counted for reason, and returns them. One built into a block other than charged, the
// block whose failure evicts them, stays while that block stands or its
// height cannot be read; so does all of the chain when hash is such a one.
// charged is nil for an eviction no block decided. A hash no longer held
// evicts nothing: its nonce leaves no gap.
func (p *HeldPool) Evict(hash common.Hash, charged *seqsig.BlockID, reason exitReason) []*Held {
	p.mu.Lock()
	defer p.mu.Unlock()
	root := p.byHash[hash]
	if root == nil {
		return nil
	}
	standing := map[seqsig.BlockID]bool{}
	spared := func(e *heldEntry) bool {
		if e.block == nil || charged != nil && *e.block == *charged {
			return false
		}
		s, ok := standing[*e.block]
		if !ok {
			s = p.mayStand(*e.block)
			standing[*e.block] = s
		}
		if s {
			p.logger.Warn("[eez] held transaction not evicted: the block that carries it stands, or its height cannot be read", "event", "eez.composer.held.eviction_spared",
				"hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce, "gapAt", root.Nonce, "block", e.block.Number, "blockHash", e.block.Hash)
		}
		return s
	}
	if spared(root) {
		return nil
	}
	var evicted []*Held
	p.entries = slices.DeleteFunc(p.entries, func(e *heldEntry) bool {
		if e.chain() != root.chain() || e.Nonce < root.Nonce || e != root && spared(e) {
			return false
		}
		delete(p.byHash, e.Hash)
		evicted = append(evicted, e.copied())
		return true
	})
	behind := exitBehindEvicted
	if reason == exitRefused {
		behind = exitBehindRefused
	}
	exited(reason, 1)
	exited(behind, len(evicted)-1)
	p.publish()
	return evicted
}

// Blocks returns the blocks held transactions are built into.
func (p *HeldPool) Blocks() []seqsig.BlockID {
	p.mu.Lock()
	defer p.mu.Unlock()
	var blocks []seqsig.BlockID
	for _, e := range p.entries {
		if e.block != nil && !slices.Contains(blocks, *e.block) {
			blocks = append(blocks, *e.block)
		}
	}
	return blocks
}

// OutsideStanding reports whether a transaction is held that no block stands
// finds standing carries: one a drain classifies by its nonce.
func (p *HeldPool) OutsideStanding(stands func(seqsig.BlockID) bool) bool {
	return p.anyOutside(stands, func(*heldEntry) bool { return true })
}

// Drainable reports whether a drain may take a held transaction: it is built
// into no canonical block and does not wait for its passed nonce.
func (p *HeldPool) Drainable() bool {
	return p.anyOutside(p.stands, func(e *heldEntry) bool { return !e.waiting })
}

// anyOutside reports whether one of the transactions which selects is built
// into no block stands finds standing; stands runs without the lock.
func (p *HeldPool) anyOutside(stands func(seqsig.BlockID) bool, which func(*heldEntry) bool) bool {
	blocks := map[seqsig.BlockID]bool{}
	p.mu.Lock()
	for _, e := range p.entries {
		if !which(e) {
			continue
		}
		if e.block == nil {
			p.mu.Unlock()
			return true
		}
		blocks[*e.block] = true
	}
	p.mu.Unlock()
	for b := range blocks {
		if !stands(b) {
			return true
		}
	}
	return false
}

// Swept is what a finality sweep dropped.
type Swept struct {
	Inbound, Outbound int
	// InFinalBlock counts those of them a final block holds.
	InFinalBlock int
}

// DropFinalized drops each held transaction that has run for good: its
// sender's nonce at the finalized block of its network, as nonces reads it,
// has passed it, or the block it is built into is canonical at or below
// finalizedL2. One nonces leaves out drops nothing.
func (p *HeldPool) DropFinalized(finalizedL2 uint64, nonces func([]HeldChain) map[HeldChain]uint64) Swept {
	type read struct{ stands, gone bool }
	asked, blocks := map[HeldChain]struct{}{}, map[seqsig.BlockID]read{}
	p.mu.Lock()
	for _, e := range p.entries {
		asked[e.chain()] = struct{}{}
		if e.block != nil {
			blocks[*e.block] = read{}
		}
	}
	p.mu.Unlock()
	next := nonces(slices.Collect(maps.Keys(asked)))
	for b := range blocks {
		// A height that cannot be read leaves b neither standing nor gone.
		hash, ok, err := p.canonical(b.Number)
		stands := err == nil && ok && hash == b.Hash
		blocks[b] = read{stands: stands, gone: err == nil && !stands}
	}
	// A block recorded after the reads is neither final nor gone.
	final := func(e *heldEntry) bool {
		return e.block != nil && e.block.Number <= finalizedL2 && blocks[*e.block].stands
	}
	gone := func(e *heldEntry) bool { return e.block != nil && blocks[*e.block].gone }
	var s Swept
	var dropped []*heldEntry
	// spent counts those in no standing block this composer built: another
	// transaction spent their nonce, or another composer's block carried them.
	spent := 0
	p.mu.Lock()
	p.entries = slices.DeleteFunc(p.entries, func(e *heldEntry) bool {
		// A finalized nonce stays past e's, whenever e was admitted.
		if !final(e) && next[e.chain()] <= e.Nonce {
			return false
		}
		dropped = append(dropped, e)
		delete(p.byHash, e.Hash)
		if e.Direction == Inbound {
			s.Inbound++
		} else {
			s.Outbound++
		}
		switch {
		case final(e):
			s.InFinalBlock++
		case e.block == nil || gone(e):
			spent++
		}
		return true
	})
	if len(dropped) > 0 {
		exited(exitNonceSpent, spent)
		p.publish()
	}
	p.mu.Unlock()
	// Without the lock, which a sweep of a full pool would hold for long.
	for _, e := range dropped {
		p.logger.Debug("[eez] held transaction dropped: its nonce or its block is final", "event", "eez.composer.held.dropped",
			"hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce, "inFinalBlock", final(e))
	}
	return s
}

// Holds reports whether the pool holds the transaction of hash, in any
// state: the rollup takes such a transaction from the composer alone, never
// as a plain one.
func (p *HeldPool) Holds(hash common.Hash) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.byHash[hash] != nil
}

// HeldCount is what the pool holds of one direction: the transactions queued,
// those in flight, built into a block or past their nonce and waiting for
// finality, and when the oldest of either arrived, zero for none.
type HeldCount struct {
	Queued, InFlight int
	Oldest           time.Time
}

// Count returns what the pool holds of each direction.
func (p *HeldPool) Count() [2]HeldCount {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count()
}

// publish sets the gauges to p's counts after a change; mu is held.
func (p *HeldPool) publish() {
	c, g := p.count(), heldGauges()
	for d := range c {
		g[d].queued.SetInt(c[d].Queued)
		g[d].inFlight.SetInt(c[d].InFlight)
	}
}

func (p *HeldPool) count() [2]HeldCount {
	var out [2]HeldCount
	for _, e := range p.entries {
		c := &out[e.Direction]
		if e.queued() {
			c.Queued++
		} else {
			c.InFlight++
		}
		if c.Oldest.IsZero() || e.received.Before(c.Oldest) {
			c.Oldest = e.received
		}
	}
	return out
}

// Len is the number of held transactions.
func (p *HeldPool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}
