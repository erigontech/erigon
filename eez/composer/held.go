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
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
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

// Held is a cross-chain transaction waiting for a Sync block.
type Held struct {
	// Raw is the signed transaction, EIP-2718 encoded; Hash its hash.
	Raw  []byte
	Hash common.Hash
	// Attempts counts the bundles that carried it and failed for it.
	Attempts uint32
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
	// sync is the committed Sync block that last held it, whose replacement
	// returns it to the rollup's pool; zero for none.
	sync uint64
	// seq orders the copies of a hash by when the pool took them: the
	// latest one owns the hash's hold.
	seq uint64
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

type chainKey struct {
	sender    common.Address
	direction Direction
}

type reservation struct {
	chainKey
	nonce uint64
	slots int
	cost  uint256.Int
	sync  uint64
	// owner is the transaction the reservation is for: a copy of it sent
	// again after it left the pool has its own.
	owner *Held
}

// tomb records an outbound transaction discarded after a committed Sync
// block held it.
type tomb struct {
	sender common.Address
	nonce  uint64
	// sync is the last committed Sync block that held it.
	sync uint64
}

const (
	// heldSlotSize is the size of a slot: a transaction takes one for each
	// heldSlotSize bytes of its encoding, rounded up.
	heldSlotSize = 32 << 10
	// MaxHeldTxSize is the largest transaction encoding the pool holds, the
	// largest L1 transaction pools take.
	MaxHeldTxSize = 4 * heldSlotSize
	// maxHeldSlots bounds the pool's queued and in-flight transactions:
	// 4,096 of them at most, 128 MiB of encodings at most.
	maxHeldSlots = 4096
	// maxHeldPerChain is the most transactions a sender's chain holds, queued
	// and in flight: the per-account slots of the transaction pool.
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

// HeldPool holds cross-chain transactions in arrival order, each sender's
// nonces contiguous per direction. A drained transaction stays reserved,
// in flight, until its batch resolves.
type HeldPool struct {
	mu       sync.Mutex
	txs      []*Held
	byHash   map[common.Hash]bool
	inFlight map[common.Hash]reservation
	// slots bounds the slots of the queued and in-flight transactions.
	slots int
	// discarded are the outbound transactions evicted or replaced after a
	// committed Sync block held them: a replaced Sync block may have returned
	// them to the rollup's pool. Kept until Prune.
	discarded map[common.Hash]tomb
	// settled are the outbound transactions of settlements L1 has yet to
	// finalize, which an L2 rewind may return to the rollup's pool, each
	// with the copy whose settlement holds it.
	settled map[common.Hash]*Held
	// pushed counts the transactions taken, for Held.seq.
	pushed uint64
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

// NewHeldPool returns an empty pool.
func NewHeldPool() *HeldPool {
	return &HeldPool{byHash: map[common.Hash]bool{}, inFlight: map[common.Hash]reservation{}, slots: maxHeldSlots, discarded: map[common.Hash]tomb{}, settled: map[common.Hash]*Held{}}
}

// Push admits tx, whose sender has nonce onChain on its network: the next
// nonce of its chain, or a replacement of a queued one raising both fees,
// within the size, chain and pool limits. A transaction already held is
// admitted again without effect.
func (p *HeldPool) Push(tx *Held, onChain uint64) error { return p.push(tx, onChain, nil) }

// PushFunded admits tx as Push does while balance, its sender's on its
// network, covers the upfront cost of its chain from onChain with it: the
// queued and in-flight transactions', a replaced one's aside.
func (p *HeldPool) PushFunded(tx *Held, onChain uint64, balance *uint256.Int) error {
	return p.push(tx, onChain, balance)
}

func (p *HeldPool) push(tx *Held, onChain uint64, balance *uint256.Int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.inFlight[tx.Hash]; ok || p.byHash[tx.Hash] {
		return nil
	}
	if len(tx.Raw) > MaxHeldTxSize {
		return ErrHeldTooLarge
	}
	k := chainKey{tx.Sender, tx.Direction}
	refuse := func() error {
		next, ok := p.nextNonce(k, onChain)
		if !ok {
			next = ^uint64(0)
		}
		return &NonceError{Expected: next, OnChain: onChain}
	}
	if tx.Nonce < onChain {
		return refuse()
	}
	for i, queued := range p.txs {
		if queued.chainKey() != k || queued.Nonce != tx.Nonce {
			continue
		}
		maxFee, tip := minReplacement(&queued.MaxFee), minReplacement(&queued.Tip)
		if tx.MaxFee.Lt(&maxFee) || tx.Tip.Lt(&tip) {
			return &UnderpricedError{MaxFee: tx.MaxFee, RequiredMaxFee: maxFee, Tip: tx.Tip, RequiredTip: tip}
		}
		if err := p.funds(k, onChain, queued.Hash, tx, balance); err != nil {
			return err
		}
		if p.used()-slotsOf(queued.Raw)+slotsOf(tx.Raw) > p.slots {
			return ErrHeldPoolFull
		}
		p.tomb(queued.Hash, k, queued.Nonce, queued.sync)
		delete(p.byHash, queued.Hash)
		p.admit(tx)
		p.txs[i] = tx
		return nil
	}
	// A nonce in flight lies below the next one, so it is refused here.
	if next, ok := p.nextNonce(k, onChain); !ok || tx.Nonce != next {
		return refuse()
	}
	switch {
	case p.held(k) >= maxHeldPerChain:
		return ErrHeldChainFull
	case p.used()+slotsOf(tx.Raw) > p.slots:
		return ErrHeldPoolFull
	}
	if err := p.funds(k, onChain, common.Hash{}, tx, balance); err != nil {
		return err
	}
	p.admit(tx)
	p.txs = append(p.txs, tx)
	return nil
}

// admit marks tx queued, the latest copy of its hash.
func (p *HeldPool) admit(tx *Held) {
	p.pushed++
	tx.seq = p.pushed
	p.byHash[tx.Hash] = true
}

// funds checks that balance, when set, covers the upfront cost of k's chain
// from onChain with tx, the transaction of replaced aside.
func (p *HeldPool) funds(k chainKey, onChain uint64, replaced common.Hash, tx *Held, balance *uint256.Int) error {
	if balance == nil {
		return nil
	}
	need, overflow := tx.Cost, false
	add := func(c *uint256.Int) {
		if !overflow {
			_, overflow = need.AddOverflow(&need, c)
		}
	}
	for _, q := range p.txs {
		if q.chainKey() == k && q.Nonce >= onChain && q.Hash != replaced {
			add(&q.Cost)
		}
	}
	for _, r := range p.inFlight {
		if r.chainKey == k && r.nonce >= onChain {
			add(&r.cost)
		}
	}
	if overflow || balance.Lt(&need) {
		if overflow {
			need.SetAllOne()
		}
		return &FundsError{Balance: *balance, Need: need}
	}
	return nil
}

// used returns the slots of the queued and in-flight transactions.
func (p *HeldPool) used() int {
	n := 0
	for _, tx := range p.txs {
		n += slotsOf(tx.Raw)
	}
	for _, r := range p.inFlight {
		n += r.slots
	}
	return n
}

// held returns how many transactions k's chain holds, queued and in flight.
func (p *HeldPool) held(k chainKey) int {
	n := 0
	for _, tx := range p.txs {
		if tx.chainKey() == k {
			n++
		}
	}
	for _, r := range p.inFlight {
		if r.chainKey == k {
			n++
		}
	}
	return n
}

func (tx *Held) chainKey() chainKey { return chainKey{tx.Sender, tx.Direction} }

// PushFront returns recovered, drained earlier, to the front in their order,
// releasing their reservations; a chain queued behind them keeps its nonces
// ascending. A replacement of one of them, queued or in flight, wins: that
// one and the rest of its chain are dropped. One sent again since and in
// flight or settled belongs to that copy, which keeps it.
func (p *HeldPool) PushFront(recovered []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	conflict := p.replaced(recovered)
	front := make([]*Held, 0, len(recovered))
	for _, tx := range recovered {
		p.unreserve(tx)
		if n, ok := conflict[tx.chainKey()]; ok && tx.Nonce >= n {
			// Its ledger entry is gone: nothing would forget it as settled.
			p.unsettle(tx)
			p.tomb(tx.Hash, tx.chainKey(), tx.Nonce, tx.sync)
			continue
		}
		p.unsettle(tx)
		if p.resubmitted(tx) || p.yieldToLater(tx) {
			continue
		}
		p.byHash[tx.Hash] = true
		front = append(front, tx)
	}
	p.txs = append(front, p.txs...)
	p.order(front)
}

// order puts the queued transactions of each chain of txs in nonce order,
// in the places the chain holds: a batch recovered after a later one of its
// chain, or after a replacement of its nonces taken while it was released,
// would otherwise queue ahead of it.
func (p *HeldPool) order(txs []*Held) {
	chains := map[chainKey][]int{}
	for _, tx := range txs {
		chains[tx.chainKey()] = nil
	}
	for i, tx := range p.txs {
		if at, ok := chains[tx.chainKey()]; ok {
			chains[tx.chainKey()] = append(at, i)
		}
	}
	for _, at := range chains {
		chain := make([]*Held, len(at))
		for j, i := range at {
			chain[j] = p.txs[i]
		}
		slices.SortStableFunc(chain, func(a, b *Held) int { return cmp.Compare(a.Nonce, b.Nonce) })
		for j, i := range at {
			p.txs[i] = chain[j]
		}
	}
}

// resubmitted reports whether tx's hash is queued, sent again while tx was
// out of the pool, and gives that transaction the Sync block tx last
// composed in and the attempts and waits tx counted.
func (p *HeldPool) resubmitted(tx *Held) bool {
	if !p.byHash[tx.Hash] {
		return false
	}
	for _, q := range p.txs {
		if q.Hash == tx.Hash {
			q.sync = max(q.sync, tx.sync)
			q.Attempts, q.Deferred = max(q.Attempts, tx.Attempts), max(q.Deferred, tx.Deferred)
			break
		}
	}
	return true
}

// replaced returns, for each chain of txs a replacement queued or in flight
// owns part of, the lowest nonce of txs it owns.
func (p *HeldPool) replaced(txs []*Held) map[chainKey]uint64 {
	conflict := map[chainKey]uint64{}
	own := func(k chainKey, nonce uint64) {
		if n, ok := conflict[k]; !ok || nonce < n {
			conflict[k] = nonce
		}
	}
	for _, tx := range txs {
		k := tx.chainKey()
		for _, queued := range p.txs {
			if queued.chainKey() == k && queued.Nonce == tx.Nonce && queued.Hash != tx.Hash {
				own(k, tx.Nonce)
			}
		}
		for h, r := range p.inFlight {
			if r.chainKey == k && r.nonce == tx.Nonce && h != tx.Hash {
				own(k, tx.Nonce)
			}
		}
	}
	return conflict
}

// Reserve takes back the reservations of txs, released when derivation
// passed their settlement, which an L1 reorg rolled out: while its posting
// may land again, their nonces stay theirs. A replacement queued or drained
// since wins, as in PushFront: that one of txs and the rest of its chain
// stay released.
func (p *HeldPool) Reserve(txs []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	conflict := p.replaced(txs)
	for _, tx := range txs {
		if n, ok := conflict[tx.chainKey()]; ok && tx.Nonce >= n {
			p.tomb(tx.Hash, tx.chainKey(), tx.Nonce, tx.sync)
			continue
		}
		if p.resubmitted(tx) || p.yieldToLater(tx) {
			continue
		}
		p.inFlight[tx.Hash] = reservation{tx.chainKey(), tx.Nonce, slotsOf(tx.Raw), tx.Cost, tx.sync, tx}
	}
}

// yieldToLater reports whether a copy of tx sent again since holds its
// hash and leaves it to that copy: tx lets go of its settled hold, and a
// copy in flight takes the Sync block tx last composed in, which its
// eviction tombs. A settled copy's own Sync block is the later.
func (p *HeldPool) yieldToLater(tx *Held) bool {
	if !p.heldByLater(tx) {
		return false
	}
	if r, ok := p.inFlight[tx.Hash]; ok && r.owner != tx {
		r.sync, r.owner.sync = max(r.sync, tx.sync), max(r.owner.sync, tx.sync)
		p.inFlight[tx.Hash] = r
	}
	p.unsettle(tx)
	return true
}

// heldByLater reports whether a copy of tx sent again since holds its
// hash, in flight or settled.
func (p *HeldPool) heldByLater(tx *Held) bool {
	r, inFlight := p.inFlight[tx.Hash]
	s := p.settled[tx.Hash]
	return (inFlight && r.owner != tx && r.owner.seq > tx.seq) || (s != nil && s != tx && s.seq > tx.seq)
}

// Release ends the reservations of txs, which a batch settled or a failed
// one spent; an outbound one stays held until Forget.
func (p *HeldPool) Release(txs []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		p.unreserve(tx)
		if s := p.settled[tx.Hash]; tx.Direction == Outbound && (s == nil || s.seq <= tx.seq) {
			p.settled[tx.Hash] = tx
		}
	}
}

// unreserve ends tx's reservation; a copy sent again keeps its own.
func (p *HeldPool) unreserve(tx *Held) {
	if r, ok := p.inFlight[tx.Hash]; ok && r.owner == tx {
		delete(p.inFlight, tx.Hash)
	}
}

// unsettle lets go of tx as settled; a copy sent again keeps its hold.
func (p *HeldPool) unsettle(tx *Held) {
	if s := p.settled[tx.Hash]; s == tx {
		delete(p.settled, tx.Hash)
	}
}

// Drop ends the reservations of txs, whose nonces are spent elsewhere.
func (p *HeldPool) Drop(txs []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		p.unreserve(tx)
	}
}

// Forget lets go of txs, released and final on L1.
func (p *HeldPool) Forget(txs []*Held) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		p.unsettle(tx)
	}
}

// Evict removes the queued transactions and reservations of sender's chain
// in direction from nonce on, returning the queued ones.
func (p *HeldPool) Evict(sender common.Address, direction Direction, nonce uint64) []*Held {
	p.mu.Lock()
	defer p.mu.Unlock()
	k := chainKey{sender, direction}
	var evicted []*Held
	kept := p.txs[:0]
	for _, tx := range p.txs {
		if tx.chainKey() == k && tx.Nonce >= nonce {
			delete(p.byHash, tx.Hash)
			evicted = append(evicted, tx)
			p.tomb(tx.Hash, k, tx.Nonce, tx.sync)
			continue
		}
		kept = append(kept, tx)
	}
	clear(p.txs[len(kept):])
	p.txs = kept
	for h, r := range p.inFlight {
		if r.chainKey == k && r.nonce >= nonce {
			delete(p.inFlight, h)
			p.tomb(h, k, r.nonce, r.sync)
		}
	}
	return evicted
}

// PopN drains up to n transactions from the front, reserving them.
func (p *HeldPool) PopN(n int) []*Held {
	p.mu.Lock()
	defer p.mu.Unlock()
	n = min(max(n, 0), len(p.txs))
	drained := slices.Clone(p.txs[:n])
	p.txs = slices.Delete(p.txs, 0, n)
	for _, tx := range drained {
		delete(p.byHash, tx.Hash)
		if _, ok := p.inFlight[tx.Hash]; !ok {
			p.inFlight[tx.Hash] = reservation{tx.chainKey(), tx.Nonce, slotsOf(tx.Raw), tx.Cost, tx.sync, tx}
		}
	}
	return drained
}

// Composed marks txs, which the committed Sync block sync holds.
func (p *HeldPool) Composed(txs []*Held, sync uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tx := range txs {
		tx.sync = sync
		if r, ok := p.inFlight[tx.Hash]; ok {
			r.sync = sync
			p.inFlight[tx.Hash] = r
		}
		delete(p.discarded, tx.Hash)
	}
}

// tomb records hash as discarded when it is outbound and the committed Sync
// block sync held it: no other discarded transaction can reach the rollup's
// pool.
func (p *HeldPool) tomb(hash common.Hash, k chainKey, nonce, sync uint64) {
	if k.direction == Outbound && sync != 0 {
		p.discarded[hash] = tomb{k.sender, nonce, sync}
	}
}

// Prune drops the discarded transactions whose Sync block is at or below
// finalized and whose nonce is below their sender's next one, as nonce
// returns it. Either that final Sync block includes the transaction, or
// another transaction spent the nonce and the rollup's pool dropped this one
// for good.
func (p *HeldPool) Prune(nonce func(common.Address) (uint64, error), finalized uint64) error {
	p.mu.Lock()
	discarded := maps.Clone(p.discarded)
	p.mu.Unlock()
	onChain := map[common.Address]uint64{}
	var spent []common.Hash
	for h, t := range discarded {
		if t.sync > finalized {
			continue
		}
		n, ok := onChain[t.sender]
		if !ok {
			var err error
			if n, err = nonce(t.sender); err != nil {
				return err
			}
			onChain[t.sender] = n
		}
		if t.nonce < n {
			spent = append(spent, h)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, h := range spent {
		delete(p.discarded, h)
	}
	return nil
}

// Holds reports whether the pool holds the transaction of hash, queued or
// in flight, or as outbound settled short of finality or discarded once
// composed: the rollup takes such a transaction from the composer alone,
// never as a plain one.
func (p *HeldPool) Holds(hash common.Hash) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, inFlight := p.inFlight[hash]
	_, discarded := p.discarded[hash]
	return inFlight || p.byHash[hash] || discarded || p.settled[hash] != nil
}

// Len is the number of queued transactions.
func (p *HeldPool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.txs)
}

// nextNonce is the nonce that extends k's chain on onChain: one past its
// highest reservation or queued transaction at or above onChain, else
// onChain; false past the last nonce.
func (p *HeldPool) nextNonce(k chainKey, onChain uint64) (uint64, bool) {
	highest, found := uint64(0), false
	take := func(n uint64) {
		if n >= onChain && (!found || n > highest) {
			highest, found = n, true
		}
	}
	for _, tx := range p.txs {
		if tx.chainKey() == k {
			take(tx.Nonce)
		}
	}
	for _, r := range p.inFlight {
		if r.chainKey == k {
			take(r.nonce)
		}
	}
	if !found {
		return onChain, true
	}
	return highest + 1, highest != ^uint64(0)
}
