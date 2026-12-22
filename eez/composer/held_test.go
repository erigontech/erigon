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
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/seqsig"
)

// The held pool tests are ported from eez-rollup0
// crates/eez-composer/src/held_pool.rs at 4c29db4, with those of the size,
// chain, pool and funds limits added.

func addr(b byte) common.Address { return common.BytesToAddress([]byte{b, b, b, b}) }

// held is transaction h of sender's chain in direction at nonce, paying h.
func held(sender common.Address, nonce uint64, direction Direction, h byte) *Held {
	tx := &Held{Raw: []byte{h, h, h, h}, Hash: common.Hash{h}, Sender: sender, Nonce: nonce, Direction: direction}
	tx.MaxFee.SetUint64(uint64(h))
	tx.Tip.SetUint64(uint64(h))
	return tx
}

func push(t *testing.T, p *HeldPool, tx *Held, onChain uint64) {
	t.Helper()
	require.NoError(t, p.Push(tx, onChain))
}

func at(number uint64, b byte) seqsig.BlockID {
	return seqsig.BlockID{Number: number, Hash: common.Hash{b}}
}

// poolOn returns a pool whose canonical chain holds blocks, one per height.
func poolOn(blocks ...seqsig.BlockID) *HeldPool {
	return NewHeldPool(func(n uint64) (common.Hash, bool, error) {
		for _, b := range blocks {
			if b.Number == n {
				return b.Hash, true, nil
			}
		}
		return common.Hash{}, false, nil
	}, log.New())
}

// all returns copies of the transactions p holds, in order.
func all(p *HeldPool) []*Held {
	p.mu.Lock()
	defer p.mu.Unlock()
	txs := make([]*Held, len(p.entries))
	for i, e := range p.entries {
		txs[i] = e.copied()
	}
	return txs
}

// built returns the block p records tx as built into, nil for none.
func built(p *HeldPool, tx *Held) *seqsig.BlockID {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.byHash[tx.Hash].block
}

// on reports blocks as standing.
func on(blocks ...seqsig.BlockID) func(seqsig.BlockID) bool {
	return func(b seqsig.BlockID) bool { return slices.Contains(blocks, b) }
}

// nonces reads every sender's next nonce as n.
func nonces(n uint64) func([]HeldChain) (map[HeldChain]uint64, error) {
	return each(func(HeldChain) (uint64, bool) { return n, true })
}

// each reads the next nonce of every chain as next does, without those it
// answers false for.
func each(next func(HeldChain) (uint64, bool)) func([]HeldChain) (map[HeldChain]uint64, error) {
	return func(chains []HeldChain) (map[HeldChain]uint64, error) {
		read := map[HeldChain]uint64{}
		for _, k := range chains {
			if n, ok := next(k); ok {
				read[k] = n
			}
		}
		return read, nil
	}
}

func drain(t *testing.T, p *HeldPool, stands func(seqsig.BlockID) bool, nonces func([]HeldChain) (map[HeldChain]uint64, error)) Drained {
	t.Helper()
	d, err := p.Drain(stands, nonces)
	require.NoError(t, err)
	return d
}

// dropFinalized sweeps p at finalizedL2 with the nonces each reads.
func dropFinalized(p *HeldPool, finalizedL2 uint64, next func(HeldChain) (uint64, bool)) Swept {
	return p.DropFinalized(finalizedL2, func(chains []HeldChain) map[HeldChain]uint64 {
		read, _ := each(next)(chains)
		return read
	})
}

// TestHeldPoolAdmission: duplicates are admitted without effect; each sender
// and direction keeps its own contiguous chain from the source nonce,
// counting held transactions in any state at or above it; a spent or gapped
// nonce is refused.
func TestHeldPoolAdmission(t *testing.T) {
	p := poolOn()
	a, b := addr(0xa), addr(0xb)
	push(t, p, held(a, 0, Inbound, 1), 0)
	push(t, p, held(a, 0, Inbound, 1), 0)
	push(t, p, held(a, 0, Outbound, 2), 0)
	// Nonce 0 landed: the source nonce is 1.
	push(t, p, held(a, 1, Inbound, 3), 1)
	require.Equal(t, &NonceError{Expected: 2, OnChain: 1}, p.Push(held(a, 3, Inbound, 4), 1))
	require.Equal(t, &NonceError{Expected: 2, OnChain: 1}, p.Push(held(a, 0, Inbound, 5), 1), "a spent nonce")
	// The highest nonce has no next one, and its transaction can still be
	// replaced.
	push(t, p, held(b, math.MaxUint64, Inbound, 6), math.MaxUint64)
	push(t, p, held(b, math.MaxUint64, Inbound, 7), math.MaxUint64)
	require.Equal(t, []common.Hash{{1}, {2}, {3}, {7}}, hashesOf(all(p)))
	push(t, p, held(a, 0, Inbound, 1), 2)
	require.Equal(t, 4, p.Len(), "held, its spent nonce is not refused")
}

func TestHeldPoolReplacement(t *testing.T) {
	p := poolOn()
	tx := held(addr(1), 1, Inbound, 1)
	tx.MaxFee.SetUint64(100)
	tx.Tip.SetUint64(10)
	push(t, p, tx, 1)
	replacement := held(addr(1), 1, Inbound, 9)
	replacement.MaxFee.SetUint64(110)
	replacement.Tip.SetUint64(10)
	require.Equal(t, &UnderpricedError{MaxFee: *uint256.NewInt(110), RequiredMaxFee: *uint256.NewInt(110), Tip: *uint256.NewInt(10), RequiredTip: *uint256.NewInt(11)},
		p.Push(replacement, 1))
	replacement.MaxFee.SetUint64(109)
	replacement.Tip.SetUint64(11)
	require.Error(t, p.Push(replacement, 1))
	replacement.MaxFee.SetUint64(110)
	push(t, p, replacement, 1)
	require.Equal(t, []common.Hash{{9}}, hashesOf(all(p)))
	require.False(t, p.Holds(tx.Hash))
	t.Run("a zero fee rises by one", func(t *testing.T) {
		p := poolOn()
		push(t, p, held(addr(2), 0, Inbound, 0), 0)
		bump := held(addr(2), 0, Inbound, 7)
		bump.MaxFee.Clear()
		bump.Tip.Clear()
		require.Error(t, p.Push(bump, 0))
		bump.MaxFee.SetUint64(1)
		bump.Tip.SetUint64(1)
		push(t, p, bump, 0)
		require.Equal(t, []common.Hash{{7}}, hashesOf(all(p)))
	})
}

// TestHeldPoolCount: each direction counts the transactions queued, those in
// flight, built into a block or past their nonce, and the arrival of the
// oldest.
func TestHeldPoolCount(t *testing.T) {
	p := poolOn()
	require.Equal(t, [2]HeldCount{}, p.Count())
	a, b := addr(7), addr(8)
	before := time.Now()
	push(t, p, held(a, 0, Inbound, 1), 0)
	after := time.Now()
	push(t, p, held(a, 1, Inbound, 2), 0)
	push(t, p, held(b, 0, Inbound, 3), 0)
	push(t, p, held(a, 0, Outbound, 4), 0)
	p.RecordBlock(all(p)[:1], at(5, 0x55))
	_, err := p.Drain(func(seqsig.BlockID) bool { return true }, func(chains []HeldChain) (map[HeldChain]uint64, error) {
		return map[HeldChain]uint64{{a, Inbound}: 1, {b, Inbound}: 1, {a, Outbound}: 0}, nil
	})
	require.NoError(t, err)
	got := p.Count()
	require.Equal(t, [2]int{1, 2}, [2]int{got[Inbound].Queued, got[Inbound].InFlight})
	require.Equal(t, [2]int{1, 0}, [2]int{got[Outbound].Queued, got[Outbound].InFlight})
	require.False(t, got[Inbound].Oldest.Before(before) || got[Inbound].Oldest.After(after))
	g := heldGauges()
	require.Equal(t, []float64{1, 2, 1, 0}, []float64{g[Inbound].queued.GetValue(), g[Inbound].inFlight.GetValue(), g[Outbound].queued.GetValue(), g[Outbound].inFlight.GetValue()})
	p.Evict(common.Hash{1}, nil, exitCannotCompose)
	require.Equal(t, []float64{0, 1}, []float64{g[Inbound].queued.GetValue(), g[Inbound].inFlight.GetValue()})
}

// TestHeldPoolReplacementKeepsItsPlace: a replacement takes its predecessor's
// place in admission order.
func TestHeldPoolReplacementKeepsItsPlace(t *testing.T) {
	p := poolOn()
	a, b := addr(9), addr(8)
	push(t, p, held(a, 0, Inbound, 1), 0)
	push(t, p, held(b, 0, Inbound, 10), 0)
	push(t, p, held(a, 1, Inbound, 2), 0)
	push(t, p, held(a, 0, Outbound, 20), 0)
	push(t, p, held(a, 2, Inbound, 3), 0)
	push(t, p, held(a, 1, Inbound, 9), 0)
	require.Equal(t, []common.Hash{{1}, {10}, {9}, {20}, {3}}, hashesOf(all(p)))
}

// TestHeldPoolReplacesOnlyTheUsable: a replacement takes the place of one
// built into no block, or into one another block replaced at its height. Its
// block standing, or above the head, refuses it.
func TestHeldPoolReplacesOnlyTheUsable(t *testing.T) {
	p := poolOn(at(5, 0x55), at(6, 0x66))
	a := addr(0xa)
	for n := range uint64(4) {
		push(t, p, held(a, n, Inbound, byte(n+1)), 0)
	}
	txs := all(p)
	p.RecordBlock(txs[:1], at(5, 0x55))
	p.RecordBlock(txs[1:2], at(6, 0xee))
	p.RecordBlock(txs[2:3], at(7, 0x77))
	refused := &NonceError{Expected: 4, OnChain: 0}
	require.Equal(t, refused, p.Push(held(a, 0, Inbound, 0x91), 0), "its block stands")
	require.Equal(t, refused, p.Push(held(a, 2, Inbound, 0x93), 0), "above the head")
	push(t, p, held(a, 1, Inbound, 0x92), 0)
	push(t, p, held(a, 3, Inbound, 0x94), 0)
	require.Equal(t, []common.Hash{{1}, {0x92}, {3}, {0x94}}, hashesOf(all(p)))
}

// TestHeldPoolEviction: a chain loses the evicted nonce and those after it,
// apart from a transaction whose block stands or cannot be read; other chains
// are untouched. One replaced at its nonce evicts nothing.
func TestHeldPoolEviction(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	t.Run("a standing block is spared", func(t *testing.T) {
		p := poolOn(at(5, 0x55))
		for _, tx := range []*Held{
			held(a, 0, Inbound, 1), held(a, 1, Inbound, 2), held(a, 0, Outbound, 3), held(b, 0, Inbound, 4), held(a, 2, Inbound, 5), held(a, 3, Inbound, 6),
		} {
			push(t, p, tx, 0)
		}
		p.RecordBlock([]*Held{{Hash: common.Hash{5}}}, at(5, 0x55))
		p.RecordBlock([]*Held{{Hash: common.Hash{2}}}, at(6, 0x66))
		require.Equal(t, []common.Hash{{2}, {6}}, hashesOf(p.Evict(common.Hash{2}, nil, exitCannotCompose)))
		require.Equal(t, []common.Hash{{1}, {3}, {4}, {5}}, hashesOf(all(p)))
		push(t, p, held(b, 1, Inbound, 7), 0)
		push(t, p, held(b, 0, Inbound, 8), 0)
		require.Empty(t, p.Evict(common.Hash{4}, nil, exitCannotCompose), "replaced")
		require.Equal(t, []common.Hash{{1}, {3}, {8}, {5}, {7}}, hashesOf(all(p)))
	})
	t.Run("an unread block is spared", func(t *testing.T) {
		p := NewHeldPool(func(uint64) (common.Hash, bool, error) { return common.Hash{}, false, errDown }, log.New())
		push(t, p, held(a, 0, Inbound, 1), 0)
		push(t, p, held(a, 1, Inbound, 2), 0)
		p.RecordBlock([]*Held{{Hash: common.Hash{2}}}, at(6, 0x66))
		require.Equal(t, []common.Hash{{1}}, hashesOf(p.Evict(common.Hash{1}, nil, exitCannotCompose)))
		require.Equal(t, []common.Hash{{2}}, hashesOf(all(p)))
	})
	t.Run("one spared keeps its later nonces", func(t *testing.T) {
		p := poolOn(at(5, 0x55))
		push(t, p, held(a, 0, Inbound, 1), 0)
		push(t, p, held(a, 1, Inbound, 2), 0)
		p.RecordBlock([]*Held{{Hash: common.Hash{1}}}, at(5, 0x55))
		require.Empty(t, p.Evict(common.Hash{1}, nil, exitCannotCompose))
		require.Equal(t, 2, p.Len())
		block := at(5, 0x55)
		require.Len(t, p.Evict(common.Hash{1}, &block, exitCannotCompose), 2, "the block charged")
	})
}

// TestHeldPoolDrain: a transaction whose block stands is not usable; another
// reads its sender's nonce: not passed is usable, passed waits, and a failed
// read skips the sender. Usable ones come in admission order, a block that
// left the chain is forgotten, and nothing leaves the pool.
func TestHeldPoolDrain(t *testing.T) {
	a, b, c := addr(0xa), addr(0xb), addr(0xc)
	p := poolOn()
	carried, returned, spent, unread := held(a, 0, Inbound, 1), held(a, 4, Outbound, 2), held(b, 2, Inbound, 3), held(c, 0, Inbound, 4)
	next, unreadNext, fresh := held(b, 3, Inbound, 5), held(c, 1, Inbound, 6), held(b, 0, Outbound, 7)
	for _, tx := range []*Held{carried, returned, spent, unread, next, unreadNext, fresh} {
		push(t, p, tx, tx.Nonce)
	}
	standing, left := at(5, 0x55), at(6, 0x66)
	p.RecordBlock([]*Held{carried}, standing)
	p.RecordBlock([]*Held{returned}, left)
	before := all(p)
	_, err := p.Drain(on(), func([]HeldChain) (map[HeldChain]uint64, error) { return nil, errDown })
	require.ErrorIs(t, err, errDown)
	require.Equal(t, before, all(p))
	require.Equal(t, []common.Hash{returned.Hash}, hashesOf(p.BuiltInto(left)), "a failed drain changes nothing")

	d := drain(t, p, on(standing), each(func(k HeldChain) (uint64, bool) {
		require.NotEqual(t, HeldChain{a, Inbound}, k, "its block stands")
		switch k {
		case HeldChain{a, Outbound}:
			return 4, true
		case HeldChain{b, Inbound}:
			return 3, true
		case HeldChain{b, Outbound}:
			return 0, true
		}
		return 0, false
	}))
	require.Equal(t, []common.Hash{returned.Hash, next.Hash, fresh.Hash}, hashesOf(d.Usable))
	require.Equal(t, [3]int{1, 1, 2}, [3]int{d.Standing, d.Waiting, d.Skipped})
	require.Equal(t, 7, p.Len(), "a drain removes nothing")
	require.Equal(t, []common.Hash{carried.Hash}, hashesOf(p.BuiltInto(standing)))
	require.Empty(t, p.BuiltInto(left), "the left block is forgotten")

	// Every block off the chain, every source nonce at 1: the spent nonce went
	// back, so its transaction is usable again.
	d = drain(t, p, on(), nonces(1))
	require.Equal(t, []common.Hash{returned.Hash, spent.Hash, next.Hash, unreadNext.Hash}, hashesOf(d.Usable))
	require.Equal(t, 3, d.Waiting)
}

// TestHeldPoolDrainAppliesWhatItRead: a drain reads the chains without the
// pool's lock, and what it found applies only to a transaction still held
// with the block it had: a replaced one, its replacement, its later nonce and
// one built into another block meanwhile wait for the next drain.
func TestHeldPoolDrainAppliesWhatItRead(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	p := poolOn()
	rebuilt, later, replacement := held(b, 0, Outbound, 2), held(a, 1, Inbound, 3), held(a, 0, Inbound, 9)
	push(t, p, held(a, 0, Inbound, 1), 0)
	push(t, p, rebuilt, 0)
	push(t, p, later, 0)
	p.RecordBlock([]*Held{rebuilt}, at(5, 0x55))
	d := drain(t, p, on(), func(chains []HeldChain) (map[HeldChain]uint64, error) {
		push(t, p, replacement, 0)
		p.RecordBlock([]*Held{rebuilt}, at(6, 0x66))
		return nonces(0)(chains)
	})
	require.Empty(t, d.Usable)
	require.Equal(t, []common.Hash{rebuilt.Hash}, hashesOf(p.BuiltInto(at(6, 0x66))))
	require.Equal(t, []common.Hash{replacement.Hash, rebuilt.Hash, later.Hash}, hashesOf(drain(t, p, on(), nonces(0)).Usable))
}

// TestHeldPoolDrainKeepsNonceOrder: a usable transaction above a nonce not
// passed whose block stands is not taken, and is once that nonce has passed.
func TestHeldPoolDrainKeepsNonceOrder(t *testing.T) {
	p := poolOn()
	a := addr(0xa)
	standing, next := held(a, 0, Inbound, 1), held(a, 1, Inbound, 2)
	push(t, p, standing, 0)
	push(t, p, next, 0)
	p.RecordBlock([]*Held{standing}, at(5, 0x55))
	require.Empty(t, drain(t, p, on(at(5, 0x55)), nonces(0)).Usable)
	require.Equal(t, []common.Hash{next.Hash}, hashesOf(drain(t, p, on(at(5, 0x55)), nonces(1)).Usable))
}

// TestHeldPoolHandsOutCopies: a drained transaction is the caller's; what it
// counts reaches the pool through KeepCounts alone.
func TestHeldPoolHandsOutCopies(t *testing.T) {
	p := poolOn()
	push(t, p, held(addr(0xa), 0, Inbound, 1), 0)
	tx := drain(t, p, on(), nonces(0)).Usable[0]
	tx.Attempts, tx.Exclusions, tx.Deferred = 1, 2, 3
	require.Zero(t, all(p)[0].Attempts)
	p.KeepCounts([]*Held{tx, held(addr(0xb), 0, Inbound, 2)})
	got := all(p)
	require.Len(t, got, 1)
	require.Equal(t, [3]uint32{1, 2, 3}, [3]uint32{got[0].Attempts, got[0].Exclusions, got[0].Deferred})
}

// TestHeldPoolCharge: a failure about a block counts against a transaction
// built into that block or into none, not one built into another since.
func TestHeldPoolCharge(t *testing.T) {
	p := poolOn()
	in, free, other := held(addr(1), 0, Inbound, 1), held(addr(2), 0, Inbound, 2), held(addr(3), 0, Inbound, 3)
	for _, tx := range []*Held{in, free, other} {
		push(t, p, tx, 0)
	}
	p.RecordBlock([]*Held{in}, at(5, 0x55))
	p.RecordBlock([]*Held{other}, at(6, 0x66))
	tx, elsewhere := p.Charge(in.Hash, at(5, 0x55), false)
	require.Equal(t, uint32(1), tx.Attempts)
	require.Nil(t, elsewhere)
	tx, elsewhere = p.Charge(free.Hash, at(5, 0x55), true)
	require.Equal(t, [2]uint32{0, 1}, [2]uint32{tx.Attempts, tx.Exclusions})
	require.Nil(t, elsewhere)
	tx, elsewhere = p.Charge(other.Hash, at(5, 0x55), false)
	require.Zero(t, tx.Attempts)
	require.Equal(t, at(6, 0x66), *elsewhere)
	tx, _ = p.Charge(common.Hash{0xff}, at(5, 0x55), false)
	require.Nil(t, tx)
}

// TestHeldPoolDropFinalized: the sweep drops a transaction whose block stands
// at or below the finalized block though its nonce has not passed, and one
// whose finalized nonce has, counted spent if it is in no block or its block
// is read not to stand, as before a drain; it keeps one whose block stands
// above it, one whose height holds another block and one whose nonce cannot
// be read.
func TestHeldPoolDropFinalized(t *testing.T) {
	p := poolOn(at(5, 0x55), at(6, 0x66))
	stands := p.canonical
	p.canonical = func(n uint64) (common.Hash, bool, error) {
		if n == 7 {
			return common.Hash{}, false, errors.New("unread")
		}
		return stands(n)
	}
	final, above, off, passed, unread := held(addr(1), 0, Inbound, 1), held(addr(2), 0, Outbound, 2), held(addr(3), 0, Inbound, 3), held(addr(4), 0, Outbound, 4), held(addr(5), 0, Inbound, 5)
	orphaned, spent := held(addr(6), 0, Outbound, 6), held(addr(7), 0, Inbound, 7)
	unreadHeight, emptyHeight := held(addr(8), 0, Outbound, 8), held(addr(9), 0, Inbound, 9)
	for _, tx := range []*Held{final, above, off, passed, unread, orphaned, spent, unreadHeight, emptyHeight} {
		push(t, p, tx, 0)
	}
	p.RecordBlock([]*Held{final}, at(5, 0x55))
	p.RecordBlock([]*Held{above, spent}, at(6, 0x66))
	p.RecordBlock([]*Held{off}, at(5, 0xee))
	p.RecordBlock([]*Held{orphaned}, at(6, 0xee))
	p.RecordBlock([]*Held{unreadHeight}, at(7, 0x77))
	p.RecordBlock([]*Held{emptyHeight}, at(8, 0x88))
	logged := map[any]any{}
	p.logger = log.New()
	p.logger.SetHandler(onLog(func(r *log.Record) {
		require.True(t, p.mu.TryLock(), "logged under the pool's lock")
		p.mu.Unlock()
		ctx := testfixtures.LogContext(r)
		logged[ctx["hash"]] = ctx["inFinalBlock"]
	}))
	before := exits("nonce_spent")[0]
	swept := dropFinalized(p, 5, func(k HeldChain) (uint64, bool) {
		switch k.Sender {
		case passed.Sender, orphaned.Sender, spent.Sender, unreadHeight.Sender, emptyHeight.Sender:
			return 1, true
		case unread.Sender:
			return 0, false
		}
		return 0, true
	})
	require.Equal(t, Swept{Inbound: 3, Outbound: 3, InFinalBlock: 1}, swept)
	require.Equal(t, before+3, exits("nonce_spent")[0], "not the one whose block's height cannot be read")
	require.Equal(t, map[any]any{final.Hash: true, passed.Hash: false, orphaned.Hash: false, spent.Hash: false, unreadHeight.Hash: false, emptyHeight.Hash: false}, logged)
	require.Equal(t, []common.Hash{above.Hash, off.Hash, unread.Hash}, hashesOf(all(p)))
	require.True(t, p.Holds(above.Hash))
	require.False(t, p.Holds(passed.Hash))
}

// TestHeldPoolDrainable: a transaction of either direction outside a standing
// block has a composition wait for the L1 parent and a drain run; one whose
// block stands does neither; one waiting for its passed nonce has a drain run
// alone.
func TestHeldPoolDrainable(t *testing.T) {
	p := poolOn(at(5, 0x55))
	stands := on(at(5, 0x55))
	expect := func(drainable, outside bool, msg string) {
		t.Helper()
		require.Equal(t, [2]bool{drainable, outside}, [2]bool{p.Drainable(), p.OutsideStanding(stands)}, msg)
	}
	expect(false, false, "empty")
	tx := held(addr(0xa), 0, Outbound, 1)
	push(t, p, tx, 0)
	expect(true, true, "fresh")
	p.RecordBlock([]*Held{tx}, at(5, 0x55))
	expect(false, false, "its block stands")
	require.Equal(t, []seqsig.BlockID{at(5, 0x55)}, p.Blocks())
	p.RecordBlock([]*Held{tx}, at(5, 0xee))
	expect(true, true, "its block left")
	require.Equal(t, 1, drain(t, p, stands, nonces(1)).Waiting)
	expect(false, true, "it waits")
}

// TestHeldPoolLimits: a transaction over MaxHeldTxSize, one past the most a
// sender's chain holds from its source nonce on, and one past the pool's slots
// are refused. Built into a block, or its nonce passed, one takes only the
// slots the pool keeps for those that wait for finality.
func TestHeldPoolLimits(t *testing.T) {
	sized := func(sender common.Address, nonce uint64, h byte, size int) *Held {
		tx := held(sender, nonce, Inbound, h)
		tx.Raw = bytes.Repeat([]byte{h}, size)
		return tx
	}
	t.Run("a transaction too large", func(t *testing.T) {
		p := poolOn()
		require.ErrorIs(t, p.Push(sized(addr(1), 0, 1, MaxHeldTxSize+1), 0), ErrHeldTooLarge)
		push(t, p, sized(addr(1), 0, 2, MaxHeldTxSize), 0)
	})
	t.Run("a sender's chain", func(t *testing.T) {
		p := poolOn()
		sender := addr(2)
		for n := range uint64(maxHeldPerChain) {
			push(t, p, held(sender, n, Inbound, byte(n+1)), 0)
		}
		p.RecordBlock(all(p)[:1], at(5, 0x55))
		require.ErrorIs(t, p.Push(held(sender, maxHeldPerChain, Inbound, 0xf0), 0), ErrHeldChainFull, "one in a block counts")
		push(t, p, held(sender, 1, Inbound, 0xf1), 0)
		push(t, p, held(addr(3), 0, Inbound, 0xf2), 0)
		push(t, p, held(sender, 0, Outbound, 0xf3), 0)
		push(t, p, held(sender, maxHeldPerChain, Inbound, 0xf4), 1)
	})
	t.Run("the pool's slots", func(t *testing.T) {
		p := poolOn()
		p.slots = 3
		big, small := sized(addr(4), 0, 1, heldSlotSize+1), sized(addr(5), 0, 2, heldSlotSize)
		push(t, p, big, 0)
		push(t, p, small, 0)
		require.ErrorIs(t, p.Push(sized(addr(6), 0, 3, 1), 0), ErrHeldPoolFull)
		require.ErrorIs(t, p.Push(sized(addr(5), 0, 4, heldSlotSize+1), 0), ErrHeldPoolFull, "a replacement that grows")
		push(t, p, sized(addr(5), 0, 5, heldSlotSize), 0)
		p.RecordBlock([]*Held{big}, at(5, 0x55))
		push(t, p, sized(addr(6), 0, 3, 2*heldSlotSize), 0)
		require.ErrorIs(t, p.Push(sized(addr(7), 0, 4, 1), 0), ErrHeldPoolFull)
		drain(t, p, on(at(5, 0x55)), each(func(k HeldChain) (uint64, bool) {
			if k.Sender == small.Sender {
				return 1, true
			}
			return 0, true
		}))
		push(t, p, sized(addr(7), 0, 4, 1), 0)
	})
	t.Run("those waiting for finality", func(t *testing.T) {
		p := poolOn(at(5, 0x55))
		p.slots = 2
		inBlock, passed := sized(addr(1), 0, 1, 2*heldSlotSize), sized(addr(2), 0, 2, 2*heldSlotSize)
		push(t, p, inBlock, 0)
		p.RecordBlock([]*Held{inBlock}, at(5, 0x55))
		push(t, p, passed, 0)
		drain(t, p, on(at(5, 0x55)), nonces(1))
		require.ErrorIs(t, p.Push(sized(addr(3), 0, 3, 1), 0), ErrHeldPoolFull, "twice the slots are taken")
		dropFinalized(p, 5, func(HeldChain) (uint64, bool) { return 0, true })
		push(t, p, sized(addr(3), 0, 3, 2*heldSlotSize), 0)
	})
}

// TestHeldPoolFunds: a sender's balance covers the upfront cost of its held
// chain from its source nonce on, a replaced transaction's aside.
func TestHeldPoolFunds(t *testing.T) {
	costing := func(nonce uint64, h byte, cost uint64) *Held {
		tx := held(addr(0xa), nonce, Inbound, h)
		tx.Cost.SetUint64(cost)
		return tx
	}
	balance := uint256.NewInt(10)
	p := poolOn()
	require.NoError(t, p.PushFunded(costing(0, 1, 5), 0, balance))
	require.NoError(t, p.PushFunded(costing(1, 2, 5), 0, balance))
	p.RecordBlock(all(p)[:1], at(5, 0x55))
	var funds *FundsError
	require.ErrorAs(t, p.PushFunded(costing(2, 3, 1), 0, balance), &funds, "one in a block counts")
	require.Equal(t, uint64(11), funds.Need.Uint64())
	require.ErrorAs(t, p.PushFunded(costing(1, 9, 6), 0, balance), &funds, "a replacement costing more")
	require.NoError(t, p.PushFunded(costing(1, 9, 4), 0, balance), "a replacement costing less")
	require.NoError(t, p.PushFunded(costing(2, 3, 1), 0, balance))
	// Spent on L1, the first no longer counts: 4 and 1 held of 5.
	require.NoError(t, p.PushFunded(costing(3, 4, 0), 1, uint256.NewInt(5)))
	require.ErrorAs(t, p.PushFunded(costing(4, 5, 1), 1, uint256.NewInt(5)), &funds)
	over := costing(4, 6, 0)
	over.Cost.SetAllOne()
	require.ErrorAs(t, p.PushFunded(over, 1, uint256.NewInt(0).SetAllOne()), &funds, "a sum past 256 bits")
}

// TestHeldPoolInvariants drives random sequences of everything that changes a
// held transaction: none is lost or duplicated but by an eviction or a sweep,
// each chain stays in nonce order, and a drain takes each chain without a gap
// above its source nonce.
func TestHeldPoolInvariants(t *testing.T) {
	for seed := range uint64(192) {
		r := rand.New(rand.NewPCG(seed, 1))
		canonical := map[uint64]common.Hash{}
		p := NewHeldPool(func(n uint64) (common.Hash, bool, error) {
			h, ok := canonical[n]
			return h, ok, nil
		}, log.New())
		stands := func(b seqsig.BlockID) bool { return canonical[b.Number] == b.Hash }
		source := map[HeldChain]uint64{}
		next, number := uint16(1), uint64(0)
		live := map[common.Hash]bool{}
		for range 1 + r.IntN(159) {
			k := HeldChain{addr(byte(1 + r.IntN(4))), Direction(r.IntN(2))}
			switch r.IntN(6) {
			case 0, 1:
				p.mu.Lock()
				nonce, _ := p.nextNonce(k, source[k])
				p.mu.Unlock()
				if r.IntN(4) == 0 && nonce > source[k] {
					nonce--
				}
				tx := &Held{Hash: common.Hash{byte(next >> 8), byte(next)}, Sender: k.Sender, Nonce: nonce, Direction: k.Direction}
				tx.MaxFee.SetUint64(1000 + 200*uint64(next))
				tx.Tip.SetUint64(100 + 20*uint64(next))
				next++
				before := all(p)
				if p.Push(tx, source[k]) == nil {
					for _, old := range before {
						if old.chain() == k && old.Nonce == nonce {
							delete(live, old.Hash)
						}
					}
					live[tx.Hash] = true
				}
			case 2:
				d := drain(t, p, stands, each(func(k HeldChain) (uint64, bool) { return source[k], true }))
				want := map[HeldChain]uint64{}
				for _, tx := range d.Usable {
					k := tx.chain()
					n, ok := want[k]
					if !ok {
						n = tx.Nonce
					}
					require.Equal(t, n, tx.Nonce, "seed %d", seed)
					want[k] = n + 1
				}
				require.Equal(t, p.Len(), d.Standing+d.Waiting+d.Skipped+len(d.Usable)+leftBehind(p, d), "seed %d", seed)
				if len(d.Usable) == 0 {
					break
				}
				number++
				b := seqsig.BlockID{Number: number, Hash: common.Hash{0xb, byte(next >> 8), byte(next), byte(number)}}
				p.RecordBlock(d.Usable[:1+r.IntN(len(d.Usable))], b)
				if r.IntN(2) == 0 {
					canonical[number] = b.Hash
				}
			case 3:
				// A block joins or leaves the chain.
				if number > 0 {
					delete(canonical, 1+uint64(r.IntN(int(number))))
				}
			case 4:
				source[k] += uint64(r.IntN(2))
			case 5:
				txs := all(p)
				if len(txs) == 0 {
					break
				}
				tx := txs[r.IntN(len(txs))]
				if r.IntN(3) > 0 {
					for _, e := range p.Evict(tx.Hash, built(p, tx), exitCannotCompose) {
						delete(live, e.Hash)
					}
					break
				}
				dropFinalized(p, 0, func(k HeldChain) (uint64, bool) { return source[k], true })
				for _, tx := range txs {
					if tx.Nonce < source[tx.chain()] {
						delete(live, tx.Hash)
					}
				}
			}
			seen := map[common.Hash]bool{}
			chains := map[HeldChain][]uint64{}
			for _, tx := range all(p) {
				require.False(t, seen[tx.Hash], "seed %d", seed)
				require.True(t, p.Holds(tx.Hash), "seed %d", seed)
				seen[tx.Hash] = true
				chains[tx.chain()] = append(chains[tx.chain()], tx.Nonce)
			}
			require.Equal(t, live, seen, "seed %d", seed)
			for k, nonces := range chains {
				require.True(t, slices.IsSorted(nonces) && len(slices.Compact(slices.Clone(nonces))) == len(nonces), "seed %d: %v %v", seed, k, nonces)
			}
		}
	}
}

// leftBehind counts the transactions d neither took nor counted: usable, above
// a nonce it leaves.
func leftBehind(p *HeldPool, d Drained) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, e := range p.entries {
		if e.block == nil && !e.waiting && !slices.Contains(hashesOf(d.Usable), e.Hash) {
			n++
		}
	}
	return n
}

// TestHeldPoolPushesConcurrently: the fronts push while a drain runs; each
// transaction admitted has its place.
func TestHeldPoolPushesConcurrently(t *testing.T) {
	p := poolOn()
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = p.Push(held(addr(byte(0x10+i)), 0, Outbound, byte(0x10+i)), 0) })
		wg.Go(func() { _, _ = p.Drain(on(), nonces(0)) })
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	require.Len(t, drain(t, p, on(), nonces(0)).Usable, len(errs))
}

// TestHeldGaugesAfterConcurrentPushes: the gauges end at the pool's counts,
// whatever the order the pushes return in.
func TestHeldGaugesAfterConcurrentPushes(t *testing.T) {
	for round := range 500 {
		p := poolOn()
		var wg sync.WaitGroup
		for h := byte(1); h <= 64; h++ {
			wg.Go(func() {
				if err := p.Push(held(addr(h), 0, Inbound, h), 0); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		require.Equal(t, float64(64), heldGauges()[Inbound].queued.GetValue(), "round %d", round)
	}
}
