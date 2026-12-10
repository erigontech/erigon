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
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func addr(b byte) common.Address { return common.BytesToAddress([]byte{b, b, b, b}) }

// held is transaction h of sender's chain in direction at nonce, paying h.
func held(sender common.Address, nonce uint64, direction Direction, h byte) *Held {
	tx := &Held{Raw: []byte{h, h, h, h}, Hash: common.Hash{h}, Sender: sender, Nonce: nonce, Direction: direction}
	tx.MaxFee.SetUint64(uint64(h))
	tx.Tip.SetUint64(uint64(h))
	return tx
}

func hashes(txs []*Held) []common.Hash {
	out := make([]common.Hash, len(txs))
	for i, tx := range txs {
		out[i] = tx.Hash
	}
	return out
}

func push(t *testing.T, p *HeldPool, tx *Held, onChain uint64) {
	t.Helper()
	require.NoError(t, p.Push(tx, onChain))
}

func TestHeldPoolFIFO(t *testing.T) {
	p := NewHeldPool()
	for i := byte(1); i <= 3; i++ {
		push(t, p, held(addr(i), uint64(i), Inbound, i), uint64(i))
	}
	require.Equal(t, []common.Hash{{1}, {2}, {3}}, hashes(p.PopN(math.MaxInt)))
	require.Zero(t, p.Len())
}

func TestHeldPoolDedupes(t *testing.T) {
	p := NewHeldPool()
	tx := held(addr(1), 1, Inbound, 1)
	push(t, p, tx, 1)
	push(t, p, tx, 1)
	require.Equal(t, 1, p.Len())
	drained := p.PopN(math.MaxInt)
	push(t, p, tx, 1)
	require.Zero(t, p.Len(), "in flight")
	other := held(addr(1), 1, Inbound, 9)
	require.Equal(t, &NonceError{Expected: 2, OnChain: 1}, p.Push(other, 1))
	p.Release(drained)
}

func TestHeldPoolReplacement(t *testing.T) {
	p := NewHeldPool()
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
	require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(math.MaxInt)))
	t.Run("a zero fee rises by one", func(t *testing.T) {
		p := NewHeldPool()
		push(t, p, held(addr(2), 0, Inbound, 0), 0)
		bump := held(addr(2), 0, Inbound, 7)
		bump.MaxFee.Clear()
		bump.Tip.Clear()
		require.Error(t, p.Push(bump, 0))
		bump.MaxFee.SetUint64(1)
		bump.Tip.SetUint64(1)
		push(t, p, bump, 0)
		require.Equal(t, []common.Hash{{7}}, hashes(p.PopN(math.MaxInt)))
	})
}

func TestHeldPoolDirections(t *testing.T) {
	p := NewHeldPool()
	sender := addr(7)
	push(t, p, held(sender, 0, Inbound, 1), 0)
	push(t, p, held(sender, 1, Inbound, 2), 0)
	push(t, p, held(sender, 0, Outbound, 3), 0)
	push(t, p, held(sender, 1, Outbound, 4), 0)
	evicted := p.Evict(sender, Outbound, 1)
	require.Equal(t, []common.Hash{{4}}, hashes(evicted))
	require.Equal(t, []common.Hash{{1}, {2}, {3}}, hashes(p.PopN(math.MaxInt)))
}

// TestHeldPoolReplacementKeepsItsPlace: a replacement takes its predecessor's
// place in arrival order.
func TestHeldPoolReplacementKeepsItsPlace(t *testing.T) {
	p := NewHeldPool()
	sender, other := addr(9), addr(8)
	push(t, p, held(sender, 0, Inbound, 1), 0)
	push(t, p, held(other, 0, Inbound, 10), 0)
	push(t, p, held(sender, 1, Inbound, 2), 0)
	push(t, p, held(sender, 0, Outbound, 20), 0)
	push(t, p, held(sender, 2, Inbound, 3), 0)
	push(t, p, held(other, 1, Inbound, 11), 0)
	push(t, p, held(sender, 1, Outbound, 21), 0)
	push(t, p, held(sender, 1, Inbound, 9), 0)
	require.Equal(t, []common.Hash{{1}, {10}, {9}, {20}, {3}, {11}, {21}}, hashes(p.PopN(math.MaxInt)))
}

// TestHeldPoolInFlight: a nonce in flight cannot be replaced; one queued
// above it can.
func TestHeldPoolInFlight(t *testing.T) {
	p := NewHeldPool()
	sender := addr(9)
	for n := range uint64(3) {
		push(t, p, held(sender, n, Inbound, byte(n+1)), 0)
	}
	require.Equal(t, []common.Hash{{1}}, hashes(p.PopN(1)))
	push(t, p, held(sender, 1, Inbound, 9), 0)
	require.Equal(t, &NonceError{Expected: 3, OnChain: 0}, p.Push(held(sender, 0, Inbound, 8), 0))
	push(t, p, held(sender, 2, Inbound, 7), 0)
	require.Equal(t, []common.Hash{{9}, {7}}, hashes(p.PopN(math.MaxInt)))
}

// TestHeldPoolLandedReservation: a reservation L1 included but derivation has
// yet to see still extends its chain.
func TestHeldPoolLandedReservation(t *testing.T) {
	p := NewHeldPool()
	sender := addr(0xa)
	push(t, p, held(sender, 0, Inbound, 1), 0)
	drained := p.PopN(1)
	require.Zero(t, p.Len())
	push(t, p, held(sender, 1, Inbound, 2), 0)
	push(t, p, held(sender, 2, Inbound, 3), 1)
	require.Equal(t, &NonceError{Expected: 3, OnChain: 1}, p.Push(held(sender, 4, Inbound, 4), 1))
	p.Release(drained)
}

// TestHeldPoolSpentNonce: a nonce the chain has used cannot be replaced.
func TestHeldPoolSpentNonce(t *testing.T) {
	p := NewHeldPool()
	sender := addr(0xc)
	push(t, p, held(sender, 0, Inbound, 1), 0)
	require.Equal(t, &NonceError{Expected: 1, OnChain: 1}, p.Push(held(sender, 0, Inbound, 9), 1))
	require.Equal(t, []common.Hash{{1}}, hashes(p.PopN(math.MaxInt)))
}

func TestHeldPoolLastNonce(t *testing.T) {
	p := NewHeldPool()
	sender := addr(0xd)
	push(t, p, held(sender, math.MaxUint64, Inbound, 1), math.MaxUint64)
	push(t, p, held(sender, math.MaxUint64, Inbound, 2), math.MaxUint64)
	require.Equal(t, []common.Hash{{2}}, hashes(p.PopN(math.MaxInt)))
	require.Equal(t, &NonceError{Expected: math.MaxUint64, OnChain: math.MaxUint64}, p.Push(held(sender, math.MaxUint64, Inbound, 3), math.MaxUint64))
}

func TestHeldPoolEvictsQueuedAndInFlight(t *testing.T) {
	p := NewHeldPool()
	sender := addr(0xe)
	for n := range uint64(4) {
		push(t, p, held(sender, n, Inbound, byte(n+1)), 0)
	}
	require.Equal(t, []common.Hash{{1}, {2}, {3}}, hashes(p.PopN(3)))
	require.Equal(t, []common.Hash{{4}}, hashes(p.Evict(sender, Inbound, 1)))
	// The reservations from nonce 1 on went with the eviction.
	push(t, p, held(sender, 1, Inbound, 5), 0)
}

func TestHeldPoolRecovery(t *testing.T) {
	t.Run("a newer replacement wins over the recovered chain", func(t *testing.T) {
		p := NewHeldPool()
		sender := addr(0xf)
		push(t, p, held(sender, 0, Inbound, 1), 0)
		push(t, p, held(sender, 1, Inbound, 2), 0)
		old := p.PopN(2)
		p.Release(old)
		push(t, p, held(sender, 0, Inbound, 9), 0)
		p.PushFront(old)
		require.Equal(t, 1, p.Len())
		require.Empty(t, p.inFlight)
		require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(math.MaxInt)))
	})
	t.Run("a replacement in flight wins over the recovered chain", func(t *testing.T) {
		p := NewHeldPool()
		sender := addr(0xf)
		push(t, p, held(sender, 0, Inbound, 1), 0)
		push(t, p, held(sender, 1, Inbound, 2), 0)
		old := p.PopN(2)
		p.Release(old)
		push(t, p, held(sender, 0, Inbound, 9), 0)
		require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(1)))
		p.PushFront(old)
		require.Zero(t, p.Len())
		require.Len(t, p.inFlight, 1)
		require.Contains(t, p.inFlight, common.Hash{9})
	})
	t.Run("recovery is idempotent", func(t *testing.T) {
		p := NewHeldPool()
		push(t, p, held(addr(1), 1, Inbound, 1), 1)
		drained := p.PopN(1)
		p.PushFront(drained)
		p.PushFront(drained)
		require.Equal(t, 1, p.Len())
		require.Empty(t, p.inFlight)
	})
	t.Run("recovered transactions go first, in order", func(t *testing.T) {
		p := NewHeldPool()
		for i := byte(1); i <= 3; i++ {
			push(t, p, held(addr(i), 0, Inbound, i), 0)
		}
		drained := p.PopN(2)
		push(t, p, held(addr(4), 0, Inbound, 4), 0)
		p.PushFront(drained)
		require.Equal(t, []common.Hash{{1}, {2}, {3}, {4}}, hashes(p.PopN(math.MaxInt)))
	})
}

// TestHeldPoolReserve: the transactions of a settlement an L1 reorg rolled
// out take their reservations back, so their nonces stay theirs; a
// replacement queued since they were released wins, as in recovery.
func TestHeldPoolReserve(t *testing.T) {
	t.Run("reserved again", func(t *testing.T) {
		p := NewHeldPool()
		sender := addr(0xa)
		push(t, p, held(sender, 0, Inbound, 1), 0)
		push(t, p, held(sender, 1, Inbound, 2), 0)
		settled := p.PopN(2)
		p.Release(settled)
		p.Reserve(settled)
		require.Equal(t, &NonceError{Expected: 2, OnChain: 0}, p.Push(held(sender, 0, Inbound, 9), 0))
		push(t, p, held(sender, 2, Inbound, 3), 0)
		p.Release(settled)
		require.Empty(t, p.inFlight)
	})
	t.Run("a queued replacement wins", func(t *testing.T) {
		p := NewHeldPool()
		sender, other := addr(0xb), addr(0xc)
		push(t, p, held(sender, 0, Inbound, 1), 0)
		push(t, p, held(sender, 1, Inbound, 2), 0)
		push(t, p, held(other, 0, Inbound, 3), 0)
		settled := p.PopN(3)
		p.Release(settled)
		push(t, p, held(sender, 1, Inbound, 9), 1)
		p.Reserve(settled)
		require.Len(t, p.inFlight, 2)
		require.Contains(t, p.inFlight, common.Hash{1})
		require.Contains(t, p.inFlight, common.Hash{3})
		require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(math.MaxInt)))
	})
	t.Run("a replacement in flight wins", func(t *testing.T) {
		p := NewHeldPool()
		sender := addr(0xe)
		push(t, p, held(sender, 0, Inbound, 1), 0)
		settled := p.PopN(1)
		p.Release(settled)
		push(t, p, held(sender, 0, Inbound, 9), 0)
		require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(1)))
		p.Reserve(settled)
		require.Len(t, p.inFlight, 1)
		require.Contains(t, p.inFlight, common.Hash{9})
	})
	t.Run("a queued one is not reserved", func(t *testing.T) {
		p := NewHeldPool()
		push(t, p, held(addr(0xd), 0, Inbound, 1), 0)
		drained := p.PopN(1)
		p.PushFront(drained)
		p.Reserve(drained)
		require.Empty(t, p.inFlight)
		require.Equal(t, 1, p.Len())
	})
}

// TestHeldPoolLimits: a transaction over MaxHeldTxSize, one past the most
// a sender's chain holds, queued and in flight, and one past the pool's
// slots are refused; recovery returns what it drained whatever the room.
func TestHeldPoolLimits(t *testing.T) {
	sized := func(sender common.Address, nonce uint64, h byte, size int) *Held {
		tx := held(sender, nonce, Inbound, h)
		tx.Raw = bytes.Repeat([]byte{h}, size)
		return tx
	}
	t.Run("a transaction too large", func(t *testing.T) {
		p := NewHeldPool()
		require.ErrorIs(t, p.Push(sized(addr(1), 0, 1, MaxHeldTxSize+1), 0), ErrHeldTooLarge)
		push(t, p, sized(addr(1), 0, 2, MaxHeldTxSize), 0)
	})
	t.Run("a sender's chain", func(t *testing.T) {
		p := NewHeldPool()
		sender := addr(2)
		for n := range uint64(maxHeldPerChain) {
			push(t, p, held(sender, n, Inbound, byte(n+1)), 0)
		}
		drained := p.PopN(1)
		require.ErrorIs(t, p.Push(held(sender, maxHeldPerChain, Inbound, 0xf0), 0), ErrHeldChainFull, "in flight counts")
		push(t, p, held(sender, 1, Inbound, 0xf1), 0)
		push(t, p, held(addr(3), 0, Inbound, 0xf2), 0)
		push(t, p, held(sender, 0, Outbound, 0xf3), 0)
		p.Release(drained)
		push(t, p, held(sender, maxHeldPerChain, Inbound, 0xf4), 1)
	})
	t.Run("the pool's slots", func(t *testing.T) {
		p := NewHeldPool()
		p.slots = 3
		push(t, p, sized(addr(4), 0, 1, heldSlotSize+1), 0)
		push(t, p, sized(addr(5), 0, 2, heldSlotSize), 0)
		require.ErrorIs(t, p.Push(sized(addr(6), 0, 3, 1), 0), ErrHeldPoolFull)
		require.ErrorIs(t, p.Push(sized(addr(5), 0, 4, heldSlotSize+1), 0), ErrHeldPoolFull, "a replacement that grows")
		drained := p.PopN(math.MaxInt)
		require.ErrorIs(t, p.Push(sized(addr(6), 0, 3, 1), 0), ErrHeldPoolFull, "in flight counts")
		p.Release(drained[:1])
		push(t, p, sized(addr(6), 0, 3, heldSlotSize), 0)
		p.PushFront(drained[:1])
		require.Equal(t, 2, p.Len(), "recovery is never refused")
	})
}

// TestHeldPoolFunds: a sender's balance covers the upfront cost of its held
// chain, queued and in flight, a replaced transaction's aside.
func TestHeldPoolFunds(t *testing.T) {
	costing := func(nonce uint64, h byte, cost uint64) *Held {
		tx := held(addr(0xa), nonce, Inbound, h)
		tx.Cost.SetUint64(cost)
		return tx
	}
	balance := uint256.NewInt(10)
	p := NewHeldPool()
	require.NoError(t, p.PushFunded(costing(0, 1, 5), 0, balance))
	require.NoError(t, p.PushFunded(costing(1, 2, 5), 0, balance))
	var funds *FundsError
	require.ErrorAs(t, p.PushFunded(costing(2, 3, 1), 0, balance), &funds)
	require.Equal(t, uint64(11), funds.Need.Uint64())
	drained := p.PopN(1)
	require.ErrorAs(t, p.PushFunded(costing(2, 3, 1), 0, balance), &funds, "in flight counts")
	require.ErrorAs(t, p.PushFunded(costing(1, 9, 6), 0, balance), &funds, "a replacement costing more")
	require.NoError(t, p.PushFunded(costing(1, 9, 4), 0, balance), "a replacement costing less")
	require.NoError(t, p.PushFunded(costing(2, 3, 1), 0, balance))
	p.Release(drained)
	// Spent on L1, the first no longer counts: 4 and 1 held of 5.
	require.NoError(t, p.PushFunded(costing(3, 4, 0), 1, uint256.NewInt(5)))
	require.ErrorAs(t, p.PushFunded(costing(4, 5, 1), 1, uint256.NewInt(5)), &funds)
}

func TestHeldPoolPopN(t *testing.T) {
	p := NewHeldPool()
	a, b := addr(0xa), addr(0xb)
	push(t, p, held(a, 0, Inbound, 1), 0)
	push(t, p, held(a, 1, Inbound, 2), 0)
	push(t, p, held(a, 2, Inbound, 3), 0)
	push(t, p, held(b, 0, Inbound, 4), 0)
	require.Equal(t, []common.Hash{{1}, {2}, {3}}, hashes(p.PopN(3)))
	require.Equal(t, []common.Hash{{4}}, hashes(p.PopN(math.MaxInt)))
}

// TestHeldPoolPushFrontKeepsChainOrder: a batch recovered after a later one
// of its chain, or a later batch recovered behind a replacement of its
// chain's first nonce taken while both were released, queues in nonce
// order; other chains keep their places.
func TestHeldPoolPushFrontKeepsChainOrder(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	t.Run("an earlier batch recovered first", func(t *testing.T) {
		p := NewHeldPool()
		push(t, p, held(a, 0, Inbound, 1), 0)
		push(t, p, held(a, 1, Inbound, 2), 0)
		push(t, p, held(a, 2, Inbound, 3), 0)
		first, later := p.PopN(2), p.PopN(1)
		push(t, p, held(b, 0, Inbound, 4), 0)
		p.PushFront(first)
		p.PushFront(later)
		require.Equal(t, []common.Hash{{1}, {2}, {3}, {4}}, hashes(p.PopN(math.MaxInt)))
	})
	t.Run("behind a replacement", func(t *testing.T) {
		p := NewHeldPool()
		push(t, p, held(a, 0, Inbound, 1), 0)
		first := p.PopN(1)
		push(t, p, held(a, 1, Inbound, 2), 0)
		push(t, p, held(a, 2, Inbound, 3), 0)
		later := p.PopN(2)
		p.Release(first)
		p.Release(later)
		push(t, p, held(a, 0, Inbound, 9), 0)
		p.PushFront(later)
		p.PushFront(first)
		require.Equal(t, []common.Hash{{9}, {2}, {3}}, hashes(p.PopN(math.MaxInt)))
	})
}

// TestHeldPoolInvariants drives random sequences: no transaction is in two
// states, none is lost or duplicated, and each chain stays in nonce order.
func TestHeldPoolInvariants(t *testing.T) {
	for seed := range uint64(192) {
		r := rand.New(rand.NewPCG(seed, 1))
		p := NewHeldPool()
		next := byte(1)
		var drained, released []*Held
		live, composed := map[common.Hash]bool{}, map[common.Hash]bool{}
		for range 1 + r.IntN(159) {
			switch r.IntN(6) {
			case 0:
				sender := addr(byte(1 + r.IntN(4)))
				direction := Direction(r.IntN(2))
				p.mu.Lock()
				nonce, ok := p.nextNonce(chainKey{sender, direction}, 0)
				p.mu.Unlock()
				if !ok {
					nonce = math.MaxUint64
				}
				tx := &Held{Hash: common.Hash{31: next}, Sender: sender, Nonce: nonce, Direction: direction}
				tx.MaxFee.SetUint64(1000)
				tx.Tip.SetUint64(100)
				next++
				if p.Push(tx, 0) == nil {
					live[tx.Hash] = true
				}
			case 1:
				popped := p.PopN(r.IntN(8))
				if r.IntN(2) == 0 {
					p.Composed(popped, uint64(1+r.IntN(4)))
					for _, tx := range popped {
						composed[tx.Hash] = true
					}
				}
				drained = append(drained, popped...)
			case 2:
				p.PushFront(drained)
				drained = nil
			case 3:
				p.Release(drained)
				for _, tx := range drained {
					delete(live, tx.Hash)
				}
				released = append(released, drained...)
				drained = nil
			case 4:
				k := chainKey{addr(byte(1 + r.IntN(4))), Direction(r.IntN(2))}
				p.mu.Lock()
				for _, tx := range p.txs {
					if tx.chainKey() == k {
						delete(live, tx.Hash)
					}
				}
				for h, res := range p.inFlight {
					if res.chainKey == k {
						delete(live, h)
					}
				}
				p.mu.Unlock()
				p.Evict(k.sender, k.direction, 0)
				// Recovery never returns an evicted transaction.
				ofK := func(tx *Held) bool { return tx.chainKey() == k }
				drained, released = slices.DeleteFunc(drained, ofK), slices.DeleteFunc(released, ofK)
			default:
				p.Reserve(released)
				p.mu.Lock()
				for _, tx := range released {
					if _, ok := p.inFlight[tx.Hash]; ok {
						live[tx.Hash] = true
					}
				}
				p.mu.Unlock()
				released = nil
			}
			p.mu.Lock()
			seen := map[common.Hash]bool{}
			for _, tx := range p.txs {
				require.False(t, seen[tx.Hash], "seed %d", seed)
				seen[tx.Hash] = true
			}
			for h := range p.inFlight {
				require.False(t, seen[h], "seed %d: %x queued and in flight", seed, h)
				seen[h] = true
			}
			require.Equal(t, live, seen, "seed %d", seed)
			for h, tb := range p.discarded {
				require.True(t, composed[h], "seed %d: %x discarded, never composed", seed, h)
				require.NotZero(t, tb.sync, "seed %d", seed)
			}
			chains := map[chainKey][]uint64{}
			for _, tx := range p.txs {
				k := chainKey{tx.Sender, tx.Direction}
				chains[k] = append(chains[k], tx.Nonce)
			}
			for k, nonces := range chains {
				require.True(t, slices.IsSorted(nonces) && !hasDup(nonces), "seed %d: %v %v", seed, k, nonces)
			}
			p.mu.Unlock()
		}
	}
}

func hasDup(s []uint64) bool {
	for i := 1; i < len(s); i++ {
		if s[i] == s[i-1] {
			return true
		}
	}
	return false
}

// TestHeldPoolHolds: a transaction is held while queued or in flight, and
// an outbound one a committed Sync block held once evicted.
func TestHeldPoolHolds(t *testing.T) {
	p := NewHeldPool()
	a, b := held(addr(0xa), 0, Outbound, 1), held(addr(0xa), 1, Outbound, 2)
	require.False(t, p.Holds(a.Hash))
	require.NoError(t, p.Push(a, 0))
	require.NoError(t, p.Push(b, 0))
	require.True(t, p.Holds(a.Hash))
	p.PopN(1)
	require.True(t, p.Holds(a.Hash), "in flight")
	p.Release([]*Held{a})
	require.True(t, p.Holds(a.Hash), "settled, not final")
	p.Forget([]*Held{a})
	require.False(t, p.Holds(a.Hash))
	in := held(addr(0xb), 0, Inbound, 3)
	require.NoError(t, p.Push(in, 0))
	p.Evict(in.Sender, in.Direction, in.Nonce)
	require.False(t, p.Holds(in.Hash))
}

// TestHeldPoolKeepsDiscardedComposed: an outbound transaction a committed
// Sync block held stays the composer's on every path that discards it; one
// never composed leaves nothing behind.
func TestHeldPoolKeepsDiscardedComposed(t *testing.T) {
	sender := addr(0xa)
	replace := func(t *testing.T, p *HeldPool) { push(t, p, held(sender, 0, Outbound, 9), 0) }
	for name, c := range map[string]struct {
		// settled: a batch carried it, so a Sync block held it.
		settled bool
		discard func(t *testing.T, p *HeldPool, drained []*Held)
	}{
		"evicted while queued": {discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			p.PushFront(drained)
			p.Evict(sender, Outbound, 0)
		}},
		"evicted in flight": {discard: func(t *testing.T, p *HeldPool, _ []*Held) {
			p.Evict(sender, Outbound, 0)
		}},
		"replaced while queued": {discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			p.PushFront(drained)
			replace(t, p)
		}},
		"recovered behind a replacement": {settled: true, discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			replace(t, p)
			p.PushFront(drained)
			require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(math.MaxInt)))
		}},
		"reserved behind a replacement": {settled: true, discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			replace(t, p)
			p.Reserve(drained)
			require.NotContains(t, p.inFlight, common.Hash{1})
		}},
		// Sent again while out of the pool, it is queued as a new object.
		"resubmitted, reserved, evicted": {settled: true, discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			push(t, p, held(sender, 0, Outbound, 1), 0)
			p.Reserve(drained)
			p.Evict(sender, Outbound, 0)
		}},
		"resubmitted, recovered, evicted": {settled: true, discard: func(t *testing.T, p *HeldPool, drained []*Held) {
			again := held(sender, 0, Outbound, 1)
			push(t, p, again, 0)
			drained[0].Attempts = 2
			p.PushFront(drained)
			require.Equal(t, uint32(2), again.Attempts, "its charges carried")
			p.Evict(sender, Outbound, 0)
		}},
	} {
		for _, composed := range []bool{true, false} {
			if c.settled && !composed {
				continue
			}
			t.Run(fmt.Sprintf("%s/composed=%t", name, composed), func(t *testing.T) {
				p := NewHeldPool()
				push(t, p, held(sender, 0, Outbound, 1), 0)
				drained := p.PopN(1)
				if composed {
					p.Composed(drained, 1)
				}
				if c.settled {
					p.Release(drained)
				}
				c.discard(t, p, drained)
				require.Equal(t, composed, p.Holds(common.Hash{1}))
			})
		}
	}
}

// TestHeldPoolPrune: a discarded outbound transaction is let go once the
// Sync block that last held it is final and the rollup spent its nonce,
// past which the rollup's pool drops it; held again, it leaves no tomb.
func TestHeldPoolPrune(t *testing.T) {
	p := NewHeldPool()
	a, b, c := held(addr(0xa), 0, Outbound, 1), held(addr(0xa), 1, Outbound, 2), held(addr(0xc), 0, Outbound, 3)
	for _, tx := range []*Held{a, b, c} {
		push(t, p, tx, 0)
	}
	p.Composed(p.PopN(3), 5)
	p.Evict(a.Sender, Outbound, 0)
	p.Evict(c.Sender, Outbound, 0)
	nonces := map[common.Address]uint64{a.Sender: 1}
	nonce := func(s common.Address) (uint64, error) { return nonces[s], nil }
	require.ErrorIs(t, p.Prune(func(common.Address) (uint64, error) { return 0, errDown }, 5), errDown)
	require.True(t, p.Holds(a.Hash), "a failed read lets nothing go")
	require.NoError(t, p.Prune(nonce, 4))
	require.True(t, p.Holds(a.Hash), "its Sync block not final")
	require.NoError(t, p.Prune(nonce, 5))
	require.False(t, p.Holds(a.Hash))
	require.True(t, p.Holds(b.Hash))
	require.True(t, p.Holds(c.Hash))
	// Composed again in Sync block 7, it is the composer's while held, and
	// its tomb names block 7 once discarded again.
	push(t, p, c, 0)
	p.Composed(p.PopN(1), 7)
	p.PushFront([]*Held{c})
	p.Evict(c.Sender, Outbound, 0)
	nonces[c.Sender] = 1
	require.NoError(t, p.Prune(nonce, 6))
	require.True(t, p.Holds(c.Hash))
	require.NoError(t, p.Prune(nonce, 7))
	require.False(t, p.Holds(c.Hash))
}

// TestHeldPoolKeepsComposedOutbound: an outbound transaction composed once
// stays held when a queued replacement takes its nonce, and a stale one,
// whose nonce is spent, is let go; an inbound one is not held once released.
func TestHeldPoolKeepsComposedOutbound(t *testing.T) {
	p := NewHeldPool()
	x := held(addr(0xa), 0, Outbound, 1)
	require.NoError(t, p.Push(x, 0))
	settled := p.PopN(1)
	p.Composed(settled, 1)
	p.Release(settled)
	y := held(addr(0xa), 0, Outbound, 2)
	y.MaxFee.SetUint64(100)
	y.Tip.SetUint64(100)
	require.NoError(t, p.Push(y, 0))
	p.PushFront([]*Held{x})
	require.True(t, p.Holds(x.Hash), "dropped for the replacement, still composed")
	require.Equal(t, []*Held{y}, p.PopN(math.MaxInt))
	p.mu.Lock()
	_, discarded := p.discarded[x.Hash]
	require.True(t, discarded, "tombstoned")
	require.Nil(t, p.settled[x.Hash], "no ledger entry is left to forget it")
	p.mu.Unlock()

	stale := held(addr(0xb), 0, Outbound, 3)
	require.NoError(t, p.Push(stale, 0))
	p.Drop(p.PopN(1))
	require.False(t, p.Holds(stale.Hash))

	in := held(addr(0xc), 0, Inbound, 4)
	require.NoError(t, p.Push(in, 0))
	p.Release(p.PopN(1))
	require.False(t, p.Holds(in.Hash))
}

// TestHeldPoolPushFrontLeavesALaterCopy: a transaction drained earlier
// returns to the front unless a copy sent again since owns its hash, in
// flight or settled; its own reservation, still in flight, is released; a
// queued copy takes what it counted.
func TestHeldPoolPushFrontLeavesALaterCopy(t *testing.T) {
	a := addr(0xa)
	for _, c := range []struct {
		name string
		// later puts a copy of old's hash in the state it names.
		later  func(p *HeldPool, copy *Held)
		queued func(old, copy *Held) []*Held
		holder func(old, copy *Held) *Held // the owner of the hold after
	}{
		{name: "released", queued: func(old, _ *Held) []*Held { return []*Held{old} }},
		{name: "a later copy in flight", later: func(p *HeldPool, copy *Held) {
			require.NoError(t, p.Push(copy, 0))
			p.PopN(1)
		}, holder: func(_, copy *Held) *Held { return copy }},
		{name: "a later copy settled", later: func(p *HeldPool, copy *Held) {
			require.NoError(t, p.Push(copy, 0))
			p.Release(p.PopN(1))
		}, holder: func(_, copy *Held) *Held { return copy }},
		{
			name: "a later copy queued", later: func(p *HeldPool, copy *Held) { require.NoError(t, p.Push(copy, 0)) },
			queued: func(_, copy *Held) []*Held { return []*Held{copy} },
		},
		{name: "its own reservation", later: func(p *HeldPool, _ *Held) {}, queued: func(old, _ *Held) []*Held { return []*Held{old} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := NewHeldPool()
			old := held(a, 0, Outbound, 1)
			old.Attempts, old.sync = 2, 7
			require.NoError(t, p.Push(old, 0))
			p.PopN(1)
			if c.name != "its own reservation" {
				p.Release([]*Held{old})
			}
			copy := held(a, 0, Outbound, 1)
			if c.later != nil {
				c.later(p, copy)
			}
			p.PushFront([]*Held{old})
			var want []*Held
			if c.queued != nil {
				want = c.queued(old, copy)
			}
			got := p.PopN(math.MaxInt)
			if len(want) == 0 {
				require.Empty(t, got)
			} else {
				require.Equal(t, want, got)
			}
			if c.name == "a later copy queued" {
				require.Equal(t, uint32(2), copy.Attempts, "the queued copy takes the attempts counted")
				require.Equal(t, uint64(7), copy.sync)
			}
			if c.holder != nil {
				p.mu.Lock()
				r, inFlight := p.inFlight[old.Hash]
				s := p.settled[old.Hash]
				p.mu.Unlock()
				require.True(t, (inFlight && r.owner == c.holder(old, copy)) || s == c.holder(old, copy), "the later copy keeps its hold")
				p.Drop([]*Held{old})
				require.True(t, p.Holds(old.Hash), "dropping the old copy leaves the later one's")
				p.Drop([]*Held{copy})
				p.Forget([]*Held{copy})
				require.False(t, p.Holds(old.Hash), "the old copy holds nothing")
			}
		})
	}
}

// TestHeldPoolReserveLeavesALaterCopy: an L1 reorg that rolls out a
// settlement takes back its reservations, but not one a copy sent again
// since holds; recovering or releasing the old copy keeps the later one's
// hold.
func TestHeldPoolReserveLeavesALaterCopy(t *testing.T) {
	p := NewHeldPool()
	old := held(addr(0xa), 0, Outbound, 1)
	require.NoError(t, p.Push(old, 0))
	p.Release(p.PopN(1))
	later := held(addr(0xa), 0, Outbound, 1)
	require.NoError(t, p.Push(later, 0))
	p.PopN(1)
	p.Reserve([]*Held{old})
	p.mu.Lock()
	require.Same(t, later, p.inFlight[old.Hash].owner)
	require.Nil(t, p.settled[old.Hash], "the old copy's settled hold ends")
	p.mu.Unlock()
	p.PushFront([]*Held{old})
	require.Zero(t, p.Len(), "the old copy is not queued beside the later one")
	p.mu.Lock()
	require.Same(t, later, p.inFlight[old.Hash].owner)
	p.mu.Unlock()
	p.Release([]*Held{later})
	p.Release([]*Held{old})
	p.mu.Lock()
	require.Same(t, later, p.settled[old.Hash])
	p.mu.Unlock()
	p.Forget([]*Held{old})
	require.True(t, p.Holds(old.Hash), "the later copy is held until its own finality")
	p.Forget([]*Held{later})
	require.False(t, p.Holds(old.Hash))
}

// TestHeldPoolYieldsToALaterCopy: a transaction whose hash a copy sent
// again since holds is left to that copy: its own reservation, taken back
// once an eviction freed the hash, ends; the copy takes the Sync block it
// composed in, tombed when the copy is evicted in flight or queued; a
// replacement of its nonce drops the rest of its chain, as in Reserve.
func TestHeldPoolYieldsToALaterCopy(t *testing.T) {
	a := addr(0xa)
	t.Run("its reservation ends", func(t *testing.T) {
		p := NewHeldPool()
		old := held(a, 0, Outbound, 1)
		push(t, p, old, 0)
		p.Release(p.PopN(1))
		later := held(a, 0, Outbound, 1)
		push(t, p, later, 0)
		p.PopN(1)
		p.Evict(a, Outbound, 0)
		p.Reserve([]*Held{old})
		p.Release([]*Held{later})
		p.PushFront([]*Held{old})
		p.Forget([]*Held{later})
		require.False(t, p.Holds(old.Hash), "nothing holds the hash once the later copy is final")
	})
	for _, requeued := range []bool{false, true} {
		t.Run(fmt.Sprintf("the copy takes the Sync block, requeued=%v", requeued), func(t *testing.T) {
			p := NewHeldPool()
			old := held(a, 0, Outbound, 1)
			push(t, p, old, 0)
			p.Composed(p.PopN(1), 7)
			p.Release([]*Held{old})
			later := held(a, 0, Outbound, 1)
			push(t, p, later, 0)
			p.PopN(1)
			p.Reserve([]*Held{old})
			p.PushFront([]*Held{old})
			if requeued {
				p.PushFront([]*Held{later})
			}
			p.Evict(a, Outbound, 0)
			require.True(t, p.Holds(old.Hash), "Sync block 7 held it")
		})
	}
	t.Run("a replacement drops the chain behind it", func(t *testing.T) {
		p := NewHeldPool()
		x, y := held(a, 0, Outbound, 1), held(a, 1, Outbound, 2)
		push(t, p, x, 0)
		push(t, p, y, 0)
		p.Release(p.PopN(2))
		push(t, p, held(a, 0, Outbound, 1), 0)
		p.Release(p.PopN(1))
		// Admitted on a nonce read before the settlement.
		push(t, p, held(a, 0, Outbound, 9), 0)
		p.PushFront([]*Held{x, y})
		require.Equal(t, []common.Hash{{9}}, hashes(p.PopN(math.MaxInt)))
	})
}

// TestHeldPoolPushesConcurrently: the fronts push at once; each admitted
// copy gets its own place in the pool's order.
func TestHeldPoolPushesConcurrently(t *testing.T) {
	p := NewHeldPool()
	var wg sync.WaitGroup
	txs, errs := make([]*Held, 8), make([]error, 8)
	for i := range txs {
		txs[i] = held(addr(byte(0x10+i)), 0, Outbound, byte(0x10+i))
		wg.Go(func() { errs[i] = p.Push(txs[i], 0) })
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	seen := map[uint64]bool{}
	for _, tx := range txs {
		require.NotZero(t, tx.seq)
		require.False(t, seen[tx.seq], "seq %d twice", tx.seq)
		seen[tx.seq] = true
	}
}
