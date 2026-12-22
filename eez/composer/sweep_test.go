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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
)

// nonceL1 is an L1 whose senders all have nonce n after the block of hash n,
// those of it alone; unread, when set, is a sender whose nonce it does not
// read.
type nonceL1 struct {
	l1.States
	after  map[common.Hash]uint64
	unread *common.Address
}

func (s *nonceL1) Nonces(_ context.Context, hash common.Hash, addrs []common.Address) (map[common.Address]uint64, error) {
	n, ok := s.after[hash]
	if !ok {
		return nil, errDown
	}
	return s.read(n, addrs)
}

func (s *nonceL1) read(n uint64, addrs []common.Address) (nonces map[common.Address]uint64, err error) {
	nonces = map[common.Address]uint64{}
	for _, a := range addrs {
		if s.unread != nil && a == *s.unread {
			err = errDown
			continue
		}
		nonces[a] = n
	}
	return nonces, err
}

// sweeping returns a composer holding nonces 0 to 2 of an inbound and an
// outbound chain, on an L1 finalizing source nonce n at block n below 9, whose
// state at 9 cannot be read, and a rollup finalizing nonce n at block n.
func sweeping(t *testing.T) *Composer {
	t.Helper()
	p := poolOn()
	for n := range uint64(3) {
		push(t, p, held(addr(1), n, Inbound, byte(n+1)), 0)
		push(t, p, held(addr(2), n, Outbound, byte(n+4)), 0)
	}
	s := &nonceL1{after: map[common.Hash]uint64{}}
	for n := range uint64(9) {
		s.after[common.Hash{byte(n)}] = n
	}
	return NewComposer(&Batcher{}, nil, &CrossChain{
		Pool: p, L1: s,
		L1Hash: func(_ context.Context, n uint64) (common.Hash, error) { return common.Hash{byte(n)}, nil },
		L2Nonces: func(_ context.Context, n uint64, addrs []common.Address) (map[common.Address]uint64, error) {
			return s.read(n, addrs)
		},
	}, log.New())
}

// TestSweep: a transaction in no standing block leaves only once its sender's
// nonce has passed it at the finalized block of its network: one that reports
// no finalized block, or whose finalized state cannot be read, keeps every
// such transaction of its direction.
func TestSweep(t *testing.T) {
	c := sweeping(t)
	require.True(t, c.sweep(t.Context(), 0, 0))
	require.Equal(t, 6, c.x.Pool.Len(), "no finalized block")
	require.False(t, c.sweep(t.Context(), 9, 0), "to be swept again")
	require.Equal(t, 6, c.x.Pool.Len(), "an unread state")
	before := exits("nonce_spent")[0]
	require.True(t, c.sweep(t.Context(), 1, 0))
	require.Equal(t, before+1, exits("nonce_spent")[0])
	require.Equal(t, []common.Hash{{4}, {2}, {5}, {3}, {6}}, hashesOf(all(c.x.Pool)))
	require.False(t, c.sweep(t.Context(), 9, 2))
	require.Equal(t, []common.Hash{{2}, {3}, {6}}, hashesOf(all(c.x.Pool)), "the other direction is swept")
}

// TestSweepRepeats: a sweep that could not read a sender's nonce, on either
// network, drops the others' transactions and is to be repeated.
func TestSweepRepeats(t *testing.T) {
	for _, direction := range []Direction{Inbound, Outbound} {
		t.Run(direction.String(), func(t *testing.T) {
			c := sweeping(t)
			unread := addr(1 + byte(direction))
			c.x.L1.(*nonceL1).unread = &unread
			push(t, c.x.Pool, held(addr(9), 0, direction, 9), 0)
			require.False(t, c.sweep(t.Context(), 3, 3))
			require.Equal(t, 3, c.x.Pool.Len())
			c.x.L1.(*nonceL1).unread = nil
			require.True(t, c.sweep(t.Context(), 3, 3))
			require.Zero(t, c.x.Pool.Len())
		})
	}
}

// TestNoncesWithoutTheUnread: one unread nonce leaves the others; a network
// not read at all is an error.
func TestNoncesWithoutTheUnread(t *testing.T) {
	c := sweeping(t)
	l1At := func(n uint64) func([]common.Address) (map[common.Address]uint64, error) {
		return func(senders []common.Address) (map[common.Address]uint64, error) {
			return c.x.L1.Nonces(t.Context(), common.Hash{byte(n)}, senders)
		}
	}
	unread := addr(3)
	c.x.L1.(*nonceL1).unread = &unread
	chains := []HeldChain{{addr(1), Inbound}, {unread, Inbound}, {addr(1), Outbound}, {unread, Outbound}}
	nonces, err := c.nonces(t.Context(), chains, 5, l1At(4))
	require.NoError(t, err)
	require.Equal(t, map[HeldChain]uint64{{addr(1), Inbound}: 4, {addr(1), Outbound}: 5}, nonces)
	_, err = c.nonces(t.Context(), chains, 5, l1At(99))
	require.ErrorIs(t, err, errDown)
}

// TestSweepFinal: each move of either finalized block is swept once it is
// signalled, until the context ends.
func TestSweepFinal(t *testing.T) {
	c := sweeping(t)
	moved := make(chan struct{}, 1)
	finalized := make(chan [2]uint64, 1)
	finalized <- [2]uint64{}
	last := [2]uint64{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.SweepFinal(ctx, moved, func() (uint64, uint64) {
			select {
			case last = <-finalized:
			default:
			}
			return last[0], last[1]
		})
	}()
	for _, step := range []struct {
		l1, l2 uint64
		held   int
	}{{1, 0, 5}, {1, 2, 3}, {3, 3, 0}} {
		finalized <- [2]uint64{step.l1, step.l2}
		moved <- struct{}{}
		require.Eventually(t, func() bool { return c.x.Pool.Len() == step.held }, 5*time.Second, time.Millisecond, "%+v", step)
	}
	cancel()
	<-done
}
