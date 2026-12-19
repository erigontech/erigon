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
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

// nonceState is an L1 whose state at block hash n gives every sender nonce n.
type nonceState map[common.Hash]uint64

func (s nonceState) ViewState(_ context.Context, hash common.Hash, read func(*types.Header, state.StateReader) error) error {
	n, ok := s[hash]
	if !ok {
		return errDown
	}
	m := newMemState()
	for b := byte(1); b <= 2; b++ {
		m.fund(addr(b), 0)
		m.accounts[addr(b)].Nonce = n
	}
	return read(nil, m)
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
	s := nonceState{}
	for n := range uint64(9) {
		s[common.Hash{byte(n)}] = n
	}
	return NewComposer(&Batcher{}, nil, &CrossChain{
		Pool: p, L1: s,
		L1Hash:  func(_ context.Context, n uint64) (common.Hash, error) { return common.Hash{byte(n)}, nil },
		L2Nonce: func(_ context.Context, n uint64, _ common.Address) (uint64, error) { return n, nil },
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
	require.True(t, c.sweep(t.Context(), 1, 0))
	require.Equal(t, []common.Hash{{4}, {2}, {5}, {3}, {6}}, hashesOf(all(c.x.Pool)))
	require.False(t, c.sweep(t.Context(), 9, 2))
	require.Equal(t, []common.Hash{{2}, {3}, {6}}, hashesOf(all(c.x.Pool)), "the other direction is swept")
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
