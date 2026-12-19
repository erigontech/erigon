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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// SweepFinal drops the held transactions that ran for good, at once and then
// whenever moved signals and the finalized heads finalized returns, L1's and
// the rollup's, have moved, until ctx ends. A sweep that could not read L1 is
// repeated at the next signal.
func (c *Composer) SweepFinal(ctx context.Context, moved <-chan struct{}, finalized func() (l1, l2 uint64)) {
	var sweptL1, sweptL2 uint64
	for {
		if l1, l2 := finalized(); l1 != sweptL1 || l2 != sweptL2 {
			if c.sweep(ctx, l1, l2) {
				sweptL1, sweptL2 = l1, l2
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-moved:
		}
	}
}

// sweep drops the held transactions whose sender's nonce has passed them at
// the finalized block of their network, l1Final or l2Final, or whose block is
// final on the rollup. False when L1 could not be read: no inbound one was
// dropped by its nonce.
func (c *Composer) sweep(ctx context.Context, l1Final, l2Final uint64) bool {
	pool := c.x.Pool
	if pool.Len() == 0 {
		return true
	}
	drop := func(l1 state.StateReader) {
		swept := pool.DropFinalized(l2Final, func(sender common.Address, direction Direction) (uint64, bool) {
			var n uint64
			var err error
			switch {
			case direction == Outbound:
				n, err = c.x.L2Nonce(ctx, l2Final, sender)
			case l1 == nil:
				return 0, false
			default:
				n, err = nonceIn(l1, sender)
			}
			if err != nil {
				c.logger.Warn("[eez] finalized nonce not read, its sender's transactions stay held", "event", "eez.composer.held.nonce_unread",
					"sender", sender, "direction", direction, "err", err)
			}
			return n, err == nil
		})
		c.logger.Info("[eez] held transactions swept at the finalized blocks", "event", "eez.composer.held.swept", "l1Finalized", l1Final, "l2Finalized", l2Final,
			"inbound", swept.Inbound, "outbound", swept.Outbound, "inFinalBlock", swept.InFinalBlock, "held", pool.Len())
	}
	if l1Final == 0 {
		drop(nil)
		return true
	}
	hash, err := c.x.L1Hash(ctx, l1Final)
	if err == nil {
		err = c.x.L1.ViewState(ctx, hash, func(_ *types.Header, reader state.StateReader) error {
			drop(reader)
			return nil
		})
	}
	if err != nil {
		c.logger.Warn("[eez] L1's finalized state cannot be read, no inbound transaction is dropped by its nonce", "event", "eez.composer.held.finalized_state_unread",
			"l1Finalized", l1Final, "err", err)
		drop(nil)
	}
	return err == nil
}

// nonceIn returns the nonce of addr in r.
func nonceIn(r state.StateReader, addr common.Address) (uint64, error) {
	a, err := r.ReadAccountData(accounts.InternAddress(addr))
	if err != nil || a == nil {
		return 0, err
	}
	return a.Nonce, nil
}
