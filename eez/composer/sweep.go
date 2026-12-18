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
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
)

// SweepFinal drops the held transactions that ran for good, at once and then
// whenever moved signals and the finalized heads finalized returns, L1's and
// the rollup's, have moved, until ctx ends. A sweep that could not read every
// nonce is repeated at the next signal.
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
// final on the rollup. False when a nonce could not be read: its sender's
// transactions were not dropped by it. Without an l1Final no inbound one is.
func (c *Composer) sweep(ctx context.Context, l1Final, l2Final uint64) bool {
	pool := c.x.Pool
	if pool.Len() == 0 {
		return true
	}
	complete := true
	swept := pool.DropFinalized(l2Final, func(chains []HeldChain) map[HeldChain]uint64 {
		if l1Final == 0 {
			chains = slices.DeleteFunc(chains, func(k HeldChain) bool { return k.Direction == Inbound })
		}
		nonces, err := c.nonces(ctx, chains, l2Final, func(senders []common.Address) (map[common.Address]uint64, error) {
			hash, err := c.x.L1Hash(ctx, l1Final)
			if err != nil {
				return nil, err
			}
			return c.x.L1.Nonces(ctx, hash, senders)
		})
		if err != nil {
			c.logger.Warn("[eez] finalized state cannot be read, no transaction is dropped by its nonce there", "event", "eez.composer.held.finalized_state_unread",
				"l1Finalized", l1Final, "l2Finalized", l2Final, "err", err)
		}
		complete = len(nonces) == len(chains)
		return nonces
	})
	exited("nonce_spent", swept.Unbuilt)
	c.logger.Info("[eez] held transactions swept at the finalized blocks", "event", "eez.composer.held.swept", "l1Finalized", l1Final, "l2Finalized", l2Final,
		"inbound", swept.Inbound, "outbound", swept.Outbound, "inFinalBlock", swept.InFinalBlock, "held", pool.Len())
	return complete
}

// nonces returns the next nonces of chains on their networks: the rollup's
// after block l2At, L1's as l1 reads them. It leaves out those it could not
// read; an error is a network it could not read at all.
func (c *Composer) nonces(ctx context.Context, chains []HeldChain, l2At uint64, l1 func([]common.Address) (map[common.Address]uint64, error)) (map[HeldChain]uint64, error) {
	senders := map[Direction][]common.Address{}
	for _, k := range chains {
		senders[k.Direction] = append(senders[k.Direction], k.Sender)
	}
	out := make(map[HeldChain]uint64, len(chains))
	var failed []error
	for direction, addrs := range senders {
		read := l1
		if direction == Outbound {
			read = func(addrs []common.Address) (map[common.Address]uint64, error) { return c.x.L2Nonces(ctx, l2At, addrs) }
		}
		nonces, err := read(addrs)
		switch {
		case err != nil && nonces == nil:
			failed = append(failed, fmt.Errorf("%s senders' nonces: %w", direction, err))
		case err != nil:
			c.logger.Warn("[eez] nonces not read, their senders' held transactions stay as they are", "event", "eez.composer.held.nonce_unread",
				"direction", direction, "unread", len(addrs)-len(nonces), "err", err)
		}
		for sender, n := range nonces {
			out[HeldChain{Sender: sender, Direction: direction}] = n
		}
	}
	return out, errors.Join(failed...)
}
