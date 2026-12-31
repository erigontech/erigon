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

package follower

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/l1"
)

// historyMissingDepth is the depth below the L1 head past which a block L1
// does not serve is pruned rather than not yet served: two Ethereum epochs,
// past finality.
const historyMissingDepth = 64

// l1Only reports whether the follower derives the whole history of an R0
// chain from L1. RollupX chains keep the boot checks they had.
func (f *Follower) l1Only() bool { return f.cfg.Peers == nil && f.l2.RollupX == nil }

// finalizedRoot returns the root L1's finalized block holds before the boot
// scan, which must end holding it; nil when L1 cannot name one.
func (f *Follower) finalizedRoot(ctx context.Context) (*l1.Commitment, error) {
	c, err := l1.FinalizedCommitment(ctx, f.reader, f.l2.Registry, f.l2.RollupID)
	switch {
	case errors.Is(err, l1.ErrNoStateReads):
		f.logger.Debug("[eez] L1 serves no state reads; boot does not check that the local chain holds its finalized root")
		return nil, nil
	case err != nil:
		return nil, err
	case c.Outcome == l1.CommitmentWait:
		f.logger.Warn("[eez] L1's finalized root is unreadable; boot does not check that the local chain holds it",
			"event", "eez.node.sync.history_check_skipped", "cause", c.Cause)
		return nil, nil
	}
	a := anchorOf(c)
	if c.Outcome == l1.CommitmentAnchor {
		number, ok, err := f.chain.CanonicalNumber(ctx, c.Root)
		if err != nil {
			return nil, err
		}
		if ok {
			a.L2Block = &number
		}
	}
	f.setAnchor(a)
	return &c, nil
}

// checkKnown stops an L1-only boot over local history when L1 knows the
// rollup neither at its finalized block, as c names it, nor at its head. An
// L1 whose head is below the checkpoint's L1 block may be restarting with the
// node: boot retries. A registry L1 cannot read at its head checks nothing.
func (f *Follower) checkKnown(ctx context.Context, c *l1.Commitment) error {
	sr, ok := f.reader.(l1.StateReader)
	if !ok || c != nil && c.Outcome == l1.CommitmentAnchor {
		return nil
	}
	local, err := f.chain.Head(ctx)
	if err != nil || local.Number.IsZero() {
		return err
	}
	head, err := f.reader.Head(ctx)
	if err != nil {
		return err
	}
	switch record, err := l1.RegisteredRecord(ctx, sr, f.l2.Registry, f.l2.RollupID, head.Hash); {
	case errors.Is(err, l1.ErrNotRollups):
		return err
	case err != nil:
		f.logger.Warn("[eez] the registry is unreadable at L1's head; boot does not check that L1 knows the rollup",
			"event", "eez.node.sync.rollup_check_skipped", "l1Head", head.Number, "err", err)
		return nil
	case record != nil:
		return nil
	}
	if f.cfg.Dir != "" {
		if cp, _ := deriver.LoadCheckpoint(f.cfg.Dir); cp != nil && head.Number < cp.L1Block {
			return retryable{fmt.Errorf("L1 head %d is below the checkpoint's L1 block %d", head.Number, cp.L1Block)}
		}
	}
	return fmt.Errorf("%w: rollup %d of registry %v at L1 block %d", ErrUnknownRollup, f.l2.RollupID, f.l2.Registry, head.Number)
}

// historyIncomplete turns err into ErrL1HistoryIncomplete in L1-only mode
// when it names a block L1 no longer serves, more than historyMissingDepth
// below its head; L1 has nowhere else to read that history from.
func (f *Follower) historyIncomplete(ctx context.Context, err error) error {
	var u *l1.UnservedError
	if !f.l1Only() || !errors.As(err, &u) {
		return err
	}
	head, herr := f.reader.Head(ctx)
	if herr != nil || u.Block+historyMissingDepth >= head.Number {
		return err
	}
	f.logger.Error("[eez] L1 no longer serves a block L1-only derivation needs", "event", "eez.deriver.history_incomplete",
		"block", u.Block, "l1Head", head.Number, "err", err)
	return fmt.Errorf("%w: L1 no longer serves block %d, %d blocks below its head: %w", ErrL1HistoryIncomplete, u.Block, head.Number-u.Block, err)
}

// checkRoot checks that derivation reached the root before names, which the
// local chain holds or a later batch resuming the root's settlement rebuilt
// in its place, and finalizes the root's parent.
func (f *Follower) checkRoot(ctx context.Context, before *l1.Commitment) error {
	if before == nil || before.Outcome != l1.CommitmentAnchor {
		return nil
	}
	number, ok, err := f.chain.CanonicalNumber(ctx, before.Root)
	if err == nil && !ok {
		number, ok, err = f.rebuilt(ctx, before.Root)
	}
	if err != nil {
		return err
	}
	// The overlay stores blocks L1 never settled.
	if ok && number <= f.deriver.Safe() {
		f.anchorReached(number)
		if err := f.deriver.RaiseFinalized(ctx, number); err != nil {
			return err
		}
		f.publish()
		return nil
	}
	return fmt.Errorf("%w: L1-only derivation passed L1 block %d but the local chain lacks its finalized root %x", ErrL1HistoryIncomplete, before.Finalized.Number, before.Root)
}

// rebuilt returns the number of the stored block hash when its parent is
// canonical, as when a later batch resuming its settlement rebuilt it.
func (f *Follower) rebuilt(ctx context.Context, hash common.Hash) (uint64, bool, error) {
	h, err := f.chain.HeaderByHash(ctx, hash)
	if err != nil || h == nil {
		return 0, false, err
	}
	_, ok, err := f.chain.CanonicalNumber(ctx, h.ParentHash)
	return h.Number.Uint64(), ok, err
}
