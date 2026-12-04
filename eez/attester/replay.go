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

package attester

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// checked is a window block the attester executed on its witness, with the
// evidence settlement reads (proof-signer SPEC §6.5).
type checked struct {
	block    *types.Block
	receipts types.Receipts
	// system flags the transactions recovered from the system address.
	system []bool
	// plan holds, for a block that can end a batch with effects, the
	// prefix lengths of its candidate siblings: 0, then each candidate end
	// (§6.2); siblings seals them. Empty for a block with transactions none
	// of which is a system transaction.
	plan   []int
	seal   func(context.Context) ([]common.Hash, error)
	sealed []common.Hash
	// outbound are EEZL2's CrossChainCallExecuted logs, in transaction and
	// log order.
	outbound []observation
}

// observation is an outbound event of transaction tx; event is nil when the
// log does not decode canonically, and the observation stays (§6.5).
type observation struct {
	tx    int
	event *protocol.L2CrossChainCallExecuted
}

// replayer executes window blocks statelessly under the configured chain
// rules, which the composer cannot override.
type replayer struct {
	config *chain.Config
	engine rules.Engine
}

// check executes w, claimed as the child of parent, whose state root is
// parentRoot, on its witness (§6.1, §6.3).
func (r *replayer) check(w *provepb.BlockWitness, parent, parentRoot common.Hash) (*checked, error) {
	if len(w.GetHash()) != 32 || len(w.GetParentHash()) != 32 {
		return nil, refuse(codes.InvalidArgument, "block %d: hash and parent hash must be 32 bytes", w.GetNumber())
	}
	if w.GetWitness() == nil {
		return nil, refuse(codes.InvalidArgument, "block %d: no witness", w.GetNumber())
	}
	block := new(types.Block)
	if err := rlp.DecodeBytes(w.GetRlp(), block); err != nil {
		return nil, refuse(codes.FailedPrecondition, "block %d: %w", w.GetNumber(), err)
	}
	switch {
	case block.NumberU64() != w.GetNumber():
		return nil, refuse(codes.FailedPrecondition, "block %d: its RLP is block %d", w.GetNumber(), block.NumberU64())
	case block.ParentHash() != common.BytesToHash(w.GetParentHash()) || block.ParentHash() != parent:
		return nil, refuse(codes.FailedPrecondition, "block %d: parent %x, not %x", w.GetNumber(), block.ParentHash(), parent)
	case block.Hash() != common.BytesToHash(w.GetHash()):
		return nil, refuse(codes.FailedPrecondition, "block %d: hash %x, not the claimed %x", w.GetNumber(), block.Hash(), w.GetHash())
	}
	wit := &stateless.Witness{State: w.GetWitness().GetState(), Codes: w.GetWitness().GetCodes(), Headers: w.GetWitness().GetHeaders()}
	if err := parentStateRoot(wit, parent, parentRoot); err != nil {
		return nil, err
	}
	txs := block.Transactions()
	c := &checked{block: block, system: make([]bool, len(txs))}
	res, err := stateless.Verify(r.config, r.engine, block, wit)
	if err != nil {
		return nil, refuse(codes.FailedPrecondition, "block %d: %w", block.NumberU64(), err)
	}
	c.receipts = res.Receipts
	if len(txs) == 0 || slices.ContainsFunc(txs, isSystemCall) {
		c.plan = checkpoints(txs)
		c.seal = r.sealer(block, wit, res.Receipts, c.plan)
	}
	signer := types.MakeSigner(r.config, block.NumberU64(), block.Time())
	for i, tx := range txs {
		from, err := tx.Sender(*signer)
		if err != nil {
			return nil, refuse(codes.FailedPrecondition, "block %d: transaction %d: %w", block.NumberU64(), i, err)
		}
		c.system[i] = from.Value() == protocol.SystemAddress
		for _, l := range res.Receipts[i].Logs {
			if l.Address != protocol.EEZL2Address {
				continue
			}
			ev, err := protocol.ParseL2CrossChainCallExecuted(l)
			if errors.Is(err, protocol.ErrUnexpectedEvent) {
				continue
			}
			c.outbound = append(c.outbound, observation{tx: i, event: ev})
		}
	}
	return c, nil
}

// sealer seals the plan of block, verified on w with receipts.
func (r *replayer) sealer(block *types.Block, w *stateless.Witness, receipts types.Receipts, plan []int) func(context.Context) ([]common.Hash, error) {
	return func(ctx context.Context) ([]common.Hash, error) {
		return stateless.Seal(ctx, r.config, r.engine, block, w, receipts, plan)
	}
}

// siblings returns the hashes of c's plan (§6.2). Only a window's terminal
// block needs them, so they are executed then, once.
func (c *checked) siblings(ctx context.Context) ([]common.Hash, error) {
	if c.sealed != nil || c.seal == nil {
		return c.sealed, nil
	}
	sealed, err := c.seal(ctx)
	if ctx.Err() != nil {
		return nil, refuse(codes.DeadlineExceeded, "block %d: sealing its candidates: %w", c.block.NumberU64(), ctx.Err())
	}
	if err != nil {
		return nil, refuse(codes.FailedPrecondition, "block %d: %w", c.block.NumberU64(), err)
	}
	c.sealed = sealed
	return sealed, nil
}

// parentStateRoot requires w's last header to be parent, with parentRoot,
// the state root its predecessor's execution or the session anchor
// declares: the window telescopes from the anchor (§6.3).
func parentStateRoot(w *stateless.Witness, parent, parentRoot common.Hash) error {
	if len(w.Headers) == 0 {
		return refuse(codes.FailedPrecondition, "witness has no parent header")
	}
	h := new(types.Header)
	if err := rlp.DecodeBytes(w.Headers[len(w.Headers)-1], h); err != nil {
		return refuse(codes.FailedPrecondition, "witness parent header: %w", err)
	}
	if h.Hash() != parent || h.Root != parentRoot {
		return refuse(codes.FailedPrecondition, "witness parent header %x root %x, not %x root %x", h.Hash(), h.Root, parent, parentRoot)
	}
	return nil
}

// isSystemCall reports a native system transaction to EEZL2.
func isSystemCall(tx types.Transaction) bool {
	to := tx.GetTo()
	return tx.Type() == protocol.SystemTxType && to != nil && *to == protocol.EEZL2Address
}

// checkpoints is the checkpoint plan of a block that can end a batch, as
// prefix lengths: the empty prefix, then the prefix through each
// transaction that is not a system call, or that a system call or the
// block's end follows (§6.2): an outbound [load, user] pair ends at the
// user transaction, an inbound delivery at itself.
func checkpoints(txs types.Transactions) []int {
	plan := []int{0}
	for i, tx := range txs {
		if !isSystemCall(tx) || i+1 == len(txs) || isSystemCall(txs[i+1]) {
			plan = append(plan, i+1)
		}
	}
	return plan
}
