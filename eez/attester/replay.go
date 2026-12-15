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
	"errors"
	"slices"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/eez/systemtx"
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
	// (§6.2); sealed holds their hashes. Empty for a block with transactions
	// none of which is a system transaction.
	plan   []int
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
	config   *chain.Config
	engine   rules.Engine
	maxNodes int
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
	var (
		res *stateless.Result
		err error
	)
	if len(txs) == 0 || slices.ContainsFunc(txs, isSystemCall) {
		c.plan = checkpoints(txs)
		res, c.sealed, err = stateless.Siblings(r.config, r.engine, block, wit, c.plan, stateless.WithNodeLimit(r.maxNodes))
	} else {
		res, err = stateless.Verify(r.config, r.engine, block, wit, stateless.WithNodeLimit(r.maxNodes))
	}
	if err != nil {
		return nil, refuse(codes.FailedPrecondition, "block %d: %w", block.NumberU64(), err)
	}
	c.receipts = res.Receipts
	signer := types.MakeSigner(r.config, block.NumberU64(), block.Time())
	for i, tx := range txs {
		from, err := tx.Sender(*signer)
		if err != nil {
			return nil, refuse(codes.FailedPrecondition, "block %d: transaction %d: %w", block.NumberU64(), i, err)
		}
		c.system[i] = slices.Contains(systemAddresses, from.Value())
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

// systemAddresses are the senders of system transactions, which no user
// shares.
var systemAddresses = []common.Address{protocol.SystemAddress, protocol.NativeSystemAddress}

// isSystemCall reports a system transaction to EEZL2.
func isSystemCall(tx types.Transaction) bool {
	to := tx.GetTo()
	return systemtx.IsSystem(tx) && to != nil && *to == protocol.EEZL2Address
}

// checkpoints is the checkpoint plan of a block that can end a batch, as
// prefix lengths: the empty prefix, then the end of each cross-chain group,
// an outbound [load, user] pair at the user transaction, an inbound
// delivery at itself. Other transactions end none.
func checkpoints(txs types.Transactions) []int {
	return append([]int{0}, systemtx.GroupEnds(txs)...)
}
