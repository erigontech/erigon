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
	"bytes"
	"fmt"
	"math/big"
	"slices"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/types"
)

var (
	// executeIncomingSelector starts EEZL2.executeIncomingCrossChainCall.
	executeIncomingSelector = []byte{0xc3, 0xfb, 0x5f, 0x3d}
	// reservedTxType is the deposit type no EEZ block may carry.
	reservedTxType byte = 0x7e
)

// candidate is an effect the terminal block executed: the prefix that ends
// at transaction end, inbound when that transaction is a system one.
type candidate struct {
	end     int
	inbound bool
}

// checkFraming requires the blocks before the terminal one to carry no
// reserved-type or system transaction and no outbound event, and the
// terminal block's system transactions to call EEZL2 and succeed; a reverted
// delivery stays a candidate for the inbound gate to name (proof-signer SPEC
// §8.2, §14.1). It returns the terminal block's candidates, in order.
func (s *settlement) checkFraming() ([]candidate, error) {
	for _, c := range s.window[:len(s.window)-1] {
		n := c.block.NumberU64()
		for i, tx := range c.block.Transactions() {
			if tx.Type() == reservedTxType || c.system[i] {
				return nil, refuse(codes.FailedPrecondition, "block %d transaction %d: a system or reserved transaction before the terminal block", n, i)
			}
		}
		if len(c.outbound) > 0 {
			return nil, refuse(codes.FailedPrecondition, "block %d: an outbound event before the terminal block", n)
		}
	}
	t := s.terminal()
	txs := t.block.Transactions()
	for i, tx := range txs {
		if tx.Type() == reservedTxType {
			return nil, refuse(codes.FailedPrecondition, "terminal transaction %d: reserved type", i)
		}
		if !t.system[i] {
			continue
		}
		if !isSystemCall(tx) {
			return nil, refuse(codes.FailedPrecondition, "terminal transaction %d: the system address calls another target", i)
		}
		if t.receipts[i].Status != types.ReceiptStatusSuccessful && !bytes.HasPrefix(tx.GetData(), executeIncomingSelector) {
			err := &refusal{code: codes.FailedPrecondition, err: fmt.Errorf("terminal system transaction %d reverted", i)}
			if user, hash, ok := pairedUser(t, i); ok {
				err.detail = &provepb.ProveFailure{ActionableFailure: &provepb.ProveFailure_Outbound{Outbound: &provepb.OutboundFailure{
					TransactionIndex: uint32(user), TransactionHash: hash[:],
				}}}
			}
			return nil, err
		}
	}
	if len(t.plan) == 0 {
		return nil, refuse(codes.FailedPrecondition, "terminal block %d carries transactions but no system transaction: it ends no batch", t.block.NumberU64())
	}
	out := make([]candidate, 0, len(t.plan)-1)
	for _, n := range t.plan[1:] {
		out = append(out, candidate{end: n - 1, inbound: t.system[n-1]})
	}
	return out, nil
}

// pairedUser returns the user transaction a reverted load at index frames:
// a canonical loadExecutionTable of at least one entry and no static entry,
// carrying no value, followed by a transaction not from the system address.
func pairedUser(t *checked, load int) (int, common.Hash, bool) {
	txs := t.block.Transactions()
	user := load + 1
	if user >= len(txs) || t.system[user] {
		return 0, common.Hash{}, false
	}
	tx := txs[load]
	table, err := protocol.DecodeCanonicalLoadExecutionTable(tx.GetData())
	if err != nil || len(table.Entries) == 0 || len(table.StaticEntries) != 0 || !tx.GetValue().IsZero() {
		return 0, common.Hash{}, false
	}
	return user, txs[user].Hash(), true
}

// checkBinding joins the batch's entries to the anchor and to the terminal
// block's candidates, in order: the anchor seals the empty terminal block,
// each effect the prefix of its candidate, and claims the candidate's
// direction (§8.3).
func (s *settlement) checkBinding(cands []candidate) error {
	entries, sealed := s.batch.Entries, s.terminal().sealed
	if len(entries) != len(cands)+1 {
		return refuse(codes.FailedPrecondition, "%d effects for %d candidates", len(entries)-1, len(cands))
	}
	for i := range entries {
		e := &entries[i]
		if !e.Success || len(e.ExpectedL1ToL2Calls) != 0 {
			return refuse(codes.FailedPrecondition, "entry %d: not a successful entry without expected calls", i)
		}
		if e.RollupUpdates[0].NewRoot != sealed[i] {
			return refuse(codes.FailedPrecondition, "entry %d: new root %x, not its candidate %x", i, e.RollupUpdates[0].NewRoot, sealed[i])
		}
	}
	anchor := &entries[0]
	switch {
	case anchor.ProxyEntryHash != (common.Hash{}) || len(anchor.L2ToL1Calls) != 0 || len(anchor.ReturnData) != 0:
		return refuse(codes.FailedPrecondition, "entry 0 is not an anchor")
	case anchor.RollupUpdates[0].EtherDelta.Sign() != 0:
		return refuse(codes.FailedPrecondition, "anchor ether delta %v", anchor.RollupUpdates[0].EtherDelta)
	}
	if seed := protocol.L1EntrySeed(anchor.RollupUpdates, common.Hash{}); anchor.RollingHash != seed.Sum() {
		return refuse(codes.FailedPrecondition, "anchor rolling hash %x, not %x", anchor.RollingHash, seed.Sum())
	}
	for k, c := range cands {
		e := &entries[k+1]
		switch {
		case c.inbound != (e.ProxyEntryHash != common.Hash{}):
			return refuse(codes.FailedPrecondition, "entry %d: claimed inbound %t, candidate inbound %t", k+1, e.ProxyEntryHash != common.Hash{}, c.inbound)
		case c.inbound && len(e.L2ToL1Calls) != 0:
			return refuse(codes.FailedPrecondition, "entry %d: an inbound entry with L2-to-L1 calls", k+1)
		case !c.inbound && !plainCalls(e.L2ToL1Calls):
			return refuse(codes.FailedPrecondition, "entry %d: not plain outbound calls", k+1)
		}
	}
	return nil
}

// plainCalls reports whether calls are one or more calls of an outbound
// transaction, each neither reverting, static nor gas-bound.
func plainCalls(calls []protocol.CrossChainCall) bool {
	return len(calls) > 0 && !slices.ContainsFunc(calls, func(c protocol.CrossChainCall) bool {
		return c.RevertNextNCalls != 0 || c.IsStatic || c.Gas != 0
	})
}

// int192Max bounds the magnitude of an entry's ether delta.
var int192Max = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 191), big.NewInt(1))
