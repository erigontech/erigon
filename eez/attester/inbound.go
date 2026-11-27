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

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/types"
)

// checkInbound authorizes each inbound effect: its delivery succeeded, its
// calldata is the canonical executeIncomingCrossChainCall of one plain call
// from L1 carrying the delivery's value, the EEZL2 entry it loads is the one
// that call builds, and the batch entry claims that call's hash, return
// data, rolling hash and +value (proof-signer SPEC §9). It returns the
// authorized calls, in order. A reverted delivery is named by its entry
// (§14.1).
func (s *settlement) checkInbound(cands []candidate) ([]*protocol.IncomingCall, error) {
	t := s.terminal()
	var out []*protocol.IncomingCall
	for k, c := range cands {
		if !c.inbound {
			continue
		}
		index := k + 1
		e := &s.batch.Entries[index]
		tx := t.block.Transactions()[c.end]
		if t.receipts[c.end].Status != types.ReceiptStatusSuccessful {
			hash, err := protocol.ExecutionEntryHash(e)
			if err != nil {
				return nil, refuse(codes.Internal, "entry %d: %w", index, err)
			}
			return nil, &refusal{
				code: codes.FailedPrecondition, err: fmt.Errorf("entry %d: its delivery reverted", index),
				detail: &provepb.ProveFailure{ActionableFailure: &provepb.ProveFailure_Inbound{Inbound: &provepb.InboundFailure{
					EntryIndex: uint32(index), EntryHash: hash[:],
				}}},
			}
		}
		call, err := s.delivered(tx)
		if err != nil {
			return nil, refuse(codes.FailedPrecondition, "entry %d: %w", index, err)
		}
		u := e.RollupUpdates[0]
		switch {
		case e.ProxyEntryHash != call.hash:
			return nil, refuse(codes.FailedPrecondition, "entry %d: proxy entry hash %x, not the delivered call's %x", index, e.ProxyEntryHash, call.hash)
		case !bytes.Equal(e.ReturnData, call.ReturnData):
			return nil, refuse(codes.FailedPrecondition, "entry %d: return data differs from the delivery's", index)
		case u.EtherDelta.Cmp(call.Value) != 0:
			return nil, refuse(codes.FailedPrecondition, "entry %d: ether delta %v, not +%v", index, u.EtherDelta, call.Value)
		}
		if seed := protocol.L1EntrySeed(e.RollupUpdates, e.ProxyEntryHash); e.RollingHash != seed.Sum() {
			return nil, refuse(codes.FailedPrecondition, "entry %d: rolling hash %x, not %x", index, e.RollingHash, seed.Sum())
		}
		out = append(out, &call.IncomingCall)
	}
	return out, nil
}

// delivery is a call a delivery transaction delivered, with its hash.
type delivery struct {
	protocol.IncomingCall
	hash common.Hash
}

// delivered returns the call tx, a delivery that succeeded, delivers: one
// plain call from L1 whose value tx carries, in an entry that is exactly the
// one that call builds (§9.1).
func (s *settlement) delivered(tx types.Transaction) (*delivery, error) {
	table, err := protocol.DecodeExecuteIncomingCrossChainCall(tx.GetData())
	if err != nil {
		return nil, err
	}
	if enc, err := protocol.EncodeExecuteIncomingCrossChainCall(table); err != nil || !bytes.Equal(enc, tx.GetData()) {
		return nil, fmt.Errorf("delivery calldata is not canonical")
	}
	if len(table.Entries) != 1 || len(table.StaticEntries) != 0 {
		return nil, fmt.Errorf("delivery of %d entries and %d static entries, not one entry", len(table.Entries), len(table.StaticEntries))
	}
	l2 := &table.Entries[0]
	if len(l2.IncomingCalls) != 1 {
		return nil, fmt.Errorf("delivery of %d calls, not one", len(l2.IncomingCalls))
	}
	c := l2.IncomingCalls[0]
	switch {
	case c.SourceRollupID != protocol.MainnetRollupID:
		return nil, fmt.Errorf("delivery from rollup %d, not L1", c.SourceRollupID)
	case c.RevertNextNCalls != 0 || c.IsStatic || c.Gas != 0:
		return nil, fmt.Errorf("delivery of a reverting, static or gas-bound call")
	case c.Value.Sign() < 0 || c.Value.Cmp(int192Max) > 0:
		return nil, fmt.Errorf("delivered value %v exceeds an ether delta", c.Value)
	case c.Value.Cmp(tx.GetValue().ToBig()) != 0:
		return nil, fmt.Errorf("delivered value %v, transaction value %v", c.Value, tx.GetValue())
	}
	call := protocol.IncomingCall{
		SourceAddress:  c.SourceAddress,
		SourceRollupID: c.SourceRollupID,
		TargetAddress:  c.TargetAddress,
		RollupID:       s.profile.rollupID,
		Value:          new(big.Int).Set(c.Value),
		Data:           c.Data,
		ReturnData:     l2.ReturnData,
	}
	want, err := protocol.BuildIncomingEntry(&call)
	if err != nil {
		return nil, err
	}
	// The entry's call and return data are those the call is built from.
	switch {
	case !l2.Success || len(l2.ExpectedOutgoingCalls) != 0:
		return nil, fmt.Errorf("delivered entry is not a successful one without outgoing calls")
	case want.ProxyEntryHash == (common.Hash{}) || l2.ProxyEntryHash != want.ProxyEntryHash:
		return nil, fmt.Errorf("delivered entry's proxy hash %x, not its call's %x", l2.ProxyEntryHash, want.ProxyEntryHash)
	case l2.RollingHash != want.RollingHash:
		return nil, fmt.Errorf("delivered entry's rolling hash %x, not %x", l2.RollingHash, want.RollingHash)
	}
	return &delivery{IncomingCall: call, hash: want.ProxyEntryHash}, nil
}
