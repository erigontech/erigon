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
	"fmt"
	"math/big"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// outbound is an authorized outbound effect: entry index of the batch,
// ending at the terminal block's user transaction tx.
type outbound struct {
	index int
	tx    int
}

// checkOutbound authorizes each outbound effect: it precedes every inbound
// one, its user transaction follows a system transaction and emits one
// CrossChainCallExecuted event per call of its entry, in call order, with no
// call gas, and its entry carries those calls from the rollup with no return
// data and −Σvalue (proof-signer SPEC §10). Every event of the terminal block is claimed.
// A missing, malformed or gas-bound event names its user transaction
// (§14.1).
func (s *settlement) checkOutbound(cands []candidate) ([]outbound, error) {
	t := s.terminal()
	events := make(map[int][]observation, len(t.outbound))
	for _, o := range t.outbound {
		events[o.tx] = append(events[o.tx], o)
	}
	var out []outbound
	seenInbound := false
	for k, c := range cands {
		if c.inbound {
			seenInbound = true
			continue
		}
		index := k + 1
		if seenInbound {
			return nil, refuse(codes.FailedPrecondition, "entry %d: an outbound effect after an inbound one", index)
		}
		if c.end == 0 || !t.system[c.end-1] {
			return nil, refuse(codes.FailedPrecondition, "entry %d: transaction %d does not follow a system transaction", index, c.end)
		}
		obs := events[c.end]
		delete(events, c.end)
		e := &s.batch.Entries[index]
		switch {
		case len(obs) == 0:
			return nil, s.poison(c.end, "entry %d: transaction %d emits no outbound event", index, c.end)
		case len(obs) < len(e.L2ToL1Calls):
			return nil, s.poison(c.end, "entry %d: transaction %d emits %d outbound events for %d calls", index, c.end, len(obs), len(e.L2ToL1Calls))
		case len(obs) > len(e.L2ToL1Calls):
			return nil, refuse(codes.FailedPrecondition, "entry %d: transaction %d emits %d outbound events for %d calls", index, c.end, len(obs), len(e.L2ToL1Calls))
		case len(e.ReturnData) != 0:
			return nil, refuse(codes.FailedPrecondition, "entry %d: return data on an outbound entry", index)
		}
		// Each call is the one its event, in call order, claims.
		total := new(big.Int)
		for j, call := range e.L2ToL1Calls {
			switch ev := obs[j].event; {
			case ev == nil:
				return nil, s.poison(c.end, "entry %d: transaction %d emits a malformed outbound event", index, c.end)
			case ev.CallGas != 0:
				return nil, s.poison(c.end, "entry %d: transaction %d's outbound call has call gas %d", index, c.end, ev.CallGas)
			case call.SourceRollupID != s.profile.rollupID:
				return nil, refuse(codes.FailedPrecondition, "entry %d: a call from rollup %d", index, call.SourceRollupID)
			case systemtx.IsSystemSender(accounts.InternAddress(call.SourceAddress)):
				return nil, refuse(codes.FailedPrecondition, "entry %d: a call from the system address", index)
			case call.Value.Sign() < 0 || call.Value.Cmp(int192Max) > 0:
				return nil, refuse(codes.FailedPrecondition, "entry %d: value %v exceeds an ether delta", index, call.Value)
			}
			hash, err := protocol.CrossChainCallHash(&protocol.CallHashInput{
				SourceAddress:  call.SourceAddress,
				SourceRollupID: call.SourceRollupID,
				TargetAddress:  call.TargetAddress,
				TargetRollupID: protocol.MainnetRollupID,
				Value:          call.Value,
				Data:           call.Data,
			})
			if err != nil {
				return nil, refuse(codes.FailedPrecondition, "entry %d: %w", index, err)
			}
			if hash != obs[j].event.CrossChainCallHash {
				return nil, refuse(codes.FailedPrecondition, "entry %d: call hash %x, event's %x", index, hash, obs[j].event.CrossChainCallHash)
			}
			total.Add(total, call.Value)
		}
		if total.Cmp(int192Max) > 0 || e.RollupUpdates[0].EtherDelta.Cmp(new(big.Int).Neg(total)) != 0 {
			return nil, refuse(codes.FailedPrecondition, "entry %d: ether delta %v, not −%v", index, e.RollupUpdates[0].EtherDelta, total)
		}
		out = append(out, outbound{index: index, tx: c.end})
	}
	for tx := range events {
		return nil, refuse(codes.FailedPrecondition, "transaction %d: an outbound event no effect claims", tx)
	}
	return out, nil
}

// poison refuses the batch for the terminal block's transaction tx, which
// the composer can drop.
func (s *settlement) poison(tx int, format string, args ...any) error {
	hash := s.terminal().block.Transactions()[tx].Hash()
	return &refusal{
		code: codes.FailedPrecondition, err: fmt.Errorf(format, args...),
		detail: &provepb.ProveFailure{ActionableFailure: &provepb.ProveFailure_Outbound{Outbound: &provepb.OutboundFailure{
			TransactionIndex: uint32(tx), TransactionHash: hash[:],
		}}},
	}
}
