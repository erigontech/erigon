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
package protocol

import (
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
)

// SyncTxContext is the public input every role rebuilds system transactions
// from.
type SyncTxContext struct {
	// ChainID is the L2 chain id.
	ChainID uint64
	// RollupID is the rollup the Sync block belongs to.
	RollupID uint64
	// EEZL2 is the rule set's EEZL2, the target of every system
	// transaction.
	EEZL2 common.Address
}

// NativeLoad returns the type-0x45 load of outbound group, the sibling calls
// of user transaction userTx, one entry each, as the group at index of a
// Sync block whose L1 parent is parentHash: one loadExecutionTable with a row
// per call in order, without value, at the gas cap, which its block lowers
// to what its position leaves.
func NativeLoad(group []ExecutionEntry, userTx []byte, ctx SyncTxContext, parentHash common.Hash, index uint64) ([]byte, error) {
	if len(group) == 0 || len(userTx) == 0 {
		return nil, fmt.Errorf("%w: a group needs a call and its user transaction", ErrEntryShape)
	}
	rows := make([]L2ExecutionEntry, len(group))
	for i := range group {
		row, err := outgoingRow(&group[i], ctx)
		if err != nil {
			return nil, fmt.Errorf("call %d: %w", i, err)
		}
		rows[i] = *row
	}
	input, err := EncodeLoadExecutionTable(&L2ExecutionTable{Entries: rows})
	if err != nil {
		return nil, err
	}
	return nativeTx(ctx, parentHash, index, uint256.Int{}, input)
}

// NativeDelivery returns the type-0x45 delivery of inbound sidecar e, the
// group at index of a Sync block whose L1 parent is parentHash:
// executeIncomingCrossChainCall carrying the call's value, at the gas cap.
// A sidecar of another rollup is validated and has none.
func NativeDelivery(e *ExecutionEntry, ctx SyncTxContext, parentHash common.Hash, index uint64) ([]byte, error) {
	c, err := incomingCall(e)
	if err != nil || c.RollupID != ctx.RollupID {
		return nil, err
	}
	value, input, err := deliveryInput(c)
	if err != nil {
		return nil, err
	}
	return nativeTx(ctx, parentHash, index, value, input)
}

func nativeTx(ctx SyncTxContext, parentHash common.Hash, index uint64, value uint256.Int, input []byte) ([]byte, error) {
	tx := NativeTx{
		ChainID:    ctx.ChainID,
		SourceHash: SourceHash(ctx.ChainID, parentHash, index),
		GasLimit:   NativeTxGasCap,
		To:         ctx.EEZL2,
		Value:      value,
		Input:      input,
	}
	return tx.MarshalBinary()
}

// outgoingRow is the EEZL2 execution entry of outbound entry e of one call.
func outgoingRow(e *ExecutionEntry, ctx SyncTxContext) (*L2ExecutionEntry, error) {
	if err := CheckEntryShape(e); err != nil {
		return nil, err
	}
	if len(e.L2ToL1Calls) != 1 {
		return nil, fmt.Errorf("%w: %d calls, an entry carries one", ErrEntryShape, len(e.L2ToL1Calls))
	}
	c := &e.L2ToL1Calls[0]
	return BuildOutgoingEntry(&OutgoingCall{
		SourceAddress: c.SourceAddress,
		RollupID:      ctx.RollupID,
		TargetAddress: c.TargetAddress,
		Value:         c.Value,
		Data:          c.Data,
		ReturnData:    e.ReturnData,
	})
}

// incomingCall validates inbound sidecar e and returns its call.
func incomingCall(e *ExecutionEntry) (*IncomingCall, error) {
	if err := CheckEntryShape(e); err != nil {
		return nil, err
	}
	return IncomingCallFromSidecar(e)
}

// deliveryInput is the executeIncomingCrossChainCall of c and the value it
// carries.
func deliveryInput(c *IncomingCall) (uint256.Int, []byte, error) {
	l2, err := BuildIncomingEntry(c)
	if err != nil {
		return uint256.Int{}, nil, err
	}
	input, err := EncodeExecuteIncomingCrossChainCall(&L2ExecutionTable{Entries: []L2ExecutionEntry{*l2}})
	if err != nil {
		return uint256.Int{}, nil, err
	}
	value, err := toUint256(c.Value)
	return value, input, err
}
