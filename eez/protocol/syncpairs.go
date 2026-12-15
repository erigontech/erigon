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
	"errors"
	"fmt"
	"math"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
)

// SyncPair is a Sync-block system transaction and the user transaction that
// consumes its effect right after it; UserTx is nil when the system
// transaction consumes its own entry.
type SyncPair struct {
	SystemTx []byte
	UserTx   []byte
}

// OutboundSettlement is an outbound entry of a batch and the L2 user
// transaction whose call consumes it.
type OutboundSettlement struct {
	Entry  *ExecutionEntry
	UserTx []byte
}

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

var errNonceOverflow = errors.New("system nonce overflow")

// BuildSyncPairs lowers a batch's cross-chain entries to type-0x76
// Sync-block pairs: each outbound entry as loadExecutionTable of its EEZL2
// entry followed by its user transaction, then each inbound sidecar for
// ctx.RollupID as executeIncomingCrossChainCall carrying the call's value.
// System nonces count up from nonce in that order. Every load resets the
// execution table, so one load per user transaction keeps a failing
// withdrawal from desynchronizing the next. Inbound sidecars of other
// rollups are validated and skipped.
func BuildSyncPairs(outbound []OutboundSettlement, inbound []ExecutionEntry, ctx SyncTxContext, nonce uint64) ([]SyncPair, error) {
	calls := make([]*IncomingCall, len(inbound))
	for i := range inbound {
		c, err := incomingCall(&inbound[i])
		if err != nil {
			return nil, fmt.Errorf("inbound entry %d: %w", i, err)
		}
		calls[i] = c
	}
	pairs := make([]SyncPair, 0, len(outbound)+len(inbound))
	emit := func(value uint256.Int, input, userTx []byte) error {
		if nonce == math.MaxUint64 {
			return errNonceOverflow
		}
		tx := SystemTx{ChainID: ctx.ChainID, Nonce: nonce, To: ctx.EEZL2, Value: value, Input: input}
		enc, err := tx.MarshalBinary()
		if err != nil {
			return err
		}
		pairs = append(pairs, SyncPair{SystemTx: enc, UserTx: userTx})
		nonce++
		return nil
	}
	for i := range outbound {
		input, err := loadInput(&outbound[i], ctx)
		if err != nil {
			return nil, fmt.Errorf("outbound entry %d: %w", i, err)
		}
		if err := emit(uint256.Int{}, input, outbound[i].UserTx); err != nil {
			return nil, fmt.Errorf("outbound entry %d: %w", i, err)
		}
	}
	for i, c := range calls {
		if c.RollupID != ctx.RollupID {
			continue
		}
		value, input, err := deliveryInput(c)
		if err != nil {
			return nil, fmt.Errorf("inbound entry %d: %w", i, err)
		}
		if err := emit(value, input, nil); err != nil {
			return nil, fmt.Errorf("inbound entry %d: %w", i, err)
		}
	}
	return pairs, nil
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

// loadInput is the loadExecutionTable call of outbound entry o: one call,
// and the user transaction that makes it.
func loadInput(o *OutboundSettlement, ctx SyncTxContext) ([]byte, error) {
	if len(o.UserTx) == 0 {
		return nil, fmt.Errorf("%w: needs its user transaction", ErrEntryShape)
	}
	l2, err := outgoingRow(o.Entry, ctx)
	if err != nil {
		return nil, err
	}
	return EncodeLoadExecutionTable(&L2ExecutionTable{Entries: []L2ExecutionEntry{*l2}})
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

// SyncBlockTxs returns the transactions of pairs in block order: each system
// transaction followed by its user transaction, if any.
func SyncBlockTxs(pairs []SyncPair) [][]byte {
	txs := make([][]byte, 0, 2*len(pairs))
	for _, p := range pairs {
		txs = append(txs, p.SystemTx)
		if p.UserTx != nil {
			txs = append(txs, p.UserTx)
		}
	}
	return txs
}
