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

package l1

import (
	"context"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc"
)

// Node is an L1 node that a chain settles through: its blocks and their
// state, its latest state and its transaction pool.
type Node interface {
	ChainReader
	StateReader
	States
	// Code, Balance, Nonce and BaseFee read the latest block.
	Code(ctx context.Context, addr common.Address) ([]byte, error)
	Balance(ctx context.Context, addr common.Address) (*uint256.Int, error)
	Nonce(ctx context.Context, addr common.Address) (uint64, error)
	BaseFee(ctx context.Context) (*uint256.Int, error)
	// PendingNonce counts the transactions of addr in the pool.
	PendingNonce(ctx context.Context, addr common.Address) (uint64, error)
	SendRawTransaction(ctx context.Context, raw []byte) error
	// HasTransaction reports a transaction in the pool or in a block.
	HasTransaction(ctx context.Context, hash common.Hash) (bool, error)
	// Receipt returns nil for a transaction in no block.
	Receipt(ctx context.Context, hash common.Hash) (*Receipt, error)
	Close()
}

var (
	_ Node = (*RPC)(nil)
	_ Node = (*InProcess)(nil)
)

// InProcess is the node of an L1 chain running in the same process: it reads
// the blocks and their state in place, and has the chain's own eth service
// answer for its latest state and its pool.
type InProcess struct {
	*Local
	eth *RPC
}

// NewInProcess returns the node of the chain local reads, whose eth methods
// server serves.
func NewInProcess(ctx context.Context, local *Local, server *rpc.Server, logger log.Logger) *InProcess {
	return &InProcess{Local: local, eth: DialInProc(ctx, server, logger)}
}

func (n *InProcess) Code(ctx context.Context, addr common.Address) ([]byte, error) {
	return n.eth.Code(ctx, addr)
}

func (n *InProcess) Balance(ctx context.Context, addr common.Address) (*uint256.Int, error) {
	return n.eth.Balance(ctx, addr)
}

func (n *InProcess) Nonce(ctx context.Context, addr common.Address) (uint64, error) {
	return n.eth.Nonce(ctx, addr)
}

func (n *InProcess) BaseFee(ctx context.Context) (*uint256.Int, error) { return n.eth.BaseFee(ctx) }

func (n *InProcess) PendingNonce(ctx context.Context, addr common.Address) (uint64, error) {
	return n.eth.PendingNonce(ctx, addr)
}

func (n *InProcess) SendRawTransaction(ctx context.Context, raw []byte) error {
	return n.eth.SendRawTransaction(ctx, raw)
}

func (n *InProcess) HasTransaction(ctx context.Context, hash common.Hash) (bool, error) {
	return n.eth.HasTransaction(ctx, hash)
}

func (n *InProcess) Receipt(ctx context.Context, hash common.Hash) (*Receipt, error) {
	return n.eth.Receipt(ctx, hash)
}

// Close releases the connection to the eth service, not the chain.
func (n *InProcess) Close() { n.eth.Close() }
