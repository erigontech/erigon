// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/p2p/forkid"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// Forks is a data type to record a list of forks passed by this node
type Forks struct {
	GenesisHash common.Hash `json:"genesis"`
	HeightForks []uint64    `json:"heightForks"`
	TimeForks   []uint64    `json:"timeForks"`
}

// Forks implements erigon_forks. Returns the genesis block hash and a sorted list of all forks block numbers
func (api *ErigonImpl) Forks(ctx context.Context) (Forks, error) {
	chainConfig, genesis, ok := api.tryChainConfigWithGenesis()
	if !ok {
		tx, err := api.db.BeginTemporalRo(ctx)
		if err != nil {
			return Forks{}, err
		}
		defer tx.Rollback()

		if chainConfig, genesis, err = api.chainConfigWithGenesis(ctx, tx); err != nil {
			return Forks{}, err
		}
	}
	heightForks, timeForks := forkid.GatherForks(chainConfig, genesis.Time())

	return Forks{genesis.Hash(), heightForks, timeForks}, nil
}

// Post the merge eth_blockNumber will return the forkchoice head while it is canonical, else the latest executed block
// erigon_blockNumber will return latest executed block number or any block number requested
func (api *ErigonImpl) BlockNumber(ctx context.Context, rpcBlockNumPtr *rpc.BlockNumber) (hexutil.Uint64, error) {
	var rpcBlockNum rpc.BlockNumber
	if rpcBlockNumPtr == nil {
		rpcBlockNum = rpc.LatestExecutedBlockNumber
	} else {
		rpcBlockNum = *rpcBlockNumPtr
	}

	// Resolved before the plain tx is opened, so that the request holds one read slot.
	if rpcBlockNum == rpc.EarliestBlockNumber {
		blockNum, err := api.earliestBlockNumber(ctx)
		if err != nil {
			return 0, err
		}
		return hexutil.Uint64(blockNum), nil
	}

	tx, err := api.filters.BeginRoWithOverlay(ctx, api.db)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var blockNum uint64
	switch rpcBlockNum {
	case rpc.LatestBlockNumber:
		blockNum, err = rpchelper.GetLatestBlockNumber(tx)
		if err != nil {
			return 0, err
		}
	case rpc.SafeBlockNumber:
		blockNum, err = rpchelper.GetSafeBlockNumber(tx)
		if err != nil {
			return 0, err
		}
	case rpc.FinalizedBlockNumber:
		blockNum, err = rpchelper.GetFinalizedBlockNumber(tx)
		if err != nil {
			return 0, err
		}
	case rpc.LatestExecutedBlockNumber, rpc.PendingBlockNumber:
		blockNum, err = rpchelper.GetLatestExecutedBlockNumber(tx)
		if err != nil {
			return 0, err
		}
	default:
		if rpcBlockNum < 0 {
			return 0, fmt.Errorf("invalid block number %d", rpcBlockNum)
		}
		blockNum = uint64(rpcBlockNum)
	}

	return hexutil.Uint64(blockNum), nil
}

// earliestBlockNumber needs a temporal tx: the block floor is read from the
// block files, which the plain tx of the head lookups does not pin.
func (api *ErigonImpl) earliestBlockNumber(ctx context.Context) (uint64, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	return rpchelper.ResolveEarliestBlock(ctx, tx, api._blockReader)
}
