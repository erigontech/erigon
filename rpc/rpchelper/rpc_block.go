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

package rpchelper

import (
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/rpc"
)

// unknownBlockError says that the safe or finalized tag cannot be resolved to a
// block yet. Its code is -39001, and it unwraps to rpc.BlockNotFoundErr,
// so a method that answers null for an unknown block also answers null for it.
type unknownBlockError struct {
	requested   string
	latestBlock uint64
}

func (e *unknownBlockError) Error() string {
	return fmt.Sprintf("block %q not available (head block: %d)", e.requested, e.latestBlock)
}

func (e *unknownBlockError) ErrorCode() int { return -39001 }

func (e *unknownBlockError) Unwrap() error { return rpc.BlockNotFoundErr{BlockId: e.requested} }

func GetLatestBlockNumber(tx kv.Tx) (uint64, error) {
	if headNum, ok := forkchoiceHeadNumber(tx); ok {
		return headNum, nil
	}

	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, fmt.Errorf("getting latest block number: %w", err)
	}

	return blockNum, nil
}

func forkchoiceHeadNumber(tx kv.Getter) (uint64, bool) {
	return forkchoiceNumber(tx, rawdb.ReadForkchoiceHead(tx))
}

// forkchoiceNumber returns the number of a saved forkchoice block and whether it is the canonical block at that number.
// The canonical chain can move off a saved block before the next accepted update.
func forkchoiceNumber(tx kv.Getter, hash common.Hash) (uint64, bool) {
	if hash == (common.Hash{}) {
		return 0, false
	}
	number := rawdb.ReadHeaderNumber(tx, hash)
	if number == nil {
		return 0, false
	}
	canonical, _ := rawdb.ReadCanonicalHash(tx, *number)
	return *number, canonical == hash
}

func GetFinalizedBlockNumber(tx kv.Tx) (uint64, error) {
	if number, ok := forkchoiceNumber(tx, rawdb.ReadForkchoiceFinalized(tx)); ok {
		return number, nil
	}

	latest, _ := GetLatestBlockNumber(tx)
	return 0, &unknownBlockError{requested: "finalized", latestBlock: latest}
}

func GetSafeBlockNumber(tx kv.Tx) (uint64, error) {
	if number, ok := forkchoiceNumber(tx, rawdb.ReadForkchoiceSafe(tx)); ok {
		return number, nil
	}

	latest, _ := GetLatestBlockNumber(tx)
	return 0, &unknownBlockError{requested: "safe", latestBlock: latest}
}

func GetLatestExecutedBlockNumber(tx kv.Tx) (uint64, error) {
	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, err
	}
	return blockNum, err
}
