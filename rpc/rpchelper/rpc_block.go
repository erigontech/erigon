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
	number, hash, err := forkchoiceBlock(tx, rawdb.ReadForkchoiceHead(tx))
	if err != nil {
		return 0, err
	}
	if hash != (common.Hash{}) {
		return number, nil
	}

	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, fmt.Errorf("getting latest block number: %w", err)
	}

	return blockNum, nil
}

// forkchoiceBlock returns the number and hash of a saved forkchoice block, or a zero hash when it is not the canonical
// block at its number. The canonical chain can move off a saved block before the next accepted update.
func forkchoiceBlock(tx kv.Getter, saved common.Hash) (uint64, common.Hash, error) {
	if saved == (common.Hash{}) {
		return 0, common.Hash{}, nil
	}
	number := rawdb.ReadHeaderNumber(tx, saved)
	if number == nil {
		return 0, common.Hash{}, nil
	}
	canonical, err := rawdb.ReadCanonicalHash(tx, *number)
	if err != nil || canonical != saved {
		return 0, common.Hash{}, err
	}
	return *number, canonical, nil
}

// taggedForkchoiceBlock is forkchoiceBlock for the safe and finalized tags, which have no block to fall back to.
func taggedForkchoiceBlock(tx kv.Tx, tag string, saved common.Hash) (uint64, common.Hash, error) {
	number, hash, err := forkchoiceBlock(tx, saved)
	if err != nil || hash != (common.Hash{}) {
		return number, hash, err
	}
	latest, err := GetLatestBlockNumber(tx)
	if err != nil {
		return 0, common.Hash{}, err
	}
	return 0, common.Hash{}, &unknownBlockError{requested: tag, latestBlock: latest}
}

func GetFinalizedBlockNumber(tx kv.Tx) (uint64, error) {
	number, _, err := taggedForkchoiceBlock(tx, "finalized", rawdb.ReadForkchoiceFinalized(tx))
	return number, err
}

func GetSafeBlockNumber(tx kv.Tx) (uint64, error) {
	number, _, err := taggedForkchoiceBlock(tx, "safe", rawdb.ReadForkchoiceSafe(tx))
	return number, err
}

func GetLatestExecutedBlockNumber(tx kv.Tx) (uint64, error) {
	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, err
	}
	return blockNum, err
}
