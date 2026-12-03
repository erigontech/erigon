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

const UnknownBlockCode = -39001

// unknownBlockError says that the safe or finalized tag cannot be resolved to a
// block yet. Its code is UnknownBlockCode, and it unwraps to rpc.BlockNotFoundErr,
// so a method that answers null for an unknown block also answers null for it.
type unknownBlockError struct {
	requested   string
	latestBlock uint64
}

func (e *unknownBlockError) Error() string {
	return fmt.Sprintf("block %q not available (head block: %d)", e.requested, e.latestBlock)
}

func (e *unknownBlockError) ErrorCode() int { return UnknownBlockCode }

func (e *unknownBlockError) Unwrap() error { return rpc.BlockNotFoundErr{BlockId: e.requested} }

func unknownBlockErr(requested string, latestBlock uint64) error {
	return &unknownBlockError{requested: requested, latestBlock: latestBlock}
}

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
	forkchoiceHeadHash := rawdb.ReadForkchoiceHead(tx)
	if forkchoiceHeadHash == (common.Hash{}) {
		return 0, false
	}
	forkchoiceHeadNum := rawdb.ReadHeaderNumber(tx, forkchoiceHeadHash)
	if forkchoiceHeadNum == nil {
		return 0, false
	}
	return *forkchoiceHeadNum, true
}

func GetFinalizedBlockNumber(tx kv.Tx) (uint64, error) {
	forkchoiceFinalizedHash := rawdb.ReadForkchoiceFinalized(tx)
	if forkchoiceFinalizedHash != (common.Hash{}) {
		forkchoiceFinalizedNum := rawdb.ReadHeaderNumber(tx, forkchoiceFinalizedHash)
		if forkchoiceFinalizedNum != nil {
			return *forkchoiceFinalizedNum, nil
		}
	}

	latest, _ := GetLatestBlockNumber(tx)
	return 0, unknownBlockErr("finalized", latest)
}

func GetSafeBlockNumber(tx kv.Tx) (uint64, error) {
	forkchoiceSafeHash := rawdb.ReadForkchoiceSafe(tx)
	if forkchoiceSafeHash != (common.Hash{}) {
		forkchoiceSafeNum := rawdb.ReadHeaderNumber(tx, forkchoiceSafeHash)
		if forkchoiceSafeNum != nil {
			return *forkchoiceSafeNum, nil
		}
	}

	latest, _ := GetLatestBlockNumber(tx)
	return 0, unknownBlockErr("safe", latest)
}

func GetLatestExecutedBlockNumber(tx kv.Tx) (uint64, error) {
	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, err
	}
	return blockNum, err
}
