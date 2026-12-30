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

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
)

type GenericTracer interface {
	TracingHooks() *tracing.Hooks
	SetTransaction(tx types.Transaction)
	Found() bool
}

func (api *OtterscanAPIImpl) genericTracer(tx kv.TemporalTx, ctx context.Context, blockNum, txnID uint64, txIndex int, chainConfig *chain.Config, tracer GenericTracer) error {
	if err := api.checkPruneBlocks(ctx, tx, blockNum); err != nil {
		return err
	}
	if err := api.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNum, uint64(txIndex)); err != nil {
		return err
	}
	reader := api.viewReader()
	executor := exec.NewTraceWorker(tx, chainConfig, api.engine(), reader, tracer)
	defer executor.Close()

	if api.remoteBlocks {
		hash, ok, err := reader.CanonicalHash(ctx, tx, blockNum)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("header not found for block %d", blockNum)
		}
		block, err := api.blockWithSenders(ctx, tx, hash, blockNum)
		if err != nil {
			return err
		}
		if block == nil || block.Hash() != hash {
			return fmt.Errorf("block %d (%x) not found", blockNum, hash)
		}
		txns := block.Transactions()
		if txIndex < 0 || txIndex >= len(txns) {
			return fmt.Errorf("txn not found at block %d, index %d", blockNum, txIndex)
		}
		executor.ChangeBlock(ctx, block.HeaderNoCopy())
		return executor.ExecTxn(txnID, txIndex, txns[txIndex])
	}

	header, err := reader.HeaderByNumber(ctx, tx, blockNum)
	if err != nil {
		return err
	}
	if header == nil {
		return fmt.Errorf("header not found for block %d", blockNum)
	}
	executor.ChangeBlock(ctx, header)

	txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, tx, blockNum, txIndex)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("txn not found at block %d, index %d", blockNum, txIndex)
	}
	return executor.ExecTxn(txnID, txIndex, txn)
}
