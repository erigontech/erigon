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

package jsonrpc

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"sync"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/transactions"
)

// traceBlockParallel traces every transaction of block on the history state before it, so
// no transaction needs the result of another. The objects are written in block order.
func (api *DebugAPIImpl) traceBlockParallel(ctx context.Context, tx kv.TemporalTx, block *types.Block, baseTxNum uint64, config *tracersConfig.TraceConfig,
	chainConfig *chain.Config, rules *chain.Rules, signer *types.Signer, stream *jsonstream.Stream, workers int,
) error {
	txns := block.Transactions()
	header := block.HeaderNoCopy()
	engine := api.engine()

	out := newBlockTraceOutput(len(txns))
	usages := make([]mdgas.TxnGasUsage, len(txns))

	ctx, cancel := context.WithCancel(ctx)
	replay, err := replayTxnsParallel(ctx, api.db, tx, header.Number.Uint64(), baseTxNum, len(txns), workers, 2*workers, func(ctx context.Context, workerTx kv.TemporalTx) (func(int) error, error) {
		blockCtx := protocol.NewEVMBlockContext(header, transactions.ReplayBlockHashProvider(ctx, workerTx, api.viewReader(), header), engine, accounts.NilAddress, chainConfig)
		return func(txnIndex int) error {
			txNum := baseTxNum + uint64(txnIndex)
			firstLogIndex, err := rawtemporaldb.FirstLogIndex(workerTx, txNum, txnIndex)
			if err != nil {
				return err
			}
			ts := state.NewVersionedCall(state.NewHistoryReaderV3(workerTx, txNum)).WithTxContext(blockCtx.BlockNumber, txnIndex)
			defer ts.Close()
			api.shareCodeByHash(ts)
			ts.BlockState().ResumeBlockLogIndexAt(firstLogIndex)

			txnOut := out.txn(ctx, txnIndex)
			s := jsonstream.Get(txnOut)
			defer jsonstream.Put(s)
			defer func() {
				// After a failure, also a panic, the object must still end if the writer may have sent a part of it.
				if txnOut.finished || !txnOut.started || txnOut.discard() {
					return
				}
				_ = s.ClosePending(0)
				_ = s.Flush()
				txnOut.finish()
			}()
			usages[txnIndex], err = api.writeTxnTrace(transactions.WithPausableTimeout(ctx, &txnOut.timeout), s, block, txnIndex, ts, blockCtx, rules, signer, config, chainConfig, nil, nil)
			// A timed-out transaction ends the block trace, so its object, like that of a cancelled one, is not needed.
			if errors.Is(err, transactions.ErrTraceTimeout) {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := ts.StateReadError(); err != nil {
				return err
			}
			if err := s.Flush(); err != nil {
				// The writer also leaves on a cancellation, which is then the error to report.
				return cmp.Or(ctx.Err(), err)
			}
			txnOut.finish()
			return nil
		}, nil
	})
	if err != nil {
		cancel()
		return err
	}
	// A worker can wait for a free chunk until the writer is gone, so that comes before the wait for the workers.
	stop := sync.OnceValue(func() error {
		cancel()
		close(out.writerGone)
		defer out.releaseUnwritten()
		return replay.Wait()
	})
	defer func() { _ = stop() }()

	stream.WriteArrayStart()
	for i := range txns {
		if !out.writeTxn(replay.ctx, i, stream) {
			if err := stop(); err != nil {
				return err
			}
			return ctx.Err()
		}
		replay.written()
		if err := stream.Flush(); err != nil {
			return err
		}
	}
	if err := replay.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var gasUsed protocol.GasUsed
	for _, usage := range usages {
		gasUsed.BlockExecution += usage.BlockExecutionGasUsed
		gasUsed.BlockState += usage.BlockStateGasUsed
	}
	assertTracedBlockGas(block, config, &gasUsed)
	stream.WriteArrayEnd()
	return nil
}

// debugTraceBlockWorkers gives a quarter of the cores to one block: more workers per request
// compete for the same cores and caches, so they cost CPU without lowering latency.
func debugTraceBlockWorkers(txnCount int) int {
	return replayWorkerCount(runtime.GOMAXPROCS(0)/4, txnCount)
}
