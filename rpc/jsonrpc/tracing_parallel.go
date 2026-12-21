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
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/transactions"
)

// traceBlockParallel traces every transaction of block on the history state before it, so
// the transactions do not wait for each other. The objects are written in block order as
// they complete.
func (api *DebugAPIImpl) traceBlockParallel(ctx context.Context, tx kv.TemporalTx, block *types.Block, baseTxNum uint64, config *tracersConfig.TraceConfig,
	chainConfig *chain.Config, rules *chain.Rules, signer *types.Signer, stream *jsonstream.Stream, workers int,
) error {
	txns := block.Transactions()
	header := block.HeaderNoCopy()
	engine := api.engine()

	outs := make([]chunkedBuffer, len(txns))
	defer func() {
		for i := range outs {
			outs[i].release()
		}
	}()
	usages := make([]mdgas.TxnGasUsage, len(txns))
	done := make([]chan struct{}, len(txns))
	for i := range done {
		done[i] = make(chan struct{})
	}

	ctx, cancel := context.WithCancel(ctx)
	replay, err := replayTxnsParallel(ctx, api.db, tx, header.Number.Uint64(), baseTxNum, len(txns), workers, 2*workers, func(ctx context.Context, workerTx kv.TemporalTx) (func(int) error, error) {
		blockCtx := transactions.NewEVMBlockContext(engine, header, true /* requireCanonical */, workerTx, api._blockReader, chainConfig)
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

			s := jsonstream.Get(&outs[txnIndex])
			defer jsonstream.Put(s)
			usages[txnIndex], err = api.writeTxnTrace(ctx, s, block, txnIndex, ts, blockCtx, rules, signer, config, chainConfig, nil, nil)
			// A timed-out transaction ends the block trace. Once the replay is cancelled, the object would only
			// say so, so it is not written.
			if errors.Is(err, transactions.ErrTraceTimeout) || ctx.Err() != nil {
				return err
			}
			if err := s.Flush(); err != nil {
				return err
			}
			close(done[txnIndex])
			return nil
		}, nil
	})
	if err != nil {
		cancel()
		return err
	}
	defer func() {
		cancel()
		_ = replay.Wait()
	}()

	stream.WriteArrayStart()
	for i := range txns {
		select {
		case <-done[i]:
		case <-replay.ctx.Done():
			if err := replay.Wait(); err != nil {
				return err
			}
			return ctx.Err()
		}
		stream.WriteRawChunks(outs[i].chunks)
		outs[i].release()
		replay.written()
		if err := stream.Flush(); err != nil {
			return err
		}
	}
	if err := replay.Wait(); err != nil {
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

const traceChunkSize = jsonstream.FlushThreshold

var traceChunkPool = sync.Pool{New: func() any { c := make([]byte, 0, traceChunkSize); return &c }}

// chunkedBuffer holds an encoded trace in chunks of at most traceChunkSize bytes. The first
// chunk grows like a plain buffer, so a small trace costs no more than one; beyond it, pooled
// fixed-size chunks let a large trace grow without reallocating, clearing and copying it.
type chunkedBuffer struct {
	chunks [][]byte
}

func (b *chunkedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		last := len(b.chunks) - 1
		if last < 0 || len(b.chunks[last]) == traceChunkSize {
			var c []byte
			if last >= 0 {
				c = (*traceChunkPool.Get().(*[]byte))[:0]
			}
			b.chunks = append(b.chunks, c)
			last++
		}
		c := b.chunks[last]
		k := min(len(p), traceChunkSize-len(c))
		b.chunks[last] = append(c, p[:k]...)
		p = p[k:]
	}
	return n, nil
}

func (b *chunkedBuffer) release() {
	for _, c := range b.chunks {
		if cap(c) == traceChunkSize {
			c = c[:0]
			traceChunkPool.Put(&c)
		}
	}
	b.chunks = nil
}
