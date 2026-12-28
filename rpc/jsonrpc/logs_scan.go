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
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

const (
	logScanBatch       = 4096 // matches read from the index before their receipts
	logScanChunk       = 128  // matches a reader claims at a time, before the cut at a block boundary
	logScanMinParallel = 512  // fewer matches are read by the request's goroutine alone
	logScanHelpers     = 3    // most helpers of one request
)

// logScanSlots bounds the helpers of all requests. They are taken without waiting, so a request that
// finds none free reads on its own goroutine alone.
var logScanSlots = semaphore.NewWeighted(int64(max(1, runtime.GOMAXPROCS(0)/4)))

// logMatch is one transaction the log index returned.
type logMatch struct {
	txNum, blockNum uint64
	txIndex         int
}

// logScanner reads the logs of matches through one tx, so it serves one goroutine.
type logScanner struct {
	api         *BaseAPI
	tx          kv.TemporalTx
	chainConfig *chain.Config
	filter      *types.LogFilter
	maxResults  int

	header    *types.Header
	block     *types.Block
	txnHashes []common.Hash
	cacheable bool
}

func nextLogMatches(ctx context.Context, it *rawdbv3.MapTxNum2BlockNumIter, matches []logMatch, limit int) ([]logMatch, error) {
	matches = matches[:0]
	for len(matches) < limit && it.HasNext() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		txNum, blockNum, txIndex, _, isSystemTxn, _, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !isSystemTxn {
			matches = append(matches, logMatch{txNum: txNum, blockNum: blockNum, txIndex: txIndex})
		}
	}
	return matches, nil
}

func (s *logScanner) scan(ctx context.Context, logs types.Logs, matches []logMatch) (types.Logs, error) {
	for _, m := range matches {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, err := s.receipt(ctx, m)
		if err != nil {
			return nil, err
		}
		if logs, err = appendRPCLogs(logs, r.Logs, s.filter, s.header.Time, s.maxResults); err != nil {
			return nil, err
		}
	}
	return logs, nil
}

func (s *logScanner) receipt(ctx context.Context, m logMatch) (*types.Receipt, error) {
	api := s.api
	if s.header == nil || s.header.Number.Uint64() != m.blockNum {
		var err error
		if s.header, s.block, err = api.logHeader(ctx, s.tx, m.blockNum); err != nil {
			return nil, err
		}
		s.txnHashes = nil
		if b, ok := api.blockTxnHashesLRU.Get(s.header.Hash()); ok {
			s.txnHashes = b.txnHashes
		}
		s.cacheable = api.receiptsGenerator.ReceiptCacheable(ctx, s.tx, s.header)
	}

	if r, ok := api.receiptsGenerator.TryGetCachedReceipt(s.header.Hash(), m.txNum, m.txIndex); ok {
		return r, nil
	}

	var txn types.Transaction
	var txnHash common.Hash
	var err error
	if m.txIndex >= 0 && m.txIndex < len(s.txnHashes) {
		txnHash = s.txnHashes[m.txIndex]
	} else if s.block != nil {
		if txn, err = api.logTxn(ctx, s.tx, m.blockNum, m.txIndex, s.block); err != nil {
			return nil, err
		}
		txnHash = txn.Hash()
	}
	r, ok, err := api.receiptsGenerator.PersistedReceipt(ctx, s.tx, s.header, m.txIndex, m.txNum, txnHash, s.cacheable)
	if err != nil || ok {
		return r, err
	}
	if txn == nil {
		if txn, err = api.logTxn(ctx, s.tx, m.blockNum, m.txIndex, s.block); err != nil {
			return nil, err
		}
	}
	return api.receiptsGenerator.GetReceipt(ctx, s.chainConfig, s.tx, s.header, txn, m.txIndex, m.txNum, nil)
}

type logChunk struct {
	matches []logMatch
	logs    types.Logs
	done    bool
}

// logChunks cuts matches at block boundaries, so two readers of a batch never load the same block.
func logChunks(matches []logMatch) []logChunk {
	chunks := make([]logChunk, 0, len(matches)/logScanChunk+1)
	for len(matches) > 0 {
		n := min(logScanChunk, len(matches))
		for n < len(matches) && matches[n].blockNum == matches[n-1].blockNum {
			n++
		}
		chunks = append(chunks, logChunk{matches: matches[:n]})
		matches = matches[n:]
	}
	return chunks
}

// logChunkQueue hands the chunks of one batch to its readers. It counts the logs of all of them, so
// that they stop together once the result is over maxResults.
type logChunkQueue struct {
	chunks     []logChunk
	maxResults int
	next       atomic.Int64
	found      atomic.Int64
}

func newLogChunkQueue(matches []logMatch, found, maxResults int) *logChunkQueue {
	q := &logChunkQueue{chunks: logChunks(matches), maxResults: maxResults}
	q.found.Store(int64(found))
	return q
}

func (q *logChunkQueue) tooMany() bool {
	return q.maxResults != 0 && q.found.Load() > int64(q.maxResults)
}

func (q *logChunkQueue) claim() *logChunk {
	if q.tooMany() {
		return nil
	}
	if i := int(q.next.Add(1)) - 1; i < len(q.chunks) {
		return &q.chunks[i]
	}
	return nil
}

func (q *logChunkQueue) read(ctx context.Context, s *logScanner, c *logChunk) error {
	logs, err := s.scan(ctx, nil, c.matches)
	if err != nil {
		if _, over := errors.AsType[*rpc.InvalidParamsError](err); over {
			q.found.Add(int64(q.maxResults) + 1)
		}
		return err
	}
	c.logs, c.done = logs, true
	q.found.Add(int64(len(logs)))
	return nil
}

// drain reads chunks until none is left or the result is over maxResults.
func (q *logChunkQueue) drain(ctx context.Context, s *logScanner) error {
	for c := q.claim(); c != nil; c = q.claim() {
		if err := q.read(ctx, s, c); err != nil {
			return err
		}
	}
	return nil
}

// scanParallel is scan with helpers that read on their own tx. Each reader claims the next chunk; the
// caller's goroutine reads every chunk that no helper completed, so a helper is never required.
func (s *logScanner) scanParallel(ctx context.Context, db kv.TemporalRoDB, logs types.Logs, matches []logMatch) (types.Logs, error) {
	last := matches[len(matches)-1].blockNum
	lastHash, ok, err := s.api.viewReader().CanonicalHash(ctx, s.tx, last)
	if err != nil {
		return nil, err
	}
	if !ok {
		return s.scan(ctx, logs, matches)
	}

	q := newLogChunkQueue(matches, len(logs), s.maxResults)
	helperCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for range min(logScanHelpers, len(q.chunks)-1) {
		if !logScanSlots.TryAcquire(1) {
			break
		}
		wg.Go(func() {
			defer logScanSlots.Release(1)
			s.help(helperCtx, db, last, lastHash, q)
		})
	}

	if err := q.drain(ctx, s); err != nil {
		return nil, err
	}
	wg.Wait()

	for i := range q.chunks {
		if c := &q.chunks[i]; !c.done && !q.tooMany() {
			if err := q.read(ctx, s, c); err != nil {
				return nil, err
			}
		}
	}
	if q.tooMany() {
		return nil, errTooManyLogs(s.maxResults)
	}
	for i := range q.chunks {
		logs = append(logs, q.chunks[i].logs...)
	}
	return logs, nil
}

func (s *logScanner) help(ctx context.Context, db kv.TemporalRoDB, last uint64, lastHash common.Hash, q *logChunkQueue) {
	// The caller reads the chunk again, on the goroutine whose panics the RPC server recovers.
	defer func() {
		if r := recover(); r != nil {
			log.Error("[rpc] logs scan helper crashed", "block", last, "err", r, "stack", dbg.Stack())
		}
	}()
	// The request already holds a read-tx slot: waiting for a second one can deadlock.
	tx, err := db.BeginTemporalRo(kv.WithNonBlockingAcquire(ctx))
	if err != nil {
		return
	}
	defer tx.Rollback()
	tx = rpchelper.PinToOverlay(tx, nil)
	// This tx opens after the request's: the same hash at the last block means the same chain below it.
	if hash, ok, err := s.api.viewReader().CanonicalHash(ctx, tx, last); err != nil || !ok || hash != lastHash {
		return
	}
	h := &logScanner{api: s.api, tx: tx, chainConfig: s.chainConfig, filter: s.filter, maxResults: s.maxResults}
	_ = q.drain(ctx, h) // the caller reads a failed chunk again and gets its error
}

func errTooManyLogs(maxResults int) error {
	return &rpc.InvalidParamsError{Message: fmt.Sprintf("%s: %d", errExceedLogResults, maxResults)}
}
