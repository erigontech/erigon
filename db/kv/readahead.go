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

package kv

import (
	"bytes"
	"context"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/c2h5oh/datasize"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/log/v3"
)

type DBWithDistributionSupport interface {
	// DistributeCursors partitions table into n approximately equal-count key
	// ranges using mdbx's b-tree distribution. Fast on Table >> RAM: it touches
	// only the b-tree branch nodes. Interior boundaries are tx-owned — clone them
	// before any same-tx write (see DistributeBounds).
	DistributeCursors(table string, from []byte, n int) ([][]byte, error)
}

// KeyPrefetcher reads into the page cache, in batches, the pages that a Put of each pair into table would read from
// disk. keys are sorted; vals is nil or holds each key's value, which a DupSort table needs to find the value's page.
type KeyPrefetcher interface {
	PrefetchKeys(ctx context.Context, table string, keys, vals [][]byte) error
}

// PrefetchKeys runs tx's KeyPrefetcher, if it has one.
func PrefetchKeys(ctx context.Context, tx Tx, table string, keys, vals [][]byte) error {
	if p, ok := tx.(KeyPrefetcher); ok {
		return p.PrefetchKeys(ctx, table, keys, vals)
	}
	return nil
}

// WarmupChunkSize is the target byte size of each count-balanced chunk that
// ReadAhead prefetches, and that chunked range-delete callers split a table
// into. One definition keeps both boundary sets aligned.
const WarmupChunkSize = 32 * datasize.MB

const readAheadLabel = "read-ahead"

// DistributeBounds returns cloned count-balanced ~WarmupChunkSize boundaries for
// table plus its size. Bounds are nil when under one chunk or the engine can't
// count-split. Cloning lets them outlive later same-tx mutations.
func DistributeBounds(tx Tx, table string) (bounds [][]byte, size uint64, err error) {
	size, err = tx.BucketSize(table)
	if err != nil {
		return nil, 0, err
	}
	s, ok := tx.(DBWithDistributionSupport)
	if !ok { // engine can't count-split
		return nil, size, nil
	}
	if size < WarmupChunkSize.Bytes() {
		return nil, size, nil
	}
	b, err := s.DistributeCursors(table, nil, int(size/WarmupChunkSize.Bytes()))
	if err != nil {
		return nil, size, err
	}
	bounds = make([][]byte, len(b))
	for i, k := range b {
		bounds[i] = bytes.Clone(k)
	}
	return bounds, size, nil
}

// ReadAheadCfg configures NewReadAhead. Bounds come from DistributeBounds.
type ReadAheadCfg struct {
	Bounds     [][]byte // count-balanced boundaries (already cloned)
	TableSize  uint64   // sizes the ~1GB ahead-window in chunks
	Workers    int
	WarmValues bool // fault value pages too (copy path); false = leaf pages only (clear path)
}

// ReadAhead keeps a bounded window of pages warm just ahead of a forward table scan
type ReadAhead struct {
	mu       sync.Mutex
	turnCond *sync.Cond // broadcast when the consumer advances (SetPos) or ctx is cancelled

	consumerChunk int64    // guarded by mu
	bounds        [][]byte // set once before run() starts; read-only afterward
	cancel        context.CancelFunc
	done          chan struct{}
	warmValues    bool
}

// NewReadAhead warms a ~1GB window of cfg.Bounds just ahead of the consumer. Call
// SetPos as it advances and Close when done. Returns nil (a no-op) when db is nil
// or there's <1 chunk.
func NewReadAhead(ctx context.Context, db RoDB, table string, cfg ReadAheadCfg) *ReadAhead {
	if db == nil || len(cfg.Bounds) < 2 {
		return nil // Close/SetPos are nil-safe
	}
	workers := max(1, cfg.Workers)
	ctx, cancel := context.WithCancel(ctx)
	r := &ReadAhead{cancel: cancel, done: make(chan struct{}), warmValues: cfg.WarmValues, bounds: cfg.Bounds}
	r.turnCond = sync.NewCond(&r.mu)
	go r.run(ctx, db, table, cfg.Bounds, cfg.TableSize, workers)
	return r
}

func (r *ReadAhead) run(ctx context.Context, db RoDB, table string, bounds [][]byte, tableSize uint64, workers int) {
	defer close(r.done)
	defer r.cancel() // release the child ctx + its watcher goroutine even if the caller forgets Close

	// ~1GB window from the actual mean chunk size, so it stays ~1GB even when
	// huge tables (past the cursor cap) have chunks bigger than WarmupChunkSize.
	const aheadBytes = 1 * datasize.GB
	nChunks := int64(len(bounds) - 1)
	ahead := max(int64(aheadBytes.Bytes())*nChunks/int64(max(tableSize, 1)), 1)
	limit := min(workers, int(ahead)+1) // extra workers would only park

	// wake workers parked in waitTurn when ctx is cancelled, so Close() doesn't hang
	go func() {
		<-ctx.Done()
		r.mu.Lock()
		r.turnCond.Broadcast()
		r.mu.Unlock()
	}()

	var g errgroup.Group // not WithContext: one chunk's read error must not cancel the rest
	g.SetLimit(limit)
	for idx := 0; idx+1 < len(bounds) && ctx.Err() == nil; idx++ {
		g.Go(func() error {
			if r.waitTurn(ctx, idx, ahead) { // parks until the consumer is close enough
				r.warm(ctx, db, table, bounds[idx], bounds[idx+1])
			}
			return nil
		})
	}
	_ = g.Wait()
}

// waitTurn blocks until chunk idx is within `ahead` of the consumer; returns false
// if the consumer passed it or ctx was cancelled. Parks on a cond var (woken by
// SetPos/Close), not a poll.
func (r *ReadAhead) waitTurn(ctx context.Context, idx int, ahead int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if ctx.Err() != nil {
			return false
		}
		switch {
		case int64(idx) < r.consumerChunk:
			return false // consumer already passed this chunk - don't warm behind it
		case int64(idx) <= r.consumerChunk+ahead:
			return true
		}
		r.turnCond.Wait()
	}
}

// osPageBytes strides a value one page at a time; 4KiB faults every OS page on
// any platform (16KiB-page systems just get a few redundant hits).
const osPageBytes = 4096

// warmupSink must consume the bytes read during warmup: with the result
// discarded, the compiler dead-code-eliminates the value loads and no page is
// ever faulted in. An atomic keeps the loads live and is race-free across workers.
var warmupSink atomic.Uint64

// touchValue faults every OS page backing v into cache, folding one byte per
// page into sink. Keys and inline values are already faulted by the b-tree
// traversal that yielded them; only large (overflow-page) values need this.
func touchValue(sink byte, v []byte) byte {
	for off := 0; off < len(v); off += osPageBytes {
		sink ^= v[off]
	}
	if n := len(v); n > 0 {
		sink ^= v[n-1]
	}
	return sink
}

// warm scans [from,to) with a raw cursor (one cgo Get per key) to fault its pages
// into cache — leaf pages always, plus overflow value pages when warmValues is
// set (the copy path reads values; range-delete doesn't).
func (r *ReadAhead) warm(ctx context.Context, db RoDB, table string, from, to []byte) {
	err := db.View(ctx, func(tx Tx) error {
		c, err := tx.Cursor(table)
		if err != nil {
			return err
		}
		defer c.Close()
		var sink byte
		defer func() { warmupSink.Add(uint64(sink)) }()
		n := 0
		for k, v, err := c.Seek(from); k != nil && (to == nil || bytes.Compare(k, to) < 0); k, v, err = c.Next() {
			if err != nil {
				return err
			}
			if r.warmValues {
				sink = touchValue(sink, v)
			}
			n++
			if n%128 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
		}
		return nil
	})
	if err != nil && ctx.Err() == nil { // best-effort warmup, but a real DB error shouldn't vanish
		log.Warn("["+readAheadLabel+"] warmup failed", "table", table, "err", err)
	}
}

// SetPos reports the consumer's position so prefetchers throttle to a bounded
// distance ahead; cheap (one binary search), nil-safe, call every few thousand keys.
func (r *ReadAhead) SetPos(key []byte) {
	if r == nil {
		return
	}
	idx := sort.Search(len(r.bounds)-1, func(i int) bool {
		b := r.bounds[i+1]
		return b == nil || bytes.Compare(b, key) > 0
	})
	r.mu.Lock()
	if int64(idx) != r.consumerChunk { // only wake parked workers when the window actually moves
		r.consumerChunk = int64(idx)
		r.turnCond.Broadcast()
	}
	r.mu.Unlock()
}

// Close stops the prefetchers and waits for their read txs to be released.
// Safe to call on a nil *ReadAhead.
func (r *ReadAhead) Close() {
	if r == nil {
		return
	}
	r.cancel()
	<-r.done
}
