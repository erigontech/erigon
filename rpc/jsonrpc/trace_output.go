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
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/transactions"
)

const (
	// traceChunkSize has headroom over FlushThreshold, which a stream crosses before it flushes.
	traceChunkSize = jsonstream.FlushThreshold + 16*1024
	// turnTraceChunks lets the transaction being written encode ahead of the writer.
	turnTraceChunks = 4
)

// waitingTraceSlots bounds the chunks all requests together hold for transactions that wait for
// their turn: about 64 MB. Only tests change it.
var waitingTraceSlots = make(chan struct{}, 256)

var (
	traceChunkPool = sync.Pool{New: func() any { return new([traceChunkSize]byte) }}

	errTraceWriterGone = errors.New("trace writer is gone")
)

// blockTraceOutput passes the output of transactions traced in parallel to one writer, in block
// order. A transaction whose turn it is hands its chunks over as they come; the ones after it
// queue theirs, and wait for their turn when no waiting slot is free. The transaction in turn has
// slots of its own, so a request always gets to the end, even when others hold every waiting slot.
type blockTraceOutput struct {
	writerGone chan struct{}
	inTurn     chan struct{}
	txns       []txnTraceOutput
}

type txnTraceOutput struct {
	block *blockTraceOutput
	ctx   context.Context // ends when the replay fails
	turn  chan struct{}   // closed when the writer gets to this transaction
	ready chan struct{}   // signals the writer that chunks or finished changed

	timeout transactions.PausableTimeout

	mu       sync.Mutex
	chunks   []traceChunk
	started  bool
	finished bool
}

type traceChunk struct {
	data   []byte
	pooled *[traceChunkSize]byte
	slot   chan struct{}
}

func (c *traceChunk) release() {
	<-c.slot
	if c.pooled != nil {
		traceChunkPool.Put(c.pooled)
	}
}

func releaseTraceChunks(chunks []traceChunk) {
	for i := range chunks {
		chunks[i].release()
	}
}

func newBlockTraceOutput(txnCount int) *blockTraceOutput {
	o := &blockTraceOutput{
		writerGone: make(chan struct{}),
		inTurn:     make(chan struct{}, turnTraceChunks),
		txns:       make([]txnTraceOutput, txnCount),
	}
	for i := range o.txns {
		o.txns[i] = txnTraceOutput{block: o, turn: make(chan struct{}), ready: make(chan struct{}, 1)}
	}
	return o
}

// txn returns the output of a transaction for its worker. ctx ends when the replay fails.
func (o *blockTraceOutput) txn(ctx context.Context, txnIndex int) *txnTraceOutput {
	t := &o.txns[txnIndex]
	t.ctx = ctx
	return t
}

// Write queues a copy of p. Only the worker of the transaction calls it.
func (t *txnTraceOutput) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		slot, err := t.acquireSlot()
		if err != nil {
			return n - len(p), err
		}
		part := p[:min(len(p), traceChunkSize)]
		p = p[len(part):]
		c := traceChunk{slot: slot}
		if len(part) >= traceChunkSize/2 {
			c.pooled = traceChunkPool.Get().(*[traceChunkSize]byte)
			c.data = c.pooled[:copy(c.pooled[:], part)]
		} else {
			c.data = bytes.Clone(part)
		}
		t.mu.Lock()
		t.chunks = append(t.chunks, c)
		t.started = true
		t.mu.Unlock()
		t.signal()
	}
	return n, nil
}

func (t *txnTraceOutput) acquireSlot() (chan struct{}, error) {
	if taken, err := t.takeWaitingSlot(); taken || err != nil {
		return waitingTraceSlots, err
	}
	select {
	case waitingTraceSlots <- struct{}{}:
		return waitingTraceSlots, nil
	case t.block.inTurn <- struct{}{}:
		return t.block.inTurn, nil
	case <-t.block.writerGone:
		return nil, errTraceWriterGone
	}
}

// takeWaitingSlot waits for a waiting slot or for the turn, and reports whether it took the slot.
func (t *txnTraceOutput) takeWaitingSlot() (bool, error) {
	if t.timeout.Pause() {
		defer t.timeout.Resume()
	}
	select {
	case waitingTraceSlots <- struct{}{}:
		return true, nil
	case <-t.turn:
		return false, nil
	case <-t.ctx.Done():
		// In turn, part of the object may be out already: the rest must follow to keep the JSON valid.
		select {
		case <-t.turn:
			return false, nil
		default:
			return false, t.ctx.Err()
		}
	}
}

// discard drops the queued output of a failed transaction, as if it never started. It does nothing and
// returns false once the turn has come: the writer may have sent a part already.
func (t *txnTraceOutput) discard() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.turn:
		return false
	default:
	}
	releaseTraceChunks(t.chunks)
	t.chunks = nil
	select {
	case <-t.ready:
	default:
	}
	return true
}

func (t *txnTraceOutput) finish() {
	t.mu.Lock()
	t.finished = true
	t.mu.Unlock()
	t.signal()
}

func (t *txnTraceOutput) signal() {
	select {
	case t.ready <- struct{}{}:
	default:
	}
}

func (t *txnTraceOutput) take() (chunks []traceChunk, finished bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	chunks, t.chunks = t.chunks, nil
	return chunks, t.finished
}

// writeTxn writes the whole output of a transaction as one value of stream. Transactions are
// written in block order. It returns false when the replay failed before the value started.
func (o *blockTraceOutput) writeTxn(ctx context.Context, txnIndex int, stream *jsonstream.Stream) bool {
	t := &o.txns[txnIndex]
	t.mu.Lock()
	close(t.turn)
	t.mu.Unlock()
	select {
	case <-t.ready:
	case <-ctx.Done():
	}
	// A worker drops output only after the replay failed, so output taken before that is complete.
	if ctx.Err() != nil {
		return false
	}
	stream.WriteRawParts(func(yield func([]byte) bool) {
		var chunks []traceChunk
		var finished bool
		defer func() { releaseTraceChunks(chunks) }()
		for {
			chunks, finished = t.take()
			for len(chunks) > 0 {
				if !yield(chunks[0].data) {
					return
				}
				chunks[0].release()
				chunks = chunks[1:]
			}
			if finished {
				return
			}
			<-t.ready
		}
	})
	return true
}

// releaseUnwritten gives back the slots of the chunks no one will write. The workers must be done.
func (o *blockTraceOutput) releaseUnwritten() {
	for i := range o.txns {
		chunks, _ := o.txns[i].take()
		releaseTraceChunks(chunks)
	}
}
