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

package rpc

import (
	"container/list"
	"errors"
	"sync"
)

const (
	// maxCallsInFlight bounds the calls of one connection that run or wait to write their answer.
	// A batch counts as the calls it runs at once, but its answers wait in memory for the last one.
	maxCallsInFlight = 1024
	// queuedMessages bounds the requests of one connection that wait for the calls in flight, in
	// messages of the largest size. The buffer of one message can take two: it doubles while read.
	queuedMessages = 2
	maxQueuedBytes = queuedMessages * MaxRequestContentLength
	// queuedCallOverhead is about what a parsed call holds besides the buffer of its message.
	queuedCallOverhead = 320
)

var errCallQueueFull = errors.New("too many requests are waiting on this connection")

// callQueue starts the requests of one connection in the order they arrive, as many as fit in
// the limit of calls in flight. The others wait in the queue, not in the read loop: only a
// server that keeps reading answers pings and sees that the client left. Without pings to answer,
// the read loop may wait for room once the queue is full.
type callQueue struct {
	maxInFlight int64
	maxBytes    int64
	connClosed  <-chan any
	room        chan struct{} // signals that a request left the queue; nil when a full queue refuses requests

	mu       sync.Mutex
	inFlight int64
	bytes    int64     // held by the waiting requests
	waiting  list.List // of *queuedRequest
	starting bool      // a goroutine is in startReady, which serves the others too
}

// queuedRequest is a message or a batch.
type queuedRequest struct {
	calls   int64
	bytes   int64
	start   func(done func()) // done is called once the answer is written
	release func()            // frees the request, may be nil
}

// queuedRequest wraps the last message read from codec, which is refused when tooLarge is set.
func (h *handler) queuedRequest(codec ServerCodec, msgs []*jsonrpcMessage, batch bool, tooLarge *batchTooLargeError) *queuedRequest {
	// Refused and empty batches get an answer too, so they count as one call.
	atOnce := uint(1)
	if batch {
		calls, inOrder := uint(0), false
		for _, msg := range msgs {
			if !msg.runsNoCall() {
				calls++
				inOrder = inOrder || msg.runsInOrder()
			}
		}
		if calls > 0 && !inOrder {
			atOnce = min(calls, h.maxBatchConcurrency)
		}
	}
	size := codec.messageSize() + max(len(msgs), 1)*queuedCallOverhead
	for _, msg := range msgs {
		size += msg.copiedSize()
	}
	return &queuedRequest{
		calls:   int64(atOnce),
		bytes:   int64(size),
		release: codec.takeRelease(),
		start: func(done func()) {
			switch {
			case tooLarge != nil:
				h.handleBatchTooLarge(tooLarge, done)
			case batch:
				h.handleBatch(msgs, done)
			default:
				h.handleMsg(msgs[0], nil, done)
			}
		},
	}
}

// add starts the request, or queues it behind the calls in flight. When the queue is full it waits
// for room or fails; one waiting request always fits, whatever its size.
func (q *callQueue) add(r *queuedRequest) error {
	r.calls = min(r.calls, q.maxInFlight)
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.waiting.Len() > 0 && q.bytes+r.bytes > q.maxBytes && !q.isClosed() {
		if q.room == nil {
			r.free()
			return errCallQueueFull
		}
		q.mu.Unlock()
		select {
		case <-q.room:
		case <-q.connClosed:
		}
		q.mu.Lock()
	}
	q.waiting.PushBack(r)
	q.bytes += r.bytes
	q.startReady()
	return nil
}

// startReady starts the requests at the head of the queue that fit in the limit. The caller holds
// the lock, which is released while a request starts.
func (q *callQueue) startReady() {
	if q.starting {
		return
	}
	q.starting = true
	defer func() { q.starting = false }()
	for q.waiting.Len() > 0 && !q.isClosed() {
		first := q.waiting.Front()
		r := first.Value.(*queuedRequest)
		if q.inFlight+r.calls > q.maxInFlight {
			return
		}
		q.waiting.Remove(first)
		q.bytes -= r.bytes
		select {
		case q.room <- struct{}{}:
		default:
		}
		q.inFlight += r.calls
		q.mu.Unlock()
		r.start(func() { q.finish(r) })
		q.mu.Lock()
	}
}

func (q *callQueue) finish(r *queuedRequest) {
	r.free()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inFlight -= r.calls
	q.startReady()
}

func (q *callQueue) isClosed() bool {
	select {
	case <-q.connClosed:
		return true
	default:
		return false
	}
}

// close drops the waiting requests.
func (q *callQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for e := q.waiting.Front(); e != nil; e = e.Next() {
		e.Value.(*queuedRequest).free()
	}
	q.waiting.Init()
	q.bytes = 0
}

func (r *queuedRequest) free() {
	if r.release != nil {
		r.release()
	}
}
